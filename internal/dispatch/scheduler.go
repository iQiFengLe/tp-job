package dispatch

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"tp-job/internal/domain"
	"tp-job/internal/instancelog"
	"tp-job/internal/repository"
	"tp-job/internal/schedtime"
	"tp-job/internal/workerreg"
)

// Scheduler domain 调度器:自适应节拍扫描到期 Job(睡到最近 next_run_time,见 Run)→
// 认领(AdvanceNextRun 乐观锁)→ 经 Executor 派发。
//
// 任务级并发槽随实例生命周期(派发成功后绑定到实例,worker 回报终态 / reaper 转移才经
// ReleaseInFlight 释放)。定时触发固定串行(同 job 有实例在飞则跳过本次到期,不推进游标)。
//
// 失败兜底两条:
//   - RunInstanceReaper:扫 waiting_receive/running 实例,worker 失联/未绑定 → failed;执行超 TimeoutSec → timeout;均重派。
//   - RunRetryPump:扫 failed/timeout 且 next_retry_time 到期的实例,按 retryIndex+1 重派(DB 驱动,重启不丢)。
type Scheduler struct {
	store     *repository.Store
	executor  domain.Executor
	executors domain.ExecutorManager // 可选执行器管理器(非 nil 时按 job.ExecuteType 路由驱动;nil 时回退单 executor)
	il        *instancelog.Logger
	log       *slog.Logger
	cbBuilder CallbackBuilder // 实例状态变更回调构造(nil=Noop,走原路径)

	interval time.Duration
	limit    int

	// 手动触发优先队列
	pqMu    sync.Mutex
	pq      pqHeap
	pqIndex map[int64]*manualItem // instanceID → 堆内 item 指针(调整优先级定位用);Push 写、Pop/re-push 删
	pqSeq   int64
	wake    chan struct{}

	// schedWake 定时调度循环的提前唤醒信号(JobService 创建/更新 job 后触发),
	// 使"睡到最近到期时刻"的调度循环能感知新出现的更早到期任务,不必等满睡眠。
	schedWake chan struct{}

	slotMu sync.Mutex
	slots  map[int64]int      // jobID -> 在飞实例计数(auto+manual 共享)
	held   map[int64]heldSlot // instanceID -> 绑定信息(供终态按实例释放槽 + worker 在飞计数)

	// wg 跟踪由 Start 启动的循环及派发子协程(execute/runManualHeld),供 Wait 优雅关闭:
	// main cancel 后等它们退出再关 DB,避免关闭期 DB 写入与 sqlDB.Close 竞态。
	wg sync.WaitGroup

	// timers 跟踪 SubmitManualDelayed 的延迟入队 timer(delay>0),Wait 前 stopTimers 统一取消,
	// 避免关闭/测试结束后回调悬挂触发、持有 ins/job 指针妨碍 GC(pushPending 本身不碰 DB,无竞态)。
	timerMu sync.Mutex
	timers  map[int64]*time.Timer

	// warmup reaper 启动宽限:此窗口内 stallReason 跳过"worker 失联"判定——服务重启后 workerreg 是空的,
	// worker 需一个心跳周期才重新注册,直接判失联会误杀所有"重启前在飞"的正常实例(worker 迟到 success 被
	// 终态守护拒绝 → 重复执行)。零值=不启用(测试/未配置路径,保持旧行为);生产由 SetReaperWarmup 注入。
	// startedAt 取 NewScheduler 时刻作为 warmup 起算点(覆盖装配到 reaper 首轮的全程)。
	warmup    time.Duration
	startedAt time.Time

	// receiveTimeout:实例停在 waiting_receive(已派发但 worker 从未回报 running/终态)超过此阈值即判
	// failed 重派——worker 收到 /run 后迟迟未拉起执行(繁忙队列堆积/卡住/掉单/上报丢失)。仅 waiting_receive
	// 生效(running 已确认在执行,走执行超时 TimeoutSec)。零值=关闭:兼容 waiting_receive→success 直跳、
	// 从不报 running 的旧 worker(开启会误杀其长任务)。生产由 SetReceiveTimeout 注入(默认 60s)。
	receiveTimeout time.Duration

	// reg worker 注册表句柄(Start 时注入):派发成功 AcquireInflight / 终态 ReleaseInflight,
	// 维护 worker 在飞计数供 PickFull 负载感知选址(在飞少的优先)。nil(测试/未 Start)时跳过计数,
	// bindWorkerAddr/releaseByInstance 均守护 nil,不影响任务级并发槽逻辑。
	reg *workerreg.Registry
}

// NewScheduler 创建调度器。interval 为定时调度睡眠下限(nextScanDelay 下界)及 reaper/retry 固定周期。
func NewScheduler(st *repository.Store, exec domain.Executor, il *instancelog.Logger, interval time.Duration, log *slog.Logger, cbBuilder CallbackBuilder) *Scheduler {
	if interval <= 0 {
		interval = time.Second
	}
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cbBuilder == nil {
		cbBuilder = NoopCallbackBuilder{}
	}
	return &Scheduler{
		store: st, executor: exec, il: il, log: log, cbBuilder: cbBuilder,
		interval: interval, limit: 500,
		wake:      make(chan struct{}, 1),
		schedWake: make(chan struct{}, 1),
		slots:     make(map[int64]int), held: make(map[int64]heldSlot),
		pqIndex:   make(map[int64]*manualItem),
		timers:    make(map[int64]*time.Timer),
		startedAt: time.Now(),
	}
}

// SetReaperWarmup 设置 reaper 启动宽限(装配层从 cfg.Worker.WarmupSeconds 注入,默认 30s)。
// 不经 NewScheduler 签名传入:保持 NewScheduler 调用点(含 ~25 处测试)不变,warmup 零值=不启用=旧行为。
// <=0 关闭 warmup(仅测试或显式关闭用);生产不应关闭——关闭即重新引入"重启误杀在飞实例"的竞态。
func (s *Scheduler) SetReaperWarmup(d time.Duration) {
	s.warmup = d
}

// SetReceiveTimeout 设置 waiting_receive 接收超时(装配层从 cfg.Worker.ReceiveTimeoutSeconds 注入,默认 60s)。
// <=0 关闭——兼容从不报 running、waiting_receive→success 直跳的旧 worker(开启会误杀其长任务:实例全程
// waiting_receive 直到 success,若执行耗时长于 receiveTimeout 会被误判 failed)。生产不应关闭。
func (s *Scheduler) SetReceiveTimeout(d time.Duration) {
	s.receiveTimeout = d
}

// SetExecutors 注入插件化执行器管理器(生产装配注入含 http/aliyun_fc 的 Registry;
// 未注入时兼容既有单一 domain.Executor,全部视同心跳型执行器)。
func (s *Scheduler) SetExecutors(mgr domain.ExecutorManager) {
	s.executors = mgr
}

// usesHeartbeat 判断给定执行器类型是否依赖 workerreg 心跳注册表选址与判活。
// 未配置 executors 时回退 true(兼容旧单执行器路径与现有单元测试)。
func (s *Scheduler) usesHeartbeat(executeType string) bool {
	if s.executors == nil {
		return true
	}
	return s.executors.UsesHeartbeatRegistry(executeType)
}

// inWarmup 是否处于 reaper 启动宽限窗口(warmup 内 stallReason 跳过 worker 失联判定)。
func (s *Scheduler) inWarmup(now time.Time) bool {
	return s.warmup > 0 && now.Sub(s.startedAt) < s.warmup
}

// Start 启动四个后台循环(定时调度 / 手动派发 / reaper / retry),全部纳入 wg 跟踪。reg 为 reaper
// 判定 worker 在线性所需。main 应在 HTTP 启动前调用;优雅关闭时 cancel ctx 后调 Wait。
func (s *Scheduler) Start(ctx context.Context, reg *workerreg.Registry) {
	s.reg = reg // 存句柄:派发 AcquireInflight / 终态 ReleaseInflight(负载感知选址);派发循环在 Start 后才跑,来得及
	s.goTrackCtx(ctx, func() { s.Run(ctx) })
	s.goTrackCtx(ctx, func() { s.RunManualDispatcher(ctx) })
	s.goTrackCtx(ctx, func() { s.RunInstanceReaper(ctx, reg) })
	s.goTrackCtx(ctx, func() { s.RunRetryPump(ctx) })
}

// Wait 阻塞至所有 Start 启动的循环及在飞派发协程退出。应在 ctx 取消后调用,并配合超时
// 以防某轮 runOnce 卡住拖死关闭进程。先 stopTimers 取消未触发的延迟入队 timer,再等协程。
func (s *Scheduler) Wait() {
	s.stopTimers()
	s.wg.Wait()
}

// stopTimers 取消所有未触发的延迟入队 timer,避免关闭/测试结束后回调悬挂(回调持有 ins/job 指针
// 妨碍 GC)。已触发或正在执行的 timer.Stop 为 no-op,其回调自行收尾(pushPending 安全)。
func (s *Scheduler) stopTimers() {
	s.timerMu.Lock()
	for _, t := range s.timers {
		t.Stop()
	}
	s.timers = make(map[int64]*time.Timer)
	s.timerMu.Unlock()
}

// goTrack 启动一个受 wg 跟踪的后台 goroutine,带 panic 自愈:fn panic 时 recover+记录+短暂退避后重启 fn,
// 防单次异常数据/第三方驱动 bug 导致调度/reaper/retry 循环永久停止(静默停摆比崩进程更危险)。
// fn 正常返回(ctx 取消)则退出。派发子协程(execute/runManualHeld/retryInstance)自带 recover 且正常 return,
// 不会触发重启(它们是一次性任务,panic 已被自身 recover 兜底)。
func (s *Scheduler) goTrack(fn func()) {
	s.goTrackCtx(context.Background(), fn)
}

func (s *Scheduler) goTrackCtx(ctx context.Context, fn func()) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			if s.runTracked(ctx, fn) {
				return // fn 正常结束(ctx 取消);panic 路径 runTracked 返回 false,for 循环重启
			}
		}
	}()
}

// runTracked 执行 fn:正常返回 true;panic 时 recover+log+1s 退避后返回 false(供 goTrack 决定是否重启)。
// ctx 已取消时不再重启,避免关闭期陷入 panic 死循环。
func (s *Scheduler) runTracked(ctx context.Context, fn func()) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			if ctx != nil && ctx.Err() != nil {
				s.log.Error("后台循环关闭期 panic,停止重启", "panic", r)
				ok = true
				return
			}
			s.log.Error("后台循环 panic,1s 后重启(防调度/reaper/retry 静默停止)", "panic", r)
			if ctx != nil {
				select {
				case <-ctx.Done():
					ok = true
				case <-time.After(time.Second):
				}
			} else {
				time.Sleep(time.Second)
			}
		} else {
			ok = true
		}
	}()
	fn()
	return
}

// cbBuild 返回构造回调的闭包(供 *WithCallback 在 tx 内用最新行构造 payload);回调未启用时返回 nil,
// 使仓储走无回调快捷路径(免事务开销)。job 可能为 nil(reaper 兜底分支),Build 对 nil job 返回 nil。
func (s *Scheduler) cbBuild(job *domain.Job, eventStatus string) func(*domain.Instance) *domain.Callback {
	if s.cbBuilder == nil || !s.cbBuilder.Enabled() {
		return nil
	}
	return func(latest *domain.Instance) *domain.Callback {
		return s.cbBuilder.Build(latest, job, eventStatus)
	}
}

// maxScanSleep 自适应睡眠上限:无待调度任务 / 最近到期还很远时的兜底重扫周期。
// 调度写入路径(Create/Update)都会经 NotifyScheduleChanged 提前唤醒,此上限仅防
// "唤醒丢失"(如直接改库)导致长期不扫;一次索引查询成本可忽略。
const maxScanSleep = time.Minute

// Run 定时调度循环(自适应节拍),直到 ctx 取消。
//
// 不再是固定 ticker 空扫:每轮扫完睡到「最近的 next_run_time」那一刻再扫——
// 无到期任务时 DB 空扫降为 1/maxScanSleep,触发精度从"周期下限"变为按时刻准时唤醒。
// 睡眠可被 NotifyScheduleChanged 提前打断(新建/改度的 job 可能把最近到期提前)。
func (s *Scheduler) Run(ctx context.Context) {
	s.log.Info("domain 调度器启动", "interval", s.interval)
	for {
		if ctx.Err() != nil {
			s.log.Info("domain 调度器停止")
			return
		}
		s.runOnce(ctx)
		delay := s.nextScanDelay()
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			s.log.Info("domain 调度器停止")
			return
		case <-s.schedWake: // 调度配置变更:最近到期可能提前,立即重扫
			t.Stop()
		case <-t.C:
		}
	}
}

// nextScanDelay 计算距下次扫描的睡眠时长,clamp 到 [interval, maxScanSleep]:
//   - 下限 interval:到期 job 认领失败(槽被在飞实例占/并发认领)时游标不推进,
//     next_run_time 停在过去——不钳下界会 busy-loop 空转;clamp 后等价旧的固定周期行为。
//   - 上限 maxScanSleep:唤醒丢失的安全兜底(见 const 注释)。
// 查询失败按 interval 保守重扫(DB 抖动期间不致长眠)。
func (s *Scheduler) nextScanDelay() time.Duration {
	due, err := s.store.Job.NextDueTime()
	if err != nil {
		s.log.Error("查询最近到期时间失败,按 interval 重扫", "err", err)
		return s.interval
	}
	if due == nil {
		return maxScanSleep
	}
	d := time.Until(*due)
	if d < s.interval {
		return s.interval
	}
	if d > maxScanSleep {
		return maxScanSleep
	}
	return d
}

// NotifyScheduleChanged 通知调度循环"调度配置已变更(新建/更新 job)",提前唤醒重扫。
// 非阻塞:cap=1 合并多次信号(唤醒后 runOnce 会扫全量到期任务,一次足够)。
// 只需覆盖"最近到期可能提前"的写路径;删除/禁用只把到期推后,无需唤醒(最多早醒空扫一次)。
func (s *Scheduler) NotifyScheduleChanged() {
	select {
	case s.schedWake <- struct{}{}:
	default:
	}
}

func (s *Scheduler) runOnce(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	jobs, err := s.store.Job.ListDue(time.Now(), s.limit)
	if err != nil {
		s.log.Error("扫描到期 job 失败", "err", err)
		return
	}
	for i := range jobs {
		if ctx.Err() != nil {
			return
		}
		job := jobs[i] // 副本,避免闭包捕获循环变量
		s.dispatch(ctx, &job)
	}
}

// dispatch 定时触发串行:tryAcquire(1) 成功才认领派发;同 job 有实例在飞则跳过。
func (s *Scheduler) dispatch(ctx context.Context, job *domain.Job) {
	if job.NextRunTime == nil {
		return
	}
	if !s.tryAcquire(job.ID, 1) {
		return
	}
	oldNext := *job.NextRunTime
	s.goTrack(func() { s.execute(ctx, job, oldNext) })
}

// execute 认领 → 创建实例 → 派发。
// 槽一致性:tryAcquire 已 +1;CreateInstance 后立即 bindHeld,此后任一退出路径用 releaseByInstance;
// CreateInstance 之前(AdvanceNextRun 失败等)用 releaseByJob。
func (s *Scheduler) execute(ctx context.Context, job *domain.Job, oldNext time.Time) {
	var ins *domain.Instance
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("调度执行 panic", "job_id", job.ID, "panic", r)
			if ins != nil {
				s.releaseByInstance(ins.ID)
			} else {
				s.releaseByJob(job.ID)
			}
		}
	}()

	now := time.Now()
	var newNext *time.Time
	inWindow := true
	if job.StartTime != nil && now.Before(*job.StartTime) {
		inWindow = false
		// 窗口未开始:推算不早于 StartTime 的首个合法触发时刻(不直接硬赋 StartTime,避免 cron 偏离计划或复活过期一次性任务)。
		switch job.ScheduleKind {
		case "cron", "run_at":
			n, nerr := schedtime.NextByKind(job.ScheduleKind, job.ScheduleExpr, job.StartTime.Add(-time.Nanosecond))
			if nerr == nil {
				newNext = n
			} else if !errors.Is(nerr, schedtime.ErrNoFutureTrigger) {
				s.log.Error("推算窗口起始下次执行失败,暂停该 job 自动调度",
					"job_id", job.ID, "kind", job.ScheduleKind, "expr", job.ScheduleExpr, "err", nerr)
			}
		case "fix_rate", "fix_delay", "delay":
			st := job.StartTime.In(time.Local)
			newNext = &st
		}
	} else if job.EndTime != nil && now.After(*job.EndTime) {
		inWindow = false
		newNext = nil
	} else if job.ScheduleKind == "fix_delay" {
		// fix_delay(固定延迟):执行期间先置 nil,等本实例进入终态后由 OnInstanceTerminal 从完成时刻起算下次执行。
		newNext = nil
	} else {
		n, nerr := schedtime.NextByKind(job.ScheduleKind, job.ScheduleExpr, now)
		if nerr != nil {
			if errors.Is(nerr, schedtime.ErrNoFutureTrigger) {
				// 已过期的合法一次性 cron:无未来触发是预期终态(一次性任务触发完即止),静默置 nil 停摆,不告警。
				newNext = nil
			} else {
				// 表达式非法(被改坏/边界解析失败):先 error 告警,再置 nil 暂停自动调度。
				s.log.Error("推算下次执行失败,暂停该 job 自动调度",
					"job_id", job.ID, "kind", job.ScheduleKind, "expr", job.ScheduleExpr, "err", nerr)
				newNext = nil
			}
		} else {
			newNext = n
		}
	}
	if job.EndTime != nil && newNext != nil && newNext.After(*job.EndTime) {
		newNext = nil
	}
	if newNext != nil {
		lv := newNext.In(time.Local)
		newNext = &lv
	}

	ok, err := s.store.Job.AdvanceNextRun(job.ID, oldNext, newNext)
	if err != nil {
		s.log.Error("认领 job 失败", "job_id", job.ID, "err", err)
		s.releaseByJob(job.ID)
		return
	}
	if !ok {
		s.releaseByJob(job.ID)
		return // 已被认领 / 游标已变
	}
	if !inWindow {
		s.releaseByJob(job.ID)
		s.log.Info("生效窗口外,跳过自动调度", "job_id", job.ID, "has_next", newNext != nil)
		return // 游标已推进,本次不创建实例
	}

	ins = &domain.Instance{
		JobID:             job.ID,
		AppID:             job.AppID,
		Status:            domain.StatusQueued,
		TriggerType:       "auto",
		TriggerTime:       now,
		Tag:               job.Tag,
		JobInstanceParams: job.JobParams, // 定时触发:实例参数默认=任务参数
	}
	if err := s.store.Instance.CreateWithCallback(ins, s.cbBuild(job, domain.StatusQueued)); err != nil {
		s.log.Error("创建实例失败", "job_id", job.ID, "err", err)
		s.releaseByJob(job.ID)
		return
	}
	s.appendLog(job, ins, "CREATE", "info", "实例创建")
	s.bindHeldMode(ins.ID, job.AppID, job.ID, s.usesHeartbeat(job.ExecuteType)) // 先绑:保证后续任一终态路径能经 ReleaseInFlight 释放

	// 选后即绑派发:PickWorker → MarkDispatched → Send,任一失败由 dispatchToWorker 统一善后
	// (UpdateResult failed + 衔接 RetryPump 重试;RetryCount=0 时 scheduleRetry 定格 failed 无副作用,
	// 故对不重试的 job 行为不变)。prefix=「派发」用于 STATUS/DISPATCH 日志文案。
	if s.dispatchToWorker(ctx, job, ins, "派发") != dispatchNoWorker {
		return // 已派发(槽随实例到终态)或已 failed(failDispatch 已释放槽)
	}
	// 无在线 worker:保持 queued,退避后入优先队列由 RunManualDispatcher 消费,不判 failed。
	// auto 实例入 pq 符合 RecoverQueued「任意 trigger_type」恢复语义。
	s.releaseByInstance(ins.ID)
	s.requeueAfterNoWorker(ins, job, 0)
}

// ===== 手动触发(优先队列) =====

type manualItem struct {
	job      *domain.Job
	ins      *domain.Instance
	priority int
	seq      int64
	pqIdx    int // 该 item 在堆数组中的下标,供 heap.Fix 定位;由 Swap/Push 维护
}

// pqHeap 手动触发优先队列(指针堆)。指针 + item 内 pqIdx 使"调整堆内实例优先级"可 O(log n)
// 定位重排(heap.Fix)。pqIdx 不变量:恒等于元素当前下标——Swap 对双方写、Push 设初值 len 维护。
// (container/heap 的 up/down/Pop/Fix 所有位置变更只经 Swap,从不直接按下标搬数据,故此维护充分。)
type pqHeap []*manualItem

func (h pqHeap) Len() int { return len(h) }
func (h pqHeap) Less(i, j int) bool {
	if h[i].priority != h[j].priority {
		return h[i].priority > h[j].priority
	}
	return h[i].seq < h[j].seq
}
func (h pqHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].pqIdx = i
	h[j].pqIdx = j
}
func (h *pqHeap) Push(x any) {
	item := x.(*manualItem)
	item.pqIdx = len(*h) // 初始下标=append 前长度;后续 up 的 Swap 持续维护
	*h = append(*h, item)
}
func (h *pqHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = nil // 助 GC(re-push 同指针复用时旧槽置空,append 放回同一指针不冲突)
	*h = old[:n-1]
	return x
}

// SubmitManual 立即手动触发(落库 queued + 入优先队列)。返回 error(落库失败时非 nil)。
// 不关心 instanceId 的内部调用方用此;需立即拿到 instanceId 的外部触发(OpenAPI runJob)用 SubmitManualDelayed。
// 重启后残留的 queued 实例由 RecoverQueued 恢复。
func (s *Scheduler) SubmitManual(job *domain.Job, priority int, instanceParams, source string) error {
	_, err := s.SubmitManualDelayed(job, priority, instanceParams, 0, source)
	return err
}

// SubmitManualDelayed 手动触发并返回实例 ID。delay>0 时延迟入队——立即落库返回 ID(客户端可立即
// 拿到 instanceId),到点才真正入优先队列派发;对齐 PowerJob OpenAPI runJob 的 delay 语义。
//
// 延迟入队用进程内 timer:进程运行期完全正确;重启时未触发的延迟丢失,但实例已落库 queued,
// 由 RecoverQueued 兜底(重启后立即入队派发——延迟语义丢失但实例不丢,at-least-once)。
func (s *Scheduler) SubmitManualDelayed(job *domain.Job, priority int, instanceParams string, delay time.Duration, source string) (int64, error) {
	return s.SubmitManualWithOptions(job, priority, instanceParams, delay, "", source)
}

// SubmitManualWithOptions 同 SubmitManualDelayed,额外支持实例级 callbackHeaders(JSON map[string]string)。
// callbackHeaders 独立存储在 job_instance.callback_headers,不写入派发体也不记入 CREATE 日志(防令牌泄露)。
func (s *Scheduler) SubmitManualWithOptions(job *domain.Job, priority int, instanceParams string, delay time.Duration, callbackHeaders string, source string) (int64, error) {
	now := time.Now()
	ins := &domain.Instance{
		JobID:             job.ID,
		AppID:             job.AppID,
		Status:            domain.StatusQueued,
		TriggerType:       "manual",
		Priority:          priority,
		TriggerTime:       now,
		Tag:               job.Tag,
		JobInstanceParams: instanceParams,
		CallbackHeaders:   callbackHeaders,
	}
	if err := s.store.Instance.CreateWithCallback(ins, s.cbBuild(job, domain.StatusQueued)); err != nil {
		return 0, fmt.Errorf("创建 queued 实例失败: %w", err)
	}
	// source 区分触发来源(api/openapi-runJob/openapi-runJob2);instanceParams 只记长度不记内容
	// (可能含业务敏感数据/token),priority/delayMS 非敏感直接记值,便于触发后从日志回溯。
	s.appendLog(job, ins, "CREATE", "info",
		fmt.Sprintf("手动触发排队 [来源=%s 优先级=%d 延迟=%dms 参数长度=%d]",
			source, priority, delay.Milliseconds(), len(instanceParams)))
	s.enqueueManual(ins, job, priority, delay)
	return ins.ID, nil
}

// scheduleTimer 在 timerMu 保护下登记延迟回调,防止短延迟 timer 先于登记完成而永久泄漏 s.timers 条目。
func (s *Scheduler) scheduleTimer(insID int64, delay time.Duration, fn func()) {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	if old, ok := s.timers[insID]; ok {
		old.Stop()
	}
	var fired bool
	t := time.AfterFunc(delay, func() {
		s.timerMu.Lock()
		fired = true
		delete(s.timers, insID)
		s.timerMu.Unlock()
		fn()
	})
	if !fired {
		s.timers[insID] = t
	}
}

// enqueueManual 把已落库的 queued 实例加入优先队列。delay<=0 立即入队;delay>0 起 timer 到点入队。
func (s *Scheduler) enqueueManual(ins *domain.Instance, job *domain.Job, priority int, delay time.Duration) {
	if delay <= 0 {
		s.pushPending(ins, job, priority)
		return
	}
	s.scheduleTimer(ins.ID, delay, func() {
		s.pushPending(ins, job, priority)
	})
}

// pushPending 入队一条手动实例并唤醒派发器。
func (s *Scheduler) pushPending(ins *domain.Instance, job *domain.Job, priority int) {
	s.pqMu.Lock()
	s.pqSeq++
	item := &manualItem{job: job, ins: ins, priority: priority, seq: s.pqSeq}
	heap.Push(&s.pq, item)
	s.pqIndex[ins.ID] = item
	s.pqMu.Unlock()
	s.notifyWake()
}

// RunManualDispatcher 按 MaxConcurrency 消费手动队列:抢任务级槽 → 派发(槽随实例生命周期)。
// 避免全局队头阻塞:若队首任务槽满,暂存至本轮 deferred 并继续尝试堆中后续其他任务,
// 全部尝试完后再将 deferred 放回堆中等待 wake/退避,消除跨任务/跨应用饥饿。
func (s *Scheduler) RunManualDispatcher(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if s.pendingLen() == 0 {
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
			}
		}
		var deferred []*manualItem
		dispatched := false
		for {
			if ctx.Err() != nil {
				return
			}
			item, ok := s.popPending()
			if !ok {
				break
			}
			if s.tryAcquire(item.job.ID, item.job.MaxConcurrency) {
				s.goTrack(func() { s.runManualHeld(ctx, item) })
				dispatched = true
				break
			}
			// 槽满:顺带查 DB 刷新 priority 或丢弃已并发终态实例,放入 deferred 继续试后续任务。
			if cur, err := s.store.Instance.Get(item.ins.ID); err == nil {
				if domain.StatusTerminal(cur.Status) {
					continue
				}
				item.priority = cur.Priority
			}
			deferred = append(deferred, item)
		}
		if len(deferred) > 0 {
			s.pqMu.Lock()
			for _, item := range deferred {
				heap.Push(&s.pq, item) // 复用原 seq 保同级 FIFO 原位
				s.pqIndex[item.ins.ID] = item
			}
			s.pqMu.Unlock()
		}
		if !dispatched {
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
}

func (s *Scheduler) runManualHeld(ctx context.Context, item *manualItem) {
	bound := false
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("手动触发 panic", "job_id", item.job.ID, "panic", r)
			if bound {
				s.releaseByInstance(item.ins.ID)
			} else {
				s.releaseByJob(item.job.ID)
			}
		}
	}()
	// 派发前查 DB:延迟入队(time.AfterFunc)或排队期间,实例可能已被 OpenAPI stop/cancel 改成终态。
	// 内存 manualItem.ins 是入队快照,不反映后续状态变更——若已终态则放弃派发,归还 tryAcquire 抢的
	// job 槽(此时尚未 bindHeld,故用 releaseByJob 而非 releaseByInstance),避免把"已停止"的实例下发 worker。
	if cur, err := s.store.Instance.Get(item.ins.ID); err != nil || domain.StatusTerminal(cur.Status) {
		status := ""
		if err == nil {
			status = cur.Status
		}
		s.appendLog(item.job, item.ins, "STATUS", "info", "派发前实例已终态("+status+"),跳过派发")
		s.releaseByJob(item.job.ID)
		return
	}
	s.bindHeldMode(item.ins.ID, item.job.AppID, item.job.ID, s.usesHeartbeat(item.job.ExecuteType))
	bound = true
	// 选后即绑派发(同 execute,详见 dispatchToWorker)。
	if s.dispatchToWorker(ctx, item.job, item.ins, "手动触发派发") != dispatchNoWorker {
		return
	}
	// 无在线 worker(重启窗口/worker 全挂):实例保持 queued,退避后重入队派发,不判 failed。
	s.releaseByInstance(item.ins.ID)
	s.requeueAfterNoWorker(item.ins, item.job, item.priority)
}

func (s *Scheduler) pendingLen() int {
	s.pqMu.Lock()
	defer s.pqMu.Unlock()
	return s.pq.Len()
}

func (s *Scheduler) popPending() (*manualItem, bool) {
	s.pqMu.Lock()
	defer s.pqMu.Unlock()
	if s.pq.Len() == 0 {
		return nil, false
	}
	item := heap.Pop(&s.pq).(*manualItem)
	delete(s.pqIndex, item.ins.ID)
	return item, true
}

// removePending 把一个仍在内存优先队列里的实例摘除(排队等待超时置 skipped 后调用)。
// 命中(仍在堆)则 heap.Remove 按 pqIdx 定位删除并清索引;未命中(已 pop 派发中/从未入队)no-op——
// 漏网的 stale item 由派发路径既有的终态检查(RunManualDispatcher re-push 分支/runManualHeld
// 派前检查)兜住丢弃,不会误派。必须持 pqMu:heap.Remove 非线程安全,且与 Push/Pop/Fix 互斥。
func (s *Scheduler) removePending(instanceID int64) {
	s.pqMu.Lock()
	defer s.pqMu.Unlock()
	item, ok := s.pqIndex[instanceID]
	if !ok {
		return
	}
	heap.Remove(&s.pq, item.pqIdx)
	delete(s.pqIndex, instanceID)
}

// UpdateQueuedPriority 调整一个 queued 实例在手动派发优先队列里的优先级,即时生效。
// 命中(实例仍在堆)则改 item.priority + heap.Fix 按 pqIdx 重排;未命中(已 pop 派发中 / 已终态 /
// 从未入队)返回 false——调用方(service.SetPriority)据此仅落 DB(DB 为权威,重启 RecoverQueued 据此重排;
// re-push 路径会从 DB 刷新 priority,故无 stale 残留)。必须持 pqMu:heap.Fix 非线程安全,
// 且 pqIndex 读写需与 Push/Pop 互斥。
func (s *Scheduler) UpdateQueuedPriority(instanceID int64, priority int) bool {
	s.pqMu.Lock()
	defer s.pqMu.Unlock()
	item, ok := s.pqIndex[instanceID]
	if !ok {
		return false
	}
	if item.priority != priority { // 无变化免 Fix
		item.priority = priority
		heap.Fix(&s.pq, item.pqIdx)
	}
	return true
}

// RecoverQueued 启动恢复:把重启前残留的 queued 实例(任意 trigger_type)重新入优先队列。
//
// pq 是纯内存,重启即丢;而 queued 实例不被 reaper(只看 waiting_receive/running)/
// RetryPump(只看 failed)捞,无人推进会永久滞留——违背 SubmitManual "落库即不丢"的承诺。
// auto/retry 触发路径(Create(queued) 与 Dispatch 之间)崩溃同样残留 queued,故一并恢复。
// 按 priority desc / created_at asc 重建 seq 入队,保证恢复后顺序稳定。
// 应在 main 启动、RecoverStaleActive 之后、RunManualDispatcher 之前调用。
func (s *Scheduler) RecoverQueued() error {
	list, err := s.store.Instance.ListQueued(5000)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		return nil
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Priority != list[j].Priority {
			return list[i].Priority > list[j].Priority
		}
		return list[i].CreatedAt.Before(list[j].CreatedAt)
	})
	jobs, err := s.loadJobs(list)
	if err != nil {
		return err
	}
	s.pqMu.Lock()
	defer s.pqMu.Unlock()
	for i := range list {
		ins := list[i]
		job := jobs[ins.JobID]
		if job == nil {
			s.log.Warn("恢复 queued 实例时 job 不存在,跳过", "instance_id", ins.ID, "job_id", ins.JobID)
			continue
		}
		s.pqSeq++
		item := &manualItem{job: job, ins: &ins, priority: ins.Priority, seq: s.pqSeq}
		heap.Push(&s.pq, item)
		s.pqIndex[ins.ID] = item // 写索引:否则重启恢复的实例 UpdateQueuedPriority 查不到
	}
	if n := s.pq.Len(); n > 0 {
		s.log.Info("已恢复重启前排队的实例", "count", n)
	}
	if len(list) >= 5000 {
		s.log.Warn("重启前 queued 实例可能超 5000(仅恢复前 5000 防内存压力),剩余下次重启恢复;建议排查并发积压", "recovered", len(list))
	}
	return nil
}

// RecoverStaleActive 启动清理:把重启前未终结(waiting_receive/running)的实例做失败转移。
//
// 与 reaper 同语义:UpdateResult(failed) + scheduleRetry——后者对有重试余力的实例设 next_retry_time,
// 由 RetryPump 接管重派(重启不丢);无余力则定格终态 failed。取代旧的 bulk MarkStaleActiveAsFailed:
// 旧版只标 failed 不衔接重试,导致配了 RetryCount 的 job 在重启窗口内的在飞实例被静默放弃。
// at-least-once:重派可能与原 worker 的迟到回报并存,业务需幂等。应在 main 启动、RecoverQueued 之前调用。
func (s *Scheduler) RecoverStaleActive(grace time.Duration) error {
	// 心跳型执行器(http)：仅清理"重启前已超 grace"的活跃实例(大概率真失联)，近期实例交 reaper 判定。
	// 非心跳型执行器(如 aliyun_fc)：不按 worker.timeout_seconds(grace) 清理！仅当 job.TimeoutSec>0 且已超时
	// 才做超时转移并异步通知底层 Stop；其余所有在飞实例保留并重建并发槽，启动后由 Reaper 主动探活接管。
	// grace<=0(配置漏填)用默认 10min,不退回"不限全清"。
	if grace <= 0 {
		grace = 10 * time.Minute
	}
	now := time.Now()
	olderThan := now.Add(-grace)
	allActive, err := s.store.Instance.ListGeneralizedActive(time.Time{}, 5000)
	if err != nil {
		return err
	}
	if len(allActive) == 0 {
		return nil
	}
	jobs, err := s.loadJobs(allActive) // 批量预加载,消除逐实例 Job.Get
	if err != nil {
		return err
	}
	cleaned := 0
	var surviving []domain.Instance
	for i := range allActive {
		ins := allActive[i]
		job := jobs[ins.JobID]
		usesHB := job == nil || s.usesHeartbeat(job.ExecuteType)
		if usesHB {
			if ins.StartTime == nil || ins.StartTime.Before(olderThan) {
				rows, err := s.store.Instance.UpdateResultWithCallback(ins.ID, domain.StatusFailed, "服务重启前未完成", s.cbBuild(job, domain.StatusFailed))
				if err != nil {
					s.log.Error("重启清理实例失败", "instance_id", ins.ID, "err", err)
					surviving = append(surviving, ins)
					continue
				}
				if rows == 0 {
					continue // 已被并发终结(worker 迟到回报等),不重复 appendLog/scheduleRetry
				}
				cleaned++
				s.appendLogRaw(&ins, "REAP", "error", "失败转移: 服务重启前未完成")
				s.scheduleRetry(&ins, job)
				s.OnInstanceTerminal(&ins)
				continue
			}
			surviving = append(surviving, ins)
			continue
		}
		// 非心跳型执行器：不按 grace 清理，仅检查 job.TimeoutSec 执行超时
		refTime := ins.TriggerTime
		if ins.StartTime != nil {
			refTime = *ins.StartTime
		}
		if job.TimeoutSec > 0 && !refTime.IsZero() && now.Sub(refTime) > time.Duration(job.TimeoutSec)*time.Second {
			reason := "实例执行超时(>" + strconv.Itoa(job.TimeoutSec) + "s)"
			rows, err := s.store.Instance.UpdateResultWithCallback(ins.ID, domain.StatusTimeout, reason, s.cbBuild(job, domain.StatusTimeout))
			if err != nil {
				s.log.Error("重启清理超时实例失败", "instance_id", ins.ID, "err", err)
				surviving = append(surviving, ins)
				continue
			}
			if rows == 0 {
				continue
			}
			cleaned++
			s.appendLogRaw(&ins, "REAP", "error", "失败转移(timeout): "+reason)
			s.scheduleRetry(&ins, job)
			s.OnInstanceTerminal(&ins)
			s.stopExecutorAsync(job, &ins, "重启恢复检测执行超时")
			continue
		}
		surviving = append(surviving, ins)
	}
	if cleaned > 0 {
		s.log.Info("已清理重启前超期/超时的未终结实例(存活实例交 reaper 判定;有余力者由 RetryPump 重派)", "count", cleaned, "grace", grace)
	}
	// 为重启前存活的在飞实例重建内存并发槽,防止重启瞬间串行/限流任务被并发重复派发。
	if len(surviving) > 0 {
		s.slotMu.Lock()
		for i := range surviving {
			ins := surviving[i]
			if _, exists := s.held[ins.ID]; exists {
				continue
			}
			job := jobs[ins.JobID]
			usesHB := job == nil || s.usesHeartbeat(job.ExecuteType)
			s.held[ins.ID] = heldSlot{appID: ins.AppID, jobID: ins.JobID, usesHeartbeat: usesHB}
			s.slots[ins.JobID]++
		}
		s.slotMu.Unlock()
		s.log.Info("已为重启前存活在飞实例重建并发槽", "count", len(surviving))
	}
	return nil
}

// ===== 任务级并发槽 =====

func (s *Scheduler) tryAcquire(jobID int64, max int) bool {
	if max < 1 {
		max = 1
	}
	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	if s.slots[jobID] >= max {
		return false
	}
	s.slots[jobID]++
	return true
}

// releaseByJob 按 jobID 释放一个槽(实例未创建 / 未绑定时用)。
func (s *Scheduler) releaseByJob(jobID int64) {
	s.slotMu.Lock()
	if s.slots[jobID] <= 1 {
		delete(s.slots, jobID)
	} else {
		s.slots[jobID]--
	}
	s.slotMu.Unlock()
	s.notifyWake() // 槽空出:唤醒手动派发器重试排队实例
}

// heldSlot 实例在飞时绑定的槽信息:jobID 用于按 job 释放并发槽(s.slots);appID+addr 用于
// 按 worker 释放服务端在飞计数(reg.ReleaseInflight,负载感知选址)。addr 在 bindHeld 时留空
// (此时 worker 尚未选定),派发 Send 成功后由 bindWorkerAddr 回填。
// usesHeartbeat 标记该实例是否属于心跳型执行器:仅 true 时才写入/释放 workerreg.inflight,
// 避免非心跳执行器的逻辑地址(如 aliyun-fc://...)污染内存心跳注册表。
type heldSlot struct {
	appID         int64
	jobID         int64
	addr          string
	usesHeartbeat bool
}

// bindHeld 将"已 tryAcquire 的槽"绑定到心跳型实例(兼容既有 3 参测试调用)。
func (s *Scheduler) bindHeld(insID, appID, jobID int64) {
	s.bindHeldMode(insID, appID, jobID, true)
}

// bindHeldMode 将"已 tryAcquire 的槽"绑定到实例(不重复 +1,仅记映射),供终态按实例释放。
// worker 此时未选定(PickTarget 在 dispatchToWorker 内),addr 留空;Send 成功后 bindWorkerAddr 回填。
func (s *Scheduler) bindHeldMode(insID, appID, jobID int64, usesHB bool) {
	s.slotMu.Lock()
	s.held[insID] = heldSlot{appID: appID, jobID: jobID, usesHeartbeat: usesHB}
	s.slotMu.Unlock()
}

// bindWorkerAddr 派发 Send 成功后补充记录实例绑定的 worker 地址 + Acquire 该 worker 在飞计数。
// addr 为 PickFull 选定、MarkDispatched/Send 使用的原值(与 reg inflight key 一致);appID 从 held 取
// (bindHeld 时已写入 job.AppID),无需调用方传——避免传错 + 减参数。
//
// Acquire 在 slotMu 锁内与 addr 写回原子完成(仅 held 命中且 usesHeartbeat=true 时):彻底消除 TOCTOU——若 Acquire 放锁外,
// Unlock 与 Acquire 之间并发 releaseByInstance 会读到已回填的 addr、先 Release(计数 0 no-op)并删 held,
// 随后本 Acquire 落下成无配对 Release 的 +1 泄漏(实例已终态无人再 Release)。held 未命中(已被并发释放)
// 则跳过:releaseByInstance 已按"未 Acquire"自洽(此时 addr 仍空未 Release)。锁序 slotMu→reg.mu 单向
// (reg 不回调 scheduler;releaseByInstance 同序且其 Release 在释 slotMu 后),无死锁。
func (s *Scheduler) bindWorkerAddr(insID int64, addr string) {
	s.slotMu.Lock()
	h, ok := s.held[insID]
	if ok {
		h.addr = addr
		s.held[insID] = h
		if h.usesHeartbeat && s.reg != nil && addr != "" {
			s.reg.AcquireInflight(h.appID, addr)
		}
	}
	s.slotMu.Unlock()
}

// releaseByInstance 按实例释放其绑定的槽(幂等:未绑定则 no-op)。
func (s *Scheduler) releaseByInstance(insID int64) {
	s.slotMu.Lock()
	h, ok := s.held[insID]
	if ok {
		delete(s.held, insID)
		if s.slots[h.jobID] <= 1 {
			delete(s.slots, h.jobID)
		} else {
			s.slots[h.jobID]--
		}
	}
	s.slotMu.Unlock()
	// worker 在飞计数 -1:仅当心跳型执行器且派发时 Acquire 过(addr 非空=Send 成功绑过 worker)才 Release。
	// reg nil(测试/未 Start)或 addr 空(派发前失败,未绑 worker)跳过,ReleaseInflight 自身亦幂等。
	if ok && h.usesHeartbeat && s.reg != nil && h.addr != "" {
		s.reg.ReleaseInflight(h.appID, h.addr)
	}
	s.notifyWake() // 槽空出:唤醒手动派发器重试排队实例
}

// notifyWake 非阻塞唤醒手动派发器:新实例入队(SubmitManual)或槽释放(终态/失败)时调用。
// wake 为 cap=1 的 channel,合并多次信号(派发器醒来会 pop 尽可能多的可派实例)。
func (s *Scheduler) notifyWake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// ReleaseInFlight worker 回报终态 / reaper 转移时调用,释放该实例占用的槽(幂等)。
func (s *Scheduler) ReleaseInFlight(insID int64) {
	s.releaseByInstance(insID)
}

// ScheduleRetry 供 dservice 在 worker 回报 failed/timeout 后衔接 DB 驱动自动重试。
func (s *Scheduler) ScheduleRetry(ins *domain.Instance, job *domain.Job) {
	s.scheduleRetry(ins, job)
}

// RequeueUnbound 供 dservice 在 worker 解绑(回报 queued)手动实例后重新入队等待派发。
func (s *Scheduler) RequeueUnbound(ins *domain.Instance) {
	if ins == nil {
		return
	}
	job, err := s.store.Job.Get(ins.AppID, ins.JobID)
	if err != nil {
		s.log.Warn("解绑重入队加载 job 失败", "instance_id", ins.ID, "job_id", ins.JobID, "err", err)
		return
	}
	s.requeueAfterNoWorker(ins, job, ins.Priority)
}

// ReleaseJobInFlight 删除 job 时清理其全部在飞槽、worker 在飞计数、内存排队项与延迟 timer,防泄漏。
func (s *Scheduler) ReleaseJobInFlight(jobID int64) {
	type workerRel struct {
		appID int64
		addr  string
	}
	var toRelease []workerRel
	var insIDs []int64
	s.slotMu.Lock()
	for insID, h := range s.held {
		if h.jobID == jobID {
			delete(s.held, insID)
			insIDs = append(insIDs, insID)
			if h.usesHeartbeat && h.addr != "" {
				toRelease = append(toRelease, workerRel{appID: h.appID, addr: h.addr})
			}
		}
	}
	delete(s.slots, jobID)
	s.slotMu.Unlock()

	if s.reg != nil {
		for _, r := range toRelease {
			s.reg.ReleaseInflight(r.appID, r.addr)
		}
	}

	s.pqMu.Lock()
	for insID, item := range s.pqIndex {
		if item.job != nil && item.job.ID == jobID {
			heap.Remove(&s.pq, item.pqIdx)
			delete(s.pqIndex, insID)
			insIDs = append(insIDs, insID)
		}
	}
	s.pqMu.Unlock()

	if len(insIDs) > 0 {
		s.timerMu.Lock()
		for _, id := range insIDs {
			if t, ok := s.timers[id]; ok {
				t.Stop()
				delete(s.timers, id)
			}
		}
		s.timerMu.Unlock()
	}
	s.notifyWake()
}

// OnInstanceTerminal 实例进入终态后回调:对 fix_delay 自动调度任务按完成时刻推算下次执行时间。
func (s *Scheduler) OnInstanceTerminal(ins *domain.Instance) {
	if ins == nil || ins.TriggerType != "auto" {
		return
	}
	job, err := s.store.Job.Get(ins.AppID, ins.JobID)
	if err != nil || !job.Enabled || job.ScheduleKind != "fix_delay" {
		return
	}
	now := time.Now()
	if job.EndTime != nil && now.After(*job.EndTime) {
		return
	}
	next, err := schedtime.NextByKind(job.ScheduleKind, job.ScheduleExpr, now)
	if err != nil || next == nil {
		return
	}
	if job.StartTime != nil && next.Before(*job.StartTime) {
		st := job.StartTime.In(time.Local)
		next = &st
	}
	if job.EndTime != nil && next.After(*job.EndTime) {
		return
	}
	lv := next.In(time.Local)
	if err := s.store.Job.Update(job.ID, map[string]any{"next_run_time": lv}); err != nil {
		s.log.Error("fix_delay 完成推进 next_run_time 失败", "job_id", job.ID, "err", err)
		return
	}
	s.NotifyScheduleChanged()
}

func (s *Scheduler) isQueuedInMemory(insID int64) bool {
	s.pqMu.Lock()
	_, inPQ := s.pqIndex[insID]
	s.pqMu.Unlock()
	if inPQ {
		return true
	}
	s.timerMu.Lock()
	_, inTimer := s.timers[insID]
	s.timerMu.Unlock()
	return inTimer
}

// ===== 失败转移 reaper =====
//
// worker 收到任务后异步执行并回报。若 worker 崩溃/网络分区/静默死亡,实例会永久停在
// waiting_receive/running,形成"任务吊死"。reaper 周期扫描,对"绑定 worker 已失联"的实例标记
// failed、对"执行超过 job.TimeoutSec"的实例标记 timeout,并触发服务端重试。
// at-least-once:worker 迟到的成功回报可能与重派实例并存,业务需自行幂等。

// RunInstanceReaper 周期扫描未终结实例做失败转移,直到 ctx 取消。
func (s *Scheduler) RunInstanceReaper(ctx context.Context, reg *workerreg.Registry) {
	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.reapOnce(reg)
		}
	}
}

// loadJobs 批量预加载给定实例集合涉及的 job(map[jobID]*Job),供 reaper/retry 消除逐实例
// Job.Get 的 N+1 查询。DB 查询出错必须返回 error,避免调用方把瞬时故障误判为"job 不存在"而批量杀实例。
func (s *Scheduler) loadJobs(list []domain.Instance) (map[int64]*domain.Job, error) {
	ids := make(map[int64]struct{}, len(list))
	for i := range list {
		ids[list[i].JobID] = struct{}{}
	}
	if len(ids) == 0 {
		return map[int64]*domain.Job{}, nil
	}
	flat := make([]int64, 0, len(ids))
	for id := range ids {
		flat = append(flat, id)
	}
	jobs, err := s.store.Job.ListByIDs(flat)
	if err != nil {
		s.log.Error("批量加载 job 失败", "err", err)
		return nil, err
	}
	m := make(map[int64]*domain.Job, len(jobs))
	for i := range jobs {
		m[jobs[i].ID] = &jobs[i]
	}
	return m, nil
}

func (s *Scheduler) reapOnce(reg *workerreg.Registry) {
	now := time.Now()
	// 1. 扫描 waiting_receive/running 卡死实例
	list, err := s.store.Instance.ListGeneralizedActive(time.Time{}, s.limit)
	if err != nil {
		s.log.Error("reaper 扫描失败", "err", err)
		return
	}
	if len(list) > 0 {
		jobs, err := s.loadJobs(list) // 批量预加载,消除 N+1
		if err != nil {
			return // DB 瞬时故障:宁可跳过本轮也不误杀活跃实例
		}
		for i := range list {
			ins := list[i]
			job := jobs[ins.JobID]
			if job == nil {
				s.finalizeReaped(&ins, domain.StatusFailed, "job 不存在,失败转移", nil)
				continue
			}
			usesHB := s.usesHeartbeat(job.ExecuteType)
			if reason, status := s.stallReason(&ins, job, reg, now, usesHB); reason != "" {
				s.finalizeReaped(&ins, status, reason, job)
			}
		}
	}

	// 2. 扫描 worker 无法处理已解绑的实例(queued 且 worker_address=null 且超 30s)
	// warmup 期、无在线 worker 等待中或仍在内存排队/退避 timer 中的实例跳过,防误杀等待 worker 上线的实例。
	if !s.inWarmup(now) {
		unboundList, err := s.store.Instance.ListUnboundQueued(30 * time.Second)
		if err != nil {
			s.log.Error("reaper 扫描解绑实例失败", "err", err)
			return
		}
		if len(unboundList) > 0 {
			unboundJobs, err := s.loadJobs(unboundList)
			if err != nil {
				return
			}
			for i := range unboundList {
				ins := unboundList[i]
				if s.isQueuedInMemory(ins.ID) {
					continue // 正在内存 pq/退避 timer 等待派发(如无在线 worker 退避/重启恢复),不误杀
				}
				job := unboundJobs[ins.JobID]
				if job == nil {
					s.finalizeReaped(&ins, domain.StatusFailed, "job 不存在,失败转移", nil)
					continue
				}
				s.finalizeReaped(&ins, domain.StatusFailed, "worker 无法处理已解绑", job)
			}
		}
	}

	// 3. 扫描 queued 排队等待超时的实例(MaxWaitSeconds)→ skipped
	s.skipOverdueQueued(time.Now())
}

// skipOverdueQueued 把 queued 等待超过 Job.MaxWaitSeconds 的实例置 skipped(终态,不可重试)。
// 计时自 TriggerTime(创建时刻)起算,含 runJob delay 的延迟入队期;MaxWaitSeconds<=0 不限。
//
// 检测放 reaper 周期扫描而非派发循环 pop 路径:并发打满时派发器反复 pop/re-push 堆顶,
// 低优先级实例饿死永不被 pop,恰恰漏掉最该超时的实例;周期扫描(ListQueued 全量)无此盲点。
// queued 实例不持有并发槽(槽在派发 tryAcquire 成功时才绑定),置终态无需释放槽,亦不衔接
// scheduleRetry(skipped 语义上不重试)。竞态:MarkSkippedWithCallback 以 status=queued 窄守卫
// 写入,与并发派发(queued→waiting_receive)互斥——rows==0 表示派发胜出,跳过后续动作。
func (s *Scheduler) skipOverdueQueued(now time.Time) {
	list, err := s.store.Instance.ListQueued(s.limit)
	if err != nil {
		s.log.Error("reaper 扫描排队超时实例失败", "err", err)
		return
	}
	if len(list) == 0 {
		return
	}
	jobs, err := s.loadJobs(list) // 批量预加载,消除 N+1
	if err != nil {
		return
	}
	for i := range list {
		ins := list[i]
		job := jobs[ins.JobID]
		if job == nil || job.MaxWaitSeconds <= 0 {
			continue
		}
		wait := time.Duration(job.MaxWaitSeconds) * time.Second
		if now.Sub(ins.TriggerTime) <= wait {
			continue
		}
		reason := "排队等待超时(>" + strconv.Itoa(job.MaxWaitSeconds) + "s 未派发)"
		rows, err := s.store.Instance.MarkSkippedWithCallback(ins.ID, reason, s.cbBuild(job, domain.StatusSkipped))
		if err != nil {
			s.log.Error("标记排队超时失败", "instance_id", ins.ID, "err", err)
			continue
		}
		if rows == 0 {
			continue // 已被并发派发/置终态,不重复 appendLog/removePending
		}
		s.appendLogRaw(&ins, "STATUS", "warn", "排队等待超时→skipped: "+reason)
		s.removePending(ins.ID)
		s.OnInstanceTerminal(&ins)
	}
}

// finalizeReaped 标记实例终态(failed: worker 失联/未绑定/探活失败/重启清理;timeout: 执行超 TimeoutSec;
// stopped: 底层异步任务已被外部停止) + 释放槽 + 仅对可重试终态调度重试(设 next_retry_time)。
// 对非心跳执行器的执行超时实例，异步通知底层执行器 Stop 终止仍在计费/运行的远程任务。
func (s *Scheduler) finalizeReaped(ins *domain.Instance, status, reason string, job *domain.Job) {
	// payload 用 tx 内 latest 行(含本次写入的 status/result),无需预先内存赋值;job 可能为 nil,
	// cbBuild→Build 对 nil job 返回 nil(不插回调)。
	rows, err := s.store.Instance.UpdateResultWithCallback(ins.ID, status, reason, s.cbBuild(job, status))
	if err != nil {
		s.log.Error("reaper 标记失败", "instance_id", ins.ID, "err", err)
		return
	}
	if rows == 0 {
		return // 已被并发终结(worker 迟到回报 / RecoverStaleActive),不重复 Release/scheduleRetry
	}
	s.appendLogRaw(ins, "REAP", "error", "失败转移("+status+"): "+reason)
	s.ReleaseInFlight(ins.ID)
	// 仅可重试态(failed/timeout)才衔接 RetryPump，避免 stopped(底层外部停止)被设置重试时间。
	if domain.StatusRetryable(status) {
		s.scheduleRetry(ins, job)
	}
	s.OnInstanceTerminal(ins)
	if status == domain.StatusTimeout && job != nil && s.executors != nil && !s.usesHeartbeat(job.ExecuteType) {
		s.stopExecutorAsync(job, ins, "执行超时")
	}
}

// stopExecutorAsync 异步调用非心跳执行器的 Stop 终止远程运行中任务(带 10s 超时并纳入 wg 跟踪)。
func (s *Scheduler) stopExecutorAsync(job *domain.Job, ins *domain.Instance, reason string) {
	if s.executors == nil || job == nil || ins == nil {
		return
	}
	jobCopy := *job
	insCopy := *ins
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer func() {
			if r := recover(); r != nil {
				s.log.Error("异步停止底层执行任务 panic", "instance_id", insCopy.ID, "panic", r)
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.executors.Stop(ctx, &jobCopy, &insCopy); err != nil {
			s.log.Warn("停止底层执行任务失败", "instance_id", insCopy.ID, "execute_type", jobCopy.ExecuteType, "reason", reason, "err", err)
			s.appendLogRaw(&insCopy, "CONTROL", "warn", reason+"触发停止底层任务失败: "+err.Error())
			return
		}
		s.appendLogRaw(&insCopy, "CONTROL", "info", reason+"已通知底层执行器停止任务")
	}()
}

// stallReason 判定实例是否卡死。返回 (卡死原因, 应置终态);reason 空串=未卡死(status 亦为空)。
// 按 usesHB 分流:
//   - 心跳型(http): worker 未绑定 → worker 失联 → waiting_receive 接收超时 → 执行超时(TimeoutSec)
//   - 非心跳型(aliyun_fc): 跳过心跳与 receiveTimeout(保护冷启动)，优先级 1 执行超时(TimeoutSec) → 优先级 2 ProbeInstance 主动探活
func (s *Scheduler) stallReason(ins *domain.Instance, job *domain.Job, reg *workerreg.Registry, now time.Time, usesHB bool) (reason, status string) {
	if ins.WorkerAddress == "" {
		// 选后即绑后,正常派发不会出现「已派发态却无 worker 绑定」:MarkDispatched 先写 worker_address
		// 再置 waiting_receive。命中此分支必为异常(worker 对未绑定实例乱回报 / SetStatus / 迁移脏数据),
		// 应立即回收(→ reaper failed → scheduleRetry)。不再给 30s 宽限:它既兜不住崩溃恢复
		// (RecoverStaleActive 在重启时接管,此时 TriggerTime 已远超窗口),反而延迟真正卡死实例的检测。
		return "实例缺少 worker 绑定", domain.StatusFailed
	}
	refTime := ins.TriggerTime
	if ins.StartTime != nil {
		refTime = *ins.StartTime
	}
	if !usesHB {
		// 非心跳型执行器：跳过 reg.IsOnline 与 receiveTimeout（保护镜像冷启动排队），
		// 优先级 1：执行超时（job.TimeoutSec > 0）
		if job.TimeoutSec > 0 && !refTime.IsZero() {
			if now.Sub(refTime) > time.Duration(job.TimeoutSec)*time.Second {
				return "实例执行超时(>" + strconv.Itoa(job.TimeoutSec) + "s)", domain.StatusTimeout
			}
		}
		// 优先级 2：主动探活（ProbeInstance）
		if s.executors != nil {
			probeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			res := s.executors.ProbeInstance(probeCtx, job, ins)
			cancel()
			switch res.State {
			case domain.ProbeFailed:
				r := strings.TrimSpace(res.Reason)
				if r == "" {
					r = "执行器探活判定任务失败"
				}
				return r, domain.StatusFailed
			case domain.ProbeStopped:
				r := strings.TrimSpace(res.Reason)
				if r == "" {
					r = "底层执行任务已被外部停止"
				}
				return r, domain.StatusStopped
			}
		}
		return "", ""
	}
	// warmup 守卫:服务重启后 workerreg 是空的,worker 需一个心跳周期才重新注册——此期间 IsOnline 必为
	// false,若直接判失联会误杀所有"重启前在飞"的正常实例(worker 迟到 success 被终态守护拒绝 → 重复执行)。
	// warmup 内跳过"worker 失联"判定,仅保留下面的执行超时(TimeoutSec)判定。warmup 由配置
	// worker.warmup_seconds 控制(默认 30s ≥ 典型 10s 心跳 + 余量);零值=未启用(测试/旧路径)。
	if !s.inWarmup(now) && reg != nil && !reg.IsOnline(ins.AppID, ins.WorkerAddress) {
		return "worker 失联(心跳超时)", domain.StatusFailed
	}
	// 接收超时:实例停在 waiting_receive(已派发但 worker 从未回报 running/终态)超过 receiveTimeout——
	// worker 收到 /run 后迟迟未拉起执行(繁忙队列堆积/卡住/掉单/上报丢失)。仅 waiting_receive 生效:
	// running 已确认 worker 在执行,走下面的执行超时(TimeoutSec)。warmup 内跳过(同失联判定,避免重启
	// 误杀:重启后 worker 可能正补报重启前 pending 的 running)。receiveTimeout<=0 关闭(兼容不报 running 的旧 worker)。
	// 这是"worker 繁忙但心跳正常"卡死场景的核心兜底:不再干等满整个 TimeoutSec,超 receiveTimeout 即 failed 重派。
	if !s.inWarmup(now) && ins.Status == domain.StatusWaitingReceive &&
		s.receiveTimeout > 0 && !refTime.IsZero() &&
		now.Sub(refTime) > s.receiveTimeout {
		return "worker 接收超时(>" + strconv.Itoa(int(s.receiveTimeout.Seconds())) + "s 未进入 running)", domain.StatusFailed
	}
	if job.TimeoutSec > 0 && !refTime.IsZero() {
		if now.Sub(refTime) > time.Duration(job.TimeoutSec)*time.Second {
			return "实例执行超时(>" + strconv.Itoa(job.TimeoutSec) + "s)", domain.StatusTimeout
		}
	}
	return "", ""
}

// ===== DB 驱动重试 RetryPump =====

// RunRetryPump 周期扫描 failed/timeout 且 next_retry_time 到期的实例,按 retryIndex+1 重派。直到 ctx 取消。
func (s *Scheduler) RunRetryPump(ctx context.Context) {
	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.retryOnce(ctx)
		}
	}
}

func (s *Scheduler) retryOnce(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	list, err := s.store.Instance.ListRetryDue(time.Now(), s.limit)
	if err != nil {
		s.log.Error("retry 扫描失败", "err", err)
		return
	}
	if len(list) == 0 {
		return
	}
	jobs, err := s.loadJobs(list) // 批量预加载,消除 N+1
	if err != nil {
		return
	}
	for i := range list {
		if ctx.Err() != nil {
			return
		}
		ins := list[i]
		got, err := s.store.Instance.ClearNextRetryTime(ins.ID) // 原子去重
		if err != nil || !got {
			continue
		}
		job := jobs[ins.JobID]
		if job == nil {
			continue // job 不存在
		}
		if ins.RetryIndex >= job.RetryCount {
			continue // 已达上限
		}
		s.retryInstance(ctx, job, &ins)
	}
}

// retryInstance 按 ins.RetryIndex+1 创建重试实例并派发;复用原实例的 root(链首)。
func (s *Scheduler) retryInstance(ctx context.Context, job *domain.Job, orig *domain.Instance) {
	// 去重:已存在同 root 且 RetryIndex+1 的重试实例时跳过——OpenAPI Retry(设 next_retry_time)与
	// RetryPump(创建实例)并发触发同一 orig 会产生两个相同 RetryIndex 的重试实例,破坏重试链语义。
	// 查询失败按"不存在"继续(最坏重复创建,at-least-once 允许)。
	if exists, err := s.store.Instance.ExistsRetryChild(domain.RootOf(orig), int64(orig.RetryIndex+1)); err != nil {
		s.log.Error("检查重试实例存在性失败", "orig", orig.ID, "err", err)
	} else if exists {
		s.log.Info("已存在同 RetryIndex 重试实例,跳过重复创建", "orig", orig.ID, "retry_index", orig.RetryIndex+1)
		return
	}
	if !s.tryAcquire(job.ID, job.MaxConcurrency) {
		// 槽满:短延后再设 next_retry_time,RetryPump 下轮重试(不丢)
		_ = s.store.Instance.SetNextRetryTime(orig.ID, time.Now().Add(time.Second))
		return
	}
	retryIns := &domain.Instance{
		JobID:             job.ID,
		AppID:             job.AppID,
		Status:            domain.StatusQueued,
		TriggerType:       "retry",
		Priority:          orig.Priority,
		RetryIndex:        orig.RetryIndex + 1,
		RootInstanceID:    domain.RootOf(orig),
		TriggerTime:       time.Now(),
		Tag:               orig.Tag,
		JobInstanceParams: orig.JobInstanceParams,
		CallbackHeaders:   orig.CallbackHeaders,
	}
	if err := s.store.Instance.CreateWithCallback(retryIns, s.cbBuild(job, domain.StatusQueued)); err != nil {
		s.log.Error("创建重试实例失败,回滚 next_retry_time 留待下轮重试", "orig", orig.ID, "err", err)
		s.releaseByJob(job.ID)
		if rerr := s.store.Instance.SetNextRetryTime(orig.ID, time.Now().Add(time.Second)); rerr != nil {
			s.log.Error("回滚 next_retry_time 失败", "orig", orig.ID, "err", rerr)
		}
		return
	}
	s.appendLogRaw(retryIns, "RETRY", "info",
		"重试派发 retry_index="+strconv.Itoa(retryIns.RetryIndex)+" (from "+strconv.FormatInt(orig.ID, 10)+")")
	s.bindHeldMode(retryIns.ID, job.AppID, job.ID, s.usesHeartbeat(job.ExecuteType))
	// 异步派发(同 execute/manual):慢/挂起 worker 不阻塞 retryOnce 单轮;关闭期纳入 wg 跟踪。
	// panic 时释放该实例绑定的槽(同 execute 兜底)。
	s.goTrack(func() {
		defer func() {
			if r := recover(); r != nil {
				s.log.Error("重试派发 panic", "orig", orig.ID, "panic", r)
				s.releaseByInstance(retryIns.ID)
			}
		}()
		if s.dispatchToWorker(ctx, job, retryIns, "重试派发") != dispatchNoWorker {
			return
		}
		// 无在线 worker:重试实例保持 queued,退避后入优先队列派发,不消耗 RetryCount
		// (无 worker 不是「派发失败」是「尚未轮到派」,不应推进重试链)。
		s.releaseByInstance(retryIns.ID)
		s.requeueAfterNoWorker(retryIns, job, retryIns.Priority)
	})
}

// scheduleRetry failed/timeout 实例若仍有重试余力,设 next_retry_time 由 RetryPump 重派。
// job 为调用方预加载的 *Job(reaper/recover 路径已批量 loadJobs,避免重复查询);nil 时内部自查。
func (s *Scheduler) scheduleRetry(ins *domain.Instance, job *domain.Job) {
	if job == nil {
		var err error
		job, err = s.store.Job.Get(ins.AppID, ins.JobID)
		if err != nil {
			return
		}
	}
	if job.RetryCount <= 0 || ins.RetryIndex >= job.RetryCount {
		return
	}
	// 退避策略由 Options.RetryJitter 控制:空/"0"=固定重试(每次等 base,不指数退避);
	// 非空=指数退避(base×2^retryIndex,封顶 RetryMaxBackoffSec/默认 30min) + 抖动
	// ("1"=纯退避无抖动;"min:max"=退避值×random[min,max] 防惊群)。
	interval := computeRetryInterval(job.RetryIntervalSec, ins.RetryIndex, job.ParseOptions())
	if err := s.store.Instance.SetNextRetryTime(ins.ID, time.Now().Add(interval)); err != nil {
		s.log.Error("设定重试时间失败", "instance_id", ins.ID, "err", err)
	}
}

// retryBackoff 计算实例重试退避间隔:base * 2^retryIndex,clamp 到 [1s, maxBackoff]。
// base 取 retryIntervalSec(默认 0→1s);用循环翻倍而非位移,避免大 retryIndex 下 int64 溢出。
// retryIndex 为当前实例已重试次数(即将创建第 retryIndex+1 次重试)。
// maxBackoff<=0 时默认 30min;base 超过 maxBackoff 时以 base 为上限(不压缩用户意图)。
// 例:base=10s,max=30min → 第1次重试等 10s,第2次 20s,第3次 40s...
func retryBackoff(retryIntervalSec, retryIndex int, maxBackoff time.Duration) time.Duration {
	if maxBackoff <= 0 {
		maxBackoff = 30 * time.Minute
	}
	base := time.Duration(retryIntervalSec) * time.Second
	if base < time.Second {
		base = time.Second
	}
	if base > maxBackoff {
		maxBackoff = base
	}
	d := base
	for i := 0; i < retryIndex && d < maxBackoff; i++ {
		d *= 2
	}
	if d <= 0 || d > maxBackoff {
		d = maxBackoff
	}
	return d
}

// applyJitter 按 jitter 范围对 interval 加随机抖动,防大量任务同退避值同时重试(惊群)。
// jitter 格式 "min:max"(如 "0.5:1"),语义:最终间隔 = interval × random[min,max)。
// 空/非法格式不抖动(返回原 interval);抖动后不低于 1s。
func applyJitter(interval time.Duration, jitter string) time.Duration {
	minF, maxF, ok := parseJitterRange(jitter)
	if !ok {
		return interval
	}
	factor := minF + (maxF-minF)*rand.Float64() // [min, max)
	d := time.Duration(float64(interval) * factor)
	if d < time.Second {
		d = time.Second
	}
	return d
}

// parseJitterRange 解析抖动因子 → (min, max, true)。支持:
//   - 范围 "min:max"(如 "0.5:1"):min/max 倍率,校验 0<min<=max
//   - 单值(如 "1"):min=max=该值(等同 "1:1",无抖动)
// 空/非法返回 false。
func parseJitterRange(s string) (min, max float64, ok bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, 0, false
	}
	if !strings.Contains(s, ":") {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
			return 0, 0, false
		}
		return v, v, true
	}
	parts := strings.SplitN(s, ":", 2)
	min, err1 := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
	max, err2 := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
	if err1 != nil || err2 != nil || math.IsNaN(min) || math.IsNaN(max) || math.IsInf(min, 0) || math.IsInf(max, 0) || min <= 0 || max < min {
		return 0, 0, false
	}
	return min, max, true
}

// computeRetryInterval 计算重试等待间隔(纯函数,便于测试):
//   - 抖动因子空/"0" → 固定重试:每次等 base(RetryIntervalSec,默认 1s),不随 retryIndex 增长
//   - 非空 → 指数退避(base×2^retryIndex,封顶 RetryMaxBackoffSec/默认 30min) + 抖动:
//     "1"=纯指数退避无抖动(1/2/4/8/16×base);"min:max"=退避值×random[min,max] 防惊群
func computeRetryInterval(retryIntervalSec, retryIndex int, opts domain.JobOptions) time.Duration {
	base := time.Duration(retryIntervalSec) * time.Second
	if base < time.Second {
		base = time.Second
	}
	jitter := strings.TrimSpace(opts.RetryJitter)
	if jitter == "" || jitter == "0" {
		return base
	}
	maxBackoff := time.Duration(opts.RetryMaxBackoffSec) * time.Second
	interval := retryBackoff(retryIntervalSec, retryIndex, maxBackoff)
	return applyJitter(interval, jitter)
}

// dispatchOutcome dispatchToWorker 的派发结果。
type dispatchOutcome int

const (
	dispatchOK       dispatchOutcome = iota // 已派发(waiting_receive)
	dispatchFailed                          // 真失败(已 failDispatch)或并发终态中止;调用方直接 return
	dispatchNoWorker                        // app 无在线 worker(未 failDispatch);调用方应 requeue 等待
)

// noWorkerBackoff「无在线 worker」时实例 requeue 的退避:避免空 reg 期 busy-loop pop。取 1s
// (对齐 scheduler.interval_ms),worker 一上线下轮派发即命中。重启丢失该 timer 不丢实例
// (DB 仍 queued,RecoverQueued 兜底,同 SubmitManualDelayed 延迟 timer 语义)。
const noWorkerBackoff = 1 * time.Second

// dispatchToWorker 执行「选后即绑」派发:PickWorker → MarkDispatched → Send。
// 选定后立即 MarkDispatched 绑定 worker_address(先于 POST),消除「worker 回报 running 早于绑定」的竞态。
// 返回三态:dispatchOK=已派发;dispatchFailed=真失败(已 failDispatch+衔接 RetryPump 重试)或并发终态中止
// (调用方直接 return);dispatchNoWorker=app 无在线 worker(重启窗口/worker 全挂,未 failDispatch)——与 reaper
// warmup 守卫对称:reaper 在 warmup 期跳过 worker 失联判定,派发层把「无在线 worker」视为「尚未轮到派」
// 而非失败,调用方应 requeue 等待。仅「有在线 worker 但 tag 全不匹配」(配置问题)才 failed。
// prefix 标识来源(「派发」/「手动触发派发」/「重试派发」),用于日志文案。
// RetryCount=0 时 failDispatch 内 scheduleRetry 定格 failed 无副作用,故对不重试的 job 行为不变。
func (s *Scheduler) dispatchToWorker(ctx context.Context, job *domain.Job, ins *domain.Instance, prefix string) dispatchOutcome {
	var (
		addr     string
		protocol string
		ok       bool
		usesHB   = true
	)
	if s.executors != nil {
		if !s.executors.Has(job.ExecuteType) {
			s.failDispatch(ins, job, prefix, "未知执行器类型: "+job.ExecuteType)
			return dispatchFailed
		}
		usesHB = s.executors.UsesHeartbeatRegistry(job.ExecuteType)
		addr, protocol, ok = s.executors.PickTarget(job, ins)
	} else {
		addr, protocol, ok = s.executor.PickWorker(job, ins)
	}
	if !ok {
		if usesHB && s.reg != nil && !s.reg.HasOnlineWorker(job.AppID) {
			s.appendLogRaw(ins, "STATUS", "info", prefix+"暂无在线 worker,退避后重试派发(实例保持 queued)")
			return dispatchNoWorker
		}
		reason := "无可用 worker(tag 不匹配或全部离线)"
		if !usesHB {
			reason = "执行器选址失败(请检查执行器配置或配置解密密钥)"
		}
		s.failDispatch(ins, job, prefix, reason)
		return dispatchFailed
	}
	// payload 用 tx 内 latest 行(MarkDispatched 已写 worker_address),无需预先内存赋值。
	rows, err := s.store.Instance.MarkDispatchedWithCallback(ins.ID, addr, s.cbBuild(job, domain.StatusWaitingReceive))
	if err != nil {
		s.log.Error("标记派发失败", "instance_id", ins.ID, "err", err)
		s.failDispatch(ins, job, prefix, "绑定 worker 失败: "+err.Error())
		return dispatchFailed
	}
	if rows == 0 {
		// 终态守护触发:实例在 Get 后被并发 stop/cancel 写终态,MarkDispatched 未改 status。
		// 此时不可 Send(否则 worker 会执行一个已被停止的实例),也不可 failDispatch/scheduleRetry
		// (会把已终态实例重新拉进重试链)。仅释放本次派发占用的飞行槽并记日志后中止。
		s.log.Warn(prefix+"中止:实例已被并发置终态", "instance_id", ins.ID)
		s.appendLogRaw(ins, "STATUS", "warn", prefix+"中止:实例已被并发置终态")
		s.releaseByInstance(ins.ID)
		return dispatchFailed
	}
	s.appendLogRaw(ins, "DISPATCH", "info", prefix+"到 worker "+addr)
	var sendErr error
	if s.executors != nil {
		sendErr = s.executors.Send(ctx, addr, protocol, job, ins)
	} else {
		sendErr = s.executor.Send(ctx, addr, protocol, job, ins)
	}
	if sendErr != nil {
		if ctx.Err() != nil {
			// 优雅关闭取消了在飞派发:不把实例误标 failed/消耗重试,交由重启后 reaper/恢复接管。
			s.releaseByInstance(ins.ID)
			return dispatchFailed
		}
		s.failDispatch(ins, job, prefix, sendErr.Error())
		return dispatchFailed
	}
	// 派发成功:回填 worker 地址 + 心跳型执行器 Acquire 在飞计数(PickFull 据此负载感知选址,下次优先选空闲 worker,
	// 避免重试/重派反复打到同一繁忙 worker);非心跳型不写 workerreg.inflight。
	s.bindWorkerAddr(ins.ID, addr)
	return dispatchOK
}

// requeueAfterNoWorker 把「派发时无在线 worker」的实例退避后重新入优先队列。调用方已完成
// releaseByInstance(归还 job 槽);本函数只刷新 priority + AfterFunc 延迟入队。实例保持 queued,
// 不消耗 RetryCount、不判 failed——worker 上线后下轮派发命中(noWorkerBackoff 后)。
// Get 刷新 priority:SetPriority 可能在实例脱离 pqIndex(pop/未入队)期间改 DB,不刷新会以旧
// priority 重排使调整延后(对齐 tryAcquire re-push 的 :443 刷新);实例若已并发终态则不重排。
func (s *Scheduler) requeueAfterNoWorker(ins *domain.Instance, job *domain.Job, fallbackPriority int) {
	priority := fallbackPriority
	if cur, err := s.store.Instance.Get(ins.ID); err == nil {
		if domain.StatusTerminal(cur.Status) {
			return // 并发 stop/cancel:不再入队,免无意义 pop
		}
		priority = cur.Priority
	} else {
		s.log.Warn("无 worker requeue 刷新实例失败,用回退 priority", "instance_id", ins.ID, "err", err)
	}
	s.scheduleTimer(ins.ID, noWorkerBackoff, func() { s.pushPending(ins, job, priority) })
}

// failDispatch 派发失败统一善后:标记 failed(清 worker 绑定)+ 记 STATUS 日志 + 释放槽 + 衔接重试。
func (s *Scheduler) failDispatch(ins *domain.Instance, job *domain.Job, prefix, reason string) {
	// 选后即绑下 Send 失败时 worker_address 已先于 POST commit;派发失败该绑定无意义,
	// 用 FailDispatchWithCallback 在同事务清 worker_address/start_time + 置 failed,避免
	// "failed 实例仍指向某 worker"的展示残留(与 worker 回报 failed 保留 worker 供审计区分)。
	rows, err := s.store.Instance.FailDispatchWithCallback(ins.ID, reason, s.cbBuild(job, domain.StatusFailed))
	if err != nil {
		s.log.Error("标记派发失败失败", "instance_id", ins.ID, "err", err)
	}
	s.appendLogRaw(ins, "STATUS", "error", prefix+"失败→failed: "+reason)
	s.releaseByInstance(ins.ID)
	// 仅本次真把实例置 failed(rows>0)时才衔接重试。rows==0 说明守护生效——实例已被并发置终态
	// (如 worker 在 Send 失败前已回报 success),不应给一个已终态实例排重试(留脏 next_retry_time)。
	if rows > 0 {
		s.scheduleRetry(ins, job)
		s.OnInstanceTerminal(ins)
	}
}

// ===== helpers =====

func (s *Scheduler) appendLog(job *domain.Job, ins *domain.Instance, kind, level, msg string) {
	if s.il == nil {
		return
	}
	s.il.Append(ins.AppID, ins.ID, ins.RootInstanceID, instancelog.LogEntry{
		Time: time.Now(), Kind: kind, Level: level, Message: msg,
	})
}

// appendLogRaw 仅需实例的日志埋点(reaper/retry 路径,无 job 上下文)。
func (s *Scheduler) appendLogRaw(ins *domain.Instance, kind, level, msg string) {
	s.appendLog(nil, ins, kind, level, msg)
}
