package dispatch

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"tp-job/internal/domain"
	"tp-job/internal/instancelog"
	"tp-job/internal/repository"
	"tp-job/internal/workerreg"
)

func newTestStore(t *testing.T) *repository.Store {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "t.db")), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	st, err := repository.FromDB(db)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func startLoop(t *testing.T, sch *Scheduler, fn func(context.Context)) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		sch.Wait()
	})
}

func waitFor(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待超时: %s", msg)
}

// 到期 job → 选 worker → POST run → 实例 waiting_receive,绑定 worker 地址。
func TestSchedulerDispatchesToWorker(t *testing.T) {
	st := newTestStore(t)
	var mu sync.Mutex
	var gotBody map[string]any
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		_ = json.Unmarshal(body, &gotBody)
		mu.Unlock()
		w.WriteHeader(200)
	}))
	defer mw.Close()

	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{
		AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP,
		AcceptNotTagJob: true, // 接受任意 tag,匹配 job.Tag="t1"
	})

	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	now := time.Now()
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http", JobParams: "p1", Tag: "t1",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *", NextRunTime: &now, Enabled: true}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}

	startLoop(t, sch, sch.Run)

	// 等实例出现并为 waiting_receive
	var insID int64
	waitFor(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		_, ok := gotBody["jobId"]
		return ok
	}, "等待 worker 收到 runJob")

	// DB 里应有 waiting_receive 实例,绑定 worker。
	// dispatch 的"POST 成功 → UpdateStatus(waiting_receive)"与 worker 收到 POST 之间存在窗口,
	// 单次查询会撞上中间态(running/queued)致 flaky,故用 waitFor 轮询全部断言条件。
	var list []domain.Instance
	waitFor(t, 3*time.Second, func() bool {
		list, _ = st.Instance.ListGeneralizedActive(time.Time{}, 0)
		return len(list) == 1 && list[0].Status == domain.StatusWaitingReceive &&
			list[0].WorkerAddress != "" && list[0].Tag == "t1"
	}, "应 1 个 waiting_receive 实例并绑 worker+tag")
	insID = list[0].ID
	_ = insID
}

// 定时触发串行:实例在飞(未回报终态)时,下次到期跳过(不推进游标),不会产生第 2 个实例。
func TestSchedulerCronSerial(t *testing.T) {
	st := newTestStore(t)
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer mw.Close()

	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP})

	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	now := time.Now()
	past := now.Add(-time.Second)
	// fix_rate 100ms:多处到期,但首个未释放 → 后续跳过(不推进游标);释放后继续派发
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http", JobParams: "p",
		ScheduleKind: "fix_rate", ScheduleExpr: "100", NextRunTime: &past, Enabled: true}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}

	startLoop(t, sch, sch.Run)

	// 跑多个 tick,期间实例始终在飞(worker 不回报),应只产生 1 个实例
	time.Sleep(350 * time.Millisecond)
	list, _ := st.Instance.ListGeneralizedActive(time.Time{}, 0)
	if len(list) != 1 {
		t.Fatalf("串行期应只 1 个在飞实例, got %d", len(list))
	}

	// 模拟 worker 回报终态释放槽
	sch.ReleaseInFlight(list[0].ID)
	time.Sleep(20 * time.Millisecond)
	waitFor(t, 2*time.Second, func() bool {
		l, _ := st.Instance.ListGeneralizedActive(time.Time{}, 0)
		return len(l) >= 2 // 释放后下个 tick 又派一个
	}, "释放后应继续派发")
}

// 派发失败(无 worker)→ 实例 failed,不持有槽。
func TestSchedulerNoWorkerFailsInstance(t *testing.T) {
	st := newTestStore(t)
	// 不注册任何 worker
	reg := workerreg.New(time.Minute, nil)
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	now := time.Now()
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http", JobParams: "p",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *", NextRunTime: &now, Enabled: true}
	_ = st.Job.Create(job)

	startLoop(t, sch, sch.Run)

	waitFor(t, 2*time.Second, func() bool {
		var failed []domain.Instance
		st.DB.Where("status = ?", domain.StatusFailed).Find(&failed)
		return len(failed) >= 1
	}, "无 worker 应落 failed 实例")
}

// reaper:worker 失联(心跳超时)后,其 waiting_receive 实例被标记 failed。
func TestReaperWorkerGone(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(20*time.Millisecond, nil) // 短心跳超时
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", TimeoutSec: 0})
	// 直接造一个 waiting_receive 实例,绑定一个将超时的 worker
	reg.Heartbeat(workerreg.WorkerInfo{AppID: 1, WorkerAddress: "9.9.9.9:9", Metrics: domain.SystemMetrics{Score: 1}})
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusWaitingReceive, WorkerAddress: "9.9.9.9:9"}
	_ = st.Instance.Create(ins)

	startLoop(t, sch, func(ctx context.Context) { sch.RunInstanceReaper(ctx, reg) })

	waitFor(t, 2*time.Second, func() bool {
		got, err := st.Instance.Get(ins.ID)
		return err == nil && got.Status == domain.StatusFailed
	}, "失联 worker 的实例应被 reaper 标 failed")
}

// RetryPump:failed 实例设 next_retry_time 到期后,产生 retry_index+1 的重试实例。
func TestRetryPump(t *testing.T) {
	st := newTestStore(t)
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer mw.Close()

	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP, AcceptNotTagJob: true})

	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", RetryCount: 1, RetryIntervalSec: 1})

	// 一个 failed 实例,重试时间已到期
	orig := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusFailed, RetryIndex: 0}
	_ = st.Instance.Create(orig)
	_ = st.Instance.SetNextRetryTime(orig.ID, time.Now().Add(-time.Second))

	startLoop(t, sch, sch.RunRetryPump)

	waitFor(t, 3*time.Second, func() bool {
		var retry []domain.Instance
		st.DB.Where("retry_index = ?", 1).Find(&retry)
		return len(retry) >= 1
	}, "应产生 retry_index=1 的重试实例")

	var retryIns domain.Instance
	if err := st.DB.Where("retry_index = ?", 1).First(&retryIns).Error; err != nil {
		t.Fatal("重试实例应存在")
	}
	if retryIns.RootInstanceID != orig.ID {
		t.Fatalf("重试实例 RootInstanceID 应=链首(orig=%d), got %d", orig.ID, retryIns.RootInstanceID)
	}
}

// RecoverQueued:重启前残留的 queued 实例,启动恢复后重新入队并被派发。
// 覆盖"pq 纯内存、重启即丢、queued 无其他兜底"的修复。
func TestRecoverQueued(t *testing.T) {
	st := newTestStore(t)
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer mw.Close()

	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP, AcceptNotTagJob: true})

	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	// MaxConcurrency=5 保证两个实例都能拿到槽(测试 worker 不回报终态,不释放槽)
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", MaxConcurrency: 5})

	// 模拟重启前残留的 queued 手动实例(不同优先级)
	_ = st.Instance.Create(&domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued, TriggerType: "manual", Priority: 1})
	_ = st.Instance.Create(&domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued, TriggerType: "manual", Priority: 5})

	// 恢复前 pq 为空;恢复后应含 2 个
	if n := sch.pendingLen(); n != 0 {
		t.Fatalf("恢复前 pq 应为空, got %d", n)
	}
	if err := sch.RecoverQueued(); err != nil {
		t.Fatalf("恢复失败: %v", err)
	}
	if n := sch.pendingLen(); n != 2 {
		t.Fatalf("应恢复 2 个 queued 实例, got %d", n)
	}

	// 启动手动派发器,恢复的实例应都被派发为 waiting_receive
	startLoop(t, sch, sch.RunManualDispatcher)

	waitFor(t, 3*time.Second, func() bool {
		list, _ := st.Instance.ListGeneralizedActive(time.Time{}, 0)
		return len(list) == 2
	}, "恢复的 2 个 queued 实例应都被派发")
}

// RecoverStaleActive:重启前未终结的实例,启动清理后 failed;配了重试的设 next_retry_time 交
// RetryPump 重派(重启不丢),取代旧 MarkStaleActiveAsFailed 的"只标 failed 不重试"。
func TestRecoverStaleActiveRetry(t *testing.T) {
	st := newTestStore(t)
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(workerreg.New(time.Minute, nil), time.Second), il,
		50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	// job 配了 1 次重试
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http",
		RetryCount: 1, RetryIntervalSec: 1})
	// 重启前未终结的实例
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusWaitingReceive,
		WorkerAddress: "1.2.3.4:5", RetryIndex: 0}
	_ = st.Instance.Create(ins)

	if err := sch.RecoverStaleActive(0); err != nil { // grace=0=不限,保持原"全清理"语义
		t.Fatalf("RecoverStaleActive 失败: %v", err)
	}
	got, _ := st.Instance.Get(ins.ID)
	if got.Status != domain.StatusFailed {
		t.Fatalf("应标 failed, got %s", got.Status)
	}
	if got.NextRetryTime == nil {
		t.Fatal("有重试余力应设 next_retry_time(交 RetryPump 重派,重启不丢)")
	}
}

// RecoverStaleActive 的 grace 宽限:仅清 start_time < now-grace 的实例(大概率真失联),
// 近期活跃实例(< grace)交 reaper 按真实失联判定——避免重启即批量失败转移正常执行的长任务。
func TestRecoverStaleActiveGrace(t *testing.T) {
	st := newTestStore(t)
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(workerreg.New(time.Minute, nil), time.Second), il,
		50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http"})

	old := time.Now().Add(-30 * time.Minute)
	recent := time.Now().Add(-time.Minute)
	staleIns := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusWaitingReceive,
		WorkerAddress: "1.2.3.4:5", StartTime: &old}
	recentIns := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning,
		WorkerAddress: "1.2.3.4:5", StartTime: &recent}
	_ = st.Instance.Create(staleIns)
	_ = st.Instance.Create(recentIns)

	if err := sch.RecoverStaleActive(10 * time.Minute); err != nil {
		t.Fatalf("RecoverStaleActive 失败: %v", err)
	}
	gotStale, _ := st.Instance.Get(staleIns.ID)
	if gotStale.Status != domain.StatusFailed {
		t.Errorf("超期实例(start_time < now-grace)应转 failed, got %s", gotStale.Status)
	}
	gotRecent, _ := st.Instance.Get(recentIns.ID)
	if gotRecent.Status == domain.StatusFailed {
		t.Errorf("近期实例(< grace)不应被 RecoverStaleActive 清理(交 reaper), got %s", gotRecent.Status)
	}
}

// retryInstance 去重:已存在同 root 且 RetryIndex+1 的重试实例时跳过——防 OpenAPI Retry 与
// RetryPump 并发触发同一 orig 创建两个相同 RetryIndex 的重试实例。
func TestRetryInstanceDedup(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil)
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	job := &domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", MaxConcurrency: 5, RetryCount: 3}
	_ = st.Job.Create(job)

	orig := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusFailed, RetryIndex: 0}
	_ = st.Instance.Create(orig)
	// 预建 retry_index=1 的子实例(模拟 RetryPump 已重派一次)
	_ = st.Instance.Create(&domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusFailed,
		RetryIndex: 1, RootInstanceID: orig.ID})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sch.retryInstance(ctx, job, orig) // 应因 ExistsRetryChild 跳过,不创建第 2 个 retry_index=1

	var count int64
	st.DB.Model(&domain.Instance{}).Where("retry_index = ? AND root_instance_id = ?", 1, orig.ID).Count(&count)
	if count != 1 {
		t.Errorf("已存在 retry_index=1 子实例时应跳过重复创建, got count=%d", count)
	}
}

// retryInstance 派发失败(无 worker)若仍有重试余力,应继续重试(交 RetryPump),而非定格 failed。
// 回归:原实现派发失败直接 failed 终态,重试链因一次瞬时派发失败被提前耗光(停在 retry_index=1)。
func TestRetryDispatchFailContinues(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil)
	// 有在线但不可达的 worker:PickWorker 命中(HasOnlineWorker=true → 不走 dispatchNoWorker requeue),
	// Send 连接失败 → failDispatch → scheduleRetry,RetryPump 兜底重试至 retry_index=2。
	// (无在线 worker 走 requeue 不耗 RetryCount,另见 TestDispatchNoWorkerRequeues;此处验证真派发失败仍由重试链接管。)
	reg.Heartbeat(workerreg.WorkerInfo{AppID: 1, WorkerAddress: "127.0.0.1:1",
		Protocol: workerreg.ProtocolHTTP, Metrics: domain.SystemMetrics{Score: 1}})
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	// RetryCount=2:允许 0→1→2
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http",
		RetryCount: 2, RetryIntervalSec: 1})

	orig := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusFailed, RetryIndex: 0}
	_ = st.Instance.Create(orig)
	_ = st.Instance.SetNextRetryTime(orig.ID, time.Now().Add(-time.Second))

	startLoop(t, sch, sch.RunRetryPump)

	// 应推进到 retry_index=2(证明 index=1 派发失败后仍被重试;未修复时停在 1)
	waitFor(t, 8*time.Second, func() bool {
		var r2 []domain.Instance
		st.DB.Where("retry_index = ?", 2).Find(&r2)
		return len(r2) >= 1
	}, "派发失败应继续重试至 retry_index=2")
}

// 此处补 auto/retry:模拟 Create(queued) 与 Dispatch 之间崩溃残留的实例,启动后应被恢复派发)。
func TestRecoverQueuedAllTypes(t *testing.T) {
	st := newTestStore(t)
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer mw.Close()
	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP, AcceptNotTagJob: true})

	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", MaxConcurrency: 5})

	// auto/retry 触发路径崩溃残留的 queued 实例(旧 RecoverManualQueued 不捞,会永久滞留)
	_ = st.Instance.Create(&domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued, TriggerType: "auto"})
	_ = st.Instance.Create(&domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued,
		TriggerType: "retry", RetryIndex: 1})

	if err := sch.RecoverQueued(); err != nil {
		t.Fatalf("RecoverQueued 失败: %v", err)
	}
	if n := sch.pendingLen(); n != 2 {
		t.Fatalf("应恢复 2 个(auto+retry) queued 实例, got %d", n)
	}

	startLoop(t, sch, sch.RunManualDispatcher)
	waitFor(t, 3*time.Second, func() bool {
		list, _ := st.Instance.ListGeneralizedActive(time.Time{}, 0)
		return len(list) == 2
	}, "auto/retry 的 queued 实例应都被恢复派发")
}

// SubmitManualDelayed:返回 instanceID;delay=0 立即入队;delay>0 立即返回 ID 但延迟入队(对齐 OpenAPI runJob)。
func TestSubmitManualDelayed(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil)
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	t.Cleanup(func() { sch.stopTimers() }) // 取消 delay>0 的入队 timer,防测试结束后悬挂回调
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j"})
	job, _ := st.Job.Get(1, 1)

	// delay=0:立即返回 ID 并入队
	id, err := sch.SubmitManualDelayed(job, 0, "p", 0, "test")
	if err != nil || id <= 0 {
		t.Fatalf("应返回正 ID, err=%v", err)
	}
	if n := sch.pendingLen(); n != 1 {
		t.Fatalf("delay=0 应立即入队(1), got %d", n)
	}

	// delay>0:立即返回 ID + 落库 queued,但不立即入队
	id2, err := sch.SubmitManualDelayed(job, 0, "p", time.Hour, "test")
	if err != nil || id2 <= 0 {
		t.Fatalf("应返回正 ID, err=%v", err)
	}
	ins, _ := st.Instance.Get(id2)
	if ins == nil || ins.Status != domain.StatusQueued {
		t.Fatalf("delay 实例应已落库 queued: %+v", ins)
	}
	if n := sch.pendingLen(); n != 1 {
		t.Fatalf("delay>0 不应立即入队, pendingLen 应仍 1, got %d", n)
	}

	// 旧 SubmitManual 仍可用(返回 error)
	if err := sch.SubmitManual(job, 0, "p", "test"); err != nil {
		t.Fatalf("SubmitManual 应可用: %v", err)
	}
}

// runManualHeld 派发前查 DB:延迟入队期间被 cancel 的实例,到点不应被派发。
// 回归:内存 manualItem.ins 是入队快照,原实现 runManualHeld 不查 DB,会把已取消实例 Dispatch
// (无 worker → failed)。修复后派发前查 DB 见终态 → 跳过派发 + releaseByJob 归还槽,实例保持 canceled。
func TestCancelDelayedNotDispatched(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil)
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	t.Cleanup(func() { sch.stopTimers() })
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", MaxConcurrency: 1})
	job, _ := st.Job.Get(1, 1)

	startLoop(t, sch, sch.RunManualDispatcher)

	// delay=200ms 入队;立即 cancel → 到点 runManualHeld 应查 DB 见终态、不派发
	id, err := sch.SubmitManualDelayed(job, 0, "", 200*time.Millisecond, "test")
	if err != nil || id <= 0 {
		t.Fatalf("SubmitManualDelayed 应返回正 ID, err=%v", err)
	}
	if err := st.Instance.SetStatus(id, domain.StatusCanceled, "cancel"); err != nil {
		t.Fatalf("SetStatus 失败: %v", err)
	}

	// 等延迟入队 + 派发器处理(未修复时实例会被 Dispatch → failed,状态偏离 canceled)
	time.Sleep(500 * time.Millisecond)
	ins, _ := st.Instance.Get(id)
	if ins.Status != domain.StatusCanceled {
		t.Fatalf("已 cancel 的延迟实例不应被派发(应保持 canceled), got %s", ins.Status)
	}
}

// 生效窗口:start_time 在未来 → 到期 job 不创建实例,游标一次性推进到 start_time(不逐 tick 空耗)。
func TestSchedulerWindowStartFuture(t *testing.T) {
	st := newTestStore(t)
	il := instancelog.New(t.TempDir(), 0)
	reg := workerreg.New(time.Minute, nil)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	now := time.Now()
	start := now.Add(time.Hour) // 窗口 1h 后才开始
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *", NextRunTime: &now, StartTime: &start, Enabled: true}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}

	startLoop(t, sch, sch.Run)

	// 游标应被推进到 start_time(离开 now),且全程不创建实例
	waitFor(t, 3*time.Second, func() bool {
		j, err := st.Job.Get(1, job.ID)
		return err == nil && j.NextRunTime != nil && !j.NextRunTime.Before(start)
	}, "start 前应把 next_run 推进到 start_time")
	if list, _ := st.Instance.ListGeneralizedActive(time.Time{}, 0); len(list) != 0 {
		t.Fatalf("start 前不应创建实例, got %d", len(list))
	}
}

// 生效窗口:end_time 已过 → 到期 job 不创建实例,NextRunTime 置 nil 停摆(保持 enabled)。
func TestSchedulerWindowEndPast(t *testing.T) {
	st := newTestStore(t)
	il := instancelog.New(t.TempDir(), 0)
	reg := workerreg.New(time.Minute, nil)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	now := time.Now()
	past := now.Add(-time.Hour) // 窗口 1h 前已结束
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *", NextRunTime: &now, EndTime: &past, Enabled: true}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}

	startLoop(t, sch, sch.Run)

	waitFor(t, 3*time.Second, func() bool {
		j, err := st.Job.Get(1, job.ID)
		return err == nil && j.NextRunTime == nil && j.Enabled
	}, "end 后应 next_run=nil 且保持 enabled")
	if list, _ := st.Instance.ListGeneralizedActive(time.Time{}, 0); len(list) != 0 {
		t.Fatalf("end 后不应创建实例, got %d", len(list))
	}
}

// dispatchToWorker 派发竞态:Get 时非终态,但 MarkDispatched 前实例被并发 stop/cancel 置终态 →
// 终态守护 rows==0。此时应中止派发(不 Send,避免业务执行已停止的实例)、不 failDispatch/scheduleRetry
// (不把终态实例拉进重试链),仅记日志 + 释放飞行槽。回归:原实现忽略 rows,rows==0 时仍 Send。
// 与 TestCancelDelayedNotDispatched 的区别:后者覆盖"Get 时已终态"(延迟入队期间 cancel);
// 本测试覆盖更窄的"Get 后、MarkDispatched 前"窗口,即 rows==0 分支本身。
func TestDispatchAbortsOnConcurrentTerminal(t *testing.T) {
	st := newTestStore(t)
	var mu sync.Mutex
	hits := 0
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		w.WriteHeader(200)
	}))
	defer mw.Close()

	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{
		AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP, AcceptNotTagJob: true,
	})
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http", JobParams: "p",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *"}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}
	ins := &domain.Instance{AppID: 1, JobID: job.ID, Status: domain.StatusQueued, TriggerType: "manual"}
	if err := st.Instance.Create(ins); err != nil {
		t.Fatal(err)
	}
	// 并发:派发前实例已被置终态 stopped(MarkDispatched 终态守护将返回 rows=0)
	if err := st.Instance.SetStatus(ins.ID, domain.StatusStopped, "并发停止"); err != nil {
		t.Fatal(err)
	}
	sch.bindHeld(ins.ID, job.AppID, job.ID) // 模拟 runManualHeld/retryInstance 派发前的前置绑定

	outcome := sch.dispatchToWorker(context.Background(), job, ins, "测试")

	if outcome != dispatchFailed {
		t.Errorf("rows==0(终态守护)应中止并返回 dispatchFailed, got %v", outcome)
	}
	mu.Lock()
	gotHits := hits
	mu.Unlock()
	if gotHits != 0 {
		t.Errorf("终态实例不应 Send 给 worker, 实际收到 %d 次", gotHits)
	}
	got, err := st.Instance.Get(ins.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.StatusStopped {
		t.Errorf("实例应保持 stopped, got %s", got.Status)
	}
	if got.NextRetryTime != nil {
		t.Errorf("终态实例不应 scheduleRetry, next_retry_time 应为 nil, got %v", got.NextRetryTime)
	}
}

// 无在线 worker 时(dispatchNoWorker),queued 实例退避后重入队派发,不判 failed;worker 上线后命中。
// 回归修复:原实现 PickWorker 失败即 failDispatch,重启窗口(workerreg 空)下被 RecoverQueued 恢复的
// queued 实例被批量误杀——与 reaper warmup 守卫不对称(reaper 等 worker,派发层却直接 failed)。
func TestDispatchNoWorkerRequeues(t *testing.T) {
	st := newTestStore(t)
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer mw.Close()
	reg := workerreg.New(time.Minute, nil) // 初始无在线 worker
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	sch.reg = reg                          // 注入(正常由 Start):dispatchToWorker 的 HasOnlineWorker 据此判定
	t.Cleanup(func() { sch.stopTimers() }) // 取消 noWorkerBackoff 的 AfterFunc,防悬挂

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", MaxConcurrency: 5})
	job, _ := st.Job.Get(1, 1)

	id, err := sch.SubmitManualDelayed(job, 0, "", 0, "test")
	if err != nil || id <= 0 {
		t.Fatalf("SubmitManualDelayed 失败: id=%d err=%v", id, err)
	}

	startLoop(t, sch, sch.RunManualDispatcher)

	// 无在线 worker:实例必须保持 queued,不被 failed(修复前此处即 failed)
	waitFor(t, 2*time.Second, func() bool {
		got, err := st.Instance.Get(id)
		return err == nil && got.Status == domain.StatusQueued
	}, "无在线 worker 时实例应保持 queued,不判 failed")

	// worker 上线:实例应在 noWorkerBackoff(1s) 内被派发为 waiting_receive
	reg.Heartbeat(workerreg.WorkerInfo{AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP, AcceptNotTagJob: true})
	waitFor(t, 4*time.Second, func() bool {
		list, _ := st.Instance.ListGeneralizedActive(time.Time{}, 0)
		return len(list) == 1
	}, "worker 上线后实例应被派发为 waiting_receive/running")
}

// 有在线 worker 但 tag 全不匹配(部署配置问题):dispatchFailed(failed),不 requeue。与
// TestDispatchNoWorkerRequeues 对照:无在线 worker 是临时(requeue),tag 不匹配是配置错误(failed 反馈)。
func TestDispatchTagMismatchFails(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{AppID: 1, WorkerAddress: "gpu:9",
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP, Tags: []string{"gpu"}})
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	sch.reg = reg

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", Tag: "cpu"})
	job, _ := st.Job.Get(1, 1)
	ins := &domain.Instance{AppID: 1, JobID: job.ID, Status: domain.StatusQueued, TriggerType: "manual", Tag: "cpu"}
	if err := st.Instance.Create(ins); err != nil {
		t.Fatal(err)
	}
	sch.bindHeld(ins.ID, job.AppID, job.ID) // 模拟 runManualHeld 派发前的前置绑定

	outcome := sch.dispatchToWorker(context.Background(), job, ins, "测试")
	if outcome != dispatchFailed {
		t.Fatalf("tag 不匹配(有在线 worker)应 dispatchFailed, got %v", outcome)
	}
	got, err := st.Instance.Get(ins.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.StatusFailed {
		t.Errorf("tag 不匹配应 failed(配置反馈), got %s", got.Status)
	}
}

func TestRetryBackoff(t *testing.T) {
	cases := []struct {
		intervalSec   int
		retryIndex    int
		maxBackoffSec int
		want          time.Duration
	}{
		// 默认 base=1s,max=0→默认 30min:1s/2s/4s/8s/16s
		{0, 0, 0, 1 * time.Second},
		{0, 1, 0, 2 * time.Second},
		{0, 2, 0, 4 * time.Second},
		{0, 3, 0, 8 * time.Second},
		{0, 4, 0, 16 * time.Second},
		// 自定义 base:10s/20s/40s/80s
		{10, 0, 0, 10 * time.Second},
		{10, 1, 0, 20 * time.Second},
		{10, 2, 0, 40 * time.Second},
		{10, 3, 0, 80 * time.Second},
		// 大 retryIndex clamp 到默认 30min
		{1, 100, 0, 30 * time.Minute},
		{10, 100, 0, 30 * time.Minute},
		// 自定义 max 上限
		{1, 100, 60, 60 * time.Second},  // clamp 60s
		{10, 5, 300, 300 * time.Second}, // 10→20→40→80→160→320>300,clamp 300s
		{1, 3, 60, 8 * time.Second},     // 1→2→4→8,未到 60s
		// base 超过默认上限:以 base 为上限(不压缩)
		{3600, 0, 0, time.Hour},
		{3600, 5, 0, time.Hour},
		// base 超过自定义 max:以 base 为上限
		{3600, 5, 60, time.Hour},
	}
	for _, c := range cases {
		got := retryBackoff(c.intervalSec, c.retryIndex, time.Duration(c.maxBackoffSec)*time.Second)
		if got != c.want {
			t.Errorf("retryBackoff(%d,%d,%d)=%v, want %v", c.intervalSec, c.retryIndex, c.maxBackoffSec, got, c.want)
		}
	}
}

func TestParseJitterRange(t *testing.T) {
	cases := []struct {
		s        string
		min, max float64
		ok       bool
	}{
		{"", 0, 0, false},
		{"0.5:1", 0.5, 1, true},
		{"0.5:1.5", 0.5, 1.5, true},
		{"1:1", 1, 1, true},
		{" 0.5 : 1 ", 0.5, 1, true}, // trim
		// 单值:min=max=该值(等同 "v:v")
		{"1", 1, 1, true},
		{"0.5", 0.5, 0.5, true},
		{"0", 0, 0, false},     // <=0 非法
		{":1", 0, 0, false},    // min 空
		{"0:1", 0, 0, false},   // min<=0
		{"1:0.5", 0, 0, false}, // max<min
		{"abc:def", 0, 0, false},
	}
	for _, c := range cases {
		min, max, ok := parseJitterRange(c.s)
		if ok != c.ok || (ok && (min != c.min || max != c.max)) {
			t.Errorf("parseJitterRange(%q)=(%v,%v,%v), want (%v,%v,%v)", c.s, min, max, ok, c.min, c.max, c.ok)
		}
	}
}

func TestApplyJitter(t *testing.T) {
	base := 10 * time.Second
	// 空/非法 jitter = 不抖动
	if got := applyJitter(base, ""); got != base {
		t.Errorf("空 jitter 应不抖动, got %v", got)
	}
	if got := applyJitter(base, "xyz"); got != base {
		t.Errorf("非法 jitter 应不抖动, got %v", got)
	}
	// "0.5:1" → [5s, 10s)
	for i := 0; i < 100; i++ {
		got := applyJitter(base, "0.5:1")
		if got < 5*time.Second || got >= 10*time.Second {
			t.Errorf("抖动后 %v 不在 [5s,10s)", got)
		}
	}
	// "1:1" → 因子恒 1,等于 base
	if got := applyJitter(base, "1:1"); got != base {
		t.Errorf("1:1 应等于 base, got %v", got)
	}
	// 抖动后不低于 1s
	got := applyJitter(2*time.Second, "0.1:0.2")
	if got < 1*time.Second {
		t.Errorf("抖动后不应低于 1s, got %v", got)
	}
}

func TestComputeRetryInterval(t *testing.T) {
	// 空 jitter = 固定重试(retryIndex 不影响)
	if got := computeRetryInterval(10, 0, domain.JobOptions{}); got != 10*time.Second {
		t.Errorf("空 jitter retryIndex=0 应 10s, got %v", got)
	}
	if got := computeRetryInterval(10, 5, domain.JobOptions{}); got != 10*time.Second {
		t.Errorf("空 jitter 固定重试不受 retryIndex 影响, got %v", got)
	}
	// "0" = 固定重试
	if got := computeRetryInterval(10, 5, domain.JobOptions{RetryJitter: "0"}); got != 10*time.Second {
		t.Errorf("'0' 应固定重试 10s, got %v", got)
	}
	// "1" = 纯指数退避无抖动:1/2/4/8/16×base
	if got := computeRetryInterval(10, 0, domain.JobOptions{RetryJitter: "1"}); got != 10*time.Second {
		t.Errorf("'1' retryIndex=0 应 10s, got %v", got)
	}
	if got := computeRetryInterval(10, 1, domain.JobOptions{RetryJitter: "1"}); got != 20*time.Second {
		t.Errorf("'1' retryIndex=1 应 20s, got %v", got)
	}
	if got := computeRetryInterval(10, 3, domain.JobOptions{RetryJitter: "1"}); got != 80*time.Second {
		t.Errorf("'1' retryIndex=3 应 80s, got %v", got)
	}
	// "0.5:1" = 指数退避 + 抖动,retryIndex=2 → backoff=40s → [20s,40s)
	for i := 0; i < 100; i++ {
		got := computeRetryInterval(10, 2, domain.JobOptions{RetryJitter: "0.5:1"})
		if got < 20*time.Second || got >= 40*time.Second {
			t.Errorf("'0.5:1' retryIndex=2 应在 [20s,40s), got %v", got)
		}
	}
	// 退避上限生效
	if got := computeRetryInterval(10, 100, domain.JobOptions{RetryJitter: "1", RetryMaxBackoffSec: 60}); got != 60*time.Second {
		t.Errorf("max=60s 应 clamp 60s, got %v", got)
	}
	// base 兜底 1s
	if got := computeRetryInterval(0, 0, domain.JobOptions{}); got != 1*time.Second {
		t.Errorf("base=0 应兜底 1s, got %v", got)
	}
}

// UpdateQueuedPriority:堆内多实例时调整优先级,heap.Fix 按 pqIdx 即时重排,堆大小不变。
// 覆盖提权(中间项→最高)、降权(中间项→最低)、未命中(已 pop / 从未入队)返回 false。
// 不启动 RunManualDispatcher:纯测堆的 Fix 语义,避免实例被异步派发掉。
func TestUpdateQueuedPriority(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil)
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", MaxConcurrency: 1})
	job, _ := st.Job.Get(1, 1)

	// 入队 3 个 queued 实例,priority 均 0,按 A→B→C 顺序(seq 递增,同 priority 下 FIFO)
	insA := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued, TriggerType: "manual"}
	insB := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued, TriggerType: "manual"}
	insC := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued, TriggerType: "manual"}
	_ = st.Instance.Create(insA)
	_ = st.Instance.Create(insB)
	_ = st.Instance.Create(insC)
	sch.pushPending(insA, job, 0)
	sch.pushPending(insB, job, 0)
	sch.pushPending(insC, job, 0)
	if n := sch.pendingLen(); n != 3 {
		t.Fatalf("入队后应 3 项, got %d", n)
	}

	// 降权 A→-5,提权 B→10,C 保持 0;期望 pop 顺序 B(10) > C(0) > A(-5)
	if !sch.UpdateQueuedPriority(insA.ID, -5) {
		t.Fatal("降权 A 应命中(在堆内)")
	}
	if !sch.UpdateQueuedPriority(insB.ID, 10) {
		t.Fatal("提权 B 应命中(在堆内)")
	}
	if n := sch.pendingLen(); n != 3 {
		t.Fatalf("Fix 不应改变堆大小, got %d", n)
	}

	var order []int64
	for {
		item, ok := sch.popPending()
		if !ok {
			break
		}
		order = append(order, item.ins.ID)
	}
	want := []int64{insB.ID, insC.ID, insA.ID}
	if len(order) != len(want) {
		t.Fatalf("pop 数量应 %d, got %d (order=%v)", len(want), len(order), order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("pop 顺序[%d] 应 %d, got %d (order=%v)", i, want[i], order[i], order)
		}
	}

	// 未命中:已 pop 出堆的实例 / 从未入队的实例 → 返回 false
	if sch.UpdateQueuedPriority(insB.ID, 99) {
		t.Error("已 pop 的实例 UpdateQueuedPriority 应返回 false")
	}
	fresh := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued, TriggerType: "manual"}
	_ = st.Instance.Create(fresh)
	if sch.UpdateQueuedPriority(fresh.ID, 5) {
		t.Error("从未入队的实例 UpdateQueuedPriority 应返回 false")
	}
}

// re-push 终态分支不得误减并发槽。回归:曾在此处调用 releaseByJob,但本分支 tryAcquire 本就失败
// (slots 未++),误减会把别人占的在飞计数减 1,致 MaxConcurrency 失效超发。
//
// 场景:MaxConcurrency=1,A 占住唯一槽(worker 收 POST 不回报 → 卡 waiting_receive 不释放);B 入队
// 因满载进 re-push 循环;置 B 终态后,终态分支应仅丢弃 B、不动 slots。修复前 releaseByJob 会把
// slots[1] 由 1 减到 0(delete),断言 slots==1 失败。
func TestRepushTerminalDoesNotLeakSlot(t *testing.T) {
	st := newTestStore(t)
	var mu sync.Mutex
	hits := 0
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		w.WriteHeader(200) // 接收派发但不回报终态 → 实例卡 waiting_receive,占住槽
	}))
	defer mw.Close()

	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{
		AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP, AcceptNotTagJob: true,
	})
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", MaxConcurrency: 1})
	job, _ := st.Job.Get(1, 1)

	startLoop(t, sch, sch.RunManualDispatcher)

	// A 立即入队 → 派发后 waiting_receive,占住唯一槽。
	idA, err := sch.SubmitManualDelayed(job, 0, "", 0, "test")
	if err != nil || idA <= 0 {
		t.Fatalf("A 入队失败: err=%v id=%d", err, idA)
	}
	waitFor(t, 3*time.Second, func() bool {
		a, e := st.Instance.Get(idA)
		return e == nil && a.Status == domain.StatusWaitingReceive
	}, "A 应派发为 waiting_receive")

	// B 入队:满载(A 占唯一槽)→ tryAcquire 失败进 re-push 循环,不应派发(hits 仍为 1)。
	idB, err := sch.SubmitManualDelayed(job, 0, "", 0, "test")
	if err != nil || idB <= 0 {
		t.Fatalf("B 入队失败: err=%v id=%d", err, idB)
	}
	time.Sleep(200 * time.Millisecond) // 等 dispatcher pop B、tryAcquire 失败、进 re-push 循环

	// 置 B 终态:下一轮 re-push 的 Get 见终态 → 走终态分支(应丢弃,不动 slots)。
	if err := st.Instance.SetStatus(idB, domain.StatusCanceled, "cancel"); err != nil {
		t.Fatalf("SetStatus B 失败: %v", err)
	}
	time.Sleep(400 * time.Millisecond) // 等 re-push 循环(100ms/轮)跑到 Get 见终态并处理

	// 断言 1:slots 未被误减——A 仍占唯一槽(修复前会被 releaseByJob 减到 0)。
	sch.slotMu.Lock()
	slotN := sch.slots[1]
	sch.slotMu.Unlock()
	if slotN != 1 {
		t.Errorf("slots[1] 应=1(A 占住),被误减为 %d — re-push 终态分支误减了别人占的槽", slotN)
	}

	// 断言 2:B 被丢弃、未被重新派发(保持 canceled;满载下 worker 只收到过 A 的派发)。
	b, _ := st.Instance.Get(idB)
	if b.Status != domain.StatusCanceled {
		t.Errorf("B 应保持 canceled(终态丢弃), got %s", b.Status)
	}
	mu.Lock()
	hitsN := hits
	mu.Unlock()
	if hitsN != 1 {
		t.Errorf("worker 应只收到 A 的派发(1 次), got %d — 满载下出现超发派发", hitsN)
	}
}

// nextScanDelay clamp:空库→上限;到期在过去→下限 interval(防认领失败 busy-loop);
// 近期到期→睡到那一刻;远期到期→上限兜底。
func TestNextScanDelay(t *testing.T) {
	st := newTestStore(t)
	interval := 50 * time.Millisecond
	sch := NewScheduler(st, nil, nil, interval, discardLog(), NoopCallbackBuilder{})

	if d := sch.nextScanDelay(); d != maxScanSleep {
		t.Fatalf("空库应睡上限: got %v want %v", d, maxScanSleep)
	}

	past := time.Now().Add(-time.Second)
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http", Enabled: true, NextRunTime: &past}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}
	if d := sch.nextScanDelay(); d != interval {
		t.Fatalf("到期在过去应钳到下限 interval: got %v want %v", d, interval)
	}

	soon := time.Now().Add(30 * time.Second)
	if err := st.Job.Update(job.ID, map[string]any{"next_run_time": soon}); err != nil {
		t.Fatal(err)
	}
	if d := sch.nextScanDelay(); d <= 25*time.Second || d > 30*time.Second {
		t.Fatalf("近期到期应睡到到期时刻附近: got %v", d)
	}

	far := time.Now().Add(2 * time.Hour)
	if err := st.Job.Update(job.ID, map[string]any{"next_run_time": far}); err != nil {
		t.Fatal(err)
	}
	if d := sch.nextScanDelay(); d != maxScanSleep {
		t.Fatalf("远期到期应钳到上限兜底: got %v want %v", d, maxScanSleep)
	}
}

// 自适应唤醒:无 job 时调度循环睡在 maxScanSleep;新到期 job + NotifyScheduleChanged 后
// 应立即被扫到并创建实例(不等满 1 分钟)。无在线 worker,实例停 queued。
func TestSchedulerAdaptiveWake(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil)
	sch := NewScheduler(st, New(reg, time.Second), nil, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); sch.Wait() }()
	sch.Start(ctx, reg)

	now := time.Now()
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http", ScheduleKind: "api", Enabled: true, NextRunTime: &now}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}
	sch.NotifyScheduleChanged()

	waitFor(t, 2*time.Second, func() bool {
		list, err := st.Instance.ListQueued(10)
		return err == nil && len(list) >= 1
	}, "唤醒后应立即调度到期 job 并创建实例")
}

func TestSubmitManualWithOptionsAndRetryInheritsCallbackHeaders(t *testing.T) {
	st := newTestStore(t)
	var mu sync.Mutex
	var dispatchedBody string
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		dispatchedBody = string(b)
		mu.Unlock()
		w.WriteHeader(200)
	}))
	defer mw.Close()

	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{
		AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 10}, Protocol: workerreg.ProtocolPowerJob, AcceptNotTagJob: true,
	})
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	sch.reg = reg

	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: 1, Name: "j", ExecuteType: "http", MaxConcurrency: 2, RetryCount: 2})
	job, _ := st.Job.Get(1, 1)

	id, err := sch.SubmitManualWithOptions(job, 1, `{"fileId":9}`, 0, `{"X-Token":"secret-tok"}`, "test")
	if err != nil || id <= 0 {
		t.Fatalf("SubmitManualWithOptions 失败: id=%d err=%v", id, err)
	}
	orig, err := st.Instance.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if orig.CallbackHeaders != `{"X-Token":"secret-tok"}` {
		t.Fatalf("orig.CallbackHeaders 未落库: %q", orig.CallbackHeaders)
	}
	// 模拟原实例跑到 55% 后失败
	orig.Status = domain.StatusFailed
	orig.Progress = 55.5
	orig.ProgressMessage = "half"
	if err := st.DB.Save(orig).Error; err != nil {
		t.Fatal(err)
	}

	sch.retryInstance(context.Background(), job, orig)
	sch.Wait()

	latest, err := st.Instance.GetLatestByRoot(orig.ID)
	if err != nil {
		t.Fatal(err)
	}
	if latest.ID == orig.ID || latest.RetryIndex != 1 {
		t.Fatalf("应创建重试子实例, got id=%d retryIndex=%d", latest.ID, latest.RetryIndex)
	}
	if latest.CallbackHeaders != `{"X-Token":"secret-tok"}` {
		t.Fatalf("重试实例应继承 CallbackHeaders, got %q", latest.CallbackHeaders)
	}
	if latest.Progress != 0 || latest.ProgressMessage != "" {
		t.Fatalf("重试实例应重置进度, got progress=%v msg=%q", latest.Progress, latest.ProgressMessage)
	}
	mu.Lock()
	body := dispatchedBody
	mu.Unlock()
	if strings.Contains(body, "secret-tok") || strings.Contains(body, "callbackHeaders") {
		t.Fatalf("派发给 worker 的请求体不应泄露回调头: %s", body)
	}
}

// 全局队头阻塞回归:Job A(MaxConcurrency=1)满载排队时,不得饿死同优先级/低优先级的其他 Job B。
func TestManualDispatcherNoHeadOfLineBlocking(t *testing.T) {
	st := newTestStore(t)
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer mw.Close()

	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{
		AppID: 1, WorkerAddress: mw.Listener.Addr().String(),
		Metrics: domain.SystemMetrics{Score: 1}, Protocol: workerreg.ProtocolHTTP, AcceptNotTagJob: true,
	})
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	jobA := &domain.Job{AppID: 1, Name: "A", ExecuteType: "http", MaxConcurrency: 1}
	jobB := &domain.Job{AppID: 1, Name: "B", ExecuteType: "http", MaxConcurrency: 1}
	_ = st.Job.Create(jobA)
	_ = st.Job.Create(jobB)

	startLoop(t, sch, sch.RunManualDispatcher)

	// A1 占住 Job A 唯一槽;A2(更高优先级)在队列头部等 A 的槽
	a1, _ := sch.SubmitManualDelayed(jobA, 10, "", 0, "test")
	waitFor(t, 2*time.Second, func() bool {
		ins, err := st.Instance.Get(a1)
		return err == nil && ins.Status == domain.StatusWaitingReceive
	}, "A1 应派发")
	_, _ = sch.SubmitManualDelayed(jobA, 10, "", 0, "test")
	// B1 优先级低于 A2,但不受 Job A 阻塞,应立即派发
	b1, _ := sch.SubmitManualDelayed(jobB, 0, "", 0, "test")
	waitFor(t, 2*time.Second, func() bool {
		ins, err := st.Instance.Get(b1)
		return err == nil && ins.Status == domain.StatusWaitingReceive
	}, "Job B 不应被满载的 Job A 队头阻塞")
}

// fix_delay 自动调度实例排队超时置 skipped 后,必须重算 next_run_time 避免任务永久停摆。
func TestFixDelaySkippedReschedulesNextRun(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil)
	il := instancelog.New(t.TempDir(), 0)
	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	job := &domain.Job{
		AppID: 1, Name: "fd", ExecuteType: "http",
		ScheduleKind: "fix_delay", ScheduleExpr: "5000",
		MaxConcurrency: 1, MaxWaitSeconds: 1, Enabled: true,
		NextRunTime: nil, // 模拟 execute() 已将 fix_delay 游标置 nil 等待本实例终态
	}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}
	ins := &domain.Instance{
		JobID: job.ID, AppID: 1, Status: domain.StatusQueued,
		TriggerType: "auto", TriggerTime: time.Now().Add(-5 * time.Second),
	}
	if err := st.Instance.Create(ins); err != nil {
		t.Fatal(err)
	}

	sch.skipOverdueQueued(time.Now())

	gotIns, err := st.Instance.Get(ins.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotIns.Status != domain.StatusSkipped {
		t.Fatalf("排队超时实例应置 skipped, got %s", gotIns.Status)
	}
	gotJob, err := st.Job.Get(1, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotJob.NextRunTime == nil {
		t.Fatal("fix_delay 实例置 skipped 后应重算 next_run_time,不应永久停摆为 nil")
	}
}
