package dispatch

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"tp-job/internal/domain"
	"tp-job/internal/instancelog"
	"tp-job/internal/workerreg"
)

type fakeExecutorManager struct {
	mu          sync.Mutex
	has         map[string]bool
	usesHB      map[string]bool
	pickFn      func(job *domain.Job, ins *domain.Instance) (string, string, bool)
	sendFn      func(ctx context.Context, targetAddr, protocol string, job *domain.Job, ins *domain.Instance) error
	probeFn     func(ctx context.Context, job *domain.Job, ins *domain.Instance) domain.ProbeResult
	stopFn      func(ctx context.Context, job *domain.Job, ins *domain.Instance) error
	sendCalls   int
	probeCalls  int
	stoppedIDs  []int64
	stopNotify  chan int64
}

func newFakeExecutorManager() *fakeExecutorManager {
	return &fakeExecutorManager{
		has: map[string]bool{
			"http":      true,
			"aliyun_fc": true,
		},
		usesHB: map[string]bool{
			"http":      true,
			"aliyun_fc": false,
		},
		stopNotify: make(chan int64, 16),
	}
}

func (m *fakeExecutorManager) Has(executeType string) bool {
	if executeType == "" {
		executeType = "http"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.has[executeType]
}

func (m *fakeExecutorManager) ListMeta() []domain.ExecutorMeta { return nil }

func (m *fakeExecutorManager) UsesHeartbeatRegistry(executeType string) bool {
	if executeType == "" {
		executeType = "http"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.usesHB[executeType]
	if !ok {
		return true
	}
	return v
}

func (m *fakeExecutorManager) OpenConfig(stored string) (string, error) {
	return stored, nil
}

func (m *fakeExecutorManager) PrepareConfig(executeType, oldStored, newRaw string, sameType bool) (string, error) {
	return newRaw, nil
}

func (m *fakeExecutorManager) SanitizeStoredConfig(executeType, stored string) string {
	return stored
}

func (m *fakeExecutorManager) PickTarget(job *domain.Job, ins *domain.Instance) (string, string, bool) {
	m.mu.Lock()
	fn := m.pickFn
	m.mu.Unlock()
	if fn != nil {
		return fn(job, ins)
	}
	return "aliyun-fc://cn-hangzhou/demo-fn", "aliyun_fc", true
}

func (m *fakeExecutorManager) Send(ctx context.Context, targetAddr, protocol string, job *domain.Job, ins *domain.Instance) error {
	m.mu.Lock()
	m.sendCalls++
	fn := m.sendFn
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, targetAddr, protocol, job, ins)
	}
	return nil
}

func (m *fakeExecutorManager) ProbeInstance(ctx context.Context, job *domain.Job, ins *domain.Instance) domain.ProbeResult {
	m.mu.Lock()
	m.probeCalls++
	fn := m.probeFn
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, job, ins)
	}
	return domain.ProbeResult{State: domain.ProbeAlive}
}

func (m *fakeExecutorManager) Stop(ctx context.Context, job *domain.Job, ins *domain.Instance) error {
	m.mu.Lock()
	m.stoppedIDs = append(m.stoppedIDs, ins.ID)
	fn := m.stopFn
	m.mu.Unlock()
	select {
	case m.stopNotify <- ins.ID:
	default:
	}
	if fn != nil {
		return fn(ctx, job, ins)
	}
	return nil
}

func (m *fakeExecutorManager) getProbeCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.probeCalls
}

func TestNonHeartbeatDispatchAndSlotIsolation(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil) // 无任何在线 worker
	il := instancelog.New(t.TempDir(), 0)
	mgr := newFakeExecutorManager()

	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	sch.SetExecutors(mgr)
	sch.reg = reg

	app := &domain.App{AppName: "fc-app", Password: "p"}
	if err := st.App.Create(app); err != nil {
		t.Fatal(err)
	}
	job := &domain.Job{
		AppID:          app.ID,
		Name:           "fc-job",
		ExecuteType:    "aliyun_fc",
		ScheduleKind:   "api",
		MaxConcurrency: 1,
		RetryCount:     1,
		Enabled:        true,
		FromID:         "fc-job-1",
	}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}

	startLoop(t, sch, func(ctx context.Context) { sch.RunManualDispatcher(ctx) })

	// 1. 提交 2 个手动实例，验证 MaxConcurrency=1 生效且不污染 workerreg.inflight
	ins1ID, err := sch.SubmitManualDelayed(job, 0, "p1", 0, "test")
	if err != nil {
		t.Fatal(err)
	}
	ins2ID, err := sch.SubmitManualDelayed(job, 0, "p2", 0, "test")
	if err != nil {
		t.Fatal(err)
	}

	const fcAddr = "aliyun-fc://cn-hangzhou/demo-fn"
	waitFor(t, 2*time.Second, func() bool {
		g, e := st.Instance.Get(ins1ID)
		return e == nil && g.Status == domain.StatusWaitingReceive && g.WorkerAddress == fcAddr
	}, "ins1 应派发成功进入 waiting_receive 并绑定逻辑地址")

	// 并发槽已占用 1，ins2 必须停在 queued
	sch.slotMu.Lock()
	slotCount := sch.slots[job.ID]
	heldInfo, heldOK := sch.held[ins1ID]
	sch.slotMu.Unlock()
	if slotCount != 1 || !heldOK || heldInfo.usesHeartbeat {
		t.Fatalf("槽状态异常: slotCount=%d heldOK=%v usesHeartbeat=%v", slotCount, heldOK, heldInfo.usesHeartbeat)
	}
	if inflight := reg.Inflight(app.ID, fcAddr); inflight != 0 {
		t.Fatalf("非心跳执行器不应写入 workerreg.inflight, got %d", inflight)
	}
	time.Sleep(120 * time.Millisecond)
	g2, _ := st.Instance.Get(ins2ID)
	if g2.Status != domain.StatusQueued {
		t.Fatalf("MaxConcurrency=1 时 ins2 应保持 queued, got %s", g2.Status)
	}

	// 释放 ins1 槽后，ins2 应顺利派发，且 workerreg.inflight 仍为 0
	sch.ReleaseInFlight(ins1ID)
	waitFor(t, 2*time.Second, func() bool {
		g, e := st.Instance.Get(ins2ID)
		return e == nil && g.Status == domain.StatusWaitingReceive && g.WorkerAddress == fcAddr
	}, "释放 ins1 后 ins2 应成功派发")
	if inflight := reg.Inflight(app.ID, fcAddr); inflight != 0 {
		t.Fatalf("释放与再次派发后 workerreg.inflight 仍应为 0, got %d", inflight)
	}
	sch.ReleaseInFlight(ins2ID)

	// 2. 非心跳执行器 PickTarget 返回 false（如配置解密失败）时直接 failDispatch，不走 requeueAfterNoWorker
	mgr.mu.Lock()
	mgr.pickFn = func(job *domain.Job, ins *domain.Instance) (string, string, bool) {
		return "", "", false
	}
	mgr.mu.Unlock()

	ins3ID, err := sch.SubmitManualDelayed(job, 0, "p3", 0, "test")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		g, e := st.Instance.Get(ins3ID)
		return e == nil && g.Status == domain.StatusFailed && g.NextRetryTime != nil
	}, "非心跳 PickTarget 失败应直接 failDispatch 标 failed 并设 next_retry_time（而非无 worker 退避）")

	// 3. 未知执行器类型直接 failDispatch
	unknownJob := &domain.Job{
		AppID:          app.ID,
		Name:           "unknown-exec-job",
		ExecuteType:    "unknown_exec",
		ScheduleKind:   "api",
		MaxConcurrency: 1,
		Enabled:        true,
		FromID:         "unknown-exec-job-1",
	}
	if err := st.Job.Create(unknownJob); err != nil {
		t.Fatal(err)
	}
	ins4ID, err := sch.SubmitManualDelayed(unknownJob, 0, "", 0, "test")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		g, e := st.Instance.Get(ins4ID)
		return e == nil && g.Status == domain.StatusFailed && strings.Contains(g.Result, "未知执行器类型")
	}, "未知执行器类型应直接 failDispatch")
}

func TestReaperNonHeartbeatProbeAndTimeout(t *testing.T) {
	st := newTestStore(t)
	reg := workerreg.New(time.Minute, nil) // 无在线 worker
	il := instancelog.New(t.TempDir(), 0)
	mgr := newFakeExecutorManager()

	sch := NewScheduler(st, New(reg, time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	sch.SetExecutors(mgr)
	sch.SetReceiveTimeout(100 * time.Millisecond) // 极短接收超时，验证非心跳执行器不受其误杀

	app := &domain.App{AppName: "fc-reap", Password: "p"}
	if err := st.App.Create(app); err != nil {
		t.Fatal(err)
	}
	job := &domain.Job{
		AppID:            app.ID,
		Name:             "fc-job",
		ExecuteType:      "aliyun_fc",
		ScheduleKind:     "api",
		TimeoutSec:       60,
		RetryCount:       2,
		RetryIntervalSec: 5,
		Enabled:          true,
	}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}

	// 场景 1：waiting_receive 超过 receiveTimeout(100ms) 且无心跳，但 ProbeAlive / ProbeUnknown → 不误杀（冷启动保护）
	start5sAgo := time.Now().Add(-5 * time.Second)
	insCold := &domain.Instance{
		JobID:         job.ID,
		AppID:         app.ID,
		Status:        domain.StatusWaitingReceive,
		WorkerAddress: "aliyun-fc://cn-hangzhou/fn",
		TriggerTime:   start5sAgo,
		StartTime:     &start5sAgo,
	}
	if err := st.Instance.Create(insCold); err != nil {
		t.Fatal(err)
	}

	mgr.mu.Lock()
	mgr.probeFn = func(ctx context.Context, j *domain.Job, ins *domain.Instance) domain.ProbeResult {
		return domain.ProbeResult{State: domain.ProbeAlive}
	}
	mgr.mu.Unlock()
	sch.reapOnce(reg)

	gotCold, _ := st.Instance.Get(insCold.ID)
	if gotCold.Status != domain.StatusWaitingReceive {
		t.Fatalf("ProbeAlive 时不应因无心跳或超 receiveTimeout 误杀, got %s", gotCold.Status)
	}

	mgr.mu.Lock()
	mgr.probeFn = func(ctx context.Context, j *domain.Job, ins *domain.Instance) domain.ProbeResult {
		return domain.ProbeResult{State: domain.ProbeUnknown, Reason: "429 throttled"}
	}
	mgr.mu.Unlock()
	sch.reapOnce(reg)

	gotCold, _ = st.Instance.Get(insCold.ID)
	if gotCold.Status != domain.StatusWaitingReceive {
		t.Fatalf("ProbeUnknown 时应跳过本轮不误杀, got %s", gotCold.Status)
	}

	// 场景 2：ProbeFailed → 标 failed 并设 next_retry_time
	mgr.mu.Lock()
	mgr.probeFn = func(ctx context.Context, j *domain.Job, ins *domain.Instance) domain.ProbeResult {
		return domain.ProbeResult{State: domain.ProbeFailed, Reason: "FC 异步任务失败: OOM"}
	}
	mgr.mu.Unlock()
	sch.reapOnce(reg)

	gotFailed, _ := st.Instance.Get(insCold.ID)
	if gotFailed.Status != domain.StatusFailed {
		t.Fatalf("ProbeFailed 应标 failed, got %s", gotFailed.Status)
	}
	if !strings.Contains(gotFailed.Result, "OOM") {
		t.Fatalf("ProbeFailed result 应保留原因, got %q", gotFailed.Result)
	}
	if gotFailed.NextRetryTime == nil {
		t.Fatal("ProbeFailed 且有重试余力应设 next_retry_time")
	}

	// 场景 3：ProbeStopped → 标 stopped 且不设 next_retry_time（不重试）
	insStopped := &domain.Instance{
		JobID:         job.ID,
		AppID:         app.ID,
		Status:        domain.StatusRunning,
		WorkerAddress: "aliyun-fc://cn-hangzhou/fn",
		TriggerTime:   start5sAgo,
		StartTime:     &start5sAgo,
	}
	if err := st.Instance.Create(insStopped); err != nil {
		t.Fatal(err)
	}
	mgr.mu.Lock()
	mgr.probeFn = func(ctx context.Context, j *domain.Job, ins *domain.Instance) domain.ProbeResult {
		return domain.ProbeResult{State: domain.ProbeStopped, Reason: "FC 任务已被外部停止"}
	}
	mgr.mu.Unlock()
	sch.reapOnce(reg)

	gotStopped, _ := st.Instance.Get(insStopped.ID)
	if gotStopped.Status != domain.StatusStopped {
		t.Fatalf("ProbeStopped 应标 stopped, got %s", gotStopped.Status)
	}
	if gotStopped.NextRetryTime != nil {
		t.Fatalf("ProbeStopped 不应设置 next_retry_time, got %v", gotStopped.NextRetryTime)
	}

	// 场景 4：超过 job.TimeoutSec → 优先级 1 标 timeout、设重试时间并异步调用底层 Stop
	start120sAgo := time.Now().Add(-120 * time.Second)
	insTimeout := &domain.Instance{
		JobID:         job.ID,
		AppID:         app.ID,
		Status:        domain.StatusRunning,
		WorkerAddress: "aliyun-fc://cn-hangzhou/fn",
		TriggerTime:   start120sAgo,
		StartTime:     &start120sAgo,
	}
	if err := st.Instance.Create(insTimeout); err != nil {
		t.Fatal(err)
	}
	beforeProbeCalls := mgr.getProbeCalls()
	mgr.mu.Lock()
	mgr.probeFn = func(ctx context.Context, j *domain.Job, ins *domain.Instance) domain.ProbeResult {
		return domain.ProbeResult{State: domain.ProbeAlive}
	}
	mgr.mu.Unlock()
	sch.reapOnce(reg)

	gotTimeout, _ := st.Instance.Get(insTimeout.ID)
	if gotTimeout.Status != domain.StatusTimeout {
		t.Fatalf("超过 TimeoutSec 应标 timeout, got %s", gotTimeout.Status)
	}
	if gotTimeout.NextRetryTime == nil {
		t.Fatal("timeout 且有重试余力应设 next_retry_time")
	}
	if mgr.getProbeCalls() != beforeProbeCalls {
		t.Fatalf("执行超时优先级应高于 ProbeInstance，不应再调探活")
	}
	select {
	case sid := <-mgr.stopNotify:
		if sid != insTimeout.ID {
			t.Fatalf("期望异步停止 insTimeout(%d), got %d", insTimeout.ID, sid)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("超时后应异步调用 ExecutorManager.Stop")
	}
	sch.Wait()
}

func TestRecoverStaleActiveNonHeartbeat(t *testing.T) {
	st := newTestStore(t)
	il := instancelog.New(t.TempDir(), 0)
	mgr := newFakeExecutorManager()

	sch := NewScheduler(st, New(workerreg.New(time.Minute, nil), time.Second), il, 50*time.Millisecond, discardLog(), NoopCallbackBuilder{})
	sch.SetExecutors(mgr)

	app := &domain.App{AppName: "recover-app", Password: "p"}
	if err := st.App.Create(app); err != nil {
		t.Fatal(err)
	}
	httpJob := &domain.Job{
		AppID: app.ID, Name: "http-job", ExecuteType: "http", ScheduleKind: "api",
		RetryCount: 1, RetryIntervalSec: 1, Enabled: true, FromID: "http-job-1",
	}
	fcLongJob := &domain.Job{
		AppID: app.ID, Name: "fc-long-job", ExecuteType: "aliyun_fc", ScheduleKind: "api",
		TimeoutSec: 8 * 3600, RetryCount: 1, RetryIntervalSec: 1, Enabled: true, FromID: "fc-long-job-1",
	}
	fcTimeoutJob := &domain.Job{
		AppID: app.ID, Name: "fc-timeout-job", ExecuteType: "aliyun_fc", ScheduleKind: "api",
		TimeoutSec: 3600, RetryCount: 1, RetryIntervalSec: 1, Enabled: true, FromID: "fc-timeout-job-1",
	}
	for _, j := range []*domain.Job{httpJob, fcLongJob, fcTimeoutJob} {
		if err := st.Job.Create(j); err != nil {
			t.Fatal(err)
		}
	}

	twoHoursAgo := time.Now().Add(-2 * time.Hour)
	httpIns := &domain.Instance{
		JobID: httpJob.ID, AppID: app.ID, Status: domain.StatusRunning,
		WorkerAddress: "127.0.0.1:9001", TriggerTime: twoHoursAgo, StartTime: &twoHoursAgo,
	}
	fcLongIns := &domain.Instance{
		JobID: fcLongJob.ID, AppID: app.ID, Status: domain.StatusRunning,
		WorkerAddress: "aliyun-fc://cn-hangzhou/long-fn", TriggerTime: twoHoursAgo, StartTime: &twoHoursAgo,
	}
	fcTimeoutIns := &domain.Instance{
		JobID: fcTimeoutJob.ID, AppID: app.ID, Status: domain.StatusRunning,
		WorkerAddress: "aliyun-fc://cn-hangzhou/timeout-fn", TriggerTime: twoHoursAgo, StartTime: &twoHoursAgo,
	}
	for _, ins := range []*domain.Instance{httpIns, fcLongIns, fcTimeoutIns} {
		if err := st.Instance.Create(ins); err != nil {
			t.Fatal(err)
		}
	}

	if err := sch.RecoverStaleActive(10 * time.Minute); err != nil {
		t.Fatalf("RecoverStaleActive 失败: %v", err)
	}

	// 1. 心跳型 http 实例超 grace 被清理为 failed 并设重试
	gotHTTP, _ := st.Instance.Get(httpIns.ID)
	if gotHTTP.Status != domain.StatusFailed || gotHTTP.NextRetryTime == nil {
		t.Fatalf("http 超 grace 实例应转 failed 且设重试, got status=%s nextRetry=%v", gotHTTP.Status, gotHTTP.NextRetryTime)
	}

	// 2. 非心跳型 fc 长耗时实例(2h < 8h TimeoutSec)不受 10m grace 误杀，保持 running 且重建并发槽
	gotFCLong, _ := st.Instance.Get(fcLongIns.ID)
	if gotFCLong.Status != domain.StatusRunning {
		t.Fatalf("fc 长耗时实例不应按 grace 清理, got %s", gotFCLong.Status)
	}
	sch.slotMu.Lock()
	fcSlot := sch.slots[fcLongJob.ID]
	fcHeld, fcHeldOK := sch.held[fcLongIns.ID]
	sch.slotMu.Unlock()
	if fcSlot != 1 || !fcHeldOK || fcHeld.usesHeartbeat {
		t.Fatalf("fc 存活实例应重建并发槽且 usesHeartbeat=false, got slot=%d heldOK=%v usesHB=%v", fcSlot, fcHeldOK, fcHeld.usesHeartbeat)
	}

	// 3. 非心跳型 fc 超时实例(2h > 1h TimeoutSec)被清理为 timeout、设重试并异步 Stop
	gotFCTimeout, _ := st.Instance.Get(fcTimeoutIns.ID)
	if gotFCTimeout.Status != domain.StatusTimeout || gotFCTimeout.NextRetryTime == nil {
		t.Fatalf("fc 超 TimeoutSec 实例应转 timeout 且设重试, got status=%s nextRetry=%v", gotFCTimeout.Status, gotFCTimeout.NextRetryTime)
	}
	select {
	case sid := <-mgr.stopNotify:
		if sid != fcTimeoutIns.ID {
			t.Fatalf("期望异步停止 fcTimeoutIns(%d), got %d", fcTimeoutIns.ID, sid)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("重启恢复检测到非心跳实例超时应异步调用 Stop")
	}
	sch.Wait()
}
