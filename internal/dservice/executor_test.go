package dservice

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"tp-job/internal/domain"
	"tp-job/internal/json5util"
	"tp-job/internal/secretbox"
)

type mockFCConfig struct {
	TriggerURL      string `json:"trigger_url"`
	AccessKeySecret string `json:"access_key_secret"`
}

type mockExecutorManager struct {
	mu         sync.Mutex
	box        *secretbox.Box
	stopErr    error
	stoppedIDs []int64
	stopNotify chan int64
}

func newMockExecutorManager(secretKey string) *mockExecutorManager {
	return &mockExecutorManager{
		box:        secretbox.New(secretKey),
		stopNotify: make(chan int64, 16),
	}
}

func (m *mockExecutorManager) Has(executeType string) bool {
	if executeType == "" {
		executeType = "http"
	}
	return executeType == "http" || executeType == "aliyun_fc"
}

func (m *mockExecutorManager) ListMeta() []domain.ExecutorMeta { return nil }

func (m *mockExecutorManager) UsesHeartbeatRegistry(executeType string) bool {
	if executeType == "" {
		executeType = "http"
	}
	return executeType == "http"
}

func (m *mockExecutorManager) OpenConfig(stored string) (string, error) {
	if stored == "" {
		return "", nil
	}
	return m.box.Open(stored)
}

func (m *mockExecutorManager) PrepareConfig(executeType, oldStored, newRaw string, sameType bool) (string, error) {
	if executeType == "" {
		executeType = "http"
	}
	switch executeType {
	case "http":
		if strings.TrimSpace(newRaw) == "" {
			return "", nil
		}
		var empty struct{}
		if err := json5util.UnmarshalStrict(newRaw, &empty); err != nil {
			return "", err
		}
		return m.box.Seal(newRaw)
	case "aliyun_fc":
		merged := newRaw
		if sameType && oldStored != "" {
			oldPlain, err := m.box.Open(oldStored)
			if err != nil {
				return "", err
			}
			var oldCfg mockFCConfig
			if err := json5util.UnmarshalStrict(oldPlain, &oldCfg); err == nil && oldCfg.AccessKeySecret != "" {
				var newCfg mockFCConfig
				if err := json5util.UnmarshalStrict(newRaw, &newCfg); err == nil &&
					(newCfg.AccessKeySecret == "" || newCfg.AccessKeySecret == "******") {
					updated, found, err := json5util.ReplaceTopLevelStringField(newRaw, "access_key_secret", oldCfg.AccessKeySecret)
					if err != nil {
						return "", err
					}
					if found {
						merged = updated
					} else {
						inserted, err := json5util.InsertTopLevelStringField(newRaw, "access_key_secret", oldCfg.AccessKeySecret)
						if err != nil {
							return "", err
						}
						merged = inserted
					}
				}
			}
		}
		var cfg mockFCConfig
		if err := json5util.UnmarshalStrict(merged, &cfg); err != nil {
			return "", err
		}
		if strings.TrimSpace(cfg.TriggerURL) == "" {
			return "", errors.New("trigger_url 不能为空")
		}
		if strings.TrimSpace(cfg.AccessKeySecret) == "" || cfg.AccessKeySecret == "******" {
			return "", errors.New("access_key_secret 不能为空或脱敏占位符")
		}
		return m.box.Seal(merged)
	default:
		return "", errors.New("未知执行器类型")
	}
}

func (m *mockExecutorManager) SanitizeStoredConfig(executeType, stored string) string {
	return stored
}

func (m *mockExecutorManager) PickTarget(job *domain.Job, ins *domain.Instance) (string, string, bool) {
	return "", "", false
}

func (m *mockExecutorManager) Send(ctx context.Context, targetAddr, protocol string, job *domain.Job, ins *domain.Instance) error {
	return nil
}

func (m *mockExecutorManager) ProbeInstance(ctx context.Context, job *domain.Job, ins *domain.Instance) domain.ProbeResult {
	return domain.ProbeResult{State: domain.ProbeUnknown}
}

func (m *mockExecutorManager) Stop(ctx context.Context, job *domain.Job, ins *domain.Instance) error {
	m.mu.Lock()
	m.stoppedIDs = append(m.stoppedIDs, ins.ID)
	err := m.stopErr
	m.mu.Unlock()
	select {
	case m.stopNotify <- ins.ID:
	default:
	}
	return err
}

func (m *mockExecutorManager) stopCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.stoppedIDs)
}

func TestJobServiceExecutorConfigLifecycle(t *testing.T) {
	st, sch, _ := newSvc(t)
	appSvc := NewAppService(st)
	jobSvc := NewJobService(st, sch)
	mgr := newMockExecutorManager("unit-test-secret-key")
	jobSvc.SetExecutors(mgr)

	app, err := appSvc.Create("fc-app", "pass", 0)
	if err != nil {
		t.Fatal(err)
	}

	// 1. 未知执行器类型 → ErrJobValidate
	err = jobSvc.Create(&domain.Job{
		AppID:        app.ID,
		Name:         "bad-type",
		ExecuteType:  "unknown",
		ScheduleKind: "api",
		Enabled:      true,
	})
	if !errors.Is(err, ErrJobValidate) {
		t.Fatalf("未知 execute_type 应返 ErrJobValidate, got %v", err)
	}

	// 2. 创建 aliyun_fc：非法 JSON5 或 "******" 均返回 ErrJobValidate
	err = jobSvc.Create(&domain.Job{
		AppID:          app.ID,
		Name:           "bad-json5",
		ExecuteType:    "aliyun_fc",
		ScheduleKind:   "api",
		Enabled:        true,
		ExecutorConfig: `{ bad json5`,
	})
	if !errors.Is(err, ErrJobValidate) {
		t.Fatalf("非法 JSON5 应返 ErrJobValidate, got %v", err)
	}

	err = jobSvc.Create(&domain.Job{
		AppID:          app.ID,
		Name:           "masked-secret",
		ExecuteType:    "aliyun_fc",
		ScheduleKind:   "api",
		Enabled:        true,
		ExecutorConfig: `{"trigger_url": "https://fc.example.com/run", "access_key_secret": "******"}`,
	})
	if !errors.Is(err, ErrJobValidate) {
		t.Fatalf("新建任务传脱敏占位符应返 ErrJobValidate, got %v", err)
	}

	// 3. 合法配置创建成功，落盘为 enc:v1: 密文
	validCfg := "{\n  // 用户注释\n  \"trigger_url\": \"https://fc.example.com/v1\",\n  \"access_key_secret\": \"my-real-sk\"\n}"
	fcJob := &domain.Job{
		AppID:          app.ID,
		Name:           "fc-valid",
		ExecuteType:    "aliyun_fc",
		ScheduleKind:   "api",
		Enabled:        true,
		ExecutorConfig: validCfg,
	}
	if err := jobSvc.Create(fcJob); err != nil {
		t.Fatalf("合法 aliyun_fc 创建应成功: %v", err)
	}
	stored, err := jobSvc.Get(app.ID, fcJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(stored.ExecutorConfig, "enc:v1:") {
		t.Fatalf("落盘配置应加密带 enc:v1: 前缀, got %q", stored.ExecutorConfig)
	}
	if strings.Contains(stored.ExecutorConfig, "my-real-sk") {
		t.Fatalf("落盘密文不应包含明文密钥")
	}
	origSealed := stored.ExecutorConfig

	// 4. 更新非执行器字段（enabled: false），不传 executor_config → 原密文完整保留
	if err := jobSvc.Update(app.ID, fcJob.ID, map[string]any{"enabled": false}); err != nil {
		t.Fatalf("更新 enabled 应成功: %v", err)
	}
	afterToggle, _ := jobSvc.Get(app.ID, fcJob.ID)
	if afterToggle.Enabled != false {
		t.Fatal("enabled 应已更新为 false")
	}
	if afterToggle.ExecutorConfig != origSealed {
		t.Fatalf("更新非执行器字段不应破坏原密文: got %q want %q", afterToggle.ExecutorConfig, origSealed)
	}

	// 5. 传入同 execute_type 但不传 executor_config → 保持原密文不报错
	if err := jobSvc.Update(app.ID, fcJob.ID, map[string]any{
		"execute_type": "aliyun_fc",
		"name":         "fc-valid-renamed",
	}); err != nil {
		t.Fatalf("同执行器不传 executor_config 更新应保持原值并成功: %v", err)
	}
	afterSameTypeNoCfg, _ := jobSvc.Get(app.ID, fcJob.ID)
	if afterSameTypeNoCfg.ExecutorConfig != origSealed {
		t.Fatalf("未传 executor_config 且未切执行器时应保持原密文")
	}

	// 6. 同类型更新且 executor_config 保留 "******" → 继承原密钥并重新加密落盘
	updatedCfg := "{\n  // 新注释\n  \"trigger_url\": \"https://fc.example.com/v2\",\n  \"access_key_secret\": \"******\"\n}"
	if err := jobSvc.Update(app.ID, fcJob.ID, map[string]any{
		"executor_config": updatedCfg,
	}); err != nil {
		t.Fatalf("同类型保留 ****** 更新应成功: %v", err)
	}
	afterMerge, _ := jobSvc.Get(app.ID, fcJob.ID)
	if !strings.HasPrefix(afterMerge.ExecutorConfig, "enc:v1:") {
		t.Fatalf("更新后应仍为 enc:v1: 密文, got %q", afterMerge.ExecutorConfig)
	}
	plainAfterMerge, err := mgr.box.Open(afterMerge.ExecutorConfig)
	if err != nil {
		t.Fatalf("解密更新后配置失败: %v", err)
	}
	if !strings.Contains(plainAfterMerge, "my-real-sk") || !strings.Contains(plainAfterMerge, "https://fc.example.com/v2") || !strings.Contains(plainAfterMerge, "// 新注释") {
		t.Fatalf("同类型更新未正确继承原密钥或保留注释: %q", plainAfterMerge)
	}

	// 7. 从 http 切换为 aliyun_fc：不传 executor_config 或传 "******" 均应返回 ErrJobValidate
	httpJob := &domain.Job{
		AppID:        app.ID,
		Name:         "http-job",
		ExecuteType:  "http",
		ScheduleKind: "api",
		Enabled:      true,
	}
	if err := jobSvc.Create(httpJob); err != nil {
		t.Fatal(err)
	}
	if err := jobSvc.Update(app.ID, httpJob.ID, map[string]any{
		"execute_type": "aliyun_fc",
	}); !errors.Is(err, ErrJobValidate) {
		t.Fatalf("http 切 aliyun_fc 不传 executor_config 应返 ErrJobValidate, got %v", err)
	}
	if err := jobSvc.Update(app.ID, httpJob.ID, map[string]any{
		"execute_type":    "aliyun_fc",
		"executor_config": `{"trigger_url": "https://fc.example.com/run", "access_key_secret": "******"}`,
	}); !errors.Is(err, ErrJobValidate) {
		t.Fatalf("http 切 aliyun_fc 传 ****** 应返 ErrJobValidate, got %v", err)
	}
	if err := jobSvc.Update(app.ID, httpJob.ID, map[string]any{
		"execute_type": "unknown",
	}); !errors.Is(err, ErrJobValidate) {
		t.Fatalf("更新为未知 execute_type 应返 ErrJobValidate, got %v", err)
	}
	stillHTTP, _ := jobSvc.Get(app.ID, httpJob.ID)
	if stillHTTP.ExecuteType != "http" {
		t.Fatalf("校验失败不应修改库内 execute_type, got %s", stillHTTP.ExecuteType)
	}

	// 8. 从 aliyun_fc 切回 http（不传 executor_config）应成功并清空旧配置
	if err := jobSvc.Update(app.ID, fcJob.ID, map[string]any{
		"execute_type": "http",
	}); err != nil {
		t.Fatalf("aliyun_fc 切回 http 应成功: %v", err)
	}
	backToHTTP, _ := jobSvc.Get(app.ID, fcJob.ID)
	if backToHTTP.ExecuteType != "http" || backToHTTP.ExecutorConfig != "" {
		t.Fatalf("切回 http 后应清空旧 executor_config, got type=%s cfg=%q", backToHTTP.ExecuteType, backToHTTP.ExecutorConfig)
	}
}

func TestInstanceServiceStopCallsExecutorStop(t *testing.T) {
	st, sch, il := newSvc(t)
	appSvc := NewAppService(st)
	jobSvc := NewJobService(st, sch)
	insSvc := NewInstanceService(st, sch, il, nil)

	mgr := newMockExecutorManager("secret")
	jobSvc.SetExecutors(mgr)
	insSvc.SetExecutors(mgr)

	app, err := appSvc.Create("stop-app", "pass", 0)
	if err != nil {
		t.Fatal(err)
	}
	fcJob := &domain.Job{
		AppID:          app.ID,
		Name:           "fc-stop-job",
		ExecuteType:    "aliyun_fc",
		ScheduleKind:   "api",
		Enabled:        true,
		ExecutorConfig: `{"trigger_url": "https://fc.example.com/run", "access_key_secret": "sk-123"}`,
	}
	if err := jobSvc.Create(fcJob); err != nil {
		t.Fatal(err)
	}
	httpJob := &domain.Job{
		AppID:        app.ID,
		Name:         "http-stop-job",
		ExecuteType:  "http",
		ScheduleKind: "api",
		Enabled:      true,
	}
	if err := jobSvc.Create(httpJob); err != nil {
		t.Fatal(err)
	}

	// 1. 非心跳执行器 Stop → 异步调 ExecutorManager.Stop 并写 CONTROL info 日志
	fcIns1 := &domain.Instance{
		JobID: fcJob.ID, AppID: app.ID, Status: domain.StatusRunning,
		WorkerAddress: "aliyun-fc://cn-hangzhou/fn", TriggerTime: time.Now(),
	}
	if err := st.Instance.Create(fcIns1); err != nil {
		t.Fatal(err)
	}
	if err := insSvc.Stop(fcIns1.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case sid := <-mgr.stopNotify:
		if sid != fcIns1.ID {
			t.Fatalf("期望停止 fcIns1(%d), got %d", fcIns1.ID, sid)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop 非心跳实例应异步调用 ExecutorManager.Stop")
	}
	// 等待 CONTROL 日志写入完成
	waitLogContains := func(insID int64, substr string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			lines, _, err := insSvc.Logs(insID, LogQuery{Offset: 0, Limit: 50})
			if err == nil && strings.Contains(strings.Join(lines, "\n"), substr) {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		lines, _, _ := insSvc.Logs(insID, LogQuery{Offset: 0, Limit: 50})
		t.Fatalf("实例 %d 日志未包含 %q, got:\n%s", insID, substr, strings.Join(lines, "\n"))
	}
	waitLogContains(fcIns1.ID, "CONTROL")

	// 2. 已终态再次 Stop(rows == 0) → 不再触发底层 Stop
	countBefore := mgr.stopCount()
	if err := insSvc.Stop(fcIns1.ID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	if mgr.stopCount() != countBefore {
		t.Fatalf("已终态实例不应重复触发底层 Stop: before=%d after=%d", countBefore, mgr.stopCount())
	}

	// 3. 非心跳执行器 Cancel（模拟底层 Stop 返回错误）→ 仍触发并写 CONTROL warn 日志
	mgr.mu.Lock()
	mgr.stopErr = errors.New("fc api timeout")
	mgr.mu.Unlock()

	fcIns2 := &domain.Instance{
		JobID: fcJob.ID, AppID: app.ID, Status: domain.StatusWaitingReceive,
		WorkerAddress: "aliyun-fc://cn-hangzhou/fn", TriggerTime: time.Now(),
	}
	if err := st.Instance.Create(fcIns2); err != nil {
		t.Fatal(err)
	}
	if err := insSvc.Cancel(fcIns2.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case sid := <-mgr.stopNotify:
		if sid != fcIns2.ID {
			t.Fatalf("期望停止 fcIns2(%d), got %d", fcIns2.ID, sid)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Cancel 非心跳实例应异步调用 ExecutorManager.Stop")
	}
	waitLogContains(fcIns2.ID, "fc api timeout")

	// 4. 心跳型 http 实例 Stop/Cancel → 不触发底层 Stop
	mgr.mu.Lock()
	mgr.stopErr = nil
	mgr.mu.Unlock()
	countBeforeHTTP := mgr.stopCount()

	httpIns1 := &domain.Instance{
		JobID: httpJob.ID, AppID: app.ID, Status: domain.StatusRunning,
		WorkerAddress: "127.0.0.1:9001", TriggerTime: time.Now(),
	}
	httpIns2 := &domain.Instance{
		JobID: httpJob.ID, AppID: app.ID, Status: domain.StatusRunning,
		WorkerAddress: "127.0.0.1:9001", TriggerTime: time.Now(),
	}
	_ = st.Instance.Create(httpIns1)
	_ = st.Instance.Create(httpIns2)
	if err := insSvc.Stop(httpIns1.ID); err != nil {
		t.Fatal(err)
	}
	if err := insSvc.Cancel(httpIns2.ID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	if mgr.stopCount() != countBeforeHTTP {
		t.Fatalf("心跳型 http 实例 Stop/Cancel 不应调用底层 Stop: before=%d after=%d", countBeforeHTTP, mgr.stopCount())
	}
}
