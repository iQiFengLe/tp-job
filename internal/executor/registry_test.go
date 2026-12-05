package executor

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"

	"tp-job/internal/domain"
	"tp-job/internal/executor/aliyunfc"
	"tp-job/internal/executor/httpexec"
	"tp-job/internal/secretbox"
)

type stubDriver struct {
	meta          domain.ExecutorMeta
	usesHB        bool
	lastPickedCfg string
	lastSentCfg   string
	lastProbedCfg string
	lastStopCfg   string
}

func (s *stubDriver) Meta() domain.ExecutorMeta               { return s.meta }
func (s *stubDriver) VerifyConfig(raw string) error           { return nil }
func (s *stubDriver) MergeSecrets(_, newRaw string) (string, error) { return newRaw, nil }
func (s *stubDriver) SanitizeConfig(raw string) string        { return raw }
func (s *stubDriver) UsesHeartbeatRegistry() bool             { return s.usesHB }
func (s *stubDriver) PickTarget(job *domain.Job, _ *domain.Instance) (string, string, bool) {
	s.lastPickedCfg = job.ExecutorConfig
	return "stub://target", s.meta.Type, true
}
func (s *stubDriver) Send(_ context.Context, _, _ string, job *domain.Job, _ *domain.Instance) error {
	s.lastSentCfg = job.ExecutorConfig
	return nil
}
func (s *stubDriver) ProbeInstance(_ context.Context, job *domain.Job, _ *domain.Instance) domain.ProbeResult {
	s.lastProbedCfg = job.ExecutorConfig
	return domain.ProbeResult{State: domain.ProbeAlive}
}
func (s *stubDriver) Stop(_ context.Context, job *domain.Job, _ *domain.Instance) error {
	s.lastStopCfg = job.ExecutorConfig
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRegistryRegisterAndListMeta(t *testing.T) {
	reg := NewRegistry(secretbox.New(""), discardLogger())

	if err := reg.Register(nil); err == nil {
		t.Fatalf("注册 nil 驱动应报错")
	}
	for _, badType := range []string{"", "Upper", "has-dash", "has space", "too_long_type_17x"} {
		err := reg.Register(&stubDriver{meta: domain.ExecutorMeta{Type: badType}})
		if err == nil {
			t.Fatalf("非法类型 %q 应拒绝注册", badType)
		}
	}

	if err := reg.Register(httpexec.New(nil)); err != nil {
		t.Fatalf("注册 http 驱动失败: %v", err)
	}
	if err := reg.Register(aliyunfc.New()); err != nil {
		t.Fatalf("注册 aliyun_fc 驱动失败: %v", err)
	}
	// 重复注册拒绝
	if err := reg.Register(httpexec.New(nil)); err == nil {
		t.Fatalf("重复注册 http 应报错")
	}

	metas := reg.ListMeta()
	if len(metas) != 2 || metas[0].Type != "http" || metas[1].Type != "aliyun_fc" {
		t.Fatalf("ListMeta 顺序不符: %+v", metas)
	}

	// 空串回退 http
	if !reg.Has("") || !reg.Has("http") || !reg.Has("aliyun_fc") || reg.Has("unknown") {
		t.Fatalf("Has 行为异常")
	}
	if !reg.UsesHeartbeatRegistry("") || !reg.UsesHeartbeatRegistry("http") || reg.UsesHeartbeatRegistry("aliyun_fc") {
		t.Fatalf("UsesHeartbeatRegistry 行为异常")
	}
}

func TestRegistryPrepareAndSanitizeConfig(t *testing.T) {
	box := secretbox.New("prod-master-key")
	reg := NewRegistry(box, discardLogger())
	_ = reg.Register(httpexec.New(nil))
	_ = reg.Register(aliyunfc.New())

	rawFC := `{
  // 注释应被完整保留
  "trigger_url": "https://fn.cn-hangzhou.fcapp.run/worker/runJob",
  "account_id": "123456",
  "region": "cn-hangzhou",
  "function_name": "worker-fn",
  "access_key_id": "LTAI5tKey",
  "access_key_secret": "RealSecretABC"
}`

	// 1. 创建（sameType=false）加密落盘
	sealed, err := reg.PrepareConfig(aliyunfc.Type, "", rawFC, false)
	if err != nil {
		t.Fatalf("PrepareConfig 创建失败: %v", err)
	}
	if !strings.HasPrefix(sealed, "enc:v1:") {
		t.Fatalf("配置应加密为 enc:v1: 前缀，got %q", sealed)
	}
	if strings.Contains(sealed, "RealSecretABC") {
		t.Fatalf("密文不应包含明文密钥")
	}

	// 2. 正确密钥 SanitizeStoredConfig 返回脱敏 "******" 并保留注释
	san := reg.SanitizeStoredConfig(aliyunfc.Type, sealed)
	if strings.Contains(san, "RealSecretABC") || strings.Contains(san, "enc:v1:") {
		t.Fatalf("脱敏文本不应含真实密钥或密文: %s", san)
	}
	if !strings.Contains(san, `"access_key_secret": "******"`) || !strings.Contains(san, "// 注释应被完整保留") {
		t.Fatalf("脱敏文本应含 ****** 且保留注释: %s", san)
	}

	// 3. 同类型更新（sameType=true）传脱敏占位符继承原密钥
	updatedRaw := strings.Replace(san, "worker-fn", "worker-fn-v2", 1)
	sealed2, err := reg.PrepareConfig(aliyunfc.Type, sealed, updatedRaw, true)
	if err != nil {
		t.Fatalf("同类型更新 PrepareConfig 失败: %v", err)
	}
	plain2, err := reg.OpenConfig(sealed2)
	if err != nil {
		t.Fatalf("OpenConfig 失败: %v", err)
	}
	if !strings.Contains(plain2, "RealSecretABC") || !strings.Contains(plain2, "worker-fn-v2") {
		t.Fatalf("同类型更新应继承旧密钥并保留新字段: %s", plain2)
	}

	// 4. 跨类型更新（sameType=false）即使传入 oldStored 也不得继承旧密钥
	if _, err := reg.PrepareConfig(aliyunfc.Type, sealed, updatedRaw, false); err == nil {
		t.Fatalf("跨类型切换传入 ****** 必须拒绝，不得继承旧密钥")
	}

	// 5. 错密钥与无密钥降级（Review Focus #4）
	for _, tc := range []struct {
		name string
		box  *secretbox.Box
	}{
		{"wrong-key", secretbox.New("wrong-key")},
		{"no-key", secretbox.New("")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badReg := NewRegistry(tc.box, discardLogger())
			_ = badReg.Register(aliyunfc.New())
			out := badReg.SanitizeStoredConfig(aliyunfc.Type, sealed)
			if out == "" {
				t.Fatalf("降级占位串不应为空")
			}
			if strings.Contains(out, "enc:v1:") || strings.Contains(out, "RealSecretABC") {
				t.Fatalf("降级输出绝不可泄露密文或明文: %q", out)
			}
		})
	}
}

func TestRegistryPassesDecryptedShallowCopyAndHandlesDecryptError(t *testing.T) {
	box := secretbox.New("key-good")
	reg := NewRegistry(box, discardLogger())
	stub := &stubDriver{
		meta:   domain.ExecutorMeta{Type: "custom_exec"},
		usesHB: false,
	}
	if err := reg.Register(stub); err != nil {
		t.Fatalf("Register: %v", err)
	}

	plain := `{"token":"secret-plain"}`
	sealed, err := reg.SealConfig(plain)
	if err != nil {
		t.Fatalf("SealConfig: %v", err)
	}

	origJob := &domain.Job{
		ID:             1,
		ExecuteType:    "custom_exec",
		ExecutorConfig: sealed,
	}
	ins := &domain.Instance{ID: 2, JobID: 1}

	// 正确密钥下各方法透传解密后的浅拷贝，且不修改 origJob.ExecutorConfig
	if _, _, ok := reg.PickTarget(origJob, ins); !ok || stub.lastPickedCfg != plain {
		t.Fatalf("PickTarget 透传异常: ok=%v cfg=%q", ok, stub.lastPickedCfg)
	}
	if err := reg.Send(context.Background(), "stub://target", "custom_exec", origJob, ins); err != nil || stub.lastSentCfg != plain {
		t.Fatalf("Send 透传异常: err=%v cfg=%q", err, stub.lastSentCfg)
	}
	if res := reg.ProbeInstance(context.Background(), origJob, ins); res.State != domain.ProbeAlive || stub.lastProbedCfg != plain {
		t.Fatalf("ProbeInstance 透传异常: res=%+v cfg=%q", res, stub.lastProbedCfg)
	}
	if err := reg.Stop(context.Background(), origJob, ins); err != nil || stub.lastStopCfg != plain {
		t.Fatalf("Stop 透传异常: err=%v cfg=%q", err, stub.lastStopCfg)
	}
	if origJob.ExecutorConfig != sealed {
		t.Fatalf("不应修改调用方原 Job.ExecutorConfig，got %q", origJob.ExecutorConfig)
	}

	// 错误密钥下安全降级（Review Focus #4）：无 panic、PickTarget=false、Send=err、Probe=ProbeUnknown、Stop=err
	badReg := NewRegistry(secretbox.New("key-wrong"), discardLogger())
	_ = badReg.Register(&stubDriver{meta: domain.ExecutorMeta{Type: "custom_exec"}})

	if _, _, ok := badReg.PickTarget(origJob, ins); ok {
		t.Fatalf("密文解密失败时 PickTarget 应返回 ok=false")
	}
	if err := badReg.Send(context.Background(), "stub://target", "custom_exec", origJob, ins); err == nil {
		t.Fatalf("密文解密失败时 Send 应返回 error")
	}
	if res := badReg.ProbeInstance(context.Background(), origJob, ins); res.State != domain.ProbeUnknown {
		t.Fatalf("密文解密失败时 ProbeInstance 应返回 ProbeUnknown, got %+v", res)
	}
	if err := badReg.Stop(context.Background(), origJob, ins); err == nil {
		t.Fatalf("密文解密失败时 Stop 应返回 error")
	}
}
