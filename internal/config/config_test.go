package config

import (
	"os"
	"path/filepath"
	"testing"
)

// 管理员账户已迁出 config(入库 admin_user 表,首次 seed admin/admin123,由 dservice 管)。
// config 现仅负责:会话 TTL 默认、applyEnv 对非账户配置生效、Validate 的登录限流 release 强制。
// 旧 admins / env 注入 / bcrypt 占位密码相关测试随机制一并移除。

func TestApplyDefaultsSessionTTL(t *testing.T) {
	c := &Config{}
	c.applyDefaults()
	if c.Auth.Session.TTLSeconds != 86400 {
		t.Fatalf("会话 TTL 应默认 86400, got %d", c.Auth.Session.TTLSeconds)
	}
}

// TestApplyDefaultsInstanceRetention 实例日志保留兜底:0(未设置)→90;-1(显式不清理)保留不被覆盖。
func TestApplyDefaultsInstanceRetention(t *testing.T) {
	c := &Config{}
	c.applyDefaults()
	if c.Log.InstanceRetentionDays != 90 {
		t.Fatalf("InstanceRetentionDays 未设置应兜底 90, got %d", c.Log.InstanceRetentionDays)
	}
	c2 := &Config{Log: Log{InstanceRetentionDays: -1}}
	c2.applyDefaults()
	if c2.Log.InstanceRetentionDays != -1 {
		t.Fatalf("-1(显式不清理)不应被兜底覆盖, got %d", c2.Log.InstanceRetentionDays)
	}
}

// TestApplyDefaultsReceiveTimeout 接收超时默认/关闭:nil(未设置)→60;显式 0(*int 非 nil)保留=关闭,
// 兼容不报 running、waiting_receive→success 直跳的旧 worker(否则其长任务被误杀)。
// 用 *int 区分"未设"与"显式 0":普通 int 的 ==0 默认会把用户显式配的 0 也覆盖成默认值,逃生口失效。
func TestApplyDefaultsReceiveTimeout(t *testing.T) {
	c := &Config{}
	c.applyDefaults()
	if c.Worker.ReceiveTimeoutSeconds == nil {
		t.Fatal("未设置应兜底为非 nil 60")
	} else if *c.Worker.ReceiveTimeoutSeconds != 60 {
		t.Fatalf("未设置应兜底 60, got %d", *c.Worker.ReceiveTimeoutSeconds)
	}
	zero := 0
	c2 := &Config{Worker: Worker{ReceiveTimeoutSeconds: &zero}}
	c2.applyDefaults()
	if c2.Worker.ReceiveTimeoutSeconds == nil || *c2.Worker.ReceiveTimeoutSeconds != 0 {
		t.Fatalf("显式 0(关闭)不应被兜底覆盖, got %v", c2.Worker.ReceiveTimeoutSeconds)
	}
}

func TestApplyEnvStillHandlesNonAccount(t *testing.T) {
	// admin 账户 env 已废弃(走 DB),设了也不应有副作用;DB 驱动等非账户 env 仍生效。
	t.Setenv("TP_JOB_ADMIN_USERNAME", "ops")
	t.Setenv("TP_JOB_ADMIN_PASSWORD", "whatever")
	t.Setenv("TP_JOB_DB_DRIVER", "mysql")
	c := &Config{}
	c.applyEnv()
	if c.Database.Driver != "mysql" {
		t.Fatalf("DB_DRIVER env 应生效, got %q", c.Database.Driver)
	}
}

func TestValidateReleaseRequiresLoginRateLimit(t *testing.T) {
	cases := []struct {
		name    string
		auth    Auth
		release bool
		wantErr bool
	}{
		{"release 未配登录限流", Auth{}, true, true},
		{"release 配了限流", Auth{Login: LoginConfig{MaxAttemptsPerMin: 10}}, true, false},
		{"非 release 无需限流", Auth{}, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.auth.Validate(c.release)
			if c.wantErr && err == nil {
				t.Fatalf("%s: 应报错, got nil", c.name)
			}
			if !c.wantErr && err != nil {
				t.Fatalf("%s: 不应报错, got %v", c.name, err)
			}
		})
	}
}

func TestConfigValidateAndNegativeDefaults(t *testing.T) {
	var cfg Config
	cfg.Server.Port = -1
	cfg.Scheduler.IntervalMs = -100
	cfg.applyDefaults()
	if cfg.Server.Port != 8080 || cfg.Scheduler.IntervalMs != 1000 {
		t.Fatalf("负数配置应回退默认: port=%d interval=%d", cfg.Server.Port, cfg.Scheduler.IntervalMs)
	}

	cfg.Server.Mode = "release"
	cfg.Auth.Login.MaxAttemptsPerMin = 10
	cfg.Debug.AutoLogin = true
	if err := cfg.Validate(); err == nil {
		t.Fatal("release 模式开启 debug.auto_login 应拒绝启动")
	}

	cfg.Debug.AutoLogin = false
	cfg.Server.Mode = "Release"
	if err := cfg.Validate(); err == nil {
		t.Fatal("非法 server.mode 应拒绝启动")
	}
}

func TestSecuritySecretKeyEnvOverride(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	yamlContent := "security:\n  secret_key: yaml-secret-key\n"
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("写入临时配置文件失败: %v", err)
	}

	t.Run("yaml secret_key parsed without env", func(t *testing.T) {
		t.Setenv("TP_JOB_SECRET_KEY", "")
		cfg, err := Load(cfgPath)
		if err != nil {
			t.Fatalf("Load 失败: %v", err)
		}
		if cfg.Security.SecretKey != "yaml-secret-key" {
			t.Fatalf("期望从 YAML 解析出 yaml-secret-key, got %q", cfg.Security.SecretKey)
		}
	})

	t.Run("TP_JOB_SECRET_KEY overrides yaml", func(t *testing.T) {
		t.Setenv("TP_JOB_SECRET_KEY", "env-override-secret")
		cfg, err := Load(cfgPath)
		if err != nil {
			t.Fatalf("Load 失败: %v", err)
		}
		if cfg.Security.SecretKey != "env-override-secret" {
			t.Fatalf("期望 TP_JOB_SECRET_KEY 覆盖 YAML, got %q", cfg.Security.SecretKey)
		}
	})
}
