package aliyunfc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"unicode"

	"tp-job/internal/domain"
	"tp-job/internal/json5util"
)

const (
	// Type 阿里云函数计算 FC 3.0 执行器唯一标识。
	Type = "aliyun_fc"
	// SecretMask 对外展示与编辑占位脱敏串。
	SecretMask = "******"

	defaultAuthType           = "anonymous"
	defaultQualifier          = "LATEST"
	defaultTaskIDPrefix       = "tpjob"
	defaultPollIntervalSec    = 30
	defaultDispatchTimeoutSec = 15

	minPollIntervalSec    = 10
	maxPollIntervalSec    = 3600
	minDispatchTimeoutSec = 1
	maxDispatchTimeoutSec = 120

	sanitizedFallback = "{ /* 配置解析失败，已脱敏 */ }"
)

// DefaultConfigTemplate 管理端新建/切换为 aliyun_fc 时回填的带注释 JSON5 默认模板。
const DefaultConfigTemplate = `{
  // === 数据面：FC 3.0 HTTP 触发器（须在 FC 控制台为函数开启「异步任务」模式） ===
  "trigger_url": "https://<func-id>.<region>-vpc.fcapp.run/worker/runJob",
  // HTTP 触发器认证方式：anonymous（无签名）或 function（使用下方 AK/SK 进行 ACS3 签名）
  "auth_type": "anonymous",
  // 可选：自定义请求头（例如自建网关密钥）
  // "trigger_headers": { "X-Custom-Token": "..." },

  // === 控制面：用于 Reaper 主动探活 (GetAsyncTask) 与停止任务 (StopAsyncTask) ===
  "account_id": "1234567890123456",
  "region": "cn-hangzhou",
  "function_name": "my-worker-func",
  "qualifier": "LATEST",
  "access_key_id": "LTAI5t...",
  "access_key_secret": "", // 编辑任务时保留 "******" 或留空表示不修改原密钥

  // 可选：内网互通默认走 https://{account_id}.{region}-internal.fc.aliyuncs.com
  // "api_endpoint": "",
  // 可选：高级调优
  "task_id_prefix": "tpjob",
  "poll_interval_sec": 30,
  "dispatch_timeout_sec": 15
}`

// Config 阿里云 FC 3.0 执行器任务级配置。
type Config struct {
	// 数据面：HTTP 触发器配置
	TriggerURL     string            `json:"trigger_url"`               // 必填：FC 3.0 HTTP 触发器内网/公网完整 URL
	AuthType       string            `json:"auth_type"`                 // 可选：anonymous | function（默认 anonymous）
	TriggerHeaders map[string]string `json:"trigger_headers,omitempty"` // 可选：额外请求头（如自定义鉴权头）

	// 控制面：FC 3.0 异步任务管理 API 配置（用于 GetAsyncTask 探活 / StopAsyncTask 停止）
	AccountID       string `json:"account_id"`             // 必填：阿里云主账号 ID
	Region          string `json:"region"`                 // 必填：地域，如 cn-hangzhou
	FunctionName    string `json:"function_name"`          // 必填：FC 3.0 函数名
	Qualifier       string `json:"qualifier,omitempty"`    // 可选：版本或别名，默认 LATEST
	AccessKeyID     string `json:"access_key_id"`          // 必填：RAM AccessKey ID
	AccessKeySecret string `json:"access_key_secret"`      // 必填：RAM AccessKey Secret（接口回显脱敏）
	APIEndpoint     string `json:"api_endpoint,omitempty"` // 可选：FC 3.0 管理面 Endpoint，留空默认 https://{account_id}.{region}-internal.fc.aliyuncs.com

	// 调度与探活调优参数
	TaskIDPrefix       string `json:"task_id_prefix,omitempty"`       // 可选：异步任务 ID 前缀，默认 "tpjob"（实际 taskId 为 "<prefix>-<instanceId>"）
	PollIntervalSec    int    `json:"poll_interval_sec,omitempty"`    // 可选：Reaper 调 GetAsyncTask 探活节流间隔(秒)，默认 30，范围 10~3600
	DispatchTimeoutSec int    `json:"dispatch_timeout_sec,omitempty"` // 可选：触发 HTTP POST 超时(秒)，默认 15，范围 1~120
}

var (
	reAccountID    = regexp.MustCompile(`^[0-9a-zA-Z_-]{1,64}$`)
	reRegion       = regexp.MustCompile(`^[a-z0-9-]+$`)
	reTaskIDPrefix = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_-]{0,63}$`)
)

// parseAndValidateConfig 严格解析并校验 JSON5 配置，填充各项默认值。
func parseAndValidateConfig(raw string) (*Config, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("aliyun_fc 执行器配置不能为空")
	}
	stdJSON, err := json5util.ToJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("aliyun_fc 配置 JSON5 语法错误: %w", err)
	}
	trimmedJSON := bytes.TrimSpace(stdJSON)
	if len(trimmedJSON) == 0 || trimmedJSON[0] != '{' {
		return nil, errors.New("aliyun_fc 配置顶层必须是 JSON5 对象")
	}

	var cfg Config
	if err := json5util.UnmarshalStrict(raw, &cfg); err != nil {
		return nil, fmt.Errorf("aliyun_fc 配置字段非法: %w", err)
	}

	// trigger_url
	if strings.TrimSpace(cfg.TriggerURL) == "" {
		return nil, errors.New("trigger_url 不能为空")
	}
	if hasSpaceOrControl(cfg.TriggerURL) {
		return nil, errors.New("trigger_url 不能包含空白或控制字符")
	}
	tu, err := url.Parse(cfg.TriggerURL)
	if err != nil || (tu.Scheme != "http" && tu.Scheme != "https") || tu.Host == "" || tu.Hostname() == "" {
		return nil, errors.New("trigger_url 必须是合法的 http 或 https URL 且包含主机名")
	}

	// auth_type
	cfg.AuthType = strings.TrimSpace(cfg.AuthType)
	if cfg.AuthType == "" {
		cfg.AuthType = defaultAuthType
	}
	if cfg.AuthType != "anonymous" && cfg.AuthType != "function" {
		return nil, fmt.Errorf("auth_type 仅支持 anonymous 或 function，got %q", cfg.AuthType)
	}

	// account_id
	cfg.AccountID = strings.TrimSpace(cfg.AccountID)
	if !reAccountID.MatchString(cfg.AccountID) {
		return nil, errors.New("account_id 必填且仅允许 1~64 位字母、数字、下划线或连字符")
	}

	// region
	cfg.Region = strings.TrimSpace(cfg.Region)
	if !reRegion.MatchString(cfg.Region) {
		return nil, errors.New("region 必填且仅允许小写字母、数字和连字符(如 cn-hangzhou)")
	}

	// function_name
	if cfg.FunctionName == "" || len(cfg.FunctionName) > 128 || hasPathUnsafeOrSpace(cfg.FunctionName) {
		return nil, errors.New("function_name 必填，长度 1~128 且不能包含 / ? # 或空白字符")
	}

	// qualifier
	if cfg.Qualifier == "" {
		cfg.Qualifier = defaultQualifier
	} else if len(cfg.Qualifier) > 64 || hasPathUnsafeOrSpace(cfg.Qualifier) {
		return nil, errors.New("qualifier 长度不能超过 64 且不能包含 / ? # 或空白字符")
	}

	// access_key_id & access_key_secret
	cfg.AccessKeyID = strings.TrimSpace(cfg.AccessKeyID)
	if cfg.AccessKeyID == "" || hasSpaceOrControl(cfg.AccessKeyID) {
		return nil, errors.New("access_key_id 不能为空且不能包含空白或控制字符")
	}
	trimmedSecret := strings.TrimSpace(cfg.AccessKeySecret)
	if trimmedSecret == "" || trimmedSecret == SecretMask {
		return nil, errors.New("access_key_secret 必填且不能为脱敏占位符")
	}
	if hasControlChar(cfg.AccessKeySecret) {
		return nil, errors.New("access_key_secret 不能包含控制字符")
	}

	// api_endpoint
	if strings.TrimSpace(cfg.APIEndpoint) != "" {
		if hasSpaceOrControl(cfg.APIEndpoint) {
			return nil, errors.New("api_endpoint 不能包含空白或控制字符")
		}
		eu, err := url.Parse(cfg.APIEndpoint)
		if err != nil || (eu.Scheme != "http" && eu.Scheme != "https") || eu.Host == "" || eu.Hostname() == "" {
			return nil, errors.New("api_endpoint 必须是合法的 http 或 https URL")
		}
		if (eu.Path != "" && eu.Path != "/") || eu.RawQuery != "" || eu.Fragment != "" {
			return nil, errors.New("api_endpoint 不能包含路径、查询参数或片段(仅限 scheme://host)")
		}
		cfg.APIEndpoint = strings.TrimRight(cfg.APIEndpoint, "/")
	} else {
		cfg.APIEndpoint = fmt.Sprintf("https://%s.%s-internal.fc.aliyuncs.com", cfg.AccountID, cfg.Region)
	}

	// task_id_prefix
	if cfg.TaskIDPrefix == "" {
		cfg.TaskIDPrefix = defaultTaskIDPrefix
	} else if !reTaskIDPrefix.MatchString(cfg.TaskIDPrefix) {
		return nil, errors.New("task_id_prefix 须以字母或下划线开头，仅含字母/数字/_/-，长度 1~64")
	}

	// poll_interval_sec
	if cfg.PollIntervalSec == 0 {
		cfg.PollIntervalSec = defaultPollIntervalSec
	} else if cfg.PollIntervalSec < minPollIntervalSec || cfg.PollIntervalSec > maxPollIntervalSec {
		return nil, fmt.Errorf("poll_interval_sec 必须在 %d~%d 秒之间", minPollIntervalSec, maxPollIntervalSec)
	}

	// dispatch_timeout_sec
	if cfg.DispatchTimeoutSec == 0 {
		cfg.DispatchTimeoutSec = defaultDispatchTimeoutSec
	} else if cfg.DispatchTimeoutSec < minDispatchTimeoutSec || cfg.DispatchTimeoutSec > maxDispatchTimeoutSec {
		return nil, fmt.Errorf("dispatch_timeout_sec 必须在 %d~%d 秒之间", minDispatchTimeoutSec, maxDispatchTimeoutSec)
	}

	// trigger_headers
	if len(cfg.TriggerHeaders) > 0 {
		normalized, err := domain.ValidateCallbackHeaders(cfg.TriggerHeaders, false)
		if err != nil {
			return nil, fmt.Errorf("trigger_headers 非法: %w", err)
		}
		for k := range normalized {
			lower := strings.ToLower(k)
			if lower == "x-fc-invocation-type" || lower == "x-fc-async-task-id" {
				return nil, fmt.Errorf("trigger_headers 不允许覆盖系统保留头 %q", k)
			}
			if cfg.AuthType == "function" && (lower == "authorization" || strings.HasPrefix(lower, "x-acs-")) {
				return nil, fmt.Errorf("auth_type=function 时 trigger_headers 不允许覆盖签名头 %q", k)
			}
		}
		cfg.TriggerHeaders = normalized
	}

	return &cfg, nil
}

// VerifyConfig 校验任务保存/更新时提交的 JSON5 配置文本。
func (d *Driver) VerifyConfig(raw string) error {
	_, err := parseAndValidateConfig(raw)
	return err
}

// MergeSecrets 在同执行器更新时，若 newRaw 的 access_key_secret 为空或 "******"，
// 从 oldRaw 提取真实密钥并原地回填（保留 newRaw 注释与排版）；若字段被删则插入顶层。
func (d *Driver) MergeSecrets(oldRaw, newRaw string) (string, error) {
	if strings.TrimSpace(newRaw) == "" {
		return newRaw, nil
	}
	newSecret, err := extractSecretField(newRaw)
	if err != nil {
		return "", fmt.Errorf("解析新配置失败: %w", err)
	}
	if trimmed := strings.TrimSpace(newSecret); trimmed != "" && trimmed != SecretMask {
		// 用户显式提供了新密钥，直接覆盖
		return newRaw, nil
	}

	oldSecret, err := extractSecretField(oldRaw)
	if err != nil {
		// 旧配置不可解析时无法继承，交给后续 VerifyConfig 拦截
		return newRaw, nil
	}
	if strings.TrimSpace(oldSecret) == "" || strings.TrimSpace(oldSecret) == SecretMask {
		return newRaw, nil
	}

	updated, found, err := json5util.ReplaceTopLevelStringField(newRaw, "access_key_secret", oldSecret)
	if err != nil {
		return "", fmt.Errorf("回填 access_key_secret 失败: %w", err)
	}
	if found {
		return updated, nil
	}
	inserted, err := json5util.InsertTopLevelStringField(newRaw, "access_key_secret", oldSecret)
	if err != nil {
		return "", fmt.Errorf("插入 access_key_secret 失败: %w", err)
	}
	return inserted, nil
}

// SanitizeConfig 将配置中的 access_key_secret 原地替换为 "******" 并保留注释与排版；
// 若解析或替换异常，返回安全兜底文本，绝不透出明文密钥。
func (d *Driver) SanitizeConfig(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	secret, err := extractSecretField(raw)
	if err != nil {
		return sanitizedFallback
	}
	if secret == "" {
		return raw
	}
	updated, found, err := json5util.ReplaceTopLevelStringField(raw, "access_key_secret", SecretMask)
	if err != nil || !found {
		return sanitizedFallback
	}
	return updated
}

func extractSecretField(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	b, err := json5util.ToJSON(raw)
	if err != nil {
		return "", err
	}
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", errors.New("JSON5 顶层必须为对象")
	}
	var holder struct {
		AccessKeySecret string `json:"access_key_secret"`
	}
	if err := json.Unmarshal(trimmed, &holder); err != nil {
		return "", err
	}
	return holder.AccessKeySecret, nil
}

func hasSpaceOrControl(s string) bool {
	for _, r := range s {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func hasPathUnsafeOrSpace(s string) bool {
	for _, r := range s {
		if r == '/' || r == '?' || r == '#' || unicode.IsSpace(r) || r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}
