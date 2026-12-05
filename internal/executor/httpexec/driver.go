package httpexec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
	"tp-job/internal/json5util"
)

const (
	// Type 默认自建 Worker HTTP/PowerJob 执行器类型标识。
	Type = "http"

	// DefaultConfigTemplate 带注释的 JSON5 默认模板。
	DefaultConfigTemplate = `{
  // 自建 Worker 通过心跳自动注册，无需在此填写额外连接配置
}`
)

var _ domain.ExecutorDriver = (*Driver)(nil)

// Driver 将既有 dispatch.Executor 包装为插件化 ExecutorDriver（默认 http 执行器）。
type Driver struct {
	exec *dispatch.Executor
}

// New 构造默认 HTTP/PowerJob 执行器驱动。
func New(exec *dispatch.Executor) *Driver {
	return &Driver{exec: exec}
}

// Meta 返回执行器元数据。
func (d *Driver) Meta() domain.ExecutorMeta {
	return domain.ExecutorMeta{
		Type:           Type,
		DisplayName:    "自建 Worker (HTTP / PowerJob)",
		Description:    "由在线心跳注册的 Worker 节点执行，按 Tag 路由",
		ConfigRequired: false,
		ConfigTemplate: DefaultConfigTemplate,
	}
}

// VerifyConfig 允许空串/纯空白，或解析后为空对象 {} 的任意合法 JSON5 注释文本；拒绝未知字段与非对象。
func (d *Driver) VerifyConfig(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	stdJSON, err := json5util.ToJSON(raw)
	if err != nil {
		return fmt.Errorf("http 执行器配置 JSON5 语法错误: %w", err)
	}
	trimmed := bytes.TrimSpace(stdJSON)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("http 执行器配置顶层必须是 JSON5 对象")
	}
	var empty struct{}
	if err := json5util.UnmarshalStrict(raw, &empty); err != nil {
		return fmt.Errorf("http 执行器不支持扩展配置字段: %w", err)
	}
	return nil
}

// MergeSecrets 无敏感字段，原样透传。
func (d *Driver) MergeSecrets(_, newRaw string) (string, error) {
	return newRaw, nil
}

// SanitizeConfig 无敏感字段，原样透传。
func (d *Driver) SanitizeConfig(raw string) string {
	return raw
}

// UsesHeartbeatRegistry 依赖 workerreg 内存心跳注册表选址与判活。
func (d *Driver) UsesHeartbeatRegistry() bool {
	return true
}

// PickTarget 委托给底层 dispatch.Executor.PickWorker。
func (d *Driver) PickTarget(job *domain.Job, ins *domain.Instance) (targetAddr, protocol string, ok bool) {
	if d.exec == nil || job == nil || ins == nil {
		return "", "", false
	}
	return d.exec.PickWorker(job, ins)
}

// Send 委托给底层 dispatch.Executor.Send。
func (d *Driver) Send(ctx context.Context, targetAddr, protocol string, job *domain.Job, ins *domain.Instance) error {
	if d.exec == nil {
		return errors.New("httpexec: 底层 dispatch.Executor 未初始化")
	}
	return d.exec.Send(ctx, targetAddr, protocol, job, ins)
}

// ProbeInstance 心跳型执行器由 Reaper 原有心跳判活逻辑接管，此处返回 ProbeUnknown。
func (d *Driver) ProbeInstance(context.Context, *domain.Job, *domain.Instance) domain.ProbeResult {
	return domain.ProbeResult{State: domain.ProbeUnknown}
}

// Stop 自建 Worker 保持 fire-and-forget 语义，no-op 返回 nil。
func (d *Driver) Stop(context.Context, *domain.Job, *domain.Instance) error {
	return nil
}
