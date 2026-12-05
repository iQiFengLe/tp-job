package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync"

	"tp-job/internal/domain"
	"tp-job/internal/secretbox"
)

const (
	defaultExecuteType = "http"

	// UnreadableConfigPlaceholder 密文无法解密或执行器未注册时的安全脱敏占位提示。
	UnreadableConfigPlaceholder = "{ /* 配置无法读取或密钥不匹配 */ }"
)

var (
	_ domain.ExecutorManager = (*Registry)(nil)

	reExecutorType = regexp.MustCompile(`^[a-z0-9_]{1,16}$`)
)

// Registry 执行器插件注册表，实现 domain.ExecutorManager，统一管理驱动路由与配置落盘加解密。
type Registry struct {
	box *secretbox.Box
	log *slog.Logger

	mu      sync.RWMutex
	order   []string
	drivers map[string]domain.ExecutorDriver
}

// NewRegistry 创建执行器注册表。box 为 nil 时退化为明文透传盒；log 为 nil 时使用 slog.Default()。
func NewRegistry(box *secretbox.Box, log *slog.Logger) *Registry {
	if box == nil {
		box = secretbox.New("")
	}
	if log == nil {
		log = slog.Default()
	}
	return &Registry{
		box:     box,
		log:     log,
		drivers: make(map[string]domain.ExecutorDriver),
	}
}

// Register 注册执行器驱动，校验 Type 匹配 ^[a-z0-9_]{1,16}$ 且不可重复，保留注册顺序。
func (r *Registry) Register(d domain.ExecutorDriver) error {
	if d == nil {
		return errors.New("executor: 驱动实例不能为空")
	}
	meta := d.Meta()
	if !reExecutorType.MatchString(meta.Type) {
		return fmt.Errorf("executor: 非法执行器类型 %q（仅允许 1~16 位小写字母、数字与下划线）", meta.Type)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.drivers[meta.Type]; exists {
		return fmt.Errorf("executor: 执行器类型 %q 已注册", meta.Type)
	}
	r.drivers[meta.Type] = d
	r.order = append(r.order, meta.Type)
	return nil
}

// Get 按 executeType 查找已注册驱动；空串回退为 "http"。
func (r *Registry) Get(executeType string) (domain.ExecutorDriver, bool) {
	if executeType == "" {
		executeType = defaultExecuteType
	}
	r.mu.RLock()
	d, ok := r.drivers[executeType]
	r.mu.RUnlock()
	return d, ok
}

// Has 返回指定执行器类型是否已注册（空串按 "http" 处理）。
func (r *Registry) Has(executeType string) bool {
	_, ok := r.Get(executeType)
	return ok
}

// ListMeta 按注册顺序返回全部已注册执行器的元数据副本。
func (r *Registry) ListMeta() []domain.ExecutorMeta {
	r.mu.RLock()
	out := make([]domain.ExecutorMeta, 0, len(r.order))
	for _, t := range r.order {
		out = append(out, r.drivers[t].Meta())
	}
	r.mu.RUnlock()
	return out
}

// UsesHeartbeatRegistry 返回指定执行器是否依赖内存心跳注册表。
func (r *Registry) UsesHeartbeatRegistry(executeType string) bool {
	d, ok := r.Get(executeType)
	if !ok {
		return false
	}
	return d.UsesHeartbeatRegistry()
}

// SealConfig 对非空明文配置做落盘加密；空串直接返回 ""。
func (r *Registry) SealConfig(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	return r.box.Seal(plain)
}

// OpenConfig 读取数据库配置并按需解密（兼容明文与 "enc:v1:" 密文）。
func (r *Registry) OpenConfig(stored string) (string, error) {
	if stored == "" {
		return "", nil
	}
	return r.box.Open(stored)
}

// PrepareConfig 编排配置保存前流程：
// 同执行器更新（sameType=true）时先解密 oldStored 并调用 MergeSecrets 回填脱敏/空密钥；
// 跨类型切换或新建（sameType=false）不继承旧密钥；随后调用 VerifyConfig 校验并加密落盘。
func (r *Registry) PrepareConfig(executeType, oldStored, newRaw string, sameType bool) (string, error) {
	d, ok := r.Get(executeType)
	if !ok {
		return "", fmt.Errorf("未知执行器类型: %q", executeType)
	}

	merged := newRaw
	if sameType && oldStored != "" {
		oldPlain, err := r.OpenConfig(oldStored)
		if err != nil {
			return "", fmt.Errorf("读取原执行器配置失败: %w", err)
		}
		merged, err = d.MergeSecrets(oldPlain, newRaw)
		if err != nil {
			return "", err
		}
	}

	if err := d.VerifyConfig(merged); err != nil {
		return "", err
	}
	return r.SealConfig(merged)
}

// SanitizeStoredConfig 先解密再调对应驱动的 SanitizeConfig 脱敏展示；
// 若驱动未注册或解密失败，绝不透出密文或原文，返回安全占位串并记录告警日志。
func (r *Registry) SanitizeStoredConfig(executeType, stored string) string {
	if stored == "" {
		return ""
	}
	d, ok := r.Get(executeType)
	if !ok {
		r.log.Warn("执行器未注册，已降级返回脱敏占位文本", "execute_type", executeType)
		return UnreadableConfigPlaceholder
	}
	plain, err := r.OpenConfig(stored)
	if err != nil {
		r.log.Warn("执行器配置解密失败，已降级返回脱敏占位文本", "execute_type", executeType, "err", err)
		return UnreadableConfigPlaceholder
	}
	return d.SanitizeConfig(plain)
}

// PickTarget 解密配置后透传浅拷贝 Job 给驱动选址；解密失败或驱动不存在返回 ok=false。
func (r *Registry) PickTarget(job *domain.Job, ins *domain.Instance) (targetAddr, protocol string, ok bool) {
	cp, d, err := r.jobWithOpenConfig(job)
	if err != nil {
		r.log.Warn("执行器选址前准备配置失败", "job_id", jobIDOf(job), "execute_type", executeTypeOf(job), "err", err)
		return "", "", false
	}
	return d.PickTarget(cp, ins)
}

// Send 解密配置后透传浅拷贝 Job 给驱动异步派发。
func (r *Registry) Send(ctx context.Context, targetAddr, protocol string, job *domain.Job, ins *domain.Instance) error {
	cp, d, err := r.jobWithOpenConfig(job)
	if err != nil {
		return err
	}
	return d.Send(ctx, targetAddr, protocol, cp, ins)
}

// ProbeInstance 解密配置后透传浅拷贝 Job 给驱动探活；解密失败返回 ProbeUnknown 不误杀。
func (r *Registry) ProbeInstance(ctx context.Context, job *domain.Job, ins *domain.Instance) domain.ProbeResult {
	cp, d, err := r.jobWithOpenConfig(job)
	if err != nil {
		r.log.Warn("执行器探活前准备配置失败", "job_id", jobIDOf(job), "execute_type", executeTypeOf(job), "err", err)
		return domain.ProbeResult{State: domain.ProbeUnknown, Reason: err.Error()}
	}
	return d.ProbeInstance(ctx, cp, ins)
}

// Stop 解密配置后透传浅拷贝 Job 给驱动终止运行中任务。
func (r *Registry) Stop(ctx context.Context, job *domain.Job, ins *domain.Instance) error {
	cp, d, err := r.jobWithOpenConfig(job)
	if err != nil {
		return err
	}
	return d.Stop(ctx, cp, ins)
}

func (r *Registry) jobWithOpenConfig(job *domain.Job) (*domain.Job, domain.ExecutorDriver, error) {
	if job == nil {
		return nil, nil, errors.New("executor: job 不能为空")
	}
	d, ok := r.Get(job.ExecuteType)
	if !ok {
		return nil, nil, fmt.Errorf("未知执行器类型: %q", job.ExecuteType)
	}
	plain, err := r.OpenConfig(job.ExecutorConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("解密执行器配置失败: %w", err)
	}
	cp := *job
	cp.ExecutorConfig = plain
	return &cp, d, nil
}

func jobIDOf(job *domain.Job) int64 {
	if job == nil {
		return 0
	}
	return job.ID
}

func executeTypeOf(job *domain.Job) string {
	if job == nil {
		return ""
	}
	return job.ExecuteType
}
