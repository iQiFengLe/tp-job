package domain

import "context"

// DispatchBody 简化 http 协议(http worker)的派发请求体:
// 服务端 POST 此结构到 worker.workerAddress。
type DispatchBody struct {
	JobParams         string `json:"jobParams"`
	JobInstanceParams string `json:"jobInstanceParams"`
	JobID             int64  `json:"jobId"`
	JobInstanceID     int64  `json:"jobInstanceId"`
}

// Executor 抽象"一次实例的派发"。调度器对接口编程;
// 实现按 worker.protocol 构造请求体(http 用 DispatchBody,powerjob 用官方 runJob)。
//
// 阶段 0 仅为接口骨架,具体实现在阶段 2(WorkerDispatchExecutor)落地。
type Executor interface {
	// PickWorker 选 worker(不发请求)。返回 addr+protocol;ok=false=无可用 worker。
	PickWorker(job *Job, ins *Instance) (addr, protocol string, ok bool)
	// Send 对已选定(addr+protocol)的 worker 发 POST。失败返回 error,由调用方善后(UpdateResult failed)。
	Send(ctx context.Context, addr, protocol string, job *Job, ins *Instance) error
}

// ExecutorMeta 描述一个执行器的元数据，供管理端前端下拉框与 JSON5 编辑器使用。
type ExecutorMeta struct {
	Type           string `json:"type"`            // 唯一标识(<=16字节，如 "http" / "aliyun_fc")
	DisplayName    string `json:"display_name"`    // 前端展示名(如 "自建 Worker (HTTP/PowerJob)")
	Description    string `json:"description"`     // 一句话说明适用场景
	ConfigRequired bool   `json:"config_required"` // 是否需要填写 executor_config
	ConfigTemplate string `json:"config_template"` // 带注释的 JSON5 默认模板
}

// ProbeState 执行器对在飞实例的主动探活结果。
type ProbeState string

const (
	ProbeUnknown ProbeState = "unknown" // 无法判定(网络抖动/429/暂无结论)，Reaper 跳过本轮不误杀
	ProbeAlive   ProbeState = "alive"   // 确认仍在排队或执行中
	ProbeFailed  ProbeState = "failed"  // 确认底层已失败/丢失/过期，Reaper 标 failed 并触发重试
	ProbeStopped ProbeState = "stopped" // 确认底层已被外部停止，Reaper 标 stopped(不重试)
)

// ProbeResult 执行器主动探活返回结果。
type ProbeResult struct {
	State  ProbeState
	Reason string // 非 alive 时用于写入实例 Result 与 REAP 日志
}

// ExecutorDriver 执行器插件接口：所有执行器实现均需满足此契约。
type ExecutorDriver interface {
	Meta() ExecutorMeta

	// VerifyConfig 校验任务保存/更新时提交的 JSON5 配置文本。
	VerifyConfig(raw string) error

	// MergeSecrets 在同执行器更新时，把 newRaw 中保留脱敏占位符或留空的敏感字段回填为 oldRaw 的真实值。
	MergeSecrets(oldRaw, newRaw string) (string, error)

	// SanitizeConfig 将配置中的敏感字段替换为 "******" 供 API 查询与详情展示，保留注释与格式。
	SanitizeConfig(raw string) string

	// UsesHeartbeatRegistry 是否依赖 workerreg 内存心跳注册表选址与判活。
	// true: 自建 worker (http/powerjob)；false: Serverless 等无心跳执行器 (aliyun_fc)。
	UsesHeartbeatRegistry() bool

	// PickTarget 为一次实例执行选定派发目标。返回 targetAddr(写入 ins.WorkerAddress, <=128字节) 与 protocol。
	PickTarget(job *Job, ins *Instance) (targetAddr, protocol string, ok bool)

	// Send 执行异步派发。2xx 视为已接收进入 waiting_receive；返回 error 触发 failDispatch。
	Send(ctx context.Context, targetAddr, protocol string, job *Job, ins *Instance) error

	// ProbeInstance 供 Reaper/启动恢复查询无心跳执行器的底层任务真实状态。
	ProbeInstance(ctx context.Context, job *Job, ins *Instance) ProbeResult

	// Stop 在实例被 Stop/Cancel 或执行超时(TimeoutSec)时，通知底层执行器终止运行中的任务。
	Stop(ctx context.Context, job *Job, ins *Instance) error
}

// ExecutorManager 执行器管理接口，供调度器、服务层与管理端 API 依赖，避免反向依赖具体执行器实现。
type ExecutorManager interface {
	Has(executeType string) bool
	ListMeta() []ExecutorMeta
	UsesHeartbeatRegistry(executeType string) bool
	OpenConfig(stored string) (string, error)
	PrepareConfig(executeType, oldStored, newRaw string, sameType bool) (sealed string, err error)
	SanitizeStoredConfig(executeType, stored string) string
	PickTarget(job *Job, ins *Instance) (targetAddr, protocol string, ok bool)
	Send(ctx context.Context, targetAddr, protocol string, job *Job, ins *Instance) error
	ProbeInstance(ctx context.Context, job *Job, ins *Instance) ProbeResult
	Stop(ctx context.Context, job *Job, ins *Instance) error
}
