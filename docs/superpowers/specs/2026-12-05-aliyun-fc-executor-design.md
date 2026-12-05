# 可扩展执行器框架与阿里云函数计算 FC 3.0 执行器设计

**日期**：2026-12-05  
**范围**：后端（执行器驱动框架、JSON5 解析与原地脱敏、配置加密存储、阿里云 FC 3.0 HTTP 触发器与异步任务客户端、数据库迁移 `0003`、调度器/Reaper/恢复/停止改造、管理端 REST `/api/*`）、Web 管理台（执行器选择、JSON5 编辑器、详情展示）

---

## 1. 背景、目标、非目标与反目标

### 1.1 背景（Why）
当前 `tp-job` 仅支持单一的自建常驻 Worker 执行模型（`execute_type = "http"`）：Worker 启动后周期上报心跳进内存注册表 `workerreg`，调度器选址并主动向 `http://<host:port>/run`（或 PowerJob `/worker/runJob`）推送任务；Reaper 依赖心跳判活。

随着业务方引入阿里云函数计算（FC 3.0）承载分钟级至最长 8 小时的长耗时任务，且**同一套基于 PowerJob HTTP 协议（`/server/*` + `/worker/runJob`）的 Worker 代码会同时运行在自建机器与阿里云 FC 上**：
- 若 `tp-job` 不接管 Serverless 执行器，Worker 就必须自行适配两套调度来源并直接耦合业务系统回调接口；
- 接管后，**业务系统只需要面向 `tp-job`**（通过 `/api/*` 或 `/openApi/*` 触发与查询，通过 `callback_url` 收取状态与进度回调），无需关心任务实际跑在自建机器还是阿里云 FC 上。

### 1.2 目标
1. **插件化执行器框架**：抽象统一的 `domain.ExecutorDriver` 与 `ExecutorRegistry`，后续新增其他执行器（如 SAE、K8s Job、Webhook 等）只需注册新驱动并声明配置模板，无需改动调度内核或前端硬编码表单。
2. **任务级配置与 JSON5 编辑器**：
   - 每个 Job 绑定唯一执行器（`execute_type`），配置保存在 `job.executor_config` 独立列（保留用户输入的 JSON5 注释与排版）。
   - 管理台提供统一的执行器选择器与 JSON5 配置编辑器：切换执行器时自动回填该执行器声明的带注释 JSON5 默认模板；支持一键重置模板与前端实时语法校验。
   - 创建/更新 Job 时，服务端统一调用对应执行器的 `VerifyConfig` 做严格校验，不合法配置禁止落库。
3. **阿里云 FC 3.0 执行器（`aliyun_fc`）**：
   - **数据面触发**：走 **FC 3.0 HTTP 触发器异步任务模式**（`POST <trigger_url>`，附带 `x-fc-invocation-type: Async` 与 `x-fc-async-task-id`），请求体复用 PowerJob 协议 `PowerJobRunReq`；FC 容器在内网回打 `tp-job` `/server/reportInstanceStatus`、`/server/reportInstanceProgress`、`/server/reportLog`。
   - **控制面管理**：纯 Go 标准库实现 FC 3.0 OpenAPI（`2023-03-30`）`ACS3-HMAC-SHA256` 签名客户端，支持 `GetAsyncTask`（Reaper 主动探活、容忍冷启动与防止假阳性成功）与 `StopAsyncTask`（`Stop`/`Cancel` 与执行超时真终止运行中任务）。
4. **凭据安全**：
   - `access_key_secret` 在接口查询响应中统一脱敏为 `"******"`；编辑任务保留 `"******"` 或留空时自动继承原密钥，严禁写入实例日志、应用日志、回调载荷或派发给 Worker 的请求体。
   - 支持服务端可选密钥（`security.secret_key` / `TP_JOB_SECRET_KEY`）对 `executor_config` 做 AES-256-GCM 加密落盘。
5. **100% 向后兼容**：既有 `http` / PowerJob 自建 Worker 调度、心跳选址、Reaper、`/openApi/*`、`/server/*`、`/worker/*` 行为保持完全兼容。

### 1.3 非目标
- **不支持单 Job 混跑/溢流**：一个 Job 只能绑定一种执行器，不支持同时在自建 Worker 与阿里云 FC 间按负载动态路由。
- **不引入阿里云控制台拉取/修改能力**：不在 `tp-job` 内拉取阿里云函数列表，也不自动修改 FC 函数的异步任务配置（需用户在 FC 控制台预先开启异步任务模式）。
- **不扩展其他云厂商/计算产品**：本期仅落地 `http` 与 `aliyun_fc`（FC 3.0），不涵盖 FC 2.0、SAE、ECI 等。
- **不改变 9 态状态机**：复用既有 `queued` / `waiting_receive` / `running` / `success` / `failed` / `timeout` / `skipped` / `canceled` / `stopped`。

### 1.4 反目标
- **禁止引入重型云 SDK**：保持 `tp-job` 零重依赖、轻量单二进制特性，不引入 `alibabacloud-go` SDK 依赖树。
- **禁止明文外泄密钥**：任何情况下 `JobView`、日志、错误消息、Callback payload、`PowerJobRunReq` 都不得包含真实 `access_key_secret`。
- **禁止破坏重启恢复与双驱动迁移一致性**：`tp-job` 重启不得按常驻 Worker 的短心跳窗口误杀仍在运行的 FC 异步任务；SQLite 与 MySQL 迁移必须通过 parity 测试守门。

---

## 2. 方案对比与选型（Approaches）

| 维度 | 路线 1（已选定）：插件化 `ExecutorDriver` + 纯 Go FC 3.0 客户端 + `job.executor_config` 独立列 | 路线 2（未选用）：同路线 1 架构，阿里云调用改用官方 Go SDK | 路线 3（未选用）：复用 `job.options` 存标准 JSON + 纯 Go 客户端 |
|---|---|---|---|
| **依赖体积与构建** | 仅用 Go 标准库实现 `ACS3-HMAC-SHA256`（约 250 行），不新增外部 Go 依赖，保持单二进制轻量 | 引入 `alibabacloud-go/fc-20230330` 及 20+ 传递依赖，二进制膨胀约 5~10 MB | 同路线 1，无新增 Go 依赖 |
| **JSON5 注释与编辑体验** | `job.executor_config` 独立列保存 JSON5 原文，Token 级原地替换密钥，二次编辑完整保留注释与排版 | 同路线 1 | 序列化为标准 JSON 写入 `options`，保存后注释与格式全部丢失 |
| **安全隔离与迁移** | 敏感配置与重试/回调参数物理隔离，整体支持 AES-256-GCM 加密落盘；需新增 `0003` 迁移 | 同路线 1 | 省去 `0003` 迁移，但密钥与普通选项混在同列，脱敏/加密耦合 |
| **控制面扩展性** | 聚焦核心 3 接口（触发、`GetAsyncTask`、`StopAsyncTask`），协议稳定且可单测 | 若后续需要拉取 FC 函数列表等大量控制面 API 更省力 | 同路线 1 |

**结论**：采用**路线 1**。本期只需调用 3 个稳定且文档明确的接口，纯 Go 实现可控且与 `tp-job` 极简无重依赖的定位完全一致；未来若确有大量控制面需求，也可在 `aliyunfc` 驱动内部平滑替换客户端实现而不影响上层契约。

---

## 3. 插件化执行器抽象（`internal/domain` & `internal/executor`）

### 3.1 领域接口定义（`internal/domain/executor.go`）
保留现有 `DispatchBody` 结构体不变，将执行器抽象升级为可插拔驱动体系：

```go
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
```

### 3.2 `ExecutorRegistry`（`internal/executor/registry.go`）
负责集中管理已注册的执行器驱动与落盘加解密：
- **注册约束**：`Register(driver)` 按注册顺序保留切片（保证 `GET /api/executors` 返回顺序稳定）；校验 `Type` 非空、仅含 `[a-z0-9_]` 且长度不超过 `16` 字节（对齐 `job.execute_type` `varchar(16)` 列宽）。
- **核心方法**：
  - `Get(executeType string) (domain.ExecutorDriver, bool)`：空串按 `"http"` 回退；未注册类型返回 `false`。
  - `ListMeta() []domain.ExecutorMeta`：返回所有执行器元数据副本。
  - `SealConfig(plain string) (string, error)`：非空时经 `secretbox.Box` 加密落盘；空串直接返回 `""`。
  - `OpenConfig(stored string) (string, error)`：读取数据库 `job.ExecutorConfig` 并自动解密（兼容历史明文与 `"enc:v1:"` 密文）。
  - `SanitizeStoredConfig(executeType, stored string) string`：先解密再调对应驱动的 `SanitizeConfig`；若解密或查找驱动失败，为安全起见**绝不透出原文**，返回脱敏提示串（如 `"{ /* 配置无法读取或密钥不匹配 */ }"`）并记 warn 日志。

### 3.3 对接既有 `Scheduler` 与 `HTTPDriver`（`internal/executor/httpexec`）
- **调度器解耦**：`dispatch.Scheduler` 持有一个 `ExecutorLookup`（即 `*executor.Registry`，同时保留兼容测试的 `SetExecutors` 或在无 Registry 时回退注入的单一 `domain.Executor`），确保既有 ~25 处调度器单测无需大改即可继续通过，同时生产装配由 `main.go` 注入包含 `http` 与 `aliyun_fc` 的 `Registry`。
- **`HTTPDriver`（`Type = "http"`）**：
  - `UsesHeartbeatRegistry() == true`。
  - `Meta()`：`DisplayName: "自建 Worker (HTTP / PowerJob)"`，`ConfigRequired: false`，`ConfigTemplate` 为带注释提示的空对象：
    ```json5
    {
      // 自建 Worker 通过心跳自动注册，无需在此填写额外连接配置
    }
    ```
  - `VerifyConfig(raw)`：空串或空白串直接通过；非空时用 `json5util.ToJSON` 解析并要求结果为一个 JSON 对象（当前保留无必填项，严格校验未知字段即禁止乱填非预期配置，或允许空对象 `{}`）。为避免前端每次保存默认 `http` 任务传入模板注释而被拒，`VerifyConfig` 对解析后为 `{}` 的任意合法 JSON5 注释文本均放行。
  - `MergeSecrets` / `SanitizeConfig`：透传原样（无敏感字段）。
  - `PickTarget` / `Send`：完整复用现有 [dispatch/executor.go](file:///E:/projects/task-schedule/internal/dispatch/executor.go) 的 `workerreg.PickFull` + `http`/`powerjob` POST 逻辑。
  - `ProbeInstance`：返回 `ProbeUnknown`（心跳型交由 Reaper 原有 `reg.IsOnline` 逻辑处理）。
  - `Stop`：no-op（保持现有自建 worker fire-and-forget 语义）。

---

## 4. JSON5 解析、注释保留与配置加密（`internal/json5util` & `internal/secretbox`）

### 4.1 纯 Go JSON5 转换器（`internal/json5util`）
不引入第三方依赖，手写一个约 250 行的确定性词法扫描/转换器：
- **支持特性**：
  - 单行注释 `// ...` 与块注释 `/* ... */`；
  - 单引号 `'...'` 与双引号 `"..."` 字符串（支持标准转义 `\n`, `\r`, `\t`, `\\`, `\"`, `\'`, `\uXXXX` 及多行续行 `\` + 换行）；
  - 无引号对象键名（ECMAScript IdentifierStart / IdentifierPart，如 `trigger_url: "..."`）；
  - 对象与数组末尾的尾逗号（trailing comma）。
- **严格校验流程**：
  1. `json5util.ToJSON(raw)` 将 JSON5 转为标准 JSON 字节；
  2. 执行 `dec := json.NewDecoder(bytes.NewReader(stdJSON)); dec.DisallowUnknownFields()` 解码到强类型配置结构，并校验流末尾无多余 token（拒绝拼错键名如 `triggerUrl` 或多个顶层 JSON 拼接）。

### 4.2 Token 级字符串字段原地替换（保留注释）
为满足“**编辑任务时保留用户的 JSON5 注释与排版，同时脱敏 `access_key_secret`**”，`json5util` 提供：
```go
// ReplaceTopLevelStringField 在 JSON5 文本的顶层对象中查找 key，
// 定位其字符串值字面量的字节区间 [start, end)，并将其替换为 JSON 编码后的 newVal。
// 若顶层不存在该 key 或值非字符串类型，返回 (raw, false, nil)。
func ReplaceTopLevelStringField(raw, key, newVal string) (updated string, found bool, err error)
```
与“反序列化再序列化”相比，Token 级原地替换**只改写目标字符串字面量本身**，其余所有注释、缩进、空行、键顺序 100% 原封不动保留：
- **`SanitizeConfig(raw)`**：读取解析后的 `AccessKeySecret`；若非空，调用 `ReplaceTopLevelStringField(raw, "access_key_secret", "******")` 返回脱敏文本（若因异常未找到则兜底返回空安全模板，绝不返回未脱敏原文）。
- **`MergeSecrets(oldRaw, newRaw)`**：解析 `newRaw` 得到 `newCfg.AccessKeySecret`：
  - 若等于 `""` 或 `"******"`，解析 `oldRaw` 取出旧真实密钥 `oldSecret`；若 `oldSecret != ""`，则调用 `ReplaceTopLevelStringField(newRaw, "access_key_secret", oldSecret)` 回填（若 `newRaw` 中未写 `access_key_secret` 字段，可在顶层对象 `{` 后插入 `"access_key_secret": <quoted>` 兜底，避免用户删掉该行后无法继承）。
  - 注意：`MergeSecrets` **仅在更新任务且 `execute_type` 未改变时调用**；若从 `http` 切换到 `aliyun_fc`，`oldRaw` 无旧密钥，用户必须显式填入真实 `access_key_secret`，否则 `VerifyConfig` 拒绝保存。

### 4.3 落盘加密（`internal/secretbox`）
- **配置项**（`internal/config/config.go`）：
  ```go
  type Security struct {
      SecretKey string `yaml:"secret_key"` // 用于加密存储 job.executor_config；建议生产环境通过 TP_JOB_SECRET_KEY 注入
  }
  ```
  - 环境变量覆盖：`TP_JOB_SECRET_KEY`（优先级高于 `config.yaml`）。
- **加密算法**：
  - `secret_key` 非空时，使用 `sha256.Sum256([]byte(secretKey))` 派生 32 字节密钥，采用 **AES-256-GCM**（每次加密生成随机 12 字节 nonce）。
  - 密文存储格式：`"enc:v1:" + base64.StdEncoding.EncodeToString(append(nonce, ciphertext...))`。
- **兼容性与边界**：
  - 未配置 `secret_key` 时：允许明文存储 JSON5（降低本地开发门槛），服务启动时打印一条 `WARN` 日志提醒生产环境建议配置 `TP_JOB_SECRET_KEY`。
  - 读库时若检测到 `"enc:v1:"` 前缀但当前未配置 `secret_key` 或解密失败（密钥变更），返回明确错误（派发直接 `failDispatch`、查询列表/详情经 `SanitizeStoredConfig` 安全兜底返回提示串），不会静默破坏密文。

---

## 5. 阿里云 FC 3.0 执行器详细设计（`internal/executor/aliyunfc`）

### 5.1 配置结构与 JSON5 默认模板

```go
type Config struct {
	// 数据面：HTTP 触发器配置
	TriggerURL     string            `json:"trigger_url"`               // 必填：FC 3.0 HTTP 触发器内网/公网完整 URL
	AuthType       string            `json:"auth_type"`                 // 可选：anonymous | function（默认 anonymous）
	TriggerHeaders map[string]string `json:"trigger_headers,omitempty"` // 可选：额外请求头（如自定义鉴权头）

	// 控制面：FC 3.0 异步任务管理 API 配置（用于 GetAsyncTask 探活 / StopAsyncTask 停止）
	AccountID       string `json:"account_id"`                // 必填：阿里云主账号 ID
	Region          string `json:"region"`                    // 必填：地域，如 cn-hangzhou
	FunctionName    string `json:"function_name"`             // 必填：FC 3.0 函数名
	Qualifier       string `json:"qualifier,omitempty"`       // 可选：版本或别名，默认 LATEST
	AccessKeyID     string `json:"access_key_id"`             // 必填：RAM AccessKey ID
	AccessKeySecret string `json:"access_key_secret"`         // 必填：RAM AccessKey Secret（接口回显脱敏）
	APIEndpoint     string `json:"api_endpoint,omitempty"`    // 可选：FC 3.0 管理面 Endpoint，留空默认 https://{account_id}.{region}-internal.fc.aliyuncs.com

	// 调度与探活调优参数
	TaskIDPrefix       string `json:"task_id_prefix,omitempty"`       // 可选：异步任务 ID 前缀，默认 "tpjob"（实际 taskId 为 "<prefix>-<instanceId>"）
	PollIntervalSec    int    `json:"poll_interval_sec,omitempty"`    // 可选：Reaper 调 GetAsyncTask 探活节流间隔(秒)，默认 30，范围 10~3600
	DispatchTimeoutSec int    `json:"dispatch_timeout_sec,omitempty"` // 可选：触发 HTTP POST 超时(秒)，默认 15，范围 1~120
}
```

**执行器声明的默认 JSON5 模板（`Meta().ConfigTemplate`）**：
```json5
{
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
}
```

### 5.2 `VerifyConfig` 校验规则
1. 先走 `json5util.ToJSON` + `DisallowUnknownFields` 解码为 `Config`，存在非法 JSON5 语法或未知字段立即报错并指出具体原因。
2. **必填与格式校验**：
   - `trigger_url`：必填，必须是合法 `http` 或 `https` URL，且 `Host` 非空、不含空白/控制字符。
   - `auth_type`：为空按 `"anonymous"` 处理；只允许 `"anonymous"` 或 `"function"`。
   - `account_id`：必填，去除空白后非空，仅允许字母数字（`^[0-9a-zA-Z_-]{1,64}$`）。
   - `region`：必填，匹配 `^[a-z0-9-]+$`（如 `cn-hangzhou`）。
   - `function_name`：必填，长度 `1~128`，不含 `/`、`?`、`#`、空白。
   - `qualifier`：为空按 `"LATEST"`，非空长度 `<=64` 且不含 `/`、`?`、`#`、空白。
   - `access_key_id`、`access_key_secret`：均必填（注意：新建任务或切换执行器时若传 `""` 或 `"******"` 视为未填报错；编辑同执行器时先走 `MergeSecrets` 回填旧值再调 `VerifyConfig`，故保留 `"******"` 可顺利通过校验）。
   - `api_endpoint`：非空时必须是合法 `http`/`https` URL，且不应包含 path/query/fragment（或只取 `scheme://host`）。
   - `task_id_prefix`：为空按 `"tpjob"`；必须符合阿里云 `x-fc-async-task-id` 命名要求（以字母或 `_` 开头，仅含字母/数字/`_`/`-`，长度 `1~64`：`^[a-zA-Z_][a-zA-Z0-9_-]{0,63}$`），确保拼上 `-<int64>` 后绝对合法且不超过 128 字节上限。
   - `poll_interval_sec`：默认 `30`，允许 `0`（取默认 `30`）或 `[10, 3600]`。
   - `dispatch_timeout_sec`：默认 `15`，允许 `0`（取默认 `15`）或 `[1, 120]`。
   - `trigger_headers`：复用 `domain.ValidateCallbackHeaders(cfg.TriggerHeaders, false)` 校验合法性，并额外禁止覆盖以下系统保留头（大小写不敏感）：`x-fc-invocation-type`、`x-fc-async-task-id`，以及 `auth_type == "function"` 时的 `authorization`、`x-acs-*`（由签名器统一生成）。

### 5.3 纯 Go `ACS3-HMAC-SHA256` 签名器（`internal/executor/aliyunfc/signer.go`）
同时服务于控制面 OpenAPI（`GetAsyncTask`、`StopAsyncTask`）以及 `auth_type == "function"` 时的 HTTP 触发器请求：
1. **注入公共签名头**（若请求已带以下头部则覆盖确保一致）：
   - `host`：`req.URL.Host`
   - `x-acs-date`：当前 UTC 时间，格式 `2006-01-02T15:04:05Z`
   - `x-acs-signature-nonce`：`uuid.NewString()`
   - `x-acs-content-sha256`：请求体字节流 SHA-256 小写 Hex（空 Body 为 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`）
   - 控制面 OpenAPI 额外必带：`x-acs-version: 2023-03-30` 与 `x-acs-action`（`GetAsyncTask` / `StopAsyncTask`）。
2. **构造规范化请求 `CanonicalRequest`**：
   - `HTTPMethod`（大写）+ `\n`
   - `CanonicalURI`（`req.URL.EscapedPath()`，空则 `"/"`）+ `\n`
   - `CanonicalQueryString`（按 key ASCII 升序排列，RFC 3986 percent-encode：`%20` 替代 `+`）+ `\n`
   - `CanonicalHeaders`（选取 `host` 及所有 `x-acs-*` 头，key 转小写去重、value `TrimSpace` 后按 key 升序逐行 `k:v\n`）+ `\n`
   - `SignedHeaders`（参与签名的 header 小写名用 `;` 拼接）+ `\n`
   - `HashedRequestPayload`（即 `x-acs-content-sha256`）
3. **计算签名并写入 `Authorization`**：
   - `StringToSign = "ACS3-HMAC-SHA256\n" + sha256Hex(CanonicalRequest)`
   - `Signature = hmacSHA256Hex(accessKeySecret, StringToSign)`
   - `Authorization: ACS3-HMAC-SHA256 Credential=<akId>,SignedHeaders=<signedHeaders>,Signature=<sig>`

### 5.4 数据面派发（`PickTarget` & `Send`）
- **`PickTarget(job, ins)`**：
  - 解密并解析 `job.ExecutorConfig`；若配置缺失或非法返回 `("", "", false)`（由调用方 `failDispatch` 标失败并记录清晰错误）。
  - 返回逻辑目标地址 `aliyun-fc://{region}/{functionName}`（若超过 128 字节则安全截断至 128 字节以匹配 `job_instance.worker_address` `varchar(128)` 列宽），`protocol = "aliyun_fc"`。
- **`Send(ctx, targetAddr, protocol, job, ins)`**：
  1. 构造 `PowerJobRunReq` JSON 载荷（与自建 PowerJob Worker 保持 100% 同构）：
     ```go
     PowerJobRunReq{
         AllWorkerAddress: []string{targetAddr},
         JobID:            job.ID,
         InstanceId:       ins.ID,
         JobParams:        job.JobParams,
         InstanceParams:   ins.JobInstanceParams,
         ExecuteType:      job.ExecuteType,
         TimeExpression:   job.ScheduleExpr,
     }
     ```
  2. 生成确定性异步任务 ID：`taskID := fmt.Sprintf("%s-%d", cfg.TaskIDPrefix, ins.ID)`。
     - **零库表改造追踪**：由于每个实例（含重试生成的新实例）都有全局唯一自增 `ins.ID`，`taskID` 天然防重，且服务重启后可直接从 `job` 配置与 `ins.ID` 反推出 `taskID`，无需在 `job_instance` 新增额外列。
  3. 发送 `POST <cfg.TriggerURL>`（超时 `dispatch_timeout_sec`，禁止 3xx 重定向）：
     - Headers：`Content-Type: application/json`、`x-fc-invocation-type: Async`、`x-fc-async-task-id: <taskID>`、用户 `trigger_headers`；若 `auth_type == "function"` 则调用 `ACS3Signer` 签名。
  4. **响应处理**：
     - 状态码 `2xx`（FC 异步触发通常返回 `202 Accepted`）：读取响应头 `x-fc-request-id`（若有）写入实例 `DISPATCH` 日志，返回 `nil`（实例进入 `waiting_receive`）。
     - 非 `2xx`（如 `400` 未开启异步任务模式、`401/403` 签名失败、`409` 任务 ID 冲突、`5xx`）：读取前 512 字节错误摘要返回 `error`，触发 `failDispatch` → `RetryPump` 按策略重试。

### 5.5 控制面 API 调用（`GetAsyncTask` & `StopAsyncTask`）
默认 Endpoint 构造：`https://{account_id}.{region}-internal.fc.aliyuncs.com`（若配了 `api_endpoint` 则使用自定义值）。
- **`GetAsyncTask`**：
  - 请求：`GET /2023-03-30/functions/{url.PathEscape(functionName)}/async-tasks/{url.PathEscape(taskID)}?qualifier={url.QueryEscape(qualifier)}`（`x-acs-action: GetAsyncTask`）。
  - 返回解析结构：`status`、`startedTime`、`endTime`、`alreadyRetriedTimes`、`taskErrorMessage`。
- **`StopAsyncTask`**：
  - 请求：`PUT /2023-03-30/functions/{url.PathEscape(functionName)}/async-tasks/{url.PathEscape(taskID)}/stop?qualifier={url.QueryEscape(qualifier)}`（`x-acs-action: StopAsyncTask`）。
  - 返回 `2xx` 或 `404`（任务已不存在/已结束）均视为幂等成功；其他错误记录日志并上抛。

### 5.6 FC 3.0 侧 Worker 运行契约（供业务方与部署对照）
由于 `tp-job` 与自建/FC 上的 Worker 均使用 PowerJob HTTP 协议，同一份业务 Worker 只需一个运行模式开关（例如环境变量 `WORKER_EXECUTION_MODE=sync`）：
1. **HTTP 入口行为差异**：
   - **自建常驻模式**：收到 `POST /worker/runJob` 后立即返回 `204`，起后台协程异步跑业务。
   - **阿里云 FC 3.0 异步任务模式**：FC 调度器在收到 `202 Accepted` 后会把请求送入 Custom Container 的 `POST /worker/runJob`，**FC 以该 HTTP 请求返回作为本次异步函数执行的结束标志（返回后实例即冻结/销毁）**。因此 FC 模式下 `/worker/runJob` 必须**同步阻塞等待任务执行完成再返回 `200`**。
2. **状态/进度/日志上报（两模式完全一致）**：
   - 开始执行时立即调内网 `POST /server/reportInstanceStatus` 上报 `RUNNING(3)`；
   - 执行中按需调 `POST /server/reportInstanceProgress` 上报 `0~100` 进度与 `progressMessage` / `notifyCallback`，调 `POST /server/reportLog` 上报执行日志；
   - 执行结束时先确保调 `POST /server/reportInstanceStatus`（带重试）上报 `SUCCEED(4)` 或 `FAILED(5)`，**拿到 `tp-job` 200 响应后再从 `/worker/runJob` 返回**。
3. **FC 控制台前置要求**：
   - 为目标函数开启 **异步配置 → 任务模式（Async Task）**，并将函数执行超时（最大支持 24h）设置为不低于任务最大预期耗时（如 8 小时 = `28800s`）。

---

## 6. 调度器、Reaper、重启恢复与停止控制改造

### 6.1 派发与并发槽（`internal/dispatch/scheduler.go`）
- **`dispatchToWorker`**：
  - 调用 `driver := s.driverFor(job.ExecuteType)`；若未注册，直接 `failDispatch(..., "未知执行器类型: ...")`。
  - `PickTarget` 失败时：
    - 仅当 `driver.UsesHeartbeatRegistry() == true` 且 `s.reg != nil && !s.reg.HasOnlineWorker(job.AppID)` 时，返回 `dispatchNoWorker`（保持 `queued` 并按 `noWorkerBackoff` 重入队）；
    - 否则（包括 `aliyun_fc` 配置解密失败或 tag 不匹配）直接 `failDispatch` 并衔接 `RetryPump`。
  - **并发槽与在飞计数隔离**：
    - `s.slots` / `s.held` 任务级并发槽**照常生效**（`Job.MaxConcurrency` 依然严格限制同时在飞的 FC 任务数，防止突发打爆云函数并发配额）。
    - `heldSlot` 增加 `usesHeartbeat bool` 字段：仅当 `usesHeartbeat == true` 时才调用 `s.reg.AcquireInflight` / `ReleaseInflight`，避免把逻辑地址 `aliyun-fc://...` 写入内存心跳注册表的 `inflight` 计数。

### 6.2 Reaper 探活与冷启动保护（`reapOnce` / `stallReason`）
Reaper 每轮扫描 `waiting_receive` / `running` 实例时，按 `driver.UsesHeartbeatRegistry()` 分流：

1. **心跳型执行器（`http`）**：完全保持既有逻辑（`inWarmup` → `reg.IsOnline` → `receiveTimeout` → `job.TimeoutSec`）。
2. **非心跳型执行器（`aliyun_fc`）**：
   - **跳过 `reg.IsOnline` 心跳检查**，也**不适用基于心跳的 `inWarmup` 宽限**。
   - **不适用 `worker.receive_timeout_seconds`（默认 60s）强杀**：Custom Container（含 AI/大数据依赖镜像）在排队或冷启动拉镜像阶段可能停留在 `waiting_receive` 超过 60s，改由下方的 `TimeoutSec` + `GetAsyncTask` 真实状态判断。
   - **优先级 1 — 执行超时（`job.TimeoutSec > 0`）**：
     计算基准时间 `refTime`（优先 `ins.StartTime`，为空回退 `ins.TriggerTime`）。若 `now.Sub(refTime) > TimeoutSec`，直接调用 `finalizeReaped(ins, domain.StatusTimeout, ...)` 标 `timeout` 并触发重试，同时**异步调用 `driver.Stop(ctx, job, ins)`**（带 10s 超时）通知 FC `StopAsyncTask`，防止超时实例继续占用 FC 计费。
   - **优先级 2 — 主动探活（`driver.ProbeInstance`）**：
     - 驱动内部维护 `map[int64]probeCache`（记录每个 `ins.ID` 上次调用 `GetAsyncTask` 的时间与结论），按 `cfg.PollIntervalSec`（默认 30s）节流，未到间隔返回 `ProbeAlive` 避免大量实例高频刷爆阿里云 OpenAPI 配额（清理机制：已终态或超 24h 的缓存条目定期淘汰）。
     - **`GetAsyncTask` 状态映射表**：
       | FC 3.0 `status` | `ProbeResult` | Reaper 动作与说明 |
       |---|---|---|
       | `Enqueued` / `Dequeued` / `Running` / `Retrying` / `Stopping` | `ProbeAlive` | 任务在 FC 侧仍处于排队或运行中，继续等待 |
       | `Failed` / `Expired` / `Invalid` | `ProbeFailed`（附 `taskErrorMessage`） | 标记实例 `failed`，触发 `RetryPump` 按策略重试 |
       | `Stopped` | `ProbeStopped` | 标记实例 `stopped`（外力停止不自动重试） |
       | `Succeeded` | **15 秒回调宽限机制**：若 `now - fc.endTime <= 15s` 返回 `ProbeAlive`；若 `> 15s` 实例仍未终态，返回 `ProbeFailed`（`"FC 任务已结束(Succeeded)，但 worker 未回报终态"`） | **防假阳性成功**：避免 Worker 崩溃/未调 `/server/reportInstanceStatus` 却直接被当作 `success`，同时给在途回调留出 15s 窗口 |
       | `404 AsyncTaskNotFound` | 若距 `refTime <= 60s` 返回 `ProbeUnknown`（容忍最终一致性/异步入队延迟）；`> 60s` 返回 `ProbeFailed` | 防止触发成功与查不到记录之间的短窗口误判 |
       | 网络超时 / 5xx / 429 限流 | `ProbeUnknown` | 跳过本轮，绝不因控制面抖动误杀正常任务 |

### 6.3 服务重启恢复（`RecoverStaleActive`）
- 预加载所有待检查活跃实例关联的 `job`：
  - 若 `driver.UsesHeartbeatRegistry() == true`：保持既有行为（超 `grace = worker.timeout_seconds` 标记 `failed` 并重派；其余保留并重建并发槽）。
  - 若 `driver.UsesHeartbeatRegistry() == false`（如 `aliyun_fc`）：**不按 `worker.timeout_seconds` 清理！** 仅当 `job.TimeoutSec > 0` 且已超时时做超时转移；其余所有运行中的 FC 实例一律保留为活跃态、**重建 `s.slots` / `s.held` 并发槽**，启动后由 Reaper 调 `GetAsyncTask` 自动接管。这确保 `tp-job` 自身发版重启不会误杀跑了几个小时的 FC 任务。

### 6.4 手动停止与取消（`InstanceService.Stop` / `Cancel`）
- `InstanceService` 注入可选的 `ExecutorLookup`。
- 当 `UpdateResultWithCallback` 成功将实例置为 `stopped` / `canceled`（`rows > 0`）并释放槽后：
  - 若关联 Job 的执行器 `UsesHeartbeatRegistry() == false`，异步起一个脱离请求上下文的 goroutine（`context.WithTimeout(context.Background(), 10*time.Second)`，纳入或独立安全记录日志）调用 `driver.Stop(ctx, job, ins)`。
  - 若停任务成功，向实例日志文件追加一条 `CONTROL` / `info` 记录（如 `"已调用阿里云 FC StopAsyncTask 终止异步任务"`）；若失败记 `CONTROL` / `warn` 记录。实例终态已在 DB 生效，不会因 FC API 瞬时超时阻塞 HTTP 响应。

---

## 7. 数据库模型与 Goose 迁移（`0003`）

### 7.1 `domain.Job` 新增字段（[internal/domain/job.go](file:///E:/projects/task-schedule/internal/domain/job.go)）
在 `Job` 结构体**末尾**（`UpdatedAt` 之后）追加列，确保与 SQLite / MySQL `ALTER TABLE` 列序及 `AutoMigrate` 完全对齐：
```go
	// —— 执行器扩展配置(0003 增量列,追加在末尾保持 SQLite/MySQL 列序与 AutoMigrate 一致) ——
	// 存储 JSON5 原文或密文("enc:v1:...")；json:"-" 防止意外裸序列化泄露密钥，对外展示统一经 SanitizeConfig 脱敏。
	ExecutorConfig string `gorm:"type:text" json:"-"`
```
同时 `Job.ExecuteType` 保持现有 `varchar(16) not null default:http`。

### 7.2 Goose 增量迁移 `0003_job_executor_config.sql`
保持 `0001`、`0002` 不变，新增 `0003`：
- **SQLite** (`internal/repository/migrations/sqlite/0003_job_executor_config.sql`)：
  ```sql
  -- +goose Up
  -- 增量迁移: job 表新增 executor_config 列，存放各执行器独立 JSON5 配置(或加密密文)。
  ALTER TABLE `job` ADD COLUMN `executor_config` text;
  ```
- **MySQL** (`internal/repository/migrations/mysql/0003_job_executor_config.sql`)：
  ```sql
  -- +goose Up
  -- 增量迁移: job 表新增 executor_config 列，存放各执行器独立 JSON5 配置(或加密密文)。
  ALTER TABLE `job`
    ADD COLUMN `executor_config` text;
  ```
- `internal/repository/migrate_test.go` 与 `migrate_mysql_test.go` 中的 Schema Parity 守门测试以及 `TestMigrateAdoptsExistingLib` 升级测试无需放宽，直接验证 `0001 → 0002 → 0003` 与 `AutoMigrate` 列序、类型、索引 100% 一致。

---

## 8. API 契约与服务编排（`/api/*` & `dservice`）

### 8.1 新增元数据查询接口
- **路由**：`GET /api/executors`
- **权限**：受 `SessionAuth` 保护，**`admin` 与 `app` 登录角色均可调用**（任何需要配置任务的用户都能读取可用执行器与模板）。
- **响应体**：
  ```json
  {
    "code": 0,
    "msg": "ok",
    "data": [
      {
        "type": "http",
        "display_name": "自建 Worker (HTTP / PowerJob)",
        "description": "由在线心跳注册的 Worker 节点执行，按 Tag 路由",
        "config_required": false,
        "config_template": "{\n  // 自建 Worker 通过心跳自动注册，无需在此填写额外连接配置\n}"
      },
      {
        "type": "aliyun_fc",
        "display_name": "阿里云函数计算 FC 3.0 (HTTP 异步任务)",
        "description": "通过 FC 3.0 HTTP 触发器异步调用执行长时任务，支持主动探活与停止",
        "config_required": true,
        "config_template": "..."
      }
    ]
  }
  ```

### 8.2 Job CRUD DTO 与脱敏规则（`internal/protocol/own`）
- `CreateJobReq` 新增：`ExecutorConfig string \`json:"executor_config,omitempty"\``；`ExecuteType` 留空默认 `"http"`。
- `UpdateJobReq` 新增：`ExecutorConfig *string \`json:"executor_config"\``（`nil` 表示不修改；非 `nil` 表示更新）。
- `JobView` 新增：`ExecutorConfig string \`json:"executor_config,omitempty"\``。
  - 所有返回 `JobView` 的地方（`Create` / `Get` / `List` / `Update`）统一通过 `ExecutorRegistry.SanitizeStoredConfig(j.ExecuteType, j.ExecutorConfig)` 填充该字段，**确保真实密钥永不离开服务端**。
  - **禁止把 `executor_config` 作为明文暴露给 `/openApi/*`（PowerJob 兼容接口）**：`/openApi/*` 保持原有请求/响应结构不变（`/openApi/saveJob` 导入或新建仍默认 `http`，保留 `http` 的全部原行为），业务系统零感知。

### 8.3 `JobService.Create` / `Update` 校验与落盘流程
- **`Create(job)`**：
  1. `if job.ExecuteType == "" { job.ExecuteType = "http" }`
  2. 查找驱动 `driver, ok := s.executors.Get(job.ExecuteType)`；不存在返回 `ErrJobValidate`（HTTP 400）。
  3. 调用 `driver.VerifyConfig(job.ExecutorConfig)`；失败返回 `fmt.Errorf("%w: %v", ErrJobValidate, err)`。
  4. 调用 `s.executors.SealConfig(job.ExecutorConfig)` 加密后写入 `job.ExecutorConfig`，落库并唤醒调度器。
- **`Update(appID, id, fields)`**：
  1. 加载当前记录 `cur`。
  2. 确定目标执行器类型 `targetType`（若 `fields` 含 `execute_type` 则取新值，否则取 `cur.ExecuteType`），验证驱动存在。
  3. 仅当本次更新涉及 `execute_type` 或 `executor_config` 时处理配置：
     - 解密库中原配置 `oldPlain, err := s.executors.OpenConfig(cur.ExecutorConfig)`；
     - 若 `fields` 中传了 `executor_config`：若 `targetType == cur.ExecuteType`（未切换执行器），先调用 `merged, err := driver.MergeSecrets(oldPlain, newRaw)` 回填占位符/空值密钥；若切换了执行器类型，直接使用 `newRaw`（不跨类型继承）；
     - 若未传 `executor_config` 但切换了 `execute_type`（例如从 `http` 切到 `aliyun_fc` 而未传新配置）：对 `newRaw = ""` 走 `VerifyConfig("")`（对需要配置的执行器会直接校验失败报错，避免切换到半成品配置）；
     - 调用 `driver.VerifyConfig(merged)`；失败直接返回 `ErrJobValidate`（不改库）；
     - 加密落盘：`sealed, err := s.executors.SealConfig(merged)`，写入 `fields["executor_config"] = sealed`。
  4. 执行 `UpdateInApp` 落库并唤醒调度器。

---

## 9. 前端管理台设计（`web/`）

### 9.1 依赖与 API 层
- 在 `web/package.json` 新增轻量纯 JS 库 **`json5`**（仅几十 KB，不引入 Monaco 等兆级代码编辑器，保持 `//go:embed` 单二进制轻巧）。
- `web/src/types.ts` 新增 `ExecutorMeta` 接口，并在 `JobView` / `JobCreateValues` / `JobUpdateValues` 补充 `executor_config?: string`。
- `web/src/api.ts` 新增 `api.executors.list(): Promise<ExecutorMeta[]>`（请求 `GET /api/executors`）。

### 9.2 任务表单改造（[JobModal.tsx](file:///E:/projects/task-schedule/web/src/components/JobModal.tsx) & [JobsView.tsx](file:///E:/projects/task-schedule/web/src/components/JobsView.tsx)）
- **加载时机**：在 `JobsView`（或打开 `JobModal` 时）请求并缓存 `GET /api/executors` 列表。
- **执行器选择下拉框（`execute_type`）**：
  - 展示所有后端注册的执行器（`display_name` + `description` 提示）。
  - 切换 `execute_type` 时的回填策略：
    - **新建模式**：直接将 `executor_config` 自动回填为目标执行器声明的 `config_template`；
    - **编辑模式**：维护各 `execute_type` 的草稿/初始值映射；切换到未编辑过的新执行器时回填其 `config_template`，切回原执行器时恢复原编辑内容（避免误切换丢失原配置）。
- **JSON5 执行器配置编辑器**：
  - 当所选执行器 `config_required === true` 或 `executor_config` 非空时展示（或始终展示并在 `config_required === false` 时可折叠/简洁呈现，推荐：仅当 `config_required` 为 `true` 或用户显式展开时展示编辑框，避免 `http` 老用户表单冗长；同时切换选到 `aliyun_fc` 立即展开并回填模板）。
  - 采用等宽字体多行文本框（`Input.TextArea` monospace，支持 `rows={12}` 及等宽高亮边框）+ Form 实时校验器：调用 `JSON5.parse(val)` 检查语法，有语法错误时即时提示具体行列错误；
  - 右上角提供「重置为默认模板」按钮（二次确认或当框内未修改时直接覆盖）；
  - 编辑框下方提示：`支持 JSON5（// 注释、单引号、尾逗号）。保存时由服务端校验；脱敏字段保持 "******" 或留空即保留原值`。
- **关联字段联动**：当 `execute_type !== 'http'` 时，「标签（worker 匹配）」字段标注提示或隐藏（因非心跳执行器不走 `workerreg` tag 选址）。

### 9.3 列表与详情展示（[JobsView.tsx](file:///E:/projects/task-schedule/web/src/components/JobsView.tsx) & [JobDetailDrawer.tsx](file:///E:/projects/task-schedule/web/src/components/JobDetailDrawer.tsx)）
- **任务列表**：在任务名称/调度列增加执行器 Tag（如 `HTTP` / `阿里云 FC`）。
- **任务详情抽屉**：新增「执行器类型」与「执行器配置（JSON5）」只读等宽代码块（服务端返回已脱敏版本，`"access_key_secret": "******"`）。

---

## 10. 测试与验证策略

1. **`internal/json5util` 单元测试**：
   - 单行/多行注释、单引号、合法转义、无引号 key、尾逗号解析；非法 JSON5（未闭合注释/引号、孤立符号）报错；
   - `ReplaceTopLevelStringField` 对嵌套同名 key 不误改、不存在 key 返回 `found=false`、替换后**原有注释/空行/缩进字节级完全保留**。
2. **`internal/secretbox` 单元测试**：
   - AES-256-GCM 加密与解密往返一致性、同明文不同随机 nonce；
   - 未配密钥兼容明文读取、密文缺少密钥或密钥错误明确报错。
3. **`internal/executor/aliyunfc` 单元测试**：
   - `VerifyConfig` 全分支（缺必填、非法 URL、非法 `auth_type`、非法 `task_id_prefix`、越界 `poll_interval_sec`/`dispatch_timeout_sec`、保留 `trigger_headers` 拦截、未知字段拦截）；
   - `MergeSecrets` + `SanitizeConfig`（保留注释、`""` / `"******"` 继承旧密钥、新密钥覆盖、脱敏替换）；
   - `ACS3-HMAC-SHA256` 签名器固定输入向量测试（验证 `CanonicalRequest`、`SignedHeaders`、`Authorization` 格式精确匹配阿里云 V3 规范）；
   - `httptest.Server` 模拟 FC 3.0 HTTP 触发器（验证 `x-fc-invocation-type: Async`、`x-fc-async-task-id`、`PowerJobRunReq` 载荷、`202` 成功、`409/500` 失败、`function` 模式签名头）；
   - `GetAsyncTask` 状态映射（`Running`→`ProbeAlive`、`Failed`→`ProbeFailed`、`Stopped`→`ProbeStopped`、`Succeeded` 15s 内→`ProbeAlive`、超 15s→`ProbeFailed`、404 60s 内→`ProbeUnknown`、超 60s→`ProbeFailed`、5xx→`ProbeUnknown`、节流间隔生效）；
   - `StopAsyncTask`（200 正常停止、404 幂等成功）。
4. **`internal/dispatch` 集成测试**：
   - 非心跳执行器不写 `workerreg.inflight`、不因 `reg.IsOnline == false` 误杀、按 `ProbeFailed`/`ProbeStopped`/`TimeoutSec` 正确推进状态并触发重试/调 `Stop`；
   - `RecoverStaleActive`：模拟 `http` 与 `aliyun_fc` 混存的活跃实例，重启后 `http` 超 `grace` 失败转移、`aliyun_fc` 保留并重建并发槽。
5. **`internal/repository` 迁移测试**：
   - `0003_job_executor_config.sql` 通过 `TestSchemaParitySQLite`、`TestSchemaParityMySQL` 与 `TestMigrateAdoptsExistingLib` 验证。
6. **`internal/protocol/own` API 测试**：
   - `GET /api/executors` 权限（admin/app 可读，未登录 401）；
   - `POST/PUT/GET /api/apps/:appId/jobs` 创建校验失败返 400、查询返回脱敏 `"******"`、更新留 `"******"` 不丢失真实密钥、切换执行器不跨类型继承密钥。
7. **全量验证门槛**：
   - `go build -buildvcs=false ./...`、`go vet -buildvcs=false ./...`、`go test -buildvcs=false ./...`
   - `cd web && npm run build`（`tsc -b && vite build`）

---

## 11. 留给实现阶段决定的细节（What's Left to the Builder）

以下工程细节无需变更设计边界，交由实现者在编码阶段结合代码风格直接确定：
- `aliyunfc` 内部 `probeCache` 过期清理频率与上限阈值（如按 Reaper 轮次或条目数惰性清理）；
- 异步 `driver.Stop` 调用的 HTTP Client 连接池/Transport 复用参数及与主调度关闭预算（`shutdownTimeout`）的协同；
- 前端 `JobModal` 中 JSON5 编辑器的具体样式细节（如行高、折叠交互、错误提示文案与详情抽屉代码块样式）；
- `HTTPDriver` 与 `dispatch.Executor` 的包组织方式（保留 `dispatch.Executor` 作为 `HTTPDriver` 底层或迁移进 `internal/executor/httpexec`）。
