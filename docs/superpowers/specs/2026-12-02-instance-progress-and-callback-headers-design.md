# 任务实例进度、Callback 自定义 Headers 与 Root 实例查询设计

**日期**：2026-12-02  
**范围**：后端（数据库迁移、领域模型、仓储、调度与回调引擎、PowerJob 协议 `/server/*` & `/openApi/*`、自有协议 `/api/*` & `/worker/*`）、Web 管理台、API 文档

---

## 1. 背景与目标

### 业务背景（Why）
当前系统主要用于长周期的文件处理任务。如果不具备实例进度上报和可携带认证头的回调推送能力，worker 就必须直接与多个业务服务交互，带来令牌分发、鉴权耦合、多接口对接等维护负担。

引入本能力后，交互边界收口为：
- **Worker ↔ 业务服务**：仅保留文件上传/下载（预签名地址/临时令牌）。
- **Worker ↔ tp-job**：通过 PowerJob 协议上报执行状态、实时进度以及需要传回业务系统的中间/最终数据。
- **tp-job → 业务服务**：通过 Callback 异步推送状态变更和关键进度节点，并自动附带任务默认或本次触发指定的认证/业务 Headers。
- **业务服务 → tp-job**：可通过单个 `instanceId` 或逻辑触发键 `rootInstanceId` 查询实例状态与进度（按 `rootInstanceId` 查询时自动定位重试链中最新的实例）。

### 目标
1. 任务实例支持进度（`progress` `0~100` 浮点数，最多保留 3 位小数，如 `12.345`）及进度说明/中间数据（`progress_message`）。
2. Worker 支持上报任务实例进度，默认仅更新进度不触发回调；支持通过开关按需在关键节点主动触发一次 `event_status: "progress"` 回调推送。
3. Callback 支持携带自定义 HTTP Headers：支持**任务级默认 Headers** + **单次触发实例级覆盖 Headers**（重试链自动继承），且实例级动态回调头不泄露给 Worker。
4. 实例查询返回进度信息，并同时支持按单个 `instanceId` 和按 `rootInstanceId` 查询（传 `rootInstanceId` 时返回该重试链中最新的实例）。
5. **协议优先级**：以 PowerJob 兼容协议（`/server/*`、`/openApi/*`）为一等公民优先完整覆盖；管理端 REST（`/api/*`）、Web 控制台与简化 worker 协议（`/worker/*`）复用同一领域服务同步支持。

### 非目标与反目标
- **非目标**：
  - 不做服务端进度推送节流/合并队列（由 worker 通过 `notifyCallback` 自行控制关键节点推送频率）。
  - 不修改现有 `CallbackPump` 的重试/退避/清理策略。
  - 不改变现有 9 态状态机定义（`progress` 是事件类型，不是新的实例状态）。
- **反目标**：
  - **禁止把实例级 `callbackHeaders` 泄露给 Worker**：动态回调令牌属于业务系统回调鉴权信息，派发给 worker 时严禁透传。
  - **禁止破坏既有 PowerJob 客户端兼容**：所有新增字段/参数均为可选，既有请求形状与响应行为保持 100% 向后兼容。
  - **禁止破坏 SQLite / MySQL 双驱动迁移一致性**。

---

## 2. 方案对比与选型

| 维度 | 方案一（已选定）：独立进度接口 + 实例回调头隔离存储 | 方案二（已放弃）：复用状态接口 + `instanceParams` 透传回调头 |
|---|---|---|
| 实例级回调头存储 | `job_instance` 新增独立 `callback_headers` 列，触发接口支持独立参数传入，也兼容从 `instanceParams` 提取并剥离 | 塞在 `instanceParams` JSON 中，回调时实时解析 |
| 安全性与解耦 | 回调鉴权头不会发给 worker，契合“worker 与业务鉴权解耦”初衷 | `instanceParams` 会原样发给 worker，导致业务回调令牌泄露给 worker |
| 进度上报接口 | 新增 `/server/reportInstanceProgress`（及 `/worker/instances/:iid/progress`），同时 `reportInstanceStatus` 兼容可选进度字段 | 全部塞进 `reportInstanceStatus`，与同状态短路、状态流转耦合 |
| 变更成本 | 多 1 列、1 个新上报接口，但边界清晰、易维护 | 列和接口略少，但安全与状态语义存在隐患 |

---

## 3. 数据模型与数据库迁移

### 3.1 `domain.JobOptions`（复用现有 `job.options` JSON 列，无表结构变更）
在 [internal/domain/job.go](file:///E:/projects/task-schedule/internal/domain/job.go) 的 `JobOptions` 中新增：
```go
type JobOptions struct {
    RetryJitter        string            `json:"retry_jitter,omitempty"`
    RetryMaxBackoffSec int               `json:"retry_max_backoff_sec,omitempty"`
    CallbackHeaders    map[string]string `json:"callback_headers,omitempty"` // 任务级默认回调 HTTP Headers
}
```
- 不给 `job` 表加新列，与 `retry_jitter` / `retry_max_backoff_sec` 保持一致的扩展方式。
- `JobService.Update` 中把 `callback_headers` 与重试选项统一归入 `options` JSON 合并逻辑（合并后删除临时 key `callback_headers`，支持传空 map `{}` 清空默认值）。

### 3.2 `domain.Instance`（`job_instance` 表新增 3 列，追加在结构体和表末尾）
在 [internal/domain/instance.go](file:///E:/projects/task-schedule/internal/domain/instance.go) 的 `Instance` 末尾新增：
```go
Progress        float64 `gorm:"default:0" json:"progress"`
ProgressMessage string  `gorm:"type:text" json:"progress_message,omitempty"`
CallbackHeaders string  `gorm:"type:text" json:"-"` // JSON map[string]string; 实例级回调头覆盖, 永不序列化外泄
```
- `Progress` 取值范围 `0~100`（`float64`），服务端统一校验非 `NaN`/`Inf` 且 `0 <= progress <= 100`，并四舍五入归一化到最多 3 位小数（`math.Round(v*1000) / 1000`），精度与 `0~1` 保留 5 位小数一致（十万分之一），且无 `0.5` vs `50` 歧义、前端进度条可直接使用。
- 新增辅助方法 `ins.ParseCallbackHeaders() map[string]string`（空/非法兜底 nil）。
- **重试继承**：`Scheduler.retryInstance` 创建重试子实例时，复制 `CallbackHeaders: orig.CallbackHeaders`；新实例的 `Progress` 为 `0`、`ProgressMessage` 为 `""`。
- **不透传给 Worker**：`dispatch.Executor` 构造 `PowerJobRunReq` 与 `domain.DispatchBody` 时不包含 `CallbackHeaders`。

### 3.3 `domain.Callback`（`instance_callback` 表新增 1 列，追加在结构体和表末尾）
在 [internal/domain/callback.go](file:///E:/projects/task-schedule/internal/domain/callback.go) 的 `Callback` 末尾新增：
```go
Headers string `gorm:"type:text" json:"-"` // JSON map[string]string; 事件瞬间合并后的回调头快照
```

### 3.4 Goose 增量迁移（SQLite + MySQL）
保持 `0001_init.sql` 历史基线不变，新增 `0002_instance_progress_and_callback_headers.sql`：

- **SQLite** (`internal/repository/migrations/sqlite/0002_instance_progress_and_callback_headers.sql`)：
  ```sql
  -- +goose Up
  ALTER TABLE `job_instance` ADD COLUMN `progress` real DEFAULT 0;
  ALTER TABLE `job_instance` ADD COLUMN `progress_message` text;
  ALTER TABLE `job_instance` ADD COLUMN `callback_headers` text;
  ALTER TABLE `instance_callback` ADD COLUMN `headers` text;
  ```
- **MySQL** (`internal/repository/migrations/mysql/0002_instance_progress_and_callback_headers.sql`)：
  ```sql
  -- +goose Up
  ALTER TABLE `job_instance`
    ADD COLUMN `progress` double DEFAULT 0,
    ADD COLUMN `progress_message` text,
    ADD COLUMN `callback_headers` text;
  ALTER TABLE `instance_callback`
    ADD COLUMN `headers` text;
  ```
- **迁移测试适配**：
  - `internal/repository/migrate_test.go` 当前 `TestSchemaParitySQLite` 使用 `sqlite_master` 原文逐字比对 `AutoMigrate` 与 `migrateUp`（SQLite `ALTER TABLE` 改写建表 SQL 的空格/引号风格与 `CREATE TABLE` 存在文本格式差异），且 `TestMigrateAdoptsExistingLib` 用最新结构体 `AutoMigrate` 模拟旧库。
  - 本次需把 SQLite parity 守门改为与 `migrate_mysql_test.go` 同构的**语义比对**（比对每张表的 `PRAGMA table_info` 列序/类型/非空/默认值及所有索引定义），并在 `TestMigrateAdoptsExistingLib` 中使用 `0001` 旧库建表后再执行 `migrateUp` 验证老库升级到 `0002` 不丢数据且结构完全对齐。MySQL 侧 `TestSchemaParityMySQL` 已经基于 `information_schema` 比对列序/类型/默认值，追加列到结构体末尾即可直接通过。

---

## 4. Callback Headers 校验、合并与投递规则

### 4.1 校验规则（`domain.ValidateCallbackHeaders`）
在任务创建/更新及实例触发入口统一校验：
- 最多允许 **32** 个 Header，序列化 JSON 后总长度不超过 **16KB**。
- Header 名：trim 后不能为空，仅允许合法 HTTP token 字符（符合 RFC 7230 token 集合，无空格、冒号、控制字符、`\r`/`\n`）。
- 禁止设置的保留/传输头（大小写不敏感匹配）：`Host`、`Content-Length`、`Transfer-Encoding`、`Connection`、`Content-Type`、`X-TaskSchedule-Event-ID`。
- Header 值：禁止包含 `\r` 或 `\n`（防 CRLF 注入）。
- **任务级（Job）**：value 为空字符串视为非法（或忽略；建议直接校验非空，避免配置无效空头）。
- **实例级（Trigger 覆盖）**：允许 value 为空字符串 `""`，语义为**删除/抑制**任务级同名的默认 Header（大小写不敏感）。

### 4.2 合并与快照规则（`dispatch.BuildCallback`）
- 以 `http.CanonicalHeaderKey` 归一化 key，先加载 `job.ParseOptions().CallbackHeaders`，再叠加 `ins.ParseCallbackHeaders()`：
  - 实例级 key 的 value 非空 → 覆盖/新增；
  - 实例级 key 的 value 为 `""` → 从合并结果中删除该 key。
- 合并结果非空时序列化 JSON 存入 `domain.Callback.Headers`；为空存 `""`。

### 4.3 投递规则（`CallbackPump.send`）
- 解析 `cb.Headers` JSON（若非空），逐项调用 `req.Header.Set(k, v)`（对非法/损坏 JSON 记录 warn 日志并跳过自定义头，不阻断投递）。
- 在应用自定义头之后，始终显式设置系统头：
  - `req.Header.Set("Content-Type", "application/json")`
  - `req.Header.Set("X-TaskSchedule-Event-ID", fmt.Sprintf("cb-%d", cb.ID))`
- 保证系统头永远不被覆盖。

### 4.4 Callback Payload 扩展
`callbackPayload` 保持现有顶层结构不变，仅在 `instanceSnapshot` 中新增字段：
```go
type instanceSnapshot struct {
    ID              int64      `json:"id"`
    JobID           int64      `json:"job_id"`
    AppID           int64      `json:"app_id"`
    RootInstanceID  int64      `json:"root_instance_id,omitempty"`
    TriggerType     string     `json:"trigger_type,omitempty"`
    RetryIndex      int        `json:"retry_index,omitempty"`
    Status          string     `json:"status"`           // 实例真实状态; event_status="progress" 时保持 ins.Status(如 "running")
    Progress        float64    `json:"progress"`         // 0~100(最多 3 位小数), 不加 omitempty, 始终输出
    ProgressMessage string     `json:"progress_message,omitempty"`
    WorkerAddress   string     `json:"worker_address,omitempty"`
    Result          string     `json:"result,omitempty"`
    TriggerTime     time.Time  `json:"trigger_time"`
    StartTime       *time.Time `json:"start_time,omitempty"`
    EndTime         *time.Time `json:"end_time,omitempty"`
    DurationMS      int64      `json:"duration_ms,omitempty"`
}
```
- **关键区分**：
  - 状态变更回调：`event_status` 为新状态（如 `"running"` / `"success"` / `"failed"`），`instance.status` 与之相同。
  - 进度主动推送回调：`event_status` 为 `"progress"`，`instance.status` 为实例当前的真实状态（如 `"running"`），避免下游把 `"progress"` 误当成实例状态机状态。

---

## 5. 核心领域行为设计

### 5.1 进度上报（`dservice.InstanceService.ReportProgress`）
```go
type ProgressUpdate struct {
    Progress        float64
    ProgressMessage *string // nil=保持原值; 非nil=覆盖
    Result          *string // nil=保持原值; 非nil=覆盖(便于 worker 在进度事件中附带业务数据)
    NotifyCallback  bool    // true=同事务写入 event_status="progress" 回调; 默认 false
}
```
- 校验：`!math.IsNaN(Progress) && !math.IsInf(Progress, 0) && 0 <= Progress <= 100`，否则返回 `ErrInstanceValidate`；入库前按 `math.Round(Progress*1000) / 1000` 归一化为最多 3 位小数。
- 实例不存在时静默返回 `nil`（与 `ReportStatus` 语义一致；`/worker/*` 在 handler 层先 `Get` 校验归属，不存在返 404）。
- **终态守护**：仓储层 `UpdateProgressWithCallback` 执行：
  ```sql
  UPDATE job_instance SET progress = ?, [progress_message = ?,] [result = ?,] updated_at = ?
  WHERE id = ? AND status NOT IN (<terminal_statuses>)
  ```
  - 已终态时 `rows == 0`，不更新、不插回调。
  - 允许非单调覆盖（last-write-wins），不修改 `status` 字段。
- **回调构建**：仅当 `NotifyCallback == true` 且 `cbBuilder.Enabled()` 且当前实例非终态时，在事务外预查 `job`（遵循既有防连接池隔离/死锁约束），事务内 `rows > 0` 后重读 `latest` 行并构造 `event_status = "progress"` 的 `Callback` 写入 `instance_callback`。
- 不在每次进度上报写实例日志文件（避免高频进度造成日志膨胀；worker 如需落日志已有专门的 `reportLog` 接口）。

### 5.2 状态上报联动进度（`dservice.InstanceService.ReportStatusWithProgress`）
- 保留原 `ReportStatus(id, status, result)` 作为轻量包装（内部传 `progress=nil, progressMessage=nil`），避免破坏既有调用与单测。
- 新增 `ReportStatusWithProgress(id int64, status, result string, progress *float64, progressMessage *string) error`：
  - 若 `progress != nil`，校验非 `NaN`/`Inf` 且 `0..100` 并归一化为最多 3 位小数，连同状态写入。
  - 若 `status == domain.StatusSuccess` 且 `progress == nil`，自动写入 `progress = 100`。
  - 其他终态（`failed`/`timeout`/`stopped`/`canceled`/`skipped`）若未传 `progress`，保留最后一次上报的进度值不变。
  - 若 `progressMessage != nil`，一并更新 `progress_message`。

### 5.3 按 `rootInstanceId` 查询最新实例
- **仓储层**：
  - 新增 `InstanceStore.GetLatestByRoot(rootID int64) (*domain.Instance, error)`：
    ```sql
    SELECT * FROM job_instance
    WHERE id = ? OR root_instance_id = ?
    ORDER BY id DESC
    LIMIT 1
    ```
    - `rootID <= 0` 直接返回 `gorm.ErrRecordNotFound`。
    - 同时覆盖“尚未重试（仅首次实例 `id=R, root_instance_id=0`）”和“已重试多次（`root_instance_id=R`）”两种场景，按自增主键 `id DESC` 精确取最新。
  - 修复既有 `InstanceStore.List` 中 `f.RootID > 0` 的过滤条件：由 `root_instance_id = ?` 改为 `(id = ? OR root_instance_id = ?)`，使按 root 查列表也能包含链首实例本身。
- **服务层**：
  - `InstanceService.GetLatestByRoot(rootID int64) (*domain.Instance, error)`
  - `InstanceService.GetLatestByRootInApp(appID, rootID int64) (*domain.Instance, error)`（校验 `ins.AppID == appID`，越权返回 `ErrInstanceNotFound`）

---

## 6. 协议与接口设计

### 6.1 PowerJob Server 协议（`/server/*`，一等公民）

#### 1) 新增 `POST /server/reportInstanceProgress`
- 响应格式：`AskResponse`（始终 HTTP 200，与 `/server/reportInstanceStatus` 对齐）。
- 请求体 `ReportInstanceProgressReq`：
  ```json
  {
    "instanceId": 1001,
    "jobId": 10,
    "progress": 45.125,
    "progressMessage": "已上传分片 9/20",
    "result": "{\"uploadedChunks\":9,\"totalChunks\":20}",
    "notifyCallback": true
  }
  ```
  - `instanceId`：`wire.FlexInt64`（兼容数字和字符串；`<=0` 静默忽略返 `AskSucceedNil()`，对齐 `reportInstanceStatus`）。
  - `jobId`：`wire.FlexInt64`（可选）。
  - `progress`：`*float64`（必填，须在 `0..100` 且非 `NaN`/`Inf`，服务端归一化至最多 3 位小数；缺失或越界返回 `AskFailed(...)`）。
  - `progressMessage`：`*string`（可选，不传不覆盖）。
  - `result`：`*string`（可选，不传不覆盖）。
  - `notifyCallback`：`bool`（可选，默认 `false`）。

#### 2) 扩展 `POST /server/reportInstanceStatus`
- `ReportInstanceStatusReq` 增加可选字段：
  - `progress`：`*float64`（可选，传了则校验 `0..100` 并归一化至最多 3 位小数，越界返 `AskFailed`）
  - `progressMessage`：`*string`（可选）
- 向后兼容：不传这两个字段时行为与改造前完全一致（仅在 `instanceStatus=5(success)` 时自动补 `progress=100`）。

### 6.2 PowerJob OpenAPI 协议（`/openApi/*`，一等公民）

#### 1) 扩展 `POST /openApi/saveJob` & `JobInfoDTO`
- `SaveJobReq` 增加可选字段：
  - `callbackUrl`：`*string`（更新时传 `""` 可清空）
  - `callbackHeaders`：`*map[string]string`（`nil`=不修改，`{}`=清空；校验规则见 §4.1）
- `JobInfoDTO` 增加：
  - `callbackUrl`：`string` (`omitempty`)
  - `callbackHeaders`：`map[string]string` (`omitempty`)
- `exportJob` 同步输出 `callbackUrl`、`callbackHeaders`（非空时）。

#### 2) 扩展 `POST /openApi/runJob` 与 `POST /openApi/runJob2`（实例级回调头覆盖）
- **`runJob`（form）**：
  - 新增可选 form 参数 `callbackHeaders`（JSON 对象字符串，如 `{"X-Trace-Id":"abc","Authorization":"Bearer xxx"}`）。
- **`runJob2`（JSON `RunJobReq`）**：
  - 新增可选顶层字段 `callbackHeaders`：`map[string]string`。
- **兼容回退与安全剥离**：
  - 若 `instanceParams` 是 JSON 对象且包含 `"callbackHeaders"` 对象字段：提取该 map 并**从 `instanceParams` 中删除 `"callbackHeaders"` 键**后再落库 `JobInstanceParams`，避免业务回调令牌随 `instanceParams` 派发给 worker。
  - 若顶层参数和 `instanceParams` 同时提供了 `callbackHeaders`：先取 `instanceParams` 中的，再用顶层参数覆盖合并（顶层优先级更高）。
  - 校验失败（格式非合法 JSON 对象、Header 校验不通过）直接返回 `ResultFail` / `PowerResultFail`，不创建实例。
- `JobService.TriggerReturnInstance` / `Scheduler.SubmitManualDelayed` 新增支持透传实例级 `callbackHeaders`（可新增结构体参数或扩展方法，保持原 `Trigger` 兼容）。

#### 3) 扩展 `POST /openApi/fetchInstanceInfo` 与 `POST /openApi/fetchInstanceStatus`
- 请求参数（form/query）：支持 `instanceId` **或** `rootInstanceId`（以及可选 `appId` 归属校验）。
  - 两者都未传或均 `<=0`：返回 `ResultFail("instanceId 或 rootInstanceId 必填")`。
  - 两者同时传入（均 `>0`）：返回 `ResultFail("instanceId 与 rootInstanceId 请二选一")`。
  - 传 `instanceId`：查单个实例（原行为）。
  - 传 `rootInstanceId`：调用 `GetLatestByRoot(rootInstanceId)` 查该重试链最新实例（并按 `appId` 做归属校验）。
- `InstanceInfoDTO` 新增字段：
  ```go
  RootInstanceID  int64   `json:"rootInstanceId,omitempty"` // 始终输出 domain.RootOf(ins), 与 callback payload 对齐
  Progress        float64 `json:"progress"`                 // 0~100(最多 3 位小数), 始终输出
  ProgressMessage string  `json:"progressMessage,omitempty"`
  ```

#### 4) 扩展 `POST /openApi/queryInstance`
- `InstancePageQuery` 新增字段：
  - `rootInstanceIdEq`：`*int64`
  - `latestOnly`：`bool`（仅与 `rootInstanceIdEq` 搭配生效：为 `true` 时只返回该 root 最新的一条实例，封装在 `PageResult` 中；为 `false` 时按分页返回整条重试链）。
- 当 `rootInstanceIdEq != nil` 且带了 `appId` 时，同样校验/过滤 `app_id`。

### 6.3 简化 Worker 协议（`/worker/*`）
- 新增 `POST /worker/instances/:iid/progress`：
  - 校验 `workerAddress` 与 `ins.WorkerAddress` 一致（403），实例不存在 404，参数/进度非法 400。
  - 请求体 `{workerAddress, progress(*float64), progressMessage(*string), result(*string), notifyCallback(bool)}`。
  - 响应 `{code: 0, msg: "ok", data: {ok: true}}`。
- `POST /worker/instances/:iid/status`：
  - `ReportStatusReq` 增加可选 `progress(*float64)`、`progressMessage(*string)`。

### 6.4 管理端 REST（`/api/*`）与 Web 控制台
- **Job 接口**：
  - `CreateJobReq` / `UpdateJobReq` / `JobView` 增加 `callback_headers`（`map[string]string` / `*map[string]string`）。
  - `POST /api/apps/:appId/jobs/:id/trigger`：保持兼容既有 query 参数（`priority`、`instance_params`），同时允许通过可选 JSON body 传 `{priority?, instance_params?, callback_headers?}`（无 body 时完全沿用 query）。
- **Instance 接口**：
  - `InstanceView` 增加 `progress`（`float64`，不加 `omitempty`）和 `progress_message`（`string`, `omitempty`）。
  - `GET /api/apps/:appId/instances` 增加可选 query 参数 `root_instance_id`（过滤整条链：`id = ? OR root_instance_id = ?`）。
  - `GET /api/apps/:appId/instances/:iid` 增加可选 query 参数 `by=root`：为 `root` 时按 `GetLatestByRootInApp(appId, iid)` 返回最新实例；否则按单实例 ID 查询。
- **Web 控制台**：
  - `JobModal`：支持编辑 `callback_headers`（键值对增删或 JSON 文本输入；具体组件形式交由实现者按 AntD 风格选取），并在 `JobsView.submit` 中补齐 `callback_url`、`callback_headers`、`description`、`retry_jitter`、`retry_max_backoff_sec` 的提交（顺带修复现有前端未提交 `callback_url` 的遗漏）。
  - `JobDetailDrawer`：展示 `callback_headers`（若存在）。
  - `InstancesView`：表格增加“进度”列（百分比进度条）并支持按 `root_instance_id` 筛选。
  - `InstanceDetailDrawer`：展示进度条与 `progress_message`。

---

## 7. 交由实现者决定的细节
- `JobModal` 中 `callback_headers` 的具体 UI 控件形态（AntD `Form.List` 键值对行 vs `TextArea` JSON 校验）。
- 内部方法拆分与辅助函数命名（如 `TriggerOptions` 结构体设计、header 校验与解析放 `domain` 还是独立小文件）。
- `examples/http-worker/main.go` 是否补充进度上报示例（推荐顺带补充一次 50% 进度上报演示）。
- 单元测试组织方式与覆盖细节（需覆盖：迁移与 schema parity、进度上报与终态守护、success 自动置 100、`notifyCallback` 开关、Job+Instance Header 合并与删除与保留头保护、`instanceParams` 提取剥离不泄露给 worker、`rootInstanceId` 首次/多次重试查最新、OpenAPI/own/worker 各端点及越权场景）。
