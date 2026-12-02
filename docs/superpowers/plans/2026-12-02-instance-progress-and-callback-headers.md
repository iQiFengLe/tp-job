# 任务实例进度、Callback 自定义 Headers 与 Root 实例查询实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 为任务实例增加 `0~100`（最多 3 位小数）进度与进度说明，支持 worker 上报进度（可选按需触发 `progress` 回调）、任务级默认 + 实例级覆盖的 Callback 自定义 HTTP Headers（重试链继承且不泄露给 worker），以及按单个 `instanceId` 或 `rootInstanceId`（查重试链最新）查询实例与进度；PowerJob 协议（`/server/*`、`/openApi/*`）优先完整覆盖，管理端 `/api/*`、Web 控制台与 `/worker/*` 同步补齐。

**Architecture:** 领域层集中校验/归一化进度与 Callback Headers 合并规则；Goose 增量迁移（`0002`）在 SQLite/MySQL 同步扩展 `job_instance`（`progress`、`progress_message`、`callback_headers`）与 `instance_callback`（`headers`），任务级默认头复用 `job.options` JSON；回调构建器在事件瞬间合并并快照 Headers（且 `progress` 事件保留 `instance.status` 为真实运行态）；调度器重试链复制 `CallbackHeaders` 并重置进度；各协议层薄适配调用统一的 `dservice` 与 `repository`。

**Tech Stack:** Go 1.24+, Gin, GORM (`glebarez/sqlite` + `gorm.io/driver/mysql`), Goose v3 migrations, React 18 + TypeScript + Ant Design 5 + Vite (`web/`).

**Spec:** [docs/superpowers/specs/2026-12-02-instance-progress-and-callback-headers-design.md](../specs/2026-12-02-instance-progress-and-callback-headers-design.md)

## Global Constraints

- `progress` 为 `float64`，合法区间 `[0, 100]`，拒绝 `NaN`/`Inf`，入库前按 `math.Round(v*1000)/1000` 归一化为最多 3 位小数（`-0` 归一为 `0`），所有实例/回调 JSON 视图始终输出 `"progress"`（不加 `omitempty`）。
- Callback Headers 校验上限：最多 32 个键、JSON 序列化总长 ≤ 16384 字节；Header 名须符合 RFC 7230 token，禁止 `Host`、`Content-Length`、`Transfer-Encoding`、`Connection`、`Content-Type`、`X-TaskSchedule-Event-ID`（大小写不敏感）；Header 值禁止 `\r`/`\n`；任务级禁止空值，实例级允许 `""` 表示删除/抑制任务级同名默认头。
- 实例级 `CallbackHeaders` 严禁暴露给 Worker（派发体不含该字段；若通过 `instanceParams` JSON 传入则提取并剥离）、严禁出现在 `callbackPayload` JSON 体及 `InstanceView`/`InstanceInfoDTO` 中。
- `0001_init.sql` 历史基线不可修改；新增列必须追加在结构体和表末尾以保证 MySQL `ORDINAL_POSITION` 与 GORM `AutoMigrate` 对齐。
- 不改变既有 9 态状态机；`event_status="progress"` 时 `callbackPayload.instance.status` 保持实例真实状态；终态守护拒绝迟到进度更新且不生成回调；`success` 终态未显式传进度时自动补 `100`，`failed`/`timeout` 保留最后进度。
- 既有 PowerJob 客户端完全向后兼容：所有新增字段/参数可选。

## Review Focus

1. **非 JSON / 畸形 `callbackHeaders` 输入**：`instanceParams` 为普通非 JSON 文本（如 `"file-123"`）时必须原样透传不报错；但若 form `callbackHeaders` 非法 JSON 或 `instanceParams` JSON 中 `"callbackHeaders"` 非对象/含非字符串值时，必须明确返回失败，不可静默丢弃头。（覆盖于 Task 5）
2. **大小写不敏感 Header 合并与空值抑制**：Job 配 `{"x-api-key":"def","X-Keep":"1"}`，实例配 `{"X-API-KEY":"dyn","x-keep":""}`，合并快照与实际 HTTP 请求必须只发送 `X-Api-Key: dyn`（无重复小写键）且彻底移除 `X-Keep`。（覆盖于 Task 1、Task 3）
3. **浮点边界与 JSON 零值输出**：`NaN`/`Inf`/`-0.001`/`100.001` 必须拒绝；`33.3336` 归一为 `33.334`；`-0.0` 归一为 `0`；`progress: 0` 在回调与查询 JSON 中必须显式输出 `"progress":0`。（覆盖于 Task 1、Task 5）
4. **`rootInstanceId` 全场景与越权防护**：首次实例未重试（`root_instance_id=0`）时查 `rootInstanceId=R` 必须返回 `R`；多次重试后必须返回最新子实例；同时传 `instanceId` 与 `rootInstanceId` 报错；跨 app 查询必须拒绝。（覆盖于 Task 2、Task 4、Task 5）
5. **`notifyCallback` 与终态守护交互**：运行中实例 `notifyCallback=true` 推送 `event_status="progress"` 且 `instance.status="running"`；已终态实例调用 `ReportProgress(notifyCallback=true)` 必须既不改进度也不插入回调记录。（覆盖于 Task 3、Task 4）

---

### Task 1: 领域模型与进度 / Callback Headers 校验合并工具

**Files:**
- Create: `internal/domain/progress_headers.go`
- Modify: `internal/domain/job.go:60-65`
- Modify: `internal/domain/instance.go:60-101`
- Modify: `internal/domain/callback.go:11-34`
- Test: `internal/domain/domain_test.go`

**Interfaces:**
- Consumes: 既有 `domain.Job`、`domain.JobOptions`、`domain.Instance`、`domain.Callback`
- Produces:
  - `const domain.CallbackEventProgress = "progress"`
  - `domain.NormalizeProgress(p float64) (float64, error)`
  - `domain.ValidateCallbackHeaders(h map[string]string, allowEmptyValue bool) (map[string]string, error)`（返回以 `http.CanonicalHeaderKey` 归一化的新 map；空 map 返回 `nil, nil`）
  - `domain.MergeCallbackHeaders(jobHeaders, instanceHeaders map[string]string) map[string]string`
  - `domain.EncodeCallbackHeaders(h map[string]string) string` / `domain.DecodeCallbackHeaders(raw string) map[string]string`
  - `domain.JobOptions.CallbackHeaders map[string]string`（json `"callback_headers,omitempty"`）
  - `domain.Instance.Progress float64` / `ProgressMessage string` / `CallbackHeaders string` + `(ins *Instance) ParseCallbackHeaders() map[string]string`
  - `domain.Callback.Headers string`

- [ ] **Step 1: 在 `internal/domain/domain_test.go` 编写失败测试**

在 `internal/domain/domain_test.go` 追加测试：
- `TestNormalizeProgress`：断言 `0 -> 0`、`100 -> 100`、`33.3336 -> 33.334`、`45.125 -> 45.125`、`math.Copysign(0, -1)` 归一为正 `0`（`!math.Signbit(got)`）；断言 `-0.001`、`100.001`、`math.NaN()`、`math.Inf(1)`、`math.Inf(-1)` 返回非 nil error。
- `TestValidateCallbackHeaders`：
  - 合法头 `{"x-api-key": "abc", "Authorization": "Bearer 1"}` 通过并归一化为 `X-Api-Key`、`Authorization`。
  - 任务级（`allowEmptyValue=false`）传 `{"X-Foo": ""}` 返回 error；实例级（`allowEmptyValue=true`）传 `{"X-Foo": ""}` 通过。
  - 拒绝空键、含空格/冒号/非 token 字符键、值含 `\r` 或 `\n`、保留头（`host`、`Content-Length`、`Transfer-Encoding`、`Connection`、`content-type`、`x-taskschedule-event-id`）、超过 32 个键、序列化超 16384 字节。
- `TestMergeAndCodecCallbackHeaders`：
  - `MergeCallbackHeaders(map[string]string{"x-api-key": "def", "X-Keep": "1", "X-Only-Job": "j"}, map[string]string{"X-API-KEY": "dyn", "x-keep": "", "X-Only-Ins": "i"})` 结果恰好为 `{"X-Api-Key": "dyn", "X-Only-Job": "j", "X-Only-Ins": "i"}`。
  - `EncodeCallbackHeaders` / `DecodeCallbackHeaders` 往返一致，空 map 编码为 `""`，非法 JSON 解码返回 `nil`。
  - `JobOptions{CallbackHeaders: ...}.JSON()` 与 `Job.ParseOptions()` 往返一致；`Instance.ParseCallbackHeaders()` 正常工作。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test ./internal/domain/... -v`
Expected: FAIL（`NormalizeProgress`、`ValidateCallbackHeaders` 等未定义）。

- [ ] **Step 3: 实现领域字段与 `internal/domain/progress_headers.go`**

1. 创建 `internal/domain/progress_headers.go`：
   - 定义 `CallbackEventProgress = "progress"`、上限常量 `MaxCallbackHeadersCount = 32`、`MaxCallbackHeadersBytes = 16 * 1024`。
   - `NormalizeProgress(p float64) (float64, error)`：检查 `math.IsNaN(p) || math.IsInf(p, 0) || p < 0 || p > 100`，通过后 `v := math.Round(p*1000) / 1000`，若 `v == 0 { v = 0 }` 消除 `-0`。
   - `ValidateCallbackHeaders(h map[string]string, allowEmptyValue bool) (map[string]string, error)`：校验条数 ≤ 32；对每个 key/value 做 RFC 7230 token 校验、大小写不敏感保留头拒绝（`Host`/`Content-Length`/`Transfer-Encoding`/`Connection`/`Content-Type`/`X-TaskSchedule-Event-ID`）、值不含 `\r`/`\n`、空值策略校验、以 `http.CanonicalHeaderKey` 归并写入结果 map（检测大小写不同重复键时后者或报错：直接按规范化键冲突返回 error 防歧义）、marshal 后校验长度 ≤ 16384 字节。
   - `MergeCallbackHeaders(jobHeaders, instanceHeaders map[string]string) map[string]string`：按 `http.CanonicalHeaderKey` 先拷贝 `jobHeaders`，再应用 `instanceHeaders`（value == `""` 则 `delete`，否则覆盖）。
   - `EncodeCallbackHeaders` / `DecodeCallbackHeaders`。
2. 修改 `internal/domain/job.go`：`JobOptions` 增加 `CallbackHeaders map[string]string`（`json:"callback_headers,omitempty"`）。
3. 修改 `internal/domain/instance.go`：`Instance` 结构体末尾追加 `Progress float64`（`gorm:"default:0" json:"progress"`）、`ProgressMessage string`（`gorm:"type:text" json:"progress_message,omitempty"`）、`CallbackHeaders string`（`gorm:"type:text" json:"-"`）；新增 `(ins *Instance) ParseCallbackHeaders() map[string]string`。
4. 修改 `internal/domain/callback.go`：`Callback` 结构体末尾追加 `Headers string`（`gorm:"type:text" json:"-"`）。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test ./internal/domain/... -v`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add docs/superpowers/specs/2026-12-02-instance-progress-and-callback-headers-design.md internal/domain/
git commit -m "feat(domain): add instance progress and callback headers models and validators"
```

---

### Task 2: 数据库迁移（SQLite + MySQL）与实例仓储扩展

**Files:**
- Create: `internal/repository/migrations/sqlite/0002_instance_progress_and_callback_headers.sql`
- Create: `internal/repository/migrations/mysql/0002_instance_progress_and_callback_headers.sql`
- Modify: `internal/repository/migrate_test.go`
- Modify: `internal/repository/instance.go:50-165,373-408`
- Test: `internal/repository/repository_test.go`

**Interfaces:**
- Consumes: Task 1 的 `domain.Instance`、`domain.Callback` 新字段
- Produces:
  - `(s InstanceStore) GetLatestByRoot(rootID int64) (*domain.Instance, error)`
  - `(s InstanceStore) List(f InstanceFilter)` 中 `f.RootID > 0` 按 `(id = ? OR root_instance_id = ?)` 过滤
  - `(s InstanceStore) UpdateProgressWithCallback(id int64, progress float64, progressMsg, result *string, build func(latest *domain.Instance) *domain.Callback) (int64, error)`
  - `(s InstanceStore) UpdateResultWithProgressAndCallback(id int64, status, result string, progress *float64, progressMsg *string, build func(latest *domain.Instance) *domain.Callback) (int64, error)`（原 `UpdateResultWithCallback` 保留并委托传 `nil, nil`）

- [ ] **Step 1: 编写失败测试（迁移与仓储）**

1. 在 `internal/repository/repository_test.go` 追加：
   - `TestInstanceGetLatestByRootAndListRoot`：创建根实例 `R`（`RootInstanceID=0`），先断言 `GetLatestByRoot(R.ID)` 返回 `R`、`List(RootID=R.ID)` 返回 `[R]`；再创建重试子实例 `R1`、`R2`（`RootInstanceID=R.ID`），断言 `GetLatestByRoot(R.ID)` 返回 `R2`、`List(RootID=R.ID)` 返回全部 3 条；`GetLatestByRoot(0)` 与不存在 ID 返回 `gorm.ErrRecordNotFound`。
   - `TestInstanceUpdateProgressWithCallback`：
     - 运行中实例调用 `UpdateProgressWithCallback(id, 42.5, ptr("step 1"), ptr("{\"k\":1}"), build)`：`rows == 1`，重查 `Progress == 42.5`、`ProgressMessage == "step 1"`、`Result == "{\"k\":1}"`，`instance_callback` 表新增 1 条记录；再调用一次传 `progressMsg=nil, result=nil`，断言 `Progress` 更新而 `ProgressMessage`/`Result` 保持原值。
     - 终态（`success`）实例调用 `UpdateProgressWithCallback`：`rows == 0`，进度不变、不新增回调记录。
   - `TestInstanceUpdateResultWithProgressAndCallback`：
     - 传入 `progress=ptr(88.125), progressMsg=ptr("almost")` 与 `status=running`：同事务写入状态与进度。
     - 传入 `status=success, progress=nil`（若由上层补 100 则 `progress=ptr(100)`，仓储层负责落库非 nil `progress`/`progressMsg` 字段）。
2. 检查现有 `internal/repository/migrate_test.go`：此时跑 `go test ./internal/repository/...` 会因为 `0001_init.sql` 尚未有 `0002` 而在 `TestSchemaParitySQLite` 失败。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test ./internal/repository/... -v`
Expected: FAIL（新方法未定义 + schema parity 漂移）。

- [ ] **Step 3: 添加 `0002` 迁移脚本、更新 `migrate_test.go` 并实现仓储方法**

1. 创建 `internal/repository/migrations/sqlite/0002_instance_progress_and_callback_headers.sql`：
   ```sql
   -- +goose Up
   ALTER TABLE `job_instance` ADD COLUMN `progress` real DEFAULT 0;
   ALTER TABLE `job_instance` ADD COLUMN `progress_message` text;
   ALTER TABLE `job_instance` ADD COLUMN `callback_headers` text;
   ALTER TABLE `instance_callback` ADD COLUMN `headers` text;
   ```
2. 创建 `internal/repository/migrations/mysql/0002_instance_progress_and_callback_headers.sql`：
   ```sql
   -- +goose Up
   ALTER TABLE `job_instance`
     ADD COLUMN `progress` double DEFAULT 0,
     ADD COLUMN `progress_message` text,
     ADD COLUMN `callback_headers` text;
   ALTER TABLE `instance_callback`
     ADD COLUMN `headers` text;
   ```
3. 更新 `internal/repository/migrate_test.go`：
   - 将 `dumpSchema` 改为与 `migrate_mysql_test.go` 同构的语义快照：对每张业务表查询 `PRAGMA table_info(<table>)`（按 `cid` 顺序输出 `col|table|name|type|notnull|dflt_value|pk`，对默认值的引号做规范化，如 `"queued"`/`'queued'` 统一）+ 全部索引的归一化 `sqlite_master` SQL。这样 `ALTER TABLE ADD COLUMN` 的格式差异不再误报，而任何列序/类型/默认值/索引漂移都会立刻红灯。
   - 更新 `TestMigrateAdoptsExistingLib`：用嵌入的 `migrations/sqlite/0001_init.sql`（去除 `-- +goose Up` 注释行）在空库建出“老版 AutoMigrate 表”并插入数据，再跑 `migrateUp(db)`，断言老数据不丢且最终语义 schema 与最新 `autoMigrateAll` 完全一致。
4. 修改 `internal/repository/instance.go`：
   - 新增 `GetLatestByRoot(rootID int64) (*domain.Instance, error)`：`rootID <= 0` 返回 `gorm.ErrRecordNotFound`；否则 `Where("id = ? OR root_instance_id = ?", rootID, rootID).Order("id DESC").First(&ins)`。
   - 修改 `List` 中 `if f.RootID > 0` 为 `q = q.Where("(id = ? OR root_instance_id = ?)", f.RootID, f.RootID)`。
   - 新增 `UpdateProgressWithCallback(id int64, progress float64, progressMsg, result *string, build func(latest *domain.Instance) *domain.Callback) (int64, error)`：事务内构造 `fields`（必含 `"progress": progress`，`progressMsg != nil` 写 `"progress_message"`，`result != nil` 写 `"result"`），执行 `Where("id = ? AND status NOT IN ?", id, domain.TerminalStatuses()).Updates(fields)`；`rows > 0 && build != nil` 时读 `latest` 调 `build(&latest)` 插入回调。
   - 新增 `UpdateResultWithProgressAndCallback(id int64, status, result string, progress *float64, progressMsg *string, build func(latest *domain.Instance) *domain.Callback) (int64, error)`：复用 `resultFields`，非 nil 时写入 `progress`/`progress_message`，其余同 `UpdateResultWithCallback`；原 `UpdateResultWithCallback` 直接调用该方法传 `nil, nil`。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test ./internal/repository/... -v`
Expected: PASS（含 `TestSchemaParitySQLite`、`TestMigrateIdempotent`、`TestMigrateAdoptsExistingLib` 与全部新单测）。

- [ ] **Step 5: 提交**

```bash
git add internal/repository/
git commit -m "feat(repository): add 0002 migration, root latest query, and progress updates"
```

---

### Task 3: Callback 快照、Headers 投递与 Scheduler 重试链继承

**Files:**
- Modify: `internal/dispatch/callback.go:55-123,311-333`
- Modify: `internal/dispatch/scheduler.go:415-448,1050-1065`
- Test: `internal/dispatch/callback_test.go`
- Test: `internal/dispatch/scheduler_test.go`

**Interfaces:**
- Consumes: Task 1 的 `domain.CallbackEventProgress`、`domain.MergeCallbackHeaders`、`domain.EncodeCallbackHeaders`、`domain.DecodeCallbackHeaders`、`ins.ParseCallbackHeaders()`
- Produces:
  - `dispatch.BuildCallback(ins *domain.Instance, job *domain.Job, eventStatus, callbackURL string) *domain.Callback`（含 `Progress`/`ProgressMessage`、区分 `progress` 事件与真实 `ins.Status`、合并快照 `Headers`）
  - `(s *Scheduler) SubmitManualWithOptions(job *domain.Job, priority int, instanceParams string, delay time.Duration, callbackHeaders string, source string) (int64, error)`（原 `SubmitManualDelayed` 保持签名不变，委托传 `""`）
  - 重试子实例继承 `CallbackHeaders`，重置 `Progress=0`、`ProgressMessage=""`

- [ ] **Step 1: 在 `internal/dispatch/callback_test.go` 和 `internal/dispatch/scheduler_test.go` 编写失败测试**

1. 在 `internal/dispatch/callback_test.go` 追加：
   - `TestBuildCallbackProgressAndHeadersSnapshot`：
     - `job` 配 `CallbackURL` + `Options` 含 `CallbackHeaders{"x-api-key": "def", "X-Keep": "1"}`；`ins` 为 `Status: "running", Progress: 45.125, ProgressMessage: "chunk 9/20", CallbackHeaders: "{\"X-API-KEY\":\"dyn\",\"x-keep\":\"\"}"`。
     - 调用 `BuildCallback(ins, job, domain.CallbackEventProgress, job.CallbackURL)`：
       - 反序列化 `cb.Payload`：断言 `event_status == "progress"`、`instance.status == "running"`、`instance.progress == 45.125`、`instance.progress_message == "chunk 9/20"`，且 JSON 原文不含 `callback_headers` / `"dyn"`。
       - 断言 `domain.DecodeCallbackHeaders(cb.Headers)` 等于 `{"X-Api-Key": "dyn"}`（无 `X-Keep`，无重复小写键）。
     - `Progress == 0` 时反序列化原始 `map[string]any`，断言 `instance` 对象显式存在 `"progress"` 键且值为 `0`。
   - `TestCallbackSendCustomHeadersAndSystemProtection`：
     - 启动 `httptest.NewServer` 捕获请求头。
     - `cb.Headers` 含 `{"X-Api-Key": "secret", "Content-Type": "text/plain", "X-TaskSchedule-Event-ID": "spoof"}`；执行 `p.send(ctx, cb)`：
       - 断言收到 `X-Api-Key == "secret"`、`Content-Type == "application/json"`、`X-TaskSchedule-Event-ID == "cb-99"`（系统头不被覆盖）。
     - `cb.Headers` 为损坏 JSON `"{bad"` 时仍能正常发出请求并返回 nil（不阻断投递）。
2. 在 `internal/dispatch/scheduler_test.go` 追加：
   - `TestSubmitManualWithOptionsAndRetryInheritsCallbackHeaders`：
     - 用 `SubmitManualWithOptions` 创建带 `callbackHeaders = "{\"X-Token\":\"t1\"}"` 的实例，推进失败并执行 `retryInstance`，断言重试子实例 `CallbackHeaders == "{\"X-Token\":\"t1\"}"`、`Progress == 0`、`ProgressMessage == ""`；且检查 `Executor.Send` 发给 worker 的 JSON 请求体不包含 `"t1"` 或 `"callbackHeaders"`。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test ./internal/dispatch/... -v`
Expected: FAIL（`SubmitManualWithOptions` 未定义、payload 缺 `progress`、headers 未发送）。

- [ ] **Step 3: 实现 Callback 与 Scheduler 变更**

1. 修改 `internal/dispatch/callback.go`：
   - `instanceSnapshot` 新增 `Progress float64`（`json:"progress"`）和 `ProgressMessage string`（`json:"progress_message,omitempty"`）。
   - `BuildCallback`：
     - 当 `eventStatus == domain.CallbackEventProgress` 时，`snapStatus = ins.Status`；否则 `snapStatus = eventStatus`。
     - `Progress: ins.Progress`, `ProgressMessage: ins.ProgressMessage`。
     - 计算 `merged := domain.MergeCallbackHeaders(job.ParseOptions().CallbackHeaders, ins.ParseCallbackHeaders())`，写入 `Headers: domain.EncodeCallbackHeaders(merged)`。
   - `CallbackPump.send`：
     - 若 `cb.Headers != ""`：尝试 `json.Unmarshal` 到 `map[string]string`（失败记 `p.log.Warn` 并继续），遍历设置 `req.Header.Set(k, v)`。
     - 之后再调用 `req.Header.Set("Content-Type", "application/json")` 与 `req.Header.Set("X-TaskSchedule-Event-ID", fmt.Sprintf("cb-%d", cb.ID))`。
2. 修改 `internal/dispatch/scheduler.go`：
   - 新增 `SubmitManualWithOptions(job *domain.Job, priority int, instanceParams string, delay time.Duration, callbackHeaders string, source string) (int64, error)`，在构造 `ins` 时赋值 `CallbackHeaders: callbackHeaders`（注意 `CREATE` 日志不输出 `callbackHeaders` 内容）。原 `SubmitManualDelayed` 直接调用 `SubmitManualWithOptions(..., "", source)`。
   - 修改 `retryInstance`：构造 `retryIns` 时复制 `CallbackHeaders: orig.CallbackHeaders`（`Progress`/`ProgressMessage` 保持零值）。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test ./internal/dispatch/... -v`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add internal/dispatch/
git commit -m "feat(dispatch): snapshot and send callback headers, carry progress, inherit headers on retry"
```

---

### Task 4: 领域服务层（`JobService` & `InstanceService`）

**Files:**
- Modify: `internal/dservice/job.go:72-188,290-308`
- Modify: `internal/dservice/instance.go:35-125,227-251`
- Test: `internal/dservice/dservice_test.go`

**Interfaces:**
- Consumes: Task 1 校验函数、Task 2 仓储方法、Task 3 `Scheduler.SubmitManualWithOptions`
- Produces:
  - `JobService.Create` / `Update` 校验并持久化 `CallbackHeaders`（`Update` 接收 `fields["callback_headers"]` 为 `map[string]string`，空 map 清空）
  - `(s *JobService) TriggerReturnInstanceWithHeaders(appID, id int64, priority int, instanceParams string, delayMS int64, callbackHeaders map[string]string, source string) (int64, error)`
  - `type dservice.ProgressUpdate struct { Progress float64; ProgressMessage *string; Result *string; NotifyCallback bool }`
  - `(s *InstanceService) ReportProgress(id int64, u ProgressUpdate) error`
  - `(s *InstanceService) ReportStatusWithProgress(id int64, status, result string, progress *float64, progressMsg *string) error`
  - `(s *InstanceService) GetLatestByRoot(rootID int64) (*domain.Instance, error)`
  - `(s *InstanceService) GetLatestByRootInApp(appID, rootID int64) (*domain.Instance, error)`

- [ ] **Step 1: 在 `internal/dservice/dservice_test.go` 编写失败测试**

追加测试：
- `TestJobCallbackHeadersCreateUpdateAndClear`：
  - 创建带合法 `CallbackHeaders` 的 job 成功并正确归一化存进 `Options`；创建带非法保留头（`Host`）或空值的 job 返回 `ErrJobValidate`。
  - `Update` 仅改 `callback_headers` 时保留原 `retry_jitter`；传入空 `map[string]string{}` 时清空 `callback_headers`；传入非法头返回 `ErrJobValidate`。
- `TestJobTriggerReturnInstanceWithHeaders`：
  - 传入 `{"X-Trace": "1", "X-Drop": ""}`（允许空值抑制）成功落库 `ins.CallbackHeaders`；传入非法头返回 `ErrJobValidate`。
- `TestInstanceReportProgressAndCallback`（使用 `dispatch.NewCallbackBuilder(true)`）：
  - `Progress` 越界（`-1`、`100.1`、`NaN`）返回 `ErrInstanceValidate`。
  - 运行中实例上报 `Progress: 33.3336, ProgressMessage: ptr("half"), NotifyCallback: false`：库内 `Progress == 33.334`、`ProgressMessage == "half"`，**不**产生 callback 记录。
  - 再次上报 `Progress: 66.5, Result: ptr("{\"part\":2}"), NotifyCallback: true`：库内更新且产生 1 条 `EventStatus == "progress"` 的 callback 记录（payload 中 `instance.status == "running"`、`instance.progress == 66.5`）。
  - 终态（`success`）实例上报 `Progress: 90, NotifyCallback: true`：静默返回 `nil`，进度不变且**不**新增 callback 记录。
- `TestInstanceReportStatusWithProgress`：
  - `ReportStatusWithProgress(id, StatusSuccess, "ok", nil, nil)` 自动置 `Progress == 100`。
  - 先报进度 `45.5`，再 `ReportStatusWithProgress(id, StatusFailed, "boom", nil, nil)` 保留 `Progress == 45.5`。
  - `ReportStatusWithProgress(id, StatusRunning, "", ptr(12.3456), ptr("init"))` 归一化写入 `12.346` 与 `"init"`。
- `TestInstanceGetLatestByRootInApp`：
  - 根实例与重试子实例同属 app 1：返回最新子实例；用 app 2 查返回 `ErrInstanceNotFound`。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test ./internal/dservice/... -v`
Expected: FAIL（`ProgressUpdate`、`ReportProgress`、`ReportStatusWithProgress`、`TriggerReturnInstanceWithHeaders`、`GetLatestByRootInApp` 未定义）。

- [ ] **Step 3: 实现 `internal/dservice/job.go` 和 `internal/dservice/instance.go`**

1. 修改 `internal/dservice/job.go`：
   - `validateJob`：解析 `opts := j.ParseOptions()`，若 `len(opts.CallbackHeaders) > 0`，调用 `domain.ValidateCallbackHeaders(opts.CallbackHeaders, false)` 并将归一化结果回写 `opts.CallbackHeaders` + `j.Options = opts.JSON()`。
   - 扩展 `hasOptionsChange(fields)`（覆盖 `retry_jitter`、`retry_max_backoff_sec`、`callback_headers`），在 `mergeJobOpts(cur, fields)` 中处理 `callback_headers`（`map[string]string`）：校验 `ValidateCallbackHeaders(hdrs, false)`，报错包装 `ErrJobValidate` 返回；空 map 置 `opts.CallbackHeaders = nil`；更新 `fields["options"] = opts.JSON()` 并删除临时 key `callback_headers`。
   - 新增 `TriggerReturnInstanceWithHeaders`：若 `len(callbackHeaders) > 0`，调用 `domain.ValidateCallbackHeaders(callbackHeaders, true)` 校验（失败包装 `ErrJobValidate`）并编码 JSON，调 `s.sch.SubmitManualWithOptions`。
2. 修改 `internal/dservice/instance.go`：
   - 定义 `ProgressUpdate` 结构体。
   - 新增 `ReportProgress(id int64, u ProgressUpdate) error`：调用 `domain.NormalizeProgress(u.Progress)`（失败返 `ErrInstanceValidate`）；查 `ins`（`ErrRecordNotFound` 静默返 `nil`）；仅当 `u.NotifyCallback && s.cbBuilder != nil && s.cbBuilder.Enabled() && !domain.StatusTerminal(ins.Status)` 时在事务外预查 `job` 并构造 `build` 闭包调用 `s.cbBuilder.Build(latest, job, domain.CallbackEventProgress)`；调用 `s.st.Instance.UpdateProgressWithCallback`。
   - 新增 `ReportStatusWithProgress(id int64, status, result string, progress *float64, progressMsg *string) error`：校验 `status`；若 `progress != nil` 调用 `domain.NormalizeProgress`；若 `status == domain.StatusSuccess && progress == nil` 设 `p := 100.0; progress = &p`；调用 `s.st.Instance.UpdateResultWithProgressAndCallback`；其余状态变迁日志与 `ReleaseInFlight` 逻辑与原 `ReportStatus` 一致。原 `ReportStatus` 改为调用 `ReportStatusWithProgress(id, status, result, nil, nil)`。
   - 新增 `GetLatestByRoot` 与 `GetLatestByRootInApp`。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test ./internal/dservice/... -v`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add internal/dservice/
git commit -m "feat(dservice): add progress reporting, callback headers validation, and root latest queries"
```

---

### Task 5: PowerJob 协议扩展（`/server/*` & `/openApi/*`）

**Files:**
- Modify: `internal/protocol/powerjob/wire.go:57-66`
- Modify: `internal/protocol/powerjob/handler.go:26-34,85-105`
- Modify: `internal/protocol/powerjob/openapi.go:77-210,265-305,346-359,437-575,640-719,793-865`
- Test: `internal/protocol/powerjob/handler_test.go`
- Test: `internal/protocol/powerjob/openapi_test.go`

**Interfaces:**
- Consumes: Task 4 的 `ReportProgress`、`ReportStatusWithProgress`、`GetLatestByRoot`、`TriggerReturnInstanceWithHeaders`、`JobService.Create`/`Update`
- Produces:
  - `POST /server/reportInstanceProgress`（`ReportInstanceProgressReq` -> `AskResponse`）
  - `POST /server/reportInstanceStatus` 兼容可选 `progress`、`progressMessage`
  - `POST /openApi/saveJob` / `fetchJob` / `exportJob` 支持 `callbackUrl`、`callbackHeaders`
  - `POST /openApi/runJob` / `runJob2` 支持顶层 `callbackHeaders` 及从 `instanceParams` JSON 提取并剥离 `callbackHeaders`
  - `POST /openApi/fetchInstanceInfo` / `fetchInstanceStatus` 支持二选一 `instanceId` / `rootInstanceId`；`InstanceInfoDTO` 输出 `rootInstanceId`、`progress`、`progressMessage`
  - `POST /openApi/queryInstance` 支持 `rootInstanceIdEq` + `latestOnly`

- [ ] **Step 1: 在 `internal/protocol/powerjob/handler_test.go` 和 `internal/protocol/powerjob/openapi_test.go` 编写失败测试**

1. 在 `internal/protocol/powerjob/handler_test.go` 追加：
   - `TestReportInstanceProgress`：
     - 正常上报 `{instanceId: "123", progress: 45.125, progressMessage: "chunk 9", result: "{\"ok\":1}", notifyCallback: true}`（启用 `NewCallbackBuilder(true)`）→ HTTP 200 `AskResponse{Success: true}`，库内 `Progress==45.125`、`ProgressMessage=="chunk 9"`、`Result=="{\"ok\":1}"`，写入 1 条 `progress` 回调。
     - 缺 `progress` 或越界（`101`、`-1`）→ `AskResponse{Success: false}`。
     - `instanceId <= 0` → 静默 `AskSucceedNil()`。
   - `TestReportInstanceStatusWithProgress`：
     - `instanceStatus=3(running)` 带 `progress: 20.5, progressMessage: "parsing"` 更新成功；`instanceStatus=5(success)` 不带 `progress` 自动置 `100`；非法 `progress` 返回 `AskFailed`。
2. 在 `internal/protocol/powerjob/openapi_test.go` 追加：
   - `TestOpenApiSaveAndFetchJobCallbackHeaders`：`saveJob` 创建含 `callbackUrl` + `callbackHeaders`，`fetchJob` / `exportJob` 能读出；`saveJob` 更新传空 `callbackHeaders: {}` 清空，不传 `callbackHeaders` 保持不变。
   - `TestOpenApiRunJobCallbackHeadersAndStripping`：
     - `runJob` 传 form `callbackHeaders={"X-Auth":"tok"}` + 普通非 JSON `instanceParams="file-123"` → 成功，`ins.JobInstanceParams == "file-123"`，`ins.ParseCallbackHeaders()["X-Auth"] == "tok"`。
     - `runJob2` 传 `instanceParams='{"fileId":9,"callbackHeaders":{"X-A":"from-param","X-B":"keep"}}'` + 顶层 `callbackHeaders={"X-A":"from-top"}` → 成功，`ins.JobInstanceParams` 仅剩 `{"fileId":9}`（已剥离 `callbackHeaders`），`ins.ParseCallbackHeaders()` 含 `X-A: from-top` 与 `X-B: keep`。
     - form `callbackHeaders="not-json"` 或 `instanceParams='{"callbackHeaders":"bad"}'` 或非法保留头 → 返回 `ResultFail` / `PowerResultFail`，不创建实例。
   - `TestOpenApiFetchInstanceBySingleAndRoot`：
     - 首次实例 `R` 未重试：`fetchInstanceInfo` 传 `rootInstanceId=R` 返回 `R`（`rootInstanceId == R`、`progress == 0` 且 JSON 含 `"progress":0`）；传 `instanceId=R` 返回 `R`。
     - 有重试子实例 `R1`（`progress=60.5, progressMessage="step2"`）：`fetchInstanceInfo` 传 `rootInstanceId=R` 返回 `R1`；`fetchInstanceStatus` 传 `rootInstanceId=R` 返回 `R1` 状态码；传 `instanceId=R` 仍返回 `R`。
     - 同时传 `instanceId` 和 `rootInstanceId` → 返回 `ResultFail`；都未传 → 返回 `ResultFail`；带不匹配 `appId` → 返回 `ResultFail("实例不属于该 app")`。
   - `TestOpenApiQueryInstanceRootAndLatestOnly`：
     - `rootInstanceIdEq: R, latestOnly: false` 返回整条链（含 `R` 与 `R1`）；`latestOnly: true` 仅返回最新 `[R1]`（`totalItems: 1`）。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test ./internal/protocol/powerjob/... -v`
Expected: FAIL（路由与 DTO 字段尚未实现）。

- [ ] **Step 3: 实现 PowerJob 协议扩展**

1. 修改 `internal/protocol/powerjob/wire.go`：
   - `ReportInstanceStatusReq` 新增 `Progress *float64`（`json:"progress,omitempty"`）、`ProgressMessage *string`（`json:"progressMessage,omitempty"`）。
   - 新增 `ReportInstanceProgressReq`：`InstanceID wire.FlexInt64`、`JobID wire.FlexInt64`、`Progress *float64`、`ProgressMessage *string`、`Result *string`、`NotifyCallback bool`。
2. 修改 `internal/protocol/powerjob/handler.go`：
   - `RegisterServer` 注册 `r.POST("/reportInstanceProgress", d.reportInstanceProgress)`。
   - 实现 `reportInstanceProgress`：JSON 绑定失败返 `AskFailed`；`req.Progress == nil` 返 `AskFailed("progress 不能为空")`；`int64(req.InstanceID) <= 0` 返 `AskSucceedNil()`；调 `d.Instances.ReportProgress`，若错误为 `ErrInstanceValidate` 返 `AskFailed(err.Error())`，其余返 `AskSucceedNil()`。
   - 更新 `reportInstanceStatus`：调用 `d.Instances.ReportStatusWithProgress`，若 `errors.Is(err, dservice.ErrInstanceValidate)` 返 `AskFailed(err.Error())`。
3. 修改 `internal/protocol/powerjob/openapi.go`：
   - `JobInfoDTO` 增加 `CallbackURL string`（`json:"callbackUrl,omitempty"`）、`CallbackHeaders map[string]string`（`json:"callbackHeaders,omitempty"`）；`jobToDTO` 与 `exportJob` 同步填充。
   - `SaveJobReq` 增加 `CallbackURL *string`（`json:"callbackUrl,omitempty"`）、`CallbackHeaders *map[string]string`（`json:"callbackHeaders,omitempty"`）；`saveJob` 创建与更新透传到 `domain.Job` / `fields`（注意更新路径在 `d.Jobs.Update` 里校验与合并）。
   - `RunJobReq` 增加 `CallbackHeaders map[string]string`（`json:"callbackHeaders,omitempty"`）。
   - 新增辅助函数 `extractAndMergeCallbackHeaders(instanceParams string, topLevel map[string]string) (cleanedParams string, merged map[string]string, err error)`：
     - 若 `instanceParams` 为 JSON 对象且含 `"callbackHeaders"` 键：校验其值为 `map[string]string`（非对象或值非字符串即报错），从 JSON 对象中删除 `"callbackHeaders"` 并重新序列化作为 `cleanedParams`（若不含该键或非 JSON 对象，原样返回 `instanceParams`）。
     - 合并提取出的 map 与 `topLevel`（`topLevel` 覆盖同键）。
   - 更新 `runJob`（解析可选 form `callbackHeaders` JSON 对象，格式错返回 `ResultFail`）和 `runJob2`，均经 `extractAndMergeCallbackHeaders` 后调 `d.Jobs.TriggerReturnInstanceWithHeaders`（使用 `cleanedParams`）。
   - `InstanceInfoDTO` 增加 `RootInstanceID int64`（`json:"rootInstanceId,omitempty"`）、`Progress float64`（`json:"progress"`）、`ProgressMessage string`（`json:"progressMessage,omitempty"`）；`instanceToDTO` 填 `RootInstanceID: domain.RootOf(ins)`、`Progress: ins.Progress`、`ProgressMessage: ins.ProgressMessage`。
   - 新增辅助函数 `(d OpenApiDeps) resolveInstance(c *gin.Context) (*domain.Instance, error)`：读 `instanceId` 与 `rootInstanceId`，二选一校验，分别走 `d.Instances.Get` / `d.Instances.GetLatestByRoot`，再用 `appIDFrom(c, nil)` 做归属校验；`fetchInstanceStatus` 与 `fetchInstanceInfo` 共用该函数。
   - `InstancePageQuery` 增加 `RootInstanceIDEq *int64`（`json:"rootInstanceIdEq,omitempty"`）与 `LatestOnly bool`（`json:"latestOnly,omitempty"`）；`queryInstance` 中处理 `RootInstanceIDEq != nil && LatestOnly` 分支（校验 `appId` 归属）与普通 `f.RootID = *q.RootInstanceIDEq` 分支。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test ./internal/protocol/powerjob/... -v`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add internal/protocol/powerjob/
git commit -m "feat(powerjob): add progress reporting, callback headers, and rootInstanceId latest query"
```

---

### Task 6: 简化 Worker（`/worker/*`）与管理端 REST（`/api/*`）协议补齐

**Files:**
- Modify: `internal/protocol/worker/dto.go:21-44`
- Modify: `internal/protocol/worker/handler.go:25-90`
- Modify: `internal/protocol/own/dto.go:40-170,235-360`
- Modify: `internal/protocol/own/handler.go:256-364`
- Test: `internal/protocol/worker/handler_test.go`
- Test: `internal/protocol/own/handler_test.go`

**Interfaces:**
- Consumes: Task 4 的 `dservice` 方法
- Produces:
  - `POST /worker/instances/:iid/progress` & `POST /worker/instances/:iid/status`（可选进度）
  - `/api/apps/:appId/jobs` 创建/更新/查询支持 `callback_headers`
  - `POST /api/apps/:appId/jobs/:id/trigger` 兼容 query + 可选 JSON body `{priority?, instance_params?, callback_headers?}`
  - `GET /api/apps/:appId/instances` 支持 `root_instance_id` 查询过滤；`GET /api/apps/:appId/instances/:iid` 支持 `?by=root`；`InstanceView` 包含 `progress`、`progress_message`

- [ ] **Step 1: 在 `internal/protocol/worker/handler_test.go` 和 `internal/protocol/own/handler_test.go` 编写失败测试**

1. 在 `internal/protocol/worker/handler_test.go` 追加：
   - `TestReportProgress`：合法 worker 上报 `progress: 55.25, progressMessage: "half", notifyCallback: false` 返回 200 并落库；worker 不一致返回 403；实例不存在返回 404；缺 `progress` 或越界返回 400。
   - `TestReportStatusWithProgress`：`reportStatus` 带 `progress` 更新成功；`success` 不带 `progress` 自动置 100。
2. 在 `internal/protocol/own/handler_test.go` 追加：
   - `TestJobCallbackHeadersCRUD`：`POST/GET/PUT /api/apps/:appId/jobs` 创建/回显/更新/清空 `callback_headers`，非法头返回 400。
   - `TestTriggerJobWithJSONBodyCallbackHeaders`：`POST /api/apps/:appId/jobs/:id/trigger` 传 JSON body `{priority: 3, instance_params: "p", callback_headers: {"X-Req": "1"}}` 成功落库且保留既有 query 触发兼容。
   - `TestInstancesQueryProgressAndByRoot`：
     - `GET /api/apps/:appId/instances/:rootId?by=root` 返回重试链最新实例含 `progress`、`progress_message`；跨 app 返回 404。
     - `GET /api/apps/:appId/instances?root_instance_id=<rootId>` 返回含根实例与子实例的整条链。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test ./internal/protocol/worker/... ./internal/protocol/own/... -v`
Expected: FAIL。

- [ ] **Step 3: 实现 `/worker/*` 与 `/api/*` 扩展**

1. 修改 `internal/protocol/worker/dto.go` 与 `handler.go`：
   - `ReportStatusReq` 新增 `Progress *float64`、`ProgressMessage *string`；`reportStatus` 改调 `ReportStatusWithProgress`。
   - 新增 `ReportProgressReq`：`WorkerAddress string`、`Progress *float64`、`ProgressMessage *string`、`Result *string`、`NotifyCallback bool`。
   - `Register` 挂载 `r.POST("/instances/:iid/progress", d.reportProgress)`：先 `Get(iid)`（404）、校验 `WorkerAddress`（403）、校验 `req.Progress != nil`（400）、调 `d.Instances.ReportProgress`（错误 400）。
2. 修改 `internal/protocol/own/dto.go` 与 `handler.go`：
   - `CreateJobReq` / `UpdateJobReq` / `JobView` 增加 `CallbackHeaders`（json `"callback_headers"`）；`JobToView`、`CreateJobReqToJob`、`UpdateJobReqToFields` 同步透传。
   - 新增 `TriggerJobReq`（`Priority *int`、`InstanceParams *string`、`CallbackHeaders map[string]string`）；`triggerJob` 在 `c.Request.ContentLength > 0` 时可选解析 JSON body（与 query 合并，body 优先），调 `TriggerReturnInstanceWithHeaders` 返回 `{id, instance_id, triggered: true, priority}`（保留既有 `id`/`triggered`/`priority` 键完全兼容）；错误处理区分 `ErrJobNotFound` → 404 与 `ErrJobValidate` → 400（不要把校验失败映射为 500）。
   - `InstanceView` 增加 `Progress float64`（`json:"progress"`）、`ProgressMessage string`（`json:"progress_message,omitempty"`）；`InstanceToView` 同步赋值。
   - `listInstances` 读取 `RootID: paramInt64Query(c, "root_instance_id")`。
   - `getInstance` 判断 `c.Query("by") == "root"` 时调用 `d.Instances.GetLatestByRootInApp`，否则继续调用 `GetInApp`。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test ./internal/protocol/worker/... ./internal/protocol/own/... -v`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add internal/protocol/worker/ internal/protocol/own/
git commit -m "feat(protocol): support progress reporting and callback headers on worker and own APIs"
```

---

### Task 7: Web 控制台前端适配（进度展示、Root 筛选与 Callback Headers 配置）

**Files:**
- Modify: `web/src/types.ts`
- Modify: `web/src/api.ts`
- Modify: `web/src/components/JobModal.tsx`
- Modify: `web/src/components/JobsView.tsx`
- Modify: `web/src/components/JobDetailDrawer.tsx`
- Modify: `web/src/components/InstancesView.tsx`
- Modify: `web/src/components/InstanceDetailDrawer.tsx`

**Interfaces:**
- Consumes: Task 6 的 `/api/*` JSON 契约（`JobView.callback_headers`、`InstanceView.progress`、`InstanceView.progress_message`、`GET /instances?root_instance_id=`、`GET /instances/:id?by=root`）
- Produces: 前端完整类型定义、任务回调头增删改查、实例进度条与按 `root_instance_id` 筛选

- [ ] **Step 1: 更新 `web/src/types.ts` 和 `web/src/api.ts`**

- `JobView`、`JobCreateValues` 增加 `description?: string`、`callback_headers?: Record<string, string>`。
- `InstanceView` 增加 `progress?: number`、`progress_message?: string`。
- `api.instances.list` 参数增加 `root_instance_id?: number`；`api.instances.get` 增加可选 `by?: 'root'`。

- [ ] **Step 2: 更新任务配置与详情组件（`JobModal.tsx`、`JobsView.tsx`、`JobDetailDrawer.tsx`）**

- `JobModal.tsx`：在 `callback_url` 下方增加 AntD `Form.List` 键值对编辑区 `callback_header_list`（`key` + `value` 动态增删行）。
- `JobsView.tsx`：
  - `openCreate` 初始化 `callback_header_list: []`；`openEdit` 将 `job.callback_headers` 转为 `[{ key, value }]` 回填。
  - `submit` 将 `callback_header_list` 整理为 `Record<string, string>`（空列表时在编辑态传 `{}` 以支持清空），并一并提交 `description`、`callback_url`、`callback_headers`、`retry_jitter`、`retry_max_backoff_sec`（修复原 `submit` 遗漏 `callback_url` 等字段的问题）。
- `JobDetailDrawer.tsx`：在“回调 URL”下新增“回调 Headers”项，逐行展示 `Key: Value`（无则显示 `-`）。

- [ ] **Step 3: 更新实例列表与详情组件（`InstancesView.tsx`、`InstanceDetailDrawer.tsx`）**

- `InstancesView.tsx`：
  - 筛选栏新增 `Root 实例 ID`（`InputNumber`）筛选，接入 `filters.root_instance_id` 并纳入 `useEffect` 依赖。
  - 表格新增“进度”列，使用 AntD `<Progress percent={record.progress ?? 0} size="small" />`（hover Tooltip 展示 `progress_message`）。
- `InstanceDetailDrawer.tsx`：在“状态”下新增“进度”（`<Progress percent={ins.progress ?? 0} />`）与“进度说明”（`ins.progress_message || '-'`）。

- [ ] **Step 4: 类型检查与前端构建验证**

Run: `npm --prefix web run build`
Expected: `tsc` 与 `vite build` 均退出码 0，无 TypeScript 报错。

- [ ] **Step 5: 提交**

```bash
git add web/src/
git commit -m "feat(web): display instance progress, root filter, and edit job callback headers"
```

---

### Task 8: API 文档、示例 Worker 更新与全量回归验证

**Files:**
- Modify: `docs/API.md`
- Modify: `examples/http-worker/main.go`

**Interfaces:**
- Consumes: Task 1–7 的最终端点与字段定义
- Produces: 准确的 API 参考文档与可运行进度上报示例

- [ ] **Step 1: 更新 `docs/API.md`**

补充并校对以下章节：
- PowerJob `/server/*`：新增 `POST /server/reportInstanceProgress`、更新 `POST /server/reportInstanceStatus` 可选 `progress`/`progressMessage`。
- PowerJob `/openApi/*`：更新 `saveJob` / `JobInfoDTO`（`callbackUrl`/`callbackHeaders`）、`runJob` / `runJob2`（`callbackHeaders` 与 `instanceParams` 自动剥离规则）、`fetchInstanceInfo` / `fetchInstanceStatus`（`instanceId` 与 `rootInstanceId` 二选一）、`queryInstance`（`rootInstanceIdEq` + `latestOnly`）、`InstanceInfoDTO`（`rootInstanceId`、`progress`、`progressMessage`）。
- Callback 推送规范章节：说明 payload 中的 `event_status`（含 `"progress"`）、`instance.progress`/`progress_message`、任务级默认 + 实例级覆盖合并与删除规则、校验上限及系统保护头。
- 简化 worker `/worker/*`：新增 `POST /worker/instances/:iid/progress`，更新 `status`。
- 管理端 `/api/*`：更新 `JobView`/`CreateJobReq`/`UpdateJobReq`（`callback_headers`）、`trigger` 可选 JSON body、`InstanceView`（`progress`/`progress_message`）、`GET /instances?root_instance_id=` 与 `GET /instances/:iid?by=root`。

- [ ] **Step 2: 更新 `examples/http-worker/main.go`**

在 `runHandler` 的模拟执行中段增加一次 `POST /worker/instances/:iid/progress` 调用（如 `progress: 50`, `progressMessage: "processing 50%"`, `notifyCallback: true`），演示进度上报用法。

- [ ] **Step 3: 全量构建与测试验证**

Run:
1. `go test -race ./...`（或 Windows 无 CGO 环境下 `go test ./...`）
2. `go build ./...`
3. `npm --prefix web run build`

Expected: 全部测试 PASS，前后端构建 0 错误。

- [ ] **Step 4: 提交**

```bash
git add docs/API.md examples/http-worker/main.go
git commit -m "docs: document instance progress, root query, and callback headers; update example worker"
```
