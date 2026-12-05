# 可扩展执行器框架与阿里云函数计算 FC 3.0 执行器实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 `tp-job` 中建立插件化执行器驱动体系（`ExecutorDriver` + `ExecutorManager`），原生支持阿里云函数计算 FC 3.0 HTTP 触发器异步任务执行器（`aliyun_fc`），提供独立 `job.executor_config` 列（保留 JSON5 注释）、可选 AES-256-GCM 加密落盘、接口脱敏回显、管理端 JSON5 配置编辑器与服务端 `VerifyConfig` 校验。

**Architecture:** 底层先构建零外部依赖的纯 Go JSON5 转换/Token 级字段原地替换器（`internal/json5util`）与 AES-256-GCM 密钥盒（`internal/secretbox`）；领域层定义 `ExecutorDriver` 与 `ExecutorManager` 接口，并通过 Goose `0003` 迁移在 `job` 表末尾新增 `executor_config` 列；执行器层实现 `aliyunfc`（HTTP 触发器异步派发 `PowerJobRunReq` + 纯 Go `ACS3-HMAC-SHA256` 签名 + `GetAsyncTask` 节流探活 + `StopAsyncTask`）与包装现有 `dispatch.Executor` 的 `httpexec`，统一由 `executor.Registry` 管理加解密与配置生命周期；调度器、Reaper、恢复、`dservice`、`/api/*` 与前端管理台围绕 `ExecutorManager` 分流心跳型与无心跳型执行器。

**Tech Stack:** Go 1.26+（仅 Go 标准库与仓库现有 `go.mod` 依赖）、Gin、GORM（SQLite + MySQL）、Goose v3 迁移、React 18 + TypeScript + Ant Design 6 + Vite + `json5` npm 包（`web/`）。

**Spec:** [docs/superpowers/specs/2026-12-05-aliyun-fc-executor-design.md](../specs/2026-12-05-aliyun-fc-executor-design.md)

## Global Constraints

- **Go 单二进制与依赖约束**：`CGO_ENABLED=0`，后端严禁引入阿里云官方 Go SDK 或额外第三方 Go 依赖；`internal/json5util`、`internal/secretbox`、`internal/executor/aliyunfc` 仅使用 Go 标准库与仓库既有 `github.com/google/uuid`。
- **前端依赖约束**：`web/package.json` 仅新增轻量 `json5` npm 包用于语法校验，严禁引入 Monaco 等兆级富代码编辑器。
- **Git Commit 规范**：所有 commit 信息的正文描述必须使用中文（如 `feat(executor): 新增 ...`）。
- **数据库迁移与 Parity 守门**：`0001_init.sql`、`0002_*.sql` 不可修改；`job.executor_config` 必须追加在 `domain.Job` 结构体与 SQLite/MySQL 建表末尾，保持 `TestSchemaParitySQLite` 与 `TestSchemaParityMySQL` 通过。
- **凭据安全底线**：`access_key_secret` 在任何 API 响应（`JobView`）、实例日志、应用日志、错误消息、Callback payload 或派发体（`PowerJobRunReq`）中均严禁以真实明文出现；对外查询统一脱敏为 `"******"`。
- **向后兼容约束**：既有 `http` / PowerJob 自建 Worker 调度、心跳选址、Reaper、`RecoverStaleActive`、`/server/*`、`/worker/*`、`/openApi/*` 行为保持 100% 向后兼容。

## Review Focus

1. **更新非执行器字段不破坏原配置**：更新 `aliyun_fc` 任务的 `enabled`、`schedule_expr` 等字段且请求体不传 `executor_config` 时，原数据库中的加密配置与密钥必须完整保留，不得清空或报校验失败。（钉在 Task 7、Task 8）
2. **禁止 `"******"` 或空密钥绕过与跨类型继承**：新建 `aliyun_fc` 任务或从 `http` 切换为 `aliyun_fc` 时，传入 `"access_key_secret": "******"` / `""` 或缺少 `executor_config` 必须被 `VerifyConfig` 拒绝（HTTP 400），不得把 `"******"` 写入库，也不得跨类型继承旧密钥。（钉在 Task 4、Task 7、Task 8）
3. **JSON5 原地替换边界**：注释（`//`、`/* */`）中出现 `"access_key_secret"`、嵌套对象（如 `trigger_headers`）出现同名键、单引号字符串、含转义 `\"`/`\'`/`\\` 的密钥值——`ReplaceTopLevelStringField` 必须只改写顶层真实键的值区间，且字节级保留其余注释与缩进。（钉在 Task 1）
4. **密文缺密钥/错密钥的降级防护**：DB 存在 `"enc:v1:..."` 密文但服务端未配置或变更了 `TP_JOB_SECRET_KEY` 时，查询 `JobView` 不得返回 500 也不得泄露 `"enc:v1:..."` 密文原文（返回安全提示串），派发必须干净走 `failDispatch` 而非 panic。（钉在 Task 5、Task 6、Task 8）
5. **FC 3.0 异步状态宽限与重启保护**：`GetAsyncTask` 返回 `Succeeded` 后 15s 内返 `ProbeAlive`、超 15s 仍未终态判 `ProbeFailed`（防假阳性）；`404` 在 60s 内返 `ProbeUnknown`、超 60s 判 `ProbeFailed`；`RecoverStaleActive` 不按 `worker.timeout_seconds` 误杀长耗时 FC 实例且正确重建并发槽。（钉在 Task 4、Task 6）

---

## File Structure

| 包 / 文件 | 职责 | 依赖方向 |
|---|---|---|
| `internal/json5util/json5.go` | 纯 Go JSON5→JSON 转换、严格解码、Token 级顶层字符串字段原地替换/插入 | 仅 Go stdlib |
| `internal/secretbox/box.go` | 基于 SHA-256 派生密钥的 AES-256-GCM 加解密（`"enc:v1:"` 前缀兼容明文） | 仅 Go stdlib |
| `internal/config/config.go` | 新增 `Security{SecretKey}` 配置与 `TP_JOB_SECRET_KEY` 环境变量覆盖 | 仅 Go stdlib / yaml.v3 |
| `internal/domain/executor.go`, `job.go` | `ExecutorMeta`、`ProbeState`、`ProbeResult`、`ExecutorDriver`、`ExecutorManager`、`Job.ExecutorConfig` | 仅 Go stdlib |
| `internal/repository/migrations/{sqlite,mysql}/0003_job_executor_config.sql` | 为 `job` 表追加 `executor_config` 列 | SQL |
| `internal/executor/aliyunfc/{config,signer,driver}.go` | FC 3.0 配置校验/脱敏/密钥合并、`ACS3-HMAC-SHA256` 签名器、HTTP 触发器派发、`GetAsyncTask`/`StopAsyncTask` | `domain`, `dispatch` (`PowerJobRunReq`), `json5util`, `uuid` |
| `internal/executor/httpexec/driver.go` | 将既有 `dispatch.Executor` 包装为 `http` 执行器驱动（`UsesHeartbeatRegistry()=true`） | `domain`, `dispatch`, `json5util` |
| `internal/executor/registry.go` | `Registry` 实现 `domain.ExecutorManager`，集中处理注册、加解密透传与脱敏兜底 | `domain`, `secretbox` |
| `internal/dispatch/scheduler.go` | `Scheduler.SetExecutors`、非心跳并发槽隔离、Reaper 探活分流、超时真停止、`RecoverStaleActive` 保护 | `domain`, `repository`, `workerreg`, `instancelog`, `schedtime` |
| `internal/dservice/{job,instance}.go` | `JobService`（校验/合并密钥/加密落盘）与 `InstanceService`（Stop/Cancel 异步调底层 `Stop`） | `domain`, `dispatch`, `repository` |
| `internal/protocol/own/{dto,handler}.go` | 新增 `GET /api/executors`、扩展 Job DTO、`JobView` 统一脱敏 | `domain`, `dservice`, `auth`, `repository`, `workerreg` |
| `main.go`, `config.yaml`, `config.release.yaml` | 装配 `secretbox`、`Registry`（`http`+`aliyun_fc`）、各层注入与未配密钥 warn 日志 | 装配根 |
| `web/package.json`, `web/src/{types,api}.ts`, `web/src/components/{JobModal,JobsView,JobDetailDrawer}.tsx` | 引入 `json5`、执行器元数据请求、JSON5 编辑器、切换回填与列表/详情展示 | React + AntD + `json5` |

---

### Task 1: `internal/json5util` — 纯 Go JSON5 转换与 Token 级顶层字段原地替换

**Files:**
- Create: `internal/json5util/json5.go`
- Create: `internal/json5util/json5_test.go`

**Interfaces:**
- Consumes: Go stdlib (`bytes`, `encoding/json`, `errors`, `fmt`, `strings`, `unicode`, `unicode/utf8`)
- Produces:
  - `json5util.ToJSON(input string) ([]byte, error)`
  - `json5util.UnmarshalStrict(input string, dst any) error`
  - `json5util.ReplaceTopLevelStringField(raw, key, newVal string) (updated string, found bool, err error)`
  - `json5util.InsertTopLevelStringField(raw, key, newVal string) (updated string, err error)`

- [ ] **Step 1: 在 `internal/json5util/json5_test.go` 编写失败测试**

覆盖以下测试函数与精确断言：
- `TestToJSON`：
  - 支持 `// 单行注释` 与 `/* 多行\n注释 */`、单引号 `'val'`、无引号键名 `{ trigger_url: 'https://a.com', trailing: [1, 2,], }`、转义字符 `\'` `\"` `\\` `\n` `\u0041`、多行续行 `\`+`\n`；
  - 拒绝未闭合字符串、未闭合块注释、孤立逗号/非法字符。
- `TestUnmarshalStrict`：
  - 解码到测试结构体（含 `TriggerURL string \`json:"trigger_url"\``）成功；
  - 未知字段（如 `{ triggerUrl: "x" }`）返回 error；
  - 多文档拼接（如 `{}{} `）返回 error。
- `TestReplaceTopLevelStringField`（含 Review Focus #3）：
  - 输入含：注释里出现 `"access_key_secret": "fake"`、嵌套对象 `"trigger_headers": { "access_key_secret": "nested" }`、顶层单引号或双引号 `'access_key_secret': 'old\'val\\1'`；
  - 调用 `ReplaceTopLevelStringField(raw, "access_key_secret", "******")` 返回 `found=true`；
  - 断言：注释文本、缩进空格、换行符、嵌套 `trigger_headers.access_key_secret` **逐字节保持不变**，仅顶层 `access_key_secret` 的值变为 `"******"`；
  - 顶层不存在该 key 时返回 `found=false, updated=raw, err=nil`。
- `TestInsertTopLevelStringField`：
  - 在 `{ /* c */ "a": 1 }` 插入 `"access_key_secret": "sec"` 后，`UnmarshalStrict` 可解出 `AccessKeySecret == "sec"` 且原有注释 `"/* c */"` 保留。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test -buildvcs=false ./internal/json5util/... -v`
Expected: FAIL（包或函数未定义）。

- [ ] **Step 3: 实现 `internal/json5util/json5.go`**

实现一个单遍（或词法 token 切片）扫描器：
1. 识别 JSON5 token 类别：标点（`{ } [ ] : ,`）、字符串字面量（记录原始字节区间 `[start, end)` 与解码后 string 值，正确处理单双引号、标准 JSON 转义、`\'`、`\xXX`、行续行）、标识符（ECMAScript 合法未加引号键名）、数字/字面量（`true`/`false`/`null`/数字，兼容 `+` 前缀或十六进制可按标准需求支持，至少支持十进制/负号/小数/科学计数）、注释（跳过不输出到标准 JSON）。
2. `ToJSON`：在解析对象/数组时跳过尾逗号并把单引号/无引号键重编码为标准 JSON 双引号串，输出合法 JSON 字节。
3. `UnmarshalStrict`：先 `ToJSON`，再 `dec := json.NewDecoder(bytes.NewReader(b)); dec.DisallowUnknownFields()` 解码到 `dst`，并验证 `dec.More()` 为 false 且第二次 `dec.Token()` 返回 `io.EOF`。
4. `ReplaceTopLevelStringField`：跟踪花括号/方括号嵌套深度，仅在 `depth == 1`（顶层对象）匹配键名等于 `key` 且紧随 `:` 后的值为字符串 token，用 `json.Marshal(newVal)` 精确替换该字符串 token 的 `[start, end)` 字节切片。
5. `InsertTopLevelStringField`：定位顶层对象的左花括号 `{` 结束位置，根据其后是否紧跟 `}` 决定插入 `"key": "val"` 或 `"key": "val",`（保持合法 JSON5，不破坏头部注释）。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test -buildvcs=false ./internal/json5util/... -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add internal/json5util
git commit -m "feat(json5util): 新增纯 Go JSON5 解析与 Token 级原地字段替换工具"
```

---

### Task 2: `internal/secretbox` 与 `Security` 配置

**Files:**
- Create: `internal/secretbox/box.go`
- Create: `internal/secretbox/box_test.go`
- Modify: `internal/config/config.go:13-30,146-162`
- Modify: `internal/config/config_test.go`

**Interfaces:**
- Consumes: Go stdlib (`crypto/aes`, `crypto/cipher`, `crypto/rand`, `crypto/sha256`, `encoding/base64`)
- Produces:
  - `secretbox.New(secretKey string) *Box`
  - `(*Box).Enabled() bool`
  - `(*Box).Seal(plain string) (string, error)`
  - `(*Box).Open(stored string) (string, error)`
  - `config.Config.Security.SecretKey string`（YAML `security.secret_key`，环境变量 `TP_JOB_SECRET_KEY`）

- [ ] **Step 1: 在 `internal/secretbox/box_test.go` 与 `internal/config/config_test.go` 编写失败测试**

- `internal/secretbox/box_test.go`：
  - `TestBoxSealOpenRoundtrip`：`b := New("my-secret")` 对非空文本加密返回 `"enc:v1:"` 前缀串，连续加密两次密文不同（随机 nonce），`Open` 还原一致；空串 `""` 直接返回 `""`。
  - `TestBoxPlaintextFallback`：`New("")` 的 `Enabled()==false`，`Seal("abc") == "abc"`，`Open("abc") == "abc"`。
  - `TestBoxErrors`：对 `"enc:v1:..."` 密文，用 `New("")` 或 `New("wrong-key")` 或损坏的 base64 调用 `Open` 必须返回非 nil error。
- `internal/config/config_test.go`：
  - `TestSecuritySecretKeyEnvOverride`：验证 YAML `security.secret_key` 解析及 `TP_JOB_SECRET_KEY` 覆盖优先级。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test -buildvcs=false ./internal/secretbox/... ./internal/config/... -v`
Expected: FAIL（`secretbox` 与 `Config.Security` 未定义）。

- [ ] **Step 3: 实现 `internal/secretbox/box.go` 与扩展 `internal/config/config.go`**

1. `internal/secretbox/box.go`：
   - 常量 `encPrefix = "enc:v1:"`。
   - `New(secretKey string) *Box`：若 `strings.TrimSpace(secretKey) == ""` 返回未启用盒；否则 `sum := sha256.Sum256([]byte(secretKey))` 构造 `aes.NewCipher(sum[:])` 与 `cipher.NewGCM(block)`。
   - `Seal(plain)`：空串返 `""`；未启用返原文；启用生成 `io.ReadFull(rand.Reader, nonce)` 并 `gcm.Seal(nonce, nonce, []byte(plain), nil)`，返回 `encPrefix + base64.StdEncoding.EncodeToString(...)`。
   - `Open(stored)`：若 `!strings.HasPrefix(stored, encPrefix)` 直接返回 `(stored, nil)`；否则校验 `Enabled()`、base64 解码、校验长度 `>= gcm.NonceSize()` 并 `gcm.Open` 解密。
2. `internal/config/config.go`：
   - 新增 `Security struct { SecretKey string \`yaml:"secret_key"\` }` 并挂载到 `Config.Security`。
   - `applyEnv()` 增加 `TP_JOB_SECRET_KEY` 覆盖。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test -buildvcs=false ./internal/secretbox/... ./internal/config/... -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add internal/secretbox internal/config
git commit -m "feat(secretbox): 新增 AES-256-GCM 配置加密盒与 security.secret_key 配置项"
```

---

### Task 3: 领域模型扩展与 `0003` 数据库迁移

**Files:**
- Modify: `internal/domain/executor.go:1-23`
- Modify: `internal/domain/job.go:50-58`
- Create: `internal/repository/migrations/sqlite/0003_job_executor_config.sql`
- Create: `internal/repository/migrations/mysql/0003_job_executor_config.sql`
- Test: `internal/repository/migrate_test.go`（运行既有 parity 与升级测试，必要时在 `TestMigrateAdoptsExistingLib` 确认）

**Interfaces:**
- Consumes: 既有 `domain.Job`、`domain.Instance`、`domain.Executor`
- Produces:
  - `domain.ExecutorMeta`
  - `domain.ProbeState`（`ProbeUnknown`, `ProbeAlive`, `ProbeFailed`, `ProbeStopped`）与 `domain.ProbeResult`
  - `domain.ExecutorDriver` 接口
  - `domain.ExecutorManager` 接口
  - `domain.Job.ExecutorConfig string`（`gorm:"type:text" json:"-"`，位于 `UpdatedAt` 之后）

- [ ] **Step 1: 检查迁移测试基线**

Run: `go test -buildvcs=false ./internal/repository/... -v`
Expected: PASS（确认改造前 `TestSchemaParitySQLite` 等基线全绿）。

- [ ] **Step 2: 扩展 `internal/domain/executor.go` 与 `internal/domain/job.go`**

1. 在 `internal/domain/executor.go` 保留既有 `DispatchBody` 与 `Executor` 接口（供现有 `dispatch.Executor` 与单元测试无缝兼容），新增：
   - `ExecutorMeta`（`Type`, `DisplayName`, `Description`, `ConfigRequired`, `ConfigTemplate`）；
   - `ProbeState` 与 `ProbeResult`；
   - `ExecutorDriver` 接口：
     - `Meta() ExecutorMeta`
     - `VerifyConfig(raw string) error`
     - `MergeSecrets(oldRaw, newRaw string) (string, error)`
     - `SanitizeConfig(raw string) string`
     - `UsesHeartbeatRegistry() bool`
     - `PickTarget(job *Job, ins *Instance) (targetAddr, protocol string, ok bool)`
     - `Send(ctx context.Context, targetAddr, protocol string, job *Job, ins *Instance) error`
     - `ProbeInstance(ctx context.Context, job *Job, ins *Instance) ProbeResult`
     - `Stop(ctx context.Context, job *Job, ins *Instance) error`
   - `ExecutorManager` 接口（供 `Scheduler`、`JobService`、`InstanceService`、`own.Deps` 依赖，避免反向依赖 `internal/executor`）：
     - `Has(executeType string) bool`
     - `ListMeta() []ExecutorMeta`
     - `UsesHeartbeatRegistry(executeType string) bool`
     - `PrepareConfig(executeType, oldStored, newRaw string, sameType bool) (sealed string, err error)`
     - `SanitizeStoredConfig(executeType, stored string) string`
     - `PickTarget(job *Job, ins *Instance) (targetAddr, protocol string, ok bool)`
     - `Send(ctx context.Context, targetAddr, protocol string, job *Job, ins *Instance) error`
     - `ProbeInstance(ctx context.Context, job *Job, ins *Instance) ProbeResult`
     - `Stop(ctx context.Context, job *Job, ins *Instance) error`
2. 在 `internal/domain/job.go` 的 `Job` 结构体**末尾**（`UpdatedAt` 之后）追加：
   ```go
   ExecutorConfig string `gorm:"type:text" json:"-"`
   ```

- [ ] **Step 3: 新增 Goose 增量迁移 `0003_job_executor_config.sql`**

1. 创建 `internal/repository/migrations/sqlite/0003_job_executor_config.sql`：
   ```sql
   -- +goose Up
   ALTER TABLE `job` ADD COLUMN `executor_config` text;
   ```
2. 创建 `internal/repository/migrations/mysql/0003_job_executor_config.sql`：
   ```sql
   -- +goose Up
   ALTER TABLE `job`
     ADD COLUMN `executor_config` text;
   ```

- [ ] **Step 4: 运行仓库迁移与领域测试验证通过**

Run: `go test -buildvcs=false ./internal/domain/... ./internal/repository/... -v`
Expected: PASS（`TestSchemaParitySQLite`、`TestMigrateIdempotent`、`TestMigrateAdoptsExistingLib` 全部通过）。

- [ ] **Step 5: Commit**

```bash
git add internal/domain internal/repository/migrations
git commit -m "feat(domain): 新增执行器插件接口与 job.executor_config 迁移 0003"
```

---

### Task 4: `internal/executor/aliyunfc` — 阿里云 FC 3.0 执行器与纯 Go ACS3 签名客户端

**Files:**
- Create: `internal/executor/aliyunfc/config.go`
- Create: `internal/executor/aliyunfc/signer.go`
- Create: `internal/executor/aliyunfc/driver.go`
- Create: `internal/executor/aliyunfc/driver_test.go`

**Interfaces:**
- Consumes: `domain.ExecutorDriver`, `domain.ValidateCallbackHeaders`, `dispatch.PowerJobRunReq`, `json5util.*`, `github.com/google/uuid`
- Produces:
  - `const aliyunfc.Type = "aliyun_fc"`
  - `const aliyunfc.SecretMask = "******"`
  - `type aliyunfc.Config`
  - `aliyunfc.New(opts ...Option) *Driver`（含 `WithHTTPClient`, `WithClock`）
  - `aliyunfc.SignACS3(req *http.Request, body []byte, accessKeyID, accessKeySecret string, now time.Time, nonce string) error`

- [ ] **Step 1: 在 `internal/executor/aliyunfc/driver_test.go` 编写失败测试**

覆盖以下测试用例与 Review Focus #2、#5：
- `TestVerifyConfig`：
  - 合法带注释 JSON5 配置通过；
  - 缺必填项（`trigger_url`/`account_id`/`region`/`function_name`/`access_key_id`/`access_key_secret`）、`access_key_secret` 为 `"******"`、非法 `trigger_url`、非法 `auth_type`、非法 `task_id_prefix`（如数字开头 `"1bad"`）、越界 `poll_interval_sec`（`5` 或 `4000`）/ `dispatch_timeout_sec`（`200`）、未知 JSON5 字段（`triggerUrl`）、`trigger_headers` 包含 `x-fc-invocation-type` / `x-fc-async-task-id`（及 `auth_type="function"` 时含 `authorization` / `x-acs-date`）均返回 error。
- `TestMergeSecretsAndSanitizeConfig`：
  - `SanitizeConfig` 将 `access_key_secret` 替换为 `"******"` 且完整保留 JSON5 注释；
  - `MergeSecrets` 当新配置为 `"******"` 或 `""`（甚至删掉了该字段行）时继承旧真实密钥，传入新密钥时覆盖为新密钥。
- `TestSignACS3Vector`：
  - 使用固定时间 `2026-12-05T03:00:00Z`、固定 nonce、固定 GET/POST 请求，校验 `x-acs-date`、`x-acs-content-sha256`、`host` 规范化与 `Authorization: ACS3-HMAC-SHA256 Credential=...,SignedHeaders=...,Signature=...` 计算值精确一致（含多值 query 排序与 RFC 3986 `%20` 编码）。
- `TestSendHTTPTrigger`：
  - 用 `httptest.Server` 验证：请求体为 `PowerJobRunReq`（含 `jobId`/`instanceId`/`jobParams`/`instanceParams`、**不含 `access_key_secret`**）；请求头含 `x-fc-invocation-type: Async`、`x-fc-async-task-id: tpjob-<insID>`、自定义 `trigger_headers`；`auth_type="function"` 时携带合法 `ACS3-HMAC-SHA256` 签名；返回 `202` 成功，返回 `409`/`500`/302 重定向均报错。
- `TestProbeInstanceAndThrottle`（Review Focus #5）：
  - `Enqueued`/`Dequeued`/`Running`/`Retrying`/`Stopping` → `ProbeAlive`；
  - `Failed`/`Expired`/`Invalid`（带 `taskErrorMessage`）→ `ProbeFailed`；
  - `Stopped` → `ProbeStopped`；
  - `Succeeded`：`now - endTime <= 15s` → `ProbeAlive`，`> 15s` → `ProbeFailed`（理由含未回报终态提示）；
  - `404`：距起始 `<= 60s` → `ProbeUnknown`，`> 60s` → `ProbeFailed`；
  - `500`/`429`/网络错误 → `ProbeUnknown`；
  - 节流：在 `poll_interval_sec` 窗口内连调两次 `ProbeInstance`，底层 `GetAsyncTask` 只触发 1 次 HTTP 请求。
- `TestStopAsyncTask`：
  - `PUT /2023-03-30/functions/{fn}/async-tasks/{taskId}/stop?qualifier=...` 带 `x-acs-action: StopAsyncTask` 与 `x-acs-version: 2023-03-30`；`200` 与 `404` 均返回 `nil`。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test -buildvcs=false ./internal/executor/aliyunfc/... -v`
Expected: FAIL（包未定义）。

- [ ] **Step 3: 实现 `config.go`、`signer.go`、`driver.go`**

1. `config.go`：
   - 定义 `Config` 结构体（JSON tags 按 spec §5.1）、`DefaultConfigTemplate`、默认值填充（`auth_type="anonymous"`、`qualifier="LATEST"`、`task_id_prefix="tpjob"`、`poll_interval_sec=30`、`dispatch_timeout_sec=15`、`api_endpoint` 默认 `https://{account_id}.{region}-internal.fc.aliyuncs.com`）。
   - 实现 `VerifyConfig`、`MergeSecrets`（`""` / `"******"` 先用 `ReplaceTopLevelStringField`，未找到字段则用 `InsertTopLevelStringField`）、`SanitizeConfig`（替换 `"******"`，兜底不泄密）。
2. `signer.go`：
   - 实现 `SignACS3(req *http.Request, body []byte, accessKeyID, accessKeySecret string, now time.Time, nonce string) error`：按 spec §5.3 设置 `host`、`x-acs-date`、`x-acs-signature-nonce`、`x-acs-content-sha256` 并计算 `CanonicalRequest` → `StringToSign` → `HMAC-SHA256` → `Authorization`。
3. `driver.go`：
   - 实现 `Driver` 满足 `domain.ExecutorDriver`：`UsesHeartbeatRegistry() == false`，`PickTarget` 返回 `aliyun-fc://{region}/{functionName}`（按字节截断 `<=128`），`Send` 按 `dispatch_timeout_sec` 发 POST（禁止 302 重定向），`ProbeInstance` 带 per-instance 节流缓存（含 24h/数量上限清理防内存泄漏），`Stop` 调 `StopAsyncTask`。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test -buildvcs=false ./internal/executor/aliyunfc/... -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add internal/executor/aliyunfc
git commit -m "feat(aliyunfc): 实现阿里云 FC 3.0 HTTP 异步任务执行器与 ACS3 签名客户端"
```

---

### Task 5: `internal/executor` 注册表与 `internal/executor/httpexec` 驱动

**Files:**
- Create: `internal/executor/httpexec/driver.go`
- Create: `internal/executor/httpexec/driver_test.go`
- Create: `internal/executor/registry.go`
- Create: `internal/executor/registry_test.go`

**Interfaces:**
- Consumes: `domain.ExecutorDriver`, `domain.ExecutorManager`, `secretbox.Box`, `dispatch.Executor`, `json5util.UnmarshalStrict`
- Produces:
  - `httpexec.New(exec *dispatch.Executor) *Driver`
  - `executor.NewRegistry(box *secretbox.Box, log *slog.Logger) *Registry`
  - `(*Registry).Register(d domain.ExecutorDriver) error`

- [ ] **Step 1: 在 `httpexec/driver_test.go` 与 `registry_test.go` 编写失败测试**

- `httpexec/driver_test.go`：
  - `UsesHeartbeatRegistry() == true`，`Meta().ConfigRequired == false`；
  - `VerifyConfig("")`、`VerifyConfig("{\n // comment\n}")` 通过，`VerifyConfig("{\"unknown\":1}")`、`VerifyConfig("{bad") ` 拒绝；
  - `PickTarget` / `Send` 正确委托给 `dispatch.Executor`。
- `registry_test.go`（含 Review Focus #4）：
  - 注册合法驱动、`ListMeta` 按注册顺序返回、拒绝重复 type / 非法 type（长度 >16 或含非法字符）；
  - `PrepareConfig` 对配置加密（带 `"enc:v1:"`）、同类型更新正确透传旧明文做 `MergeSecrets`、跨类型更新传 `sameType=false` 不继承旧密钥；
  - `SanitizeStoredConfig`：正确密钥下返回脱敏 `"******"`；错密钥或无密钥读取 `"enc:v1:..."` 返回安全占位串且**不含 `"enc:v1:"` 密文或 panic**；
  - `PickTarget` / `Send` / `ProbeInstance` / `Stop` 透传解密后的 `job` 浅拷贝给驱动（不修改调用方原 `*domain.Job` 上的密文），密文无法解密时 `PickTarget` 返回 `ok=false`、`ProbeInstance` 返回 `ProbeUnknown`、`Stop` 返回 error。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test -buildvcs=false ./internal/executor/... -v`
Expected: FAIL（`httpexec` 与 `executor.Registry` 未定义）。

- [ ] **Step 3: 实现 `internal/executor/httpexec/driver.go` 与 `internal/executor/registry.go`**

1. `httpexec/driver.go`：包装 `*dispatch.Executor`，提供带注释空模板、`VerifyConfig`（允许空串或严格解码空结构体 `struct{}{}` 的 JSON5）、`MergeSecrets`/`SanitizeConfig` 原样透传、`ProbeInstance` 返 `ProbeUnknown`、`Stop` 返 `nil`。
2. `registry.go`：实现 `Registry`（满足 `domain.ExecutorManager`），校验注册 type 匹配 `^[a-z0-9_]{1,16}$`，用 `secretbox.Box` 统一处理 `Seal`/`Open`，对驱动透传解密后浅拷贝的 `*domain.Job`。

- [ ] **Step 4: 运行测试验证通过**

Run: `go test -buildvcs=false ./internal/executor/... -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add internal/executor
git commit -m "feat(executor): 新增执行器注册表、加解密托管与 HTTP 默认执行器驱动"
```

---

### Task 6: `internal/dispatch` — 调度器、Reaper 与重启恢复支持非心跳执行器

**Files:**
- Modify: `internal/dispatch/scheduler.go:34-108,747-890,1064-1231,1473-1520`
- Create: `internal/dispatch/scheduler_executor_test.go`

**Interfaces:**
- Consumes: `domain.ExecutorManager`, `domain.ProbeState`
- Produces:
  - `(*Scheduler).SetExecutors(mgr domain.ExecutorManager)`
  - 调度器兼容双路径：配置 `executors` 时经 `ExecutorManager` 路由；未配置（现有测试）回退原 `s.executor` 且视同心跳型。

- [ ] **Step 1: 在 `internal/dispatch/scheduler_executor_test.go` 编写失败测试**

用假 `ExecutorManager`（mock `UsesHeartbeatRegistry=false` 驱动）覆盖：
- `TestNonHeartbeatDispatchAndSlotIsolation`：派发成功绑定 `worker_address` 并占用 `s.slots[jobID]`（`MaxConcurrency=1` 生效），但 `reg.Inflight(appID, targetAddr)` 始终为 `0`（不污染心跳注册表）；`PickTarget` 返回 `false` 时直接 `failDispatch`（不进入 `requeueAfterNoWorker`）。
- `TestReaperNonHeartbeatProbeAndTimeout`（含 Review Focus #5）：
  - 在飞 `waiting_receive` 实例在无心跳且超 `receiveTimeout`（如 100ms）情况下，只要 `ProbeInstance` 返回 `ProbeAlive` 则**不被误杀**（保护 FC 冷启动）；
  - `ProbeInstance` 返回 `ProbeFailed` → 实例标 `failed` 并设置 `next_retry_time`；
  - `ProbeInstance` 返回 `ProbeStopped` → 实例标 `stopped` 且**不设置 `next_retry_time`**（不触发重试）；
  - 超过 `job.TimeoutSec` → 实例标 `timeout`、触发重试并调用底层 `Stop`。
- `TestRecoverStaleActiveNonHeartbeat`（Review Focus #5）：
  - 数据库预置一条 2 小时前的 `aliyun_fc` 运行中实例和一条 2 小时前的 `http` 运行中实例；
  - 调用 `RecoverStaleActive(10 * time.Minute)`：断言 `http` 实例被清理标 `failed`，而 `aliyun_fc` 实例**保持 `running` 且内存中并发槽 `s.slots[jobID]` 已重建为 1**；若 `aliyun_fc` 实例已超过 `job.TimeoutSec` 则被清理。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test -buildvcs=false ./internal/dispatch/... -run "Test(NonHeartbeat|ReaperNonHeartbeat|RecoverStaleActiveNonHeartbeat)" -v`
Expected: FAIL（`SetExecutors` 未定义）。

- [ ] **Step 3: 改造 `internal/dispatch/scheduler.go`**

1. `Scheduler` 新增 `executors domain.ExecutorManager` 字段与 `SetExecutors(mgr domain.ExecutorManager)`（及内部辅助 `usesHeartbeat(executeType string) bool`）。
2. `heldSlot` 增加 `usesHeartbeat bool`：`bindHeld(insID, appID, jobID, usesHB)` 记录；`bindWorkerAddr` 与 `releaseByInstance`、`ReleaseJobInFlight` 仅在 `h.usesHeartbeat` 时调用 `reg.AcquireInflight`/`ReleaseInflight`；`RecoverStaleActive` 重建 `s.held` 时回填每条记录的 `usesHeartbeat`。
3. `dispatchToWorker`：若 `s.executors != nil`，先检查 `s.executors.Has(job.ExecuteType)`，通过 `s.executors.PickTarget` / `Send` 派发；无在线 worker 退避仅在 `usesHeartbeat == true` 时触发。
4. `reapOnce` / `stallReason` / `finalizeReaped`：
   - `stallReason` 接收 `usesHB bool`：非心跳跳过 `reg.IsOnline` 与 `receiveTimeout`，优先判 `job.TimeoutSec`（若超时返回 `StatusTimeout`），否则调用 `s.executors.ProbeInstance(probeCtx, job, ins)` 处理 `ProbeFailed`（`StatusFailed`）与 `ProbeStopped`（`StatusStopped`）。
   - `finalizeReaped` 仅在 `domain.StatusRetryable(status)` 时调用 `s.scheduleRetry(ins, job)`（避免 `stopped` 设重试时间）；若 `status == domain.StatusTimeout` 且 `!usesHB`，异步（10s 超时）调用 `s.executors.Stop`。
5. `RecoverStaleActive(grace)`：预加载 `jobs` 后按 `usesHeartbeat(job.ExecuteType)` 过滤——心跳型沿用 `olderThan := now.Add(-grace)` 清理；非心跳型仅清理 `job.TimeoutSec > 0 && now.Sub(refTime) > TimeoutSec` 的实例，其余全部进 `surviving` 重建 `s.slots`/`s.held`。

- [ ] **Step 4: 运行全量 `dispatch` 测试验证通过**

Run: `go test -buildvcs=false ./internal/dispatch/... -v`
Expected: PASS（既有所有测试 + 新增测试全过）。

- [ ] **Step 5: Commit**

```bash
git add internal/dispatch/scheduler.go internal/dispatch/scheduler_executor_test.go
git commit -m "feat(dispatch): 调度器、Reaper 与重启恢复支持非心跳执行器"
```

---

### Task 7: `internal/dservice` — `JobService` 校验/加密落盘与 `InstanceService` 真停止

**Files:**
- Modify: `internal/dservice/job.go:18-27,54-110,167-247,299-369`
- Modify: `internal/dservice/instance.go:23-35,219-252`
- Create: `internal/dservice/executor_test.go`

**Interfaces:**
- Consumes: `domain.ExecutorManager`
- Produces:
  - `(*JobService).SetExecutors(mgr domain.ExecutorManager)`
  - `(*InstanceService).SetExecutors(mgr domain.ExecutorManager)`

- [ ] **Step 1: 在 `internal/dservice/executor_test.go` 编写失败测试**

覆盖 Review Focus #1、#2 及停止联动：
- `TestJobServiceExecutorConfigLifecycle`：
  - 创建 `aliyun_fc` 任务：非法 JSON5 或 `access_key_secret: "******"` 返回 `ErrJobValidate`；合法配置成功创建并在 DB `job.ExecutorConfig` 中存为密文（当配置 `secretbox` 时带 `"enc:v1:"` 前缀）；
  - 更新非执行器字段（如 `enabled: false`，`fields` 不含 `execute_type` / `executor_config`）：DB 中原 `ExecutorConfig` 与密钥**完整保留**；
  - 同类型更新且 `executor_config` 保留 `"******"`：继承原密钥并重新加密落盘；
  - 从 `http` 切换为 `aliyun_fc` 且传入 `"******"` 或不传 `executor_config`：返回 `ErrJobValidate`；
  - 传入未知 `execute_type`（如 `"unknown"`）：返回 `ErrJobValidate`。
- `TestInstanceServiceStopCallsExecutorStop`：
  - 对非心跳型执行器实例调用 `Stop(insID)` 与 `Cancel(insID)`，验证在状态更新生效后异步触发 `ExecutorManager.Stop`，并向实例日志写入 `CONTROL` 记录；心跳型或已终态（`rows == 0`）不触发底层 `Stop`。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test -buildvcs=false ./internal/dservice/... -run "Test(JobServiceExecutor|InstanceServiceStopCallsExecutor)" -v`
Expected: FAIL（`SetExecutors` 等未定义）。

- [ ] **Step 3: 改造 `internal/dservice/job.go` 与 `internal/dservice/instance.go`**

1. `internal/dservice/job.go`：
   - `JobService` 新增 `executors domain.ExecutorManager` 与 `SetExecutors` 方法。
   - `validateJob(j, s.executors)`：当 `executors != nil` 时用 `executors.Has(j.ExecuteType)` 校验执行器合法性；为 `nil` 时保持 `j.ExecuteType == "http"` 兼容老单测。
   - `Create(job)`：校验通过后若 `s.executors != nil`，调用 `sealed, err := s.executors.PrepareConfig(job.ExecuteType, "", job.ExecutorConfig, false)`，失败包装 `ErrJobValidate` 返回，成功赋值给 `job.ExecutorConfig`。
   - `Update(appID, id, fields)`：在 `applyJobFields` 中支持 `"executor_config"`；当 `s.executors != nil` 且 `fields` 修改了 `"execute_type"` 或 `"executor_config"` 时，调用 `s.executors.PrepareConfig(cur.ExecuteType, origStoredConfig, cur.ExecutorConfig, cur.ExecuteType == origExecuteType)` 并把密文写入 `fields["executor_config"]`；若未修改这两项，直接保留 DB 原值不重算。
2. `internal/dservice/instance.go`：
   - `InstanceService` 新增 `executors domain.ExecutorManager` 与 `SetExecutors` 方法。
   - 提取 `stopUnderlyingAsync(ins *domain.Instance)` 供 `Stop` / `Cancel` 在 `rows > 0` 时调用：若 `s.executors != nil`，加载 `job`，当 `!s.executors.UsesHeartbeatRegistry(job.ExecuteType)` 时起 goroutine（`context.WithTimeout(context.Background(), 10*time.Second)`）调 `s.executors.Stop`，并将成功/失败结果通过 `s.il.Append` 记录 `Kind: "CONTROL"` 日志。

- [ ] **Step 4: 运行全量 `dservice` 测试验证通过**

Run: `go test -buildvcs=false ./internal/dservice/... -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add internal/dservice
git commit -m "feat(dservice): 任务服务集成执行器配置校验加密与实例停止联动"
```

---

### Task 8: `internal/protocol/own` API 端点、`main.go` 装配与配置文档更新

**Files:**
- Modify: `internal/protocol/own/dto.go:39-127,247-379`
- Modify: `internal/protocol/own/handler.go:25-82,215-282`
- Create: `internal/protocol/own/executor_test.go`
- Modify: `main.go:110-165,326-380`
- Modify: `config.yaml`, `config.release.yaml`

**Interfaces:**
- Consumes: `domain.ExecutorManager`, `secretbox.New`, `executor.NewRegistry`, `httpexec.New`, `aliyunfc.New`, `dispatch.New`
- Produces:
  - `own.Deps.Executors domain.ExecutorManager`
  - `GET /api/executors`（鉴权：`SessionAuth`，admin 与 app 角色均可读）
  - `CreateJobReq.ExecutorConfig` / `UpdateJobReq.ExecutorConfig` / `JobView.ExecutorConfig`
  - `own.JobToViewWithExecutor(j *domain.Job, mgr domain.ExecutorManager) JobView`

- [ ] **Step 1: 在 `internal/protocol/own/executor_test.go` 编写失败测试**

覆盖 Review Focus #1、#2、#4 及接口契约：
- `TestListExecutorsAPI`：未登录返 401；admin 与 app 角色调用 `GET /api/executors` 均返 200 及 `http`、`aliyun_fc` 元数据（含 `config_template`）。
- `TestJobExecutorConfigAPI`：
  - `POST /api/apps/:appId/jobs` 传非法 `aliyun_fc` 配置或 `"******"` 返 400；
  - 合法创建后返回 `JobView` 中 `executor_config` 已脱敏为 `"******"`；`GET /jobs`、`GET /jobs/:id` 同样返回 `"******"`；
  - `PUT /api/apps/:appId/jobs/:id` 仅改 `enabled: false` 不丢原配置；改 `executor_config` 保留 `"******"` 不丢真实密钥；
  - 模拟 DB 密文更换错误 `secretbox` 密钥：查询接口仍返 200 且 `executor_config` 为安全占位串，**不含 `"enc:v1:"` 也不含明文密钥**。

- [ ] **Step 2: 运行测试验证失败**

Run: `go test -buildvcs=false ./internal/protocol/own/... -run "Test(ListExecutorsAPI|JobExecutorConfigAPI)" -v`
Expected: FAIL（`GET /api/executors` 与 `ExecutorConfig` DTO 字段未定义）。

- [ ] **Step 3: 改造 `own/dto.go`、`own/handler.go`、`main.go`、`config*.yaml`**

1. `own/dto.go`：
   - `CreateJobReq`、`UpdateJobReq`、`JobView` 增加 `ExecutorConfig`（`json:"executor_config,omitempty"` / `*string`）。
   - `CreateJobReqToJob`、`UpdateJobReqToFields` 映射 `ExecutorConfig`。
   - 保留 `JobToView(j)` 兼容既有测试，新增 `JobToViewWithExecutor(j *domain.Job, mgr domain.ExecutorManager) JobView`：调用 `mgr.SanitizeStoredConfig(j.ExecuteType, j.ExecutorConfig)` 填充 `ExecutorConfig`（`mgr == nil` 时不透出非空密文）。
2. `own/handler.go`：
   - `Deps` 新增 `Executors domain.ExecutorManager`。
   - 新增 `listExecutors(c *gin.Context)`（`d.Executors == nil` 返回 `[]domain.ExecutorMeta{}`），在 `Register` 中挂载 `GET /executors`（当 `d.Auth != nil` 时挂 `sa := auth.SessionAuth(d.Auth)`，不限制管理员专属也不走 `AppScope`）。
   - `createJob`、`listJobs`、`getJob` 改用 `JobToViewWithExecutor(job, d.Executors)`。
3. `main.go`：
   - 用 `secretbox.New(cfg.Security.SecretKey)` 建盒；未配置时打 `log.Warn("未配置 security.secret_key / TP_JOB_SECRET_KEY，任务执行器敏感配置将明文落盘（生产建议配置）")`。
   - 创建 `execReg := executor.NewRegistry(box, log)`，依次注册 `httpexec.New(exec)` 与 `aliyunfc.New()`。
   - 注入 `sch.SetExecutors(execReg)`、`jobSvc.SetExecutors(execReg)`、`insSvc.SetExecutors(execReg)`、`own.Deps{..., Executors: execReg}`。
4. `config.yaml` & `config.release.yaml`：补充 `security.secret_key` 注释与 `TP_JOB_SECRET_KEY` 环境变量说明。

- [ ] **Step 4: 运行全量后端包测试验证编译与通过**

Run: `go test -buildvcs=false ./...`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add internal/protocol/own main.go config.yaml config.release.yaml
git commit -m "feat(api): 新增 /api/executors 端点、任务配置脱敏透传与全局装配"
```

---

### Task 9: `web/` 管理台执行器选择与 JSON5 配置编辑器

**Files:**
- Modify: `web/package.json`（+ `web/package-lock.json`）
- Modify: `web/src/types.ts`
- Modify: `web/src/api.ts`
- Modify: `web/src/components/JobModal.tsx`
- Modify: `web/src/components/JobsView.tsx`
- Modify: `web/src/components/JobDetailDrawer.tsx`

**Interfaces:**
- Consumes: `GET /api/executors`, `POST/PUT/GET /api/apps/:appId/jobs`
- Produces:
  - `ExecutorMeta` 接口、`api.executors.list()`
  - `JobModal` 执行器选择器 + JSON5 实时校验编辑器 + 模板自动回填/重置 + 草稿保留
  - `JobsView` 执行器 Tag + `JobDetailDrawer` 执行器配置只读展示

- [ ] **Step 1: 安装轻量 `json5` 依赖**

Run: `cd web && npm install json5`
Expected: `web/package.json` `dependencies` 新增 `"json5"`，无额外重型编辑器依赖。

- [ ] **Step 2: 更新 `web/src/types.ts` 与 `web/src/api.ts`**

1. `web/src/types.ts`：
   - 新增 `ExecutorMeta` 接口（`type`, `display_name`, `description`, `config_required`, `config_template`）。
   - `JobView`、`JobCreateValues`、`JobUpdateValues` 补充 `execute_type?: string` 与 `executor_config?: string`。
2. `web/src/api.ts`：
   - 新增 `executors: { list: () => request<ExecutorMeta[]>('/api/executors') }`。

- [ ] **Step 3: 改造 `JobModal.tsx`、`JobsView.tsx`、`JobDetailDrawer.tsx`**

1. `JobModal.tsx`：
   - 接收 `executors: ExecutorMeta[]`（若尚未加载完成兜底 `[{ type: 'http', display_name: '自建 Worker (HTTP / PowerJob)', description: '', config_required: false, config_template: '{}' }]`）。
   - 新增「执行器类型（`execute_type`）」`Select`（选择后显示其 `description` 辅助文案）。
   - 用 `useRef<Record<string, string>>` 记录用户在当前弹窗会话里按 `execute_type` 编辑过的配置草稿：切换类型时先保存旧类型草稿，再优先回填目标类型已有草稿，否则回填 `meta.config_template`；编辑老任务初开弹窗时预置 `[editingJob.execute_type || 'http'] = editingJob.executor_config || ''`。
   - 当所选执行器 `config_required` 为 `true`（或当前 `executor_config` 非空）时渲染「执行器配置（JSON5）」`Input.TextArea`（等宽字体 `fontFamily: 'monospace'`、`rows={12}`）：
     - 右上角提供「重置为默认模板」`Button`（将框内设为当前执行器 `config_template`）；
     - AntD `Form.Item` 校验规则：当 `config_required` 为 `true` 时必填，且调用 `JSON5.parse(val)` 验证语法（同时校验解析结果必须是非数组 JSON 对象），语法报错直接显示具体错误信息；
     - 底部提示：`支持 JSON5（// 注释、单引号、尾逗号）。保存时由服务端校验；脱敏字段保留 "******" 或留空即保留原密钥`。
   - 仅当 `execute_type === 'http'` 时显示或启用「标签（worker 匹配）」（非 `http` 类型隐藏或标注提示避免误导）。
2. `JobsView.tsx`：
   - 组件挂载时拉取一次 `api.executors.list()` 存入 state。
   - `openCreate` 置默认 `execute_type: 'http'` 与其模板；`openEdit` 传 `execute_type: job.execute_type || 'http'`、`executor_config: job.executor_config || ''`；`submit` 把 `execute_type` 与（当 `config_required` 为 `true` 或非空/编辑态有变更时）`executor_config` 提交给后端（若新建 `http` 且无自定义配置则传 `''`）。
   - 列表表格增加执行器展示 Tag（如 `aliyun_fc` 显示蓝色 `阿里云 FC`，`http` 显示 `HTTP`）。
3. `JobDetailDrawer.tsx`：
   - 新增「执行器类型」与「执行器配置（JSON5）」只读等宽代码块（脱敏原文展示）。

- [ ] **Step 4: 编译前端静态资源验证类型与打包**

Run: `cd web && npm run build`
Expected: `tsc -b && vite build` 零报错、产物生成到 `web/dist`。

- [ ] **Step 5: Commit**

```bash
git add web
git commit -m "feat(web): 管理台新增执行器选择、JSON5 配置编辑器与详情展示"
```

---

### Task 10: 文档同步与全量回归验证

**Files:**
- Modify: `docs/API.md`（补充 `GET /api/executors`、`Job` 新增 `execute_type`/`executor_config` 说明）
- Modify: `README.md`（补充 `TP_JOB_SECRET_KEY` 环境变量与阿里云 FC 3.0 执行器简述）

- [ ] **Step 1: 同步更新 `docs/API.md` 与 `README.md`**

核对所有新增端点、请求/响应字段、脱敏规则与环境变量名，确保与代码实现 100% 一致。

- [ ] **Step 2: 运行后端全量编译、静态检查与测试**

Run: `go build -buildvcs=false ./... && go vet -buildvcs=false ./... && go test -buildvcs=false ./...`
Expected: 全部编译通过、vet 无告警、所有测试包 PASS。

- [ ] **Step 3: 确认前端嵌入构建再次通过**

Run: `cd web && npm run build && cd .. && CGO_ENABLED=0 go build -buildvcs=false -trimpath -ldflags="-s -w" -o tp-job.exe .`（验证后清理临时产物 `tp-job.exe` 并确认 `git status` 干净）
Expected: 单二进制编译成功（含 `//go:embed all:web/dist`）。

- [ ] **Step 4: Commit**

```bash
git add docs/API.md README.md
git commit -m "docs: 补充执行器元数据接口与阿里云 FC 3.0 执行器配置说明"
```

---

## Self-Review 核对记录

1. **Spec coverage**：设计文档 §1~§11 全覆盖（§3 `ExecutorDriver`/`HTTPDriver`/`Registry` → Task 3/5；§4 JSON5/原地替换/`secretbox` → Task 1/2；§5 FC 3.0 HTTP 异步+ACS3+`GetAsyncTask`/`StopAsyncTask` → Task 4；§6 调度/Reaper/恢复/停止 → Task 6/7；§7 `0003` 迁移 → Task 3；§8 API/脱敏/加解密落盘 → Task 7/8；§9 前端 JSON5 编辑器 → Task 9；§10 全量验证 → Task 10）。
2. **Type & signature consistency**：`domain.ExecutorDriver`、`domain.ExecutorManager`、`domain.ProbeState`（`ProbeUnknown`/`ProbeAlive`/`ProbeFailed`/`ProbeStopped`）、`json5util.ReplaceTopLevelStringField`、`json5util.InsertTopLevelStringField`、`secretbox.New`/`Seal`/`Open`、`aliyunfc.SignACS3`、`own.JobToViewWithExecutor` 在各 Task 的 `Consumes`/`Produces` 中完全对齐。
3. **Review Focus coverage**：5 条边界全部落实到对应 Task 的测试用例中。
