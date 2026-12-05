package own

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
	"tp-job/internal/executor"
	"tp-job/internal/executor/aliyunfc"
	"tp-job/internal/executor/httpexec"
	"tp-job/internal/secretbox"
	"tp-job/internal/workerreg"
)

const testValidFCConfigJSON5 = `{
  // 业务注释：必须保留
  "trigger_url": "https://fc-demo.cn-hangzhou-vpc.fcapp.run/worker/runJob",
  "auth_type": "anonymous",
  "account_id": "1234567890123456",
  "region": "cn-hangzhou",
  "function_name": "demo-worker",
  "qualifier": "LATEST",
  "access_key_id": "LTAI5tDemoKey",
  "access_key_secret": "real-top-secret-xyz", // 密钥注释
  "poll_interval_sec": 30,
  "dispatch_timeout_sec": 15,
}`

func newTestExecutorRegistry(t *testing.T, secretKey string) *executor.Registry {
	t.Helper()
	reg := workerreg.New(time.Minute, nil)
	execReg := executor.NewRegistry(secretbox.New(secretKey), discardLog())
	if err := execReg.Register(httpexec.New(dispatch.New(reg, time.Second))); err != nil {
		t.Fatalf("注册 http 执行器失败: %v", err)
	}
	if err := execReg.Register(aliyunfc.New()); err != nil {
		t.Fatalf("注册 aliyun_fc 执行器失败: %v", err)
	}
	return execReg
}

// TestListExecutorsAPI 验证 GET /api/executors 权限（未登录 401；admin 与 app 角色均可读）及返回元数据。
func TestListExecutorsAPI(t *testing.T) {
	d, store, login := newAuthDeps(t)
	execReg := newTestExecutorRegistry(t, "api-test-secret-key")
	d.Executors = execReg
	d.Jobs.SetExecutors(execReg)
	d.Instances.SetExecutors(execReg)

	g := buildAPI(d, store, login)

	// 1. 未登录返回 401
	w := authReq(t, g, "GET", "/api/executors", nil, "")
	wantCode(t, "未登录访问 /api/executors", w, http.StatusUnauthorized)

	// 2. admin 角色可读取
	adminTok := loginAs(t, g, "admin", "admin123")
	w = authReq(t, g, "GET", "/api/executors", nil, adminTok)
	wantCode(t, "admin 访问 /api/executors", w, http.StatusOK)

	var resp struct {
		Code int                   `json:"code"`
		Data []domain.ExecutorMeta `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("解析响应失败: %v, body=%s", err, w.Body.String())
	}
	if len(resp.Data) != 2 {
		t.Fatalf("应返回 2 个执行器元数据, got %d: %+v", len(resp.Data), resp.Data)
	}
	if resp.Data[0].Type != "http" || resp.Data[0].ConfigRequired {
		t.Fatalf("第 1 个执行器应为 http 且非必填, got %+v", resp.Data[0])
	}
	if resp.Data[1].Type != "aliyun_fc" || !resp.Data[1].ConfigRequired || !strings.Contains(resp.Data[1].ConfigTemplate, "trigger_url") {
		t.Fatalf("第 2 个执行器应为 aliyun_fc 且包含模板, got %+v", resp.Data[1])
	}

	// 3. app 角色同样可读取（不应被 RequireAdmin 或 AppScope 拦截）
	createAppAsAdmin(t, g, adminTok, "fc-app", "app-pass")
	appTok := loginAs(t, g, "fc-app", "app-pass")
	w = authReq(t, g, "GET", "/api/executors", nil, appTok)
	wantCode(t, "app 访问 /api/executors", w, http.StatusOK)
	var appResp struct {
		Data []domain.ExecutorMeta `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &appResp); err != nil {
		t.Fatalf("解析 app 响应失败: %v", err)
	}
	if len(appResp.Data) != 2 || appResp.Data[1].Type != "aliyun_fc" {
		t.Fatalf("app 读取执行器元数据不符: %+v", appResp.Data)
	}

	// 4. Executors 为 nil 时返回空数组而非 null
	dNil, _ := newDeps(t)
	w = req(t, "GET", "/api/executors", nil, dNil)
	wantCode(t, "nil Executors 返回 200", w, http.StatusOK)
	if !strings.Contains(w.Body.String(), `"data":[]`) {
		t.Fatalf("nil Executors 应返回空数组, got %s", w.Body.String())
	}
}

// TestJobExecutorConfigAPI 覆盖 Review Focus #1、#2、#4：
// 创建校验与脱敏、更新非执行器字段保留原配置、同类型更新保留 "******" 不丢密钥、
// 跨类型切换拒绝 "******" 或空配置、更换错误 secret_key 降级不 500 且不泄密。
func TestJobExecutorConfigAPI(t *testing.T) {
	d, st := newDeps(t)
	execReg := newTestExecutorRegistry(t, "k1-prod-secret")
	d.Executors = execReg
	d.Jobs.SetExecutors(execReg)
	d.Instances.SetExecutors(execReg)

	// 创建 App
	w := req(t, "POST", "/api/apps", CreateAppReq{AppName: "fc-demo", Password: "p"}, d)
	wantCode(t, "createApp", w, http.StatusOK)
	appID := int64(bodyData(t, w)["data"].(map[string]any)["id"].(float64))

	// 1. 新建 aliyun_fc 传非法 JSON5 → 400
	w = req(t, "POST", "/api/apps/"+itoa(appID)+"/jobs", CreateJobReq{
		Name:           "bad-json5",
		ExecuteType:    "aliyun_fc",
		ExecutorConfig: "{ bad",
		ScheduleKind:   "api",
	}, d)
	wantCode(t, "非法 JSON5 应 400", w, http.StatusBadRequest)

	// 2. 新建 aliyun_fc 传脱敏占位 "******" → 400（Review Focus #2）
	maskedCfg := strings.Replace(testValidFCConfigJSON5, "real-top-secret-xyz", aliyunfc.SecretMask, 1)
	w = req(t, "POST", "/api/apps/"+itoa(appID)+"/jobs", CreateJobReq{
		Name:           "masked-secret",
		ExecuteType:    "aliyun_fc",
		ExecutorConfig: maskedCfg,
		ScheduleKind:   "api",
	}, d)
	wantCode(t, "新建传 ****** 应 400", w, http.StatusBadRequest)

	// 3. 合法创建 aliyun_fc 任务 → 200，响应已脱敏，DB 已加密
	w = req(t, "POST", "/api/apps/"+itoa(appID)+"/jobs", CreateJobReq{
		Name:           "fc-job",
		ExecuteType:    "aliyun_fc",
		ExecutorConfig: testValidFCConfigJSON5,
		ScheduleKind:   "api",
	}, d)
	wantCode(t, "合法创建 aliyun_fc 任务", w, http.StatusOK)
	created := bodyData(t, w)["data"].(map[string]any)
	jobID := int64(created["id"].(float64))
	gotCfg, _ := created["executor_config"].(string)
	if strings.Contains(gotCfg, "real-top-secret-xyz") || strings.Contains(gotCfg, "enc:v1:") {
		t.Fatalf("创建响应泄露了明文密钥或密文: %s", gotCfg)
	}
	if !strings.Contains(gotCfg, `"******"`) || !strings.Contains(gotCfg, "// 业务注释：必须保留") {
		t.Fatalf("创建响应应脱敏为 ****** 且保留 JSON5 注释, got: %s", gotCfg)
	}

	// 检查 DB 实际落盘为密文
	storedJob, err := st.Job.Get(appID, jobID)
	if err != nil {
		t.Fatalf("查库失败: %v", err)
	}
	if !strings.HasPrefix(storedJob.ExecutorConfig, "enc:v1:") {
		t.Fatalf("DB 中 executor_config 应为 enc:v1: 密文, got: %q", storedJob.ExecutorConfig)
	}
	origStoredCipher := storedJob.ExecutorConfig

	// 4. GET 列表与详情同样返回脱敏配置
	w = req(t, "GET", "/api/apps/"+itoa(appID)+"/jobs", nil, d)
	wantCode(t, "listJobs", w, http.StatusOK)
	list := bodyData(t, w)["data"].(map[string]any)["list"].([]any)
	listCfg := list[0].(map[string]any)["executor_config"].(string)
	if strings.Contains(listCfg, "real-top-secret-xyz") || !strings.Contains(listCfg, `"******"`) {
		t.Fatalf("listJobs 脱敏不符: %s", listCfg)
	}

	w = req(t, "GET", "/api/apps/"+itoa(appID)+"/jobs/"+itoa(jobID), nil, d)
	wantCode(t, "getJob", w, http.StatusOK)
	detailCfg := bodyData(t, w)["data"].(map[string]any)["executor_config"].(string)
	if strings.Contains(detailCfg, "real-top-secret-xyz") || !strings.Contains(detailCfg, `"******"`) {
		t.Fatalf("getJob 脱敏不符: %s", detailCfg)
	}

	// 5. PUT 仅改 enabled=false（不传 executor_config）→ 保留原配置与密钥（Review Focus #1）
	disabled := false
	w = req(t, "PUT", "/api/apps/"+itoa(appID)+"/jobs/"+itoa(jobID), UpdateJobReq{Enabled: &disabled}, d)
	wantCode(t, "仅更新 enabled", w, http.StatusOK)
	afterToggle, err := st.Job.Get(appID, jobID)
	if err != nil {
		t.Fatalf("查库失败: %v", err)
	}
	if afterToggle.ExecutorConfig != origStoredCipher {
		t.Fatalf("仅改 enabled 不应改动原 DB executor_config")
	}

	// 6. PUT 同类型更新，保留 "******" 修改 poll_interval_sec → 原真实密钥自动继承
	updatedMasked := strings.Replace(maskedCfg, `"poll_interval_sec": 30`, `"poll_interval_sec": 60`, 1)
	w = req(t, "PUT", "/api/apps/"+itoa(appID)+"/jobs/"+itoa(jobID), UpdateJobReq{
		ExecutorConfig: &updatedMasked,
	}, d)
	wantCode(t, "同类型更新保留 ******", w, http.StatusOK)
	afterUpdate, err := st.Job.Get(appID, jobID)
	if err != nil {
		t.Fatalf("查库失败: %v", err)
	}
	plainAfterUpdate, err := execReg.OpenConfig(afterUpdate.ExecutorConfig)
	if err != nil {
		t.Fatalf("解密更新后配置失败: %v", err)
	}
	if !strings.Contains(plainAfterUpdate, "real-top-secret-xyz") || !strings.Contains(plainAfterUpdate, `"poll_interval_sec": 60`) {
		t.Fatalf("同类型更新后应保留原密钥且更新新字段, got: %s", plainAfterUpdate)
	}

	// 7. 新建 http 任务后切换为 aliyun_fc，不传配置或传 "******" → 400（Review Focus #2）
	w = req(t, "POST", "/api/apps/"+itoa(appID)+"/jobs", CreateJobReq{
		Name:         "http-job",
		ExecuteType:  "http",
		ScheduleKind: "api",
	}, d)
	wantCode(t, "创建 http 任务", w, http.StatusOK)
	httpJobID := int64(bodyData(t, w)["data"].(map[string]any)["id"].(float64))

	fcType := "aliyun_fc"
	w = req(t, "PUT", "/api/apps/"+itoa(appID)+"/jobs/"+itoa(httpJobID), UpdateJobReq{
		ExecuteType: &fcType,
	}, d)
	wantCode(t, "http 切 aliyun_fc 缺配置应 400", w, http.StatusBadRequest)

	w = req(t, "PUT", "/api/apps/"+itoa(appID)+"/jobs/"+itoa(httpJobID), UpdateJobReq{
		ExecuteType:    &fcType,
		ExecutorConfig: &maskedCfg,
	}, d)
	wantCode(t, "http 切 aliyun_fc 传 ****** 应 400", w, http.StatusBadRequest)

	// 8. 更换错误 secret_key：查询列表与详情仍返回 200，且返回安全占位串，不含 enc:v1: 或明文密钥（Review Focus #4）
	wrongReg := newTestExecutorRegistry(t, "wrong-secret-key")
	dWrong := d
	dWrong.Executors = wrongReg

	w = req(t, "GET", "/api/apps/"+itoa(appID)+"/jobs/"+itoa(jobID), nil, dWrong)
	wantCode(t, "错密钥 getJob 应 200 降级", w, http.StatusOK)
	degradedCfg := bodyData(t, w)["data"].(map[string]any)["executor_config"].(string)
	if degradedCfg != executor.UnreadableConfigPlaceholder {
		t.Fatalf("错密钥 getJob 应返回安全占位串 %q, got %q", executor.UnreadableConfigPlaceholder, degradedCfg)
	}
	if strings.Contains(degradedCfg, "enc:v1:") || strings.Contains(degradedCfg, "real-top-secret-xyz") {
		t.Fatalf("错密钥降级响应泄露密文或明文: %q", degradedCfg)
	}

	w = req(t, "GET", "/api/apps/"+itoa(appID)+"/jobs", nil, dWrong)
	wantCode(t, "错密钥 listJobs 应 200 降级", w, http.StatusOK)
	if strings.Contains(w.Body.String(), "enc:v1:") || strings.Contains(w.Body.String(), "real-top-secret-xyz") {
		t.Fatalf("错密钥 listJobs 响应泄露密文或明文: %s", w.Body.String())
	}

	// 9. JobToViewWithExecutor 在 mgr==nil 时绝不透出非空存储配置
	viewNilMgr := JobToViewWithExecutor(afterUpdate, nil)
	if viewNilMgr.ExecutorConfig != "" {
		t.Fatalf("mgr==nil 时不应透出非空存储配置, got %q", viewNilMgr.ExecutorConfig)
	}
}
