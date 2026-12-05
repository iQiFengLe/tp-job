package powerjob

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
	"tp-job/internal/executor"
	"tp-job/internal/executor/aliyunfc"
	"tp-job/internal/executor/httpexec"
	"tp-job/internal/secretbox"
	"tp-job/internal/workerreg"
)

// TestPriorityFromInstanceParams 锁定 instanceParams 内 JSON priority 的解析与容错。
// 约定:非 JSON / 无 priority / 类型不可识别一律回退 0(保持原触发行为)。
func TestPriorityFromInstanceParams(t *testing.T) {
	cases := []struct {
		name   string
		params string
		want   int
	}{
		{"空串回退0", "", 0},
		{"非JSON回退0", "not-a-json", 0},
		{"JSON无priority回退0", `{"foo":"bar"}`, 0},
		{"priority数字", `{"priority":5}`, 5},
		{"priority夹在其他业务字段中", `{"bizId":42,"priority":7,"extra":"x"}`, 7},
		{"priority字符串数字", `{"priority":"3"}`, 3},
		{"priority字符串带空白", `{"priority":" 9 "}`, 9},
		{"priority非数字字符串回退0", `{"priority":"high"}`, 0},
		{"priority为null回退0", `{"priority":null}`, 0},
		{"priority为布尔回退0", `{"priority":true}`, 0},
		{"priority浮点截断", `{"priority":5.9}`, 5},
		{"priority零值", `{"priority":0}`, 0},
		{"priority负值", `{"priority":-2}`, -2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := priorityFromInstanceParams(tc.params); got != tc.want {
				t.Fatalf("priorityFromInstanceParams(%q) = %d, want %d", tc.params, got, tc.want)
			}
		})
	}
}

func TestOpenApiSaveAndFetchJobCallbackHeaders(t *testing.T) {
	d, st := newOpenApiDeps(t)
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})

	g := gin.New()
	RegisterOpenApi(g.Group("/openApi"), d)
	postJSON := func(path string, body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest("POST", path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}
	postForm := func(path string, vals url.Values) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", path, strings.NewReader(vals.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}

	// saveJob 创建含 callbackUrl & callbackHeaders
	w := postJSON("/openApi/saveJob", map[string]any{
		"appId": 1, "jobName": "file-job", "enable": true,
		"callbackUrl":     "https://biz.example.com/hook",
		"callbackHeaders": map[string]string{"x-api-key": "k1"},
	})
	var createResp ResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &createResp)
	if !createResp.Success {
		t.Fatalf("saveJob 创建应成功: %+v", createResp)
	}
	jobID := int64(createResp.Data.(float64))

	// fetchJob 回显 callbackUrl & callbackHeaders
	w = postForm("/openApi/fetchJob", url.Values{"appId": {"1"}, "jobId": {strconv.FormatInt(jobID, 10)}})
	var fetchResp struct {
		Success bool       `json:"success"`
		Data    JobInfoDTO `json:"data"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &fetchResp)
	if !fetchResp.Success || fetchResp.Data.CallbackURL != "https://biz.example.com/hook" ||
		!reflect.DeepEqual(fetchResp.Data.CallbackHeaders, map[string]string{"X-Api-Key": "k1"}) {
		t.Fatalf("fetchJob 回显不符: %+v", fetchResp)
	}

	// exportJob 同步输出 callbackUrl & callbackHeaders
	w = postForm("/openApi/exportJob", url.Values{"appId": {"1"}, "jobId": {strconv.FormatInt(jobID, 10)}})
	var expResp struct {
		Success bool           `json:"success"`
		Data    map[string]any `json:"data"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &expResp)
	if !expResp.Success || expResp.Data["callbackUrl"] != "https://biz.example.com/hook" || expResp.Data["callbackHeaders"] == nil {
		t.Fatalf("exportJob 缺少 callbackUrl/callbackHeaders: %+v", expResp)
	}

	// saveJob 更新不传 callbackHeaders → 保持原值
	w = postJSON("/openApi/saveJob", map[string]any{"id": jobID, "appId": 1, "jobDescription": "updated"})
	var updResp ResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &updResp)
	if !updResp.Success {
		t.Fatalf("saveJob 更新失败: %+v", updResp)
	}
	gotJob, _ := st.Job.Get(1, jobID)
	if !reflect.DeepEqual(gotJob.ParseOptions().CallbackHeaders, map[string]string{"X-Api-Key": "k1"}) {
		t.Fatalf("未传 callbackHeaders 应保留原值: %+v", gotJob.ParseOptions())
	}

	// saveJob 传空 callbackHeaders: {} → 清空
	w = postJSON("/openApi/saveJob", map[string]any{"id": jobID, "appId": 1, "callbackHeaders": map[string]string{}})
	_ = json.Unmarshal(w.Body.Bytes(), &updResp)
	if !updResp.Success {
		t.Fatalf("saveJob 清空 callbackHeaders 失败: %+v", updResp)
	}
	gotJob, _ = st.Job.Get(1, jobID)
	if len(gotJob.ParseOptions().CallbackHeaders) != 0 {
		t.Fatalf("传 {} 应清空 callbackHeaders: %+v", gotJob.ParseOptions())
	}
}

func TestOpenApiRunJobCallbackHeadersAndStripping(t *testing.T) {
	d, st := newOpenApiDeps(t)
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	job := &domain.Job{AppID: 1, Name: "j", ScheduleKind: "api", ExecuteType: "http", Enabled: true}
	_ = d.Jobs.Create(job)

	g := gin.New()
	RegisterOpenApi(g.Group("/openApi"), d)
	postForm := func(path string, vals url.Values) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", path, strings.NewReader(vals.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}
	postJSON := func(path string, body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest("POST", path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}

	// 1. runJob form callbackHeaders + 非 JSON instanceParams 原样透传
	w := postForm("/openApi/runJob", url.Values{
		"appId":           {"1"},
		"jobId":           {strconv.FormatInt(job.ID, 10)},
		"instanceParams":  {"file-123"},
		"callbackHeaders": {`{"x-auth":"tok1"}`},
	})
	var res ResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &res)
	if !res.Success {
		t.Fatalf("runJob 应成功: %+v", res)
	}
	ins1, _ := st.Instance.Get(int64(res.Data.(float64)))
	if ins1.JobInstanceParams != "file-123" {
		t.Fatalf("普通非 JSON instanceParams 应原样透传, got %q", ins1.JobInstanceParams)
	}
	if !reflect.DeepEqual(ins1.ParseCallbackHeaders(), map[string]string{"X-Auth": "tok1"}) {
		t.Fatalf("runJob callbackHeaders 落库不符: %+v", ins1.ParseCallbackHeaders())
	}

	// 2. runJob2 instanceParams 含 callbackHeaders + 顶层 callbackHeaders 覆盖并从 instanceParams 剥离
	w = postJSON("/openApi/runJob2", map[string]any{
		"appId":           1,
		"jobId":           job.ID,
		"instanceParams":  `{"fileId":9,"callbackHeaders":{"X-A":"from-param","X-B":"keep"}}`,
		"callbackHeaders": map[string]string{"x-a": "from-top"},
	})
	var pRes PowerResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &pRes)
	if !pRes.Success {
		t.Fatalf("runJob2 应成功: %+v", pRes)
	}
	ins2, _ := st.Instance.Get(int64(pRes.Data.(float64)))
	if strings.Contains(ins2.JobInstanceParams, "callbackHeaders") || strings.Contains(ins2.JobInstanceParams, "from-param") {
		t.Fatalf("instanceParams 中的 callbackHeaders 应被剥离防泄露给 worker, got %q", ins2.JobInstanceParams)
	}
	var parsedParams map[string]any
	if err := json.Unmarshal([]byte(ins2.JobInstanceParams), &parsedParams); err != nil || parsedParams["fileId"] != float64(9) {
		t.Fatalf("剥离后其余业务字段应保留, got %q", ins2.JobInstanceParams)
	}
	wantHdrs := map[string]string{"X-A": "from-top", "X-B": "keep"}
	if !reflect.DeepEqual(ins2.ParseCallbackHeaders(), wantHdrs) {
		t.Fatalf("顶层与 instanceParams 合并结果不符: got=%v want=%v", ins2.ParseCallbackHeaders(), wantHdrs)
	}

	// 3. 非法 form callbackHeaders / 非法 instanceParams.callbackHeaders / 保留头均应 fail 且不创建实例
	var beforeCnt int64
	st.DB.Model(&domain.Instance{}).Count(&beforeCnt)

	w = postForm("/openApi/runJob", url.Values{"appId": {"1"}, "jobId": {strconv.FormatInt(job.ID, 10)}, "callbackHeaders": {"not-json"}})
	_ = json.Unmarshal(w.Body.Bytes(), &res)
	if res.Success {
		t.Error("非法 form callbackHeaders 应 fail")
	}
	w = postJSON("/openApi/runJob2", map[string]any{"appId": 1, "jobId": job.ID, "instanceParams": `{"callbackHeaders":"bad"}`})
	_ = json.Unmarshal(w.Body.Bytes(), &pRes)
	if pRes.Success {
		t.Error("非对象 instanceParams.callbackHeaders 应 fail")
	}
	w = postJSON("/openApi/runJob2", map[string]any{"appId": 1, "jobId": job.ID, "callbackHeaders": map[string]string{"Host": "evil"}})
	_ = json.Unmarshal(w.Body.Bytes(), &pRes)
	if pRes.Success {
		t.Error("保留头 Host 应 fail")
	}

	var afterCnt int64
	st.DB.Model(&domain.Instance{}).Count(&afterCnt)
	if afterCnt != beforeCnt {
		t.Fatalf("非法回调头不应创建实例: before=%d after=%d", beforeCnt, afterCnt)
	}
}

func TestOpenApiFetchInstanceBySingleAndRoot(t *testing.T) {
	d, st := newOpenApiDeps(t)
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	_ = st.App.Create(&domain.App{ID: 2, AppName: "b"})
	root := &domain.Instance{JobID: 10, AppID: 1, Status: domain.StatusFailed, Progress: 0, TriggerTime: time.Now()}
	_ = st.Instance.Create(root)

	g := gin.New()
	RegisterOpenApi(g.Group("/openApi"), d)
	postForm := func(path string, vals url.Values) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", path, strings.NewReader(vals.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}

	// 1. 未重试时按 rootInstanceId 查应返回 root 本身, 且 JSON 显式包含 "progress":0
	w := postForm("/openApi/fetchInstanceInfo", url.Values{"rootInstanceId": {strconv.FormatInt(root.ID, 10)}})
	if !strings.Contains(w.Body.String(), `"progress":0`) {
		t.Fatalf("progress=0 时 JSON 应显式输出 progress:0, body=%s", w.Body.String())
	}
	var infoResp struct {
		Success bool            `json:"success"`
		Data    InstanceInfoDTO `json:"data"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &infoResp)
	if !infoResp.Success || infoResp.Data.InstanceID != root.ID || infoResp.Data.RootInstanceID != root.ID {
		t.Fatalf("未重试 rootInstanceId 查询不符: %+v", infoResp)
	}

	// 2. 增加重试子实例后: rootInstanceId 查最新子实例, instanceId 查原实例
	r1 := &domain.Instance{
		JobID: 10, AppID: 1, Status: domain.StatusRunning, RetryIndex: 1, RootInstanceID: root.ID,
		Progress: 60.5, ProgressMessage: "step2", TriggerTime: time.Now().Add(time.Second),
	}
	_ = st.Instance.Create(r1)

	w = postForm("/openApi/fetchInstanceInfo", url.Values{"rootInstanceId": {strconv.FormatInt(root.ID, 10)}})
	_ = json.Unmarshal(w.Body.Bytes(), &infoResp)
	if !infoResp.Success || infoResp.Data.InstanceID != r1.ID || infoResp.Data.RootInstanceID != root.ID ||
		infoResp.Data.Progress != 60.5 || infoResp.Data.ProgressMessage != "step2" {
		t.Fatalf("重试后 rootInstanceId 应返最新子实例: %+v", infoResp)
	}

	// fetchInstanceStatus 也支持 rootInstanceId
	w = postForm("/openApi/fetchInstanceStatus", url.Values{"rootInstanceId": {strconv.FormatInt(root.ID, 10)}})
	var stResp ResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &stResp)
	if !stResp.Success || int(stResp.Data.(float64)) != WireRunning {
		t.Fatalf("fetchInstanceStatus(rootInstanceId) 应返 running(3), got %+v", stResp)
	}

	// 传单个 instanceId=root.ID 仍返回 root
	w = postForm("/openApi/fetchInstanceInfo", url.Values{"instanceId": {strconv.FormatInt(root.ID, 10)}})
	_ = json.Unmarshal(w.Body.Bytes(), &infoResp)
	if !infoResp.Success || infoResp.Data.InstanceID != root.ID {
		t.Fatalf("传单个 instanceId 应返该实例, got %+v", infoResp)
	}

	// 同时传 instanceId 与 rootInstanceId → fail
	w = postForm("/openApi/fetchInstanceInfo", url.Values{
		"instanceId": {strconv.FormatInt(root.ID, 10)}, "rootInstanceId": {strconv.FormatInt(root.ID, 10)},
	})
	var failResp ResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &failResp)
	if failResp.Success {
		t.Error("同时传 instanceId 和 rootInstanceId 应 fail")
	}

	// 两者都不传 → fail
	w = postForm("/openApi/fetchInstanceInfo", url.Values{})
	_ = json.Unmarshal(w.Body.Bytes(), &failResp)
	if failResp.Success {
		t.Error("未传 instanceId/rootInstanceId 应 fail")
	}

	// 跨 appId 归属校验 → fail
	w = postForm("/openApi/fetchInstanceInfo", url.Values{
		"rootInstanceId": {strconv.FormatInt(root.ID, 10)}, "appId": {"2"},
	})
	_ = json.Unmarshal(w.Body.Bytes(), &failResp)
	if failResp.Success {
		t.Error("跨 app 查询应 fail")
	}
}

func TestOpenApiQueryInstanceRootAndLatestOnly(t *testing.T) {
	d, st := newOpenApiDeps(t)
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	root := &domain.Instance{JobID: 10, AppID: 1, Status: domain.StatusFailed, TriggerTime: time.Now()}
	_ = st.Instance.Create(root)
	r1 := &domain.Instance{
		JobID: 10, AppID: 1, Status: domain.StatusRunning, RetryIndex: 1, RootInstanceID: root.ID,
		Progress: 75.25, ProgressMessage: "almost", TriggerTime: time.Now().Add(time.Second),
	}
	_ = st.Instance.Create(r1)

	g := gin.New()
	RegisterOpenApi(g.Group("/openApi"), d)
	postJSON := func(body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest("POST", "/openApi/queryInstance", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}

	// latestOnly=false: 整条链 2 条(含根与子)
	w := postJSON(map[string]any{"rootInstanceIdEq": root.ID, "latestOnly": false})
	var resp struct {
		Success bool `json:"success"`
		Data    struct {
			TotalItems int64             `json:"totalItems"`
			Data       []InstanceInfoDTO `json:"data"`
		} `json:"data"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &resp)
	if !resp.Success || resp.Data.TotalItems != 2 || len(resp.Data.Data) != 2 {
		t.Fatalf("latestOnly=false 应返回整条链 2 条: %+v", resp)
	}

	// latestOnly=true: 仅最新 1 条 r1
	w = postJSON(map[string]any{"rootInstanceIdEq": root.ID, "latestOnly": true})
	_ = json.Unmarshal(w.Body.Bytes(), &resp)
	if !resp.Success || resp.Data.TotalItems != 1 || len(resp.Data.Data) != 1 ||
		resp.Data.Data[0].InstanceID != r1.ID || resp.Data.Data[0].Progress != 75.25 {
		t.Fatalf("latestOnly=true 应只返最新子实例 r1: %+v", resp)
	}
}

func TestOpenApiCallbackHeadersRejectsNullAndNonString(t *testing.T) {
	d, st := newOpenApiDeps(t)
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	job := &domain.Job{AppID: 1, Name: "j", ScheduleKind: "api", ExecuteType: "http", Enabled: true}
	_ = d.Jobs.Create(job)

	g := gin.New()
	RegisterOpenApi(g.Group("/openApi"), d)
	postForm := func(path string, vals url.Values) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", path, strings.NewReader(vals.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}
	postJSON := func(path string, raw string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", path, strings.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}

	var res ResultDTO
	var pRes PowerResultDTO
	// 1. runJob form callbackHeaders 含 null / 数字
	for _, bad := range []string{`{"X-A":null}`, `{"X-A":123}`} {
		w := postForm("/openApi/runJob", url.Values{
			"appId": {"1"}, "jobId": {strconv.FormatInt(job.ID, 10)}, "callbackHeaders": {bad},
		})
		_ = json.Unmarshal(w.Body.Bytes(), &res)
		if res.Success {
			t.Errorf("runJob form callbackHeaders=%s 应 fail", bad)
		}
	}
	// 2. runJob2 顶层 callbackHeaders 含 null / 数字
	for _, bad := range []string{`{"appId":1,"jobId":1,"callbackHeaders":{"X-A":null}}`, `{"appId":1,"jobId":1,"callbackHeaders":{"X-A":123}}`} {
		w := postJSON("/openApi/runJob2", bad)
		_ = json.Unmarshal(w.Body.Bytes(), &pRes)
		if pRes.Success {
			t.Errorf("runJob2 %s 应 fail", bad)
		}
	}
	// 3. instanceParams 内 callbackHeaders 含 null / 数字
	for _, bad := range []string{`{"callbackHeaders":{"X-A":null}}`, `{"callbackHeaders":{"X-A":123}}`} {
		b, _ := json.Marshal(map[string]any{"appId": 1, "jobId": job.ID, "instanceParams": bad})
		w := postJSON("/openApi/runJob2", string(b))
		_ = json.Unmarshal(w.Body.Bytes(), &pRes)
		if pRes.Success {
			t.Errorf("runJob2 instanceParams=%s 应 fail", bad)
		}
	}
	// 4. saveJob callbackHeaders 含 null
	w := postJSON("/openApi/saveJob", `{"appId":1,"jobName":"badnull","callbackHeaders":{"X-A":null}}`)
	_ = json.Unmarshal(w.Body.Bytes(), &res)
	if res.Success {
		t.Error("saveJob callbackHeaders 含 null 应 fail")
	}
	var cnt int64
	st.DB.Model(&domain.Instance{}).Count(&cnt)
	if cnt != 0 {
		t.Fatalf("非法 null/非字符串 callbackHeaders 不应创建实例, got %d", cnt)
	}
}

func TestOpenApiQueryInstanceRootEdgeCases(t *testing.T) {
	d, st := newOpenApiDeps(t)
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	root := &domain.Instance{JobID: 10, AppID: 1, Status: domain.StatusFailed, TriggerTime: time.Now()}
	_ = st.Instance.Create(root)
	r1 := &domain.Instance{JobID: 10, AppID: 1, Status: domain.StatusRunning, RetryIndex: 1, RootInstanceID: root.ID, TriggerTime: time.Now().Add(time.Second)}
	_ = st.Instance.Create(r1)

	g := gin.New()
	RegisterOpenApi(g.Group("/openApi"), d)
	postJSON := func(body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest("POST", "/openApi/queryInstance", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}

	var resp struct {
		Success bool `json:"success"`
		Data    struct {
			TotalItems int64             `json:"totalItems"`
			Data       []InstanceInfoDTO `json:"data"`
		} `json:"data"`
	}
	// rootInstanceIdEq=0 & latestOnly=false 应返回空, 而非全表实例
	w := postJSON(map[string]any{"rootInstanceIdEq": 0, "latestOnly": false})
	_ = json.Unmarshal(w.Body.Bytes(), &resp)
	if !resp.Success || resp.Data.TotalItems != 0 || len(resp.Data.Data) != 0 {
		t.Fatalf("rootInstanceIdEq=0 应返空集合, got %+v", resp)
	}

	// latestOnly=true 叠加不匹配的 statusIn / jobIdEq 应返回空
	w = postJSON(map[string]any{"rootInstanceIdEq": root.ID, "latestOnly": true, "statusIn": []int{WireSucceed}})
	_ = json.Unmarshal(w.Body.Bytes(), &resp)
	if !resp.Success || resp.Data.TotalItems != 0 || len(resp.Data.Data) != 0 {
		t.Fatalf("latestOnly=true 且 statusIn 不匹配应返空, got %+v", resp)
	}
	w = postJSON(map[string]any{"rootInstanceIdEq": root.ID, "latestOnly": true, "jobIdEq": 999})
	_ = json.Unmarshal(w.Body.Bytes(), &resp)
	if !resp.Success || resp.Data.TotalItems != 0 || len(resp.Data.Data) != 0 {
		t.Fatalf("latestOnly=true 且 jobIdEq 不匹配应返空, got %+v", resp)
	}
}

func TestOpenApiSaveFetchExportCopyExecutorAndExtendedConfigs(t *testing.T) {
	d, st := newOpenApiDeps(t)
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})

	reg := workerreg.New(time.Minute, nil)
	execReg := executor.NewRegistry(secretbox.New("test-secret-key"), discardLog())
	if err := execReg.Register(httpexec.New(dispatch.New(reg, time.Second))); err != nil {
		t.Fatal(err)
	}
	if err := execReg.Register(aliyunfc.New()); err != nil {
		t.Fatal(err)
	}
	d.Jobs.SetExecutors(execReg)
	d.Executors = execReg

	g := gin.New()
	RegisterOpenApi(g.Group("/openApi"), d)
	postJSON := func(path string, body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest("POST", path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}
	postForm := func(path string, vals url.Values) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", path, strings.NewReader(vals.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		return w
	}

	fcConfigJSON5 := `{
  // 业务注释必须保留
  "trigger_url": "https://fc-demo.cn-hangzhou-vpc.fcapp.run/worker/runJob",
  "auth_type": "function",
  "account_id": "1234567890123456",
  "region": "cn-hangzhou",
  "function_name": "demo-worker",
  "access_key_id": "LTAI5tDemoKey",
  "access_key_secret": "real-top-secret-xyz",
  "poll_interval_sec": 30,
}`

	// 1. 创建 aliyun_fc 任务 + 5 项扩展配置
	w := postJSON("/openApi/saveJob", map[string]any{
		"appId":              1,
		"jobName":            "fc-job",
		"executorType":       "aliyun_fc",
		"executorConfig":     fcConfigJSON5,
		"maxWaitSeconds":     120,
		"retryIntervalSec":   15,
		"retryJitter":        "0.5:1",
		"retryMaxBackoffSec": 600,
		"defaultPriority":    8,
		"enable":             true,
	})
	var createResp ResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &createResp)
	if !createResp.Success {
		t.Fatalf("saveJob 创建 aliyun_fc 任务应成功: %+v", createResp)
	}
	jobID := int64(createResp.Data.(float64))

	// 验证 DB 密文存储
	dbJob, err := st.Job.Get(1, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(dbJob.ExecutorConfig, "enc:v1:") || strings.Contains(dbJob.ExecutorConfig, "real-top-secret-xyz") {
		t.Fatalf("DB executor_config 应加密存储且不含明文密钥, got %q", dbJob.ExecutorConfig)
	}

	// 2. fetchJob / fetchAllJob / queryJob / exportJob 均回显脱敏配置、executorType 与 5 项扩展配置
	checkDTO := func(name string, dto JobInfoDTO) {
		t.Helper()
		if dto.ExecuteType != 1 || dto.ExecutorType != "aliyun_fc" {
			t.Fatalf("%s ExecuteType/ExecutorType 不符: %+v", name, dto)
		}
		if !strings.Contains(dto.ExecutorConfig, `"access_key_secret": "******"`) ||
			!strings.Contains(dto.ExecutorConfig, "// 业务注释必须保留") ||
			strings.Contains(dto.ExecutorConfig, "real-top-secret-xyz") ||
			strings.Contains(dto.ExecutorConfig, "enc:v1:") {
			t.Fatalf("%s executorConfig 脱敏或注释保留不符: %q", name, dto.ExecutorConfig)
		}
		if dto.MaxWaitSeconds != 120 || dto.RetryIntervalSec != 15 || dto.RetryJitter != "0.5:1" ||
			dto.RetryMaxBackoffSec != 600 || dto.DefaultPriority != 8 {
			t.Fatalf("%s 扩展配置回显不符: %+v", name, dto)
		}
	}

	w = postForm("/openApi/fetchJob", url.Values{"appId": {"1"}, "jobId": {strconv.FormatInt(jobID, 10)}})
	var fetchResp struct {
		Success bool       `json:"success"`
		Data    JobInfoDTO `json:"data"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &fetchResp)
	if !fetchResp.Success {
		t.Fatalf("fetchJob 失败: %+v", fetchResp)
	}
	checkDTO("fetchJob", fetchResp.Data)

	w = postForm("/openApi/fetchAllJob", url.Values{"appId": {"1"}})
	var listResp struct {
		Success bool         `json:"success"`
		Data    []JobInfoDTO `json:"data"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &listResp)
	if !listResp.Success || len(listResp.Data) != 1 {
		t.Fatalf("fetchAllJob 失败: %+v", listResp)
	}
	checkDTO("fetchAllJob", listResp.Data[0])

	w = postJSON("/openApi/queryJob", map[string]any{"appId": 1, "jobNameEq": "fc-job"})
	_ = json.Unmarshal(w.Body.Bytes(), &listResp)
	if !listResp.Success || len(listResp.Data) != 1 {
		t.Fatalf("queryJob 失败: %+v", listResp)
	}
	checkDTO("queryJob", listResp.Data[0])

	w = postForm("/openApi/exportJob", url.Values{"appId": {"1"}, "jobId": {strconv.FormatInt(jobID, 10)}})
	var expResp struct {
		Success bool           `json:"success"`
		Data    map[string]any `json:"data"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &expResp)
	if !expResp.Success || expResp.Data["executeType"] != "STANDALONE" || expResp.Data["executorType"] != "aliyun_fc" ||
		int(expResp.Data["maxWaitSeconds"].(float64)) != 120 || int(expResp.Data["retryIntervalSec"].(float64)) != 15 ||
		expResp.Data["retryJitter"] != "0.5:1" || int(expResp.Data["retryMaxBackoffSec"].(float64)) != 600 ||
		int(expResp.Data["defaultPriority"].(float64)) != 8 {
		t.Fatalf("exportJob 字段不符: %+v", expResp)
	}
	expCfg, _ := expResp.Data["executorConfig"].(string)
	if !strings.Contains(expCfg, `"******"`) || strings.Contains(expCfg, "real-top-secret-xyz") || strings.Contains(expCfg, "enc:v1:") {
		t.Fatalf("exportJob executorConfig 脱敏不符: %q", expCfg)
	}

	// 3. 局部更新不传 executorConfig → 原配置与密钥完整保留
	w = postJSON("/openApi/saveJob", map[string]any{
		"id":              jobID,
		"appId":           1,
		"jobDescription":  "updated-desc",
		"defaultPriority": 12,
	})
	var updResp ResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &updResp)
	if !updResp.Success {
		t.Fatalf("局部更新失败: %+v", updResp)
	}
	afterPartial, _ := st.Job.Get(1, jobID)
	plainAfterPartial, err := execReg.OpenConfig(afterPartial.ExecutorConfig)
	if err != nil || !strings.Contains(plainAfterPartial, "real-top-secret-xyz") || afterPartial.DefaultPriority != 12 {
		t.Fatalf("局部更新应保留原加密密钥并更新 defaultPriority, err=%v plain=%q priority=%d", err, plainAfterPartial, afterPartial.DefaultPriority)
	}

	// 同类型更新传 ****** 继承原密钥并更新其他 FC 字段
	updatedFC := strings.ReplaceAll(fcConfigJSON5, "real-top-secret-xyz", "******")
	updatedFC = strings.ReplaceAll(updatedFC, "demo-worker", "demo-worker-v2")
	w = postJSON("/openApi/saveJob", map[string]any{
		"id":             jobID,
		"appId":          1,
		"executorType":   "aliyun_fc",
		"executorConfig": updatedFC,
	})
	_ = json.Unmarshal(w.Body.Bytes(), &updResp)
	if !updResp.Success {
		t.Fatalf("同类型更新传 ****** 应成功继承原密钥: %+v", updResp)
	}
	afterSameType, _ := st.Job.Get(1, jobID)
	plainAfterSameType, err := execReg.OpenConfig(afterSameType.ExecutorConfig)
	if err != nil || !strings.Contains(plainAfterSameType, "real-top-secret-xyz") || !strings.Contains(plainAfterSameType, "demo-worker-v2") {
		t.Fatalf("同类型更新未正确继承密钥或更新字段: err=%v plain=%q", err, plainAfterSameType)
	}

	// 4. 新建传 ******/空密钥、未知 executorType、http->aliyun_fc 缺配置 均应失败；aliyun_fc->http 应成功并清空配置
	for _, badBody := range []map[string]any{
		{"appId": 1, "jobName": "bad-mask", "executorType": "aliyun_fc", "executorConfig": strings.ReplaceAll(fcConfigJSON5, "real-top-secret-xyz", "******")},
		{"appId": 1, "jobName": "bad-empty-secret", "executorType": "aliyun_fc", "executorConfig": strings.ReplaceAll(fcConfigJSON5, "real-top-secret-xyz", "")},
		{"appId": 1, "jobName": "bad-type", "executorType": "unknown_exec"},
	} {
		w = postJSON("/openApi/saveJob", badBody)
		_ = json.Unmarshal(w.Body.Bytes(), &createResp)
		if createResp.Success {
			t.Fatalf("非法请求应 fail: %+v", badBody)
		}
	}

	// 创建 http 任务再尝试切到 aliyun_fc（不传配置）应失败
	w = postJSON("/openApi/saveJob", map[string]any{"appId": 1, "jobName": "http-job"})
	_ = json.Unmarshal(w.Body.Bytes(), &createResp)
	if !createResp.Success {
		t.Fatalf("创建默认 http 任务失败: %+v", createResp)
	}
	httpJobID := int64(createResp.Data.(float64))
	w = postJSON("/openApi/saveJob", map[string]any{"id": httpJobID, "appId": 1, "executorType": "aliyun_fc"})
	_ = json.Unmarshal(w.Body.Bytes(), &updResp)
	if updResp.Success {
		t.Fatal("http -> aliyun_fc 未传有效 executorConfig 应 fail")
	}

	// 5. copyJob 复制加密 aliyun_fc 任务：拥有独立密文且解密后还原原密钥
	w = postForm("/openApi/copyJob", url.Values{"appId": {"1"}, "jobId": {strconv.FormatInt(jobID, 10)}})
	var copyResp ResultDTO
	_ = json.Unmarshal(w.Body.Bytes(), &copyResp)
	if !copyResp.Success {
		t.Fatalf("copyJob 复制加密 aliyun_fc 任务失败: %+v", copyResp)
	}
	copiedID := int64(copyResp.Data.(float64))
	copiedJob, _ := st.Job.Get(1, copiedID)
	if copiedJob.ExecutorConfig == afterSameType.ExecutorConfig {
		t.Fatal("复制出的任务应使用新 nonce 重新加密，密文不应完全相同")
	}
	plainCopied, err := execReg.OpenConfig(copiedJob.ExecutorConfig)
	if err != nil || !strings.Contains(plainCopied, "real-top-secret-xyz") {
		t.Fatalf("复制出的任务解密后应保留原密钥, err=%v plain=%q", err, plainCopied)
	}

	// aliyun_fc -> http 切换应成功并清空 executor_config
	w = postJSON("/openApi/saveJob", map[string]any{"id": copiedID, "appId": 1, "executorType": "http", "executorConfig": ""})
	_ = json.Unmarshal(w.Body.Bytes(), &updResp)
	if !updResp.Success {
		t.Fatalf("aliyun_fc -> http 切换失败: %+v", updResp)
	}
	switchedJob, _ := st.Job.Get(1, copiedID)
	if switchedJob.ExecuteType != "http" || switchedJob.ExecutorConfig != "" {
		t.Fatalf("切换到 http 后应清空 executor_config, got type=%q cfg=%q", switchedJob.ExecuteType, switchedJob.ExecutorConfig)
	}

	// 6. OpenApiDeps.Executors == nil 时 fetchJob/exportJob 不泄露原始/密文 executorConfig
	dNoExec := d
	dNoExec.Executors = nil
	gNoExec := gin.New()
	RegisterOpenApi(gNoExec.Group("/openApi"), dNoExec)

	req := httptest.NewRequest("POST", "/openApi/fetchJob", strings.NewReader(url.Values{"appId": {"1"}, "jobId": {strconv.FormatInt(jobID, 10)}}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	wNoExec := httptest.NewRecorder()
	gNoExec.ServeHTTP(wNoExec, req)
	var fetchRespNoExec struct {
		Success bool       `json:"success"`
		Data    JobInfoDTO `json:"data"`
	}
	_ = json.Unmarshal(wNoExec.Body.Bytes(), &fetchRespNoExec)
	if !fetchRespNoExec.Success || fetchRespNoExec.Data.ExecutorConfig != "" {
		t.Fatalf("Executors=nil 时 fetchJob 不应泄露 executorConfig, got %q", fetchRespNoExec.Data.ExecutorConfig)
	}

	reqExp := httptest.NewRequest("POST", "/openApi/exportJob", strings.NewReader(url.Values{"appId": {"1"}, "jobId": {strconv.FormatInt(jobID, 10)}}.Encode()))
	reqExp.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	wExpNoExec := httptest.NewRecorder()
	gNoExec.ServeHTTP(wExpNoExec, reqExp)
	var expRespNoExec struct {
		Success bool           `json:"success"`
		Data    map[string]any `json:"data"`
	}
	_ = json.Unmarshal(wExpNoExec.Body.Bytes(), &expRespNoExec)
	if !expRespNoExec.Success || expRespNoExec.Data["executorConfig"] != nil {
		t.Fatalf("Executors=nil 时 exportJob 不应泄露 executorConfig, got %v", expRespNoExec.Data["executorConfig"])
	}
}
