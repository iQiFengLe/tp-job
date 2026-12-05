package aliyunfc

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
	"tp-job/internal/json5util"
)

const validConfigJSON5 = `{
  // 数据面触发器配置
  "trigger_url": "https://demo-func.cn-hangzhou-vpc.fcapp.run/worker/runJob",
  "auth_type": "anonymous",
  /* 自定义请求头注释 */
  "trigger_headers": {
    "X-Custom-Token": "tok-123",
  },
  "account_id": "1234567890123456",
  "region": "cn-hangzhou",
  "function_name": "my-worker-func",
  "qualifier": "PROD",
  "access_key_id": "LTAI5tTestKeyID",
  "access_key_secret": "SuperSecretValue123", // 真实密钥注释
  "task_id_prefix": "tpjob",
  "poll_interval_sec": 30,
  "dispatch_timeout_sec": 15,
}`

func TestVerifyConfig(t *testing.T) {
	d := New()

	// 验证元数据和默认模板合法 JSON5
	meta := d.Meta()
	if meta.Type != Type || !meta.ConfigRequired || d.UsesHeartbeatRegistry() {
		t.Fatalf("Meta/UsesHeartbeatRegistry 异常: %+v usesHB=%v", meta, d.UsesHeartbeatRegistry())
	}
	if _, err := json5util.ToJSON(meta.ConfigTemplate); err != nil {
		t.Fatalf("默认模板应为合法 JSON5: %v", err)
	}

	if err := d.VerifyConfig(validConfigJSON5); err != nil {
		t.Fatalf("合法 JSON5 配置应通过校验，got err: %v", err)
	}

	// 验证最小合法配置（仅必填字段，其余走默认值）
	minimal := `{
		trigger_url: 'https://demo.fcapp.run/worker/runJob',
		account_id: '123456',
		region: 'cn-shanghai',
		function_name: 'fn-1',
		access_key_id: 'ak1',
		access_key_secret: 'sk1',
	}`
	if err := d.VerifyConfig(minimal); err != nil {
		t.Fatalf("最小合法配置应通过校验，got err: %v", err)
	}

	// 验证允许 api_endpoint 带自定义端点
	withEndpoint := `{
		"trigger_url": "http://127.0.0.1:9000/worker/runJob",
		"auth_type": "function",
		"account_id": "123456",
		"region": "cn-hangzhou",
		"function_name": "fn-1",
		"access_key_id": "ak1",
		"access_key_secret": "sk1",
		"api_endpoint": "http://127.0.0.1:18080"
	}`
	if err := d.VerifyConfig(withEndpoint); err != nil {
		t.Fatalf("带 api_endpoint 与 auth_type=function 配置应通过校验，got err: %v", err)
	}

	cases := []struct {
		name string
		raw  string
	}{
		{"空配置", ""},
		{"非对象顶层null", "null"},
		{"非对象顶层数组", "[]"},
		{"非法JSON5语法", `{ "trigger_url": "https://a.com"`},
		{"未知字段triggerUrl", `{
			"triggerUrl": "https://a.com",
			"trigger_url": "https://a.com",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"缺少trigger_url", `{
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"非法trigger_url协议", `{
			"trigger_url": "ftp://example.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"非法trigger_url缺少host", `{
			"trigger_url": "https:///run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"非法auth_type", `{
			"trigger_url": "https://a.com/run",
			"auth_type": "basic",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"缺少account_id", `{
			"trigger_url": "https://a.com/run",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"非法account_id含斜杠", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123/456",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"缺少region", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"非法region含大写", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "CN-Hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"缺少function_name", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"非法function_name含斜杠", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "a/b",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"非法qualifier含问号", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"qualifier": "v1?x=1",
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`},
		{"缺少access_key_id", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_secret": "sk"
		}`},
		{"缺少access_key_secret", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak"
		}`},
		{"access_key_secret为脱敏占位符", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "******"
		}`},
		{"非法api_endpoint含path", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"api_endpoint": "https://fc.example.com/extra/path"
		}`},
		{"非法task_id_prefix数字开头", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"task_id_prefix": "1bad"
		}`},
		{"poll_interval_sec过小", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"poll_interval_sec": 5
		}`},
		{"poll_interval_sec过大", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"poll_interval_sec": 4000
		}`},
		{"dispatch_timeout_sec过大", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"dispatch_timeout_sec": 200
		}`},
		{"dispatch_timeout_sec为负数", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"dispatch_timeout_sec": -1
		}`},
		{"trigger_headers覆盖x-fc-invocation-type", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"trigger_headers": { "X-Fc-Invocation-Type": "Sync" }
		}`},
		{"trigger_headers覆盖x-fc-async-task-id", `{
			"trigger_url": "https://a.com/run",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"trigger_headers": { "x-fc-async-task-id": "custom" }
		}`},
		{"function模式覆盖authorization", `{
			"trigger_url": "https://a.com/run",
			"auth_type": "function",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"trigger_headers": { "Authorization": "Bearer x" }
		}`},
		{"function模式覆盖x-acs-date", `{
			"trigger_url": "https://a.com/run",
			"auth_type": "function",
			"account_id": "123",
			"region": "cn-hangzhou",
			"function_name": "fn",
			"access_key_id": "ak",
			"access_key_secret": "sk",
			"trigger_headers": { "X-Acs-Date": "2026-01-01T00:00:00Z" }
		}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := d.VerifyConfig(tc.raw); err == nil {
				t.Fatalf("期望 %s 校验失败，但返回 nil", tc.name)
			}
		})
	}
}

func TestMergeSecretsAndSanitizeConfig(t *testing.T) {
	d := New()

	// 1. SanitizeConfig 替换真实密钥为 "******" 并完整保留注释
	sanitized := d.SanitizeConfig(validConfigJSON5)
	if strings.Contains(sanitized, "SuperSecretValue123") {
		t.Fatalf("脱敏结果不应包含明文密钥: %s", sanitized)
	}
	if !strings.Contains(sanitized, `"access_key_secret": "******"`) {
		t.Fatalf("脱敏结果应包含占位符: %s", sanitized)
	}
	if !strings.Contains(sanitized, "// 数据面触发器配置") || !strings.Contains(sanitized, "// 真实密钥注释") {
		t.Fatalf("脱敏结果应保留原始 JSON5 注释: %s", sanitized)
	}

	// 2. MergeSecrets: 新配置保留 "******" 时继承旧密钥且保留新注释
	newWithMask := strings.Replace(sanitized, "PROD", "STAGING", 1)
	merged, err := d.MergeSecrets(validConfigJSON5, newWithMask)
	if err != nil {
		t.Fatalf("MergeSecrets(mask) 失败: %v", err)
	}
	if !strings.Contains(merged, "SuperSecretValue123") || !strings.Contains(merged, "STAGING") {
		t.Fatalf("应继承旧密钥并保留新修改字段: %s", merged)
	}
	if !strings.Contains(merged, "// 真实密钥注释") {
		t.Fatalf("MergeSecrets 应保留 JSON5 注释: %s", merged)
	}

	// 3. MergeSecrets: 新配置留空 "" 时继承旧密钥
	newWithEmpty := strings.Replace(sanitized, `"******"`, `""`, 1)
	mergedEmpty, err := d.MergeSecrets(validConfigJSON5, newWithEmpty)
	if err != nil {
		t.Fatalf("MergeSecrets(empty) 失败: %v", err)
	}
	if !strings.Contains(mergedEmpty, "SuperSecretValue123") {
		t.Fatalf("留空密钥应继承旧真实密钥: %s", mergedEmpty)
	}

	// 4. MergeSecrets: 新配置删除了 access_key_secret 字段行时兜底插入旧密钥
	newWithoutField := `{
  // 无密钥字段行
  "trigger_url": "https://demo-func.cn-hangzhou-vpc.fcapp.run/worker/runJob",
  "account_id": "1234567890123456",
  "region": "cn-hangzhou",
  "function_name": "my-worker-func",
  "access_key_id": "LTAI5tTestKeyID"
}`
	mergedInserted, err := d.MergeSecrets(validConfigJSON5, newWithoutField)
	if err != nil {
		t.Fatalf("MergeSecrets(missing field) 失败: %v", err)
	}
	if err := d.VerifyConfig(mergedInserted); err != nil {
		t.Fatalf("回填缺失字段后应通过 VerifyConfig，got err: %v, raw: %s", err, mergedInserted)
	}
	if !strings.Contains(mergedInserted, "SuperSecretValue123") || !strings.Contains(mergedInserted, "// 无密钥字段行") {
		t.Fatalf("应插入旧密钥并保留原注释: %s", mergedInserted)
	}

	// 5. MergeSecrets: 传入新真实密钥时覆盖
	newWithReal := strings.Replace(sanitized, `"******"`, `"BrandNewSecret456"`, 1)
	mergedNew, err := d.MergeSecrets(validConfigJSON5, newWithReal)
	if err != nil {
		t.Fatalf("MergeSecrets(new real) 失败: %v", err)
	}
	if !strings.Contains(mergedNew, "BrandNewSecret456") || strings.Contains(mergedNew, "SuperSecretValue123") {
		t.Fatalf("新密钥应覆盖旧密钥: %s", mergedNew)
	}

	// 6. SanitizeConfig 面对非法 JSON5 兜底返回安全提示串，绝不返回原文
	badRaw := `{ "access_key_secret": "LeakMe" `
	badSan := d.SanitizeConfig(badRaw)
	if strings.Contains(badSan, "LeakMe") {
		t.Fatalf("非法 JSON5 脱敏兜底不得泄露原文: %s", badSan)
	}
}

func TestSignACS3Vector(t *testing.T) {
	fixedTime := time.Date(2026, 12, 5, 3, 0, 0, 0, time.UTC)
	fixedNonce := "11111111-2222-3333-4444-555555555555"
	akID := "LTAI5tVectorAK"
	akSecret := "VectorSecretKey!"

	// GET 请求含多值 query、空格、波浪号与保留字符
	req, err := http.NewRequest(http.MethodGet, "https://123456.cn-hangzhou-internal.fc.aliyuncs.com/2023-03-30/functions/my-fn/async-tasks/tpjob-42?b=hello+world&a=2&a=1&tilde=~ok", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("x-acs-version", "2023-03-30")
	req.Header.Set("x-acs-action", "GetAsyncTask")
	req.Header.Set("X-Custom-Ignore", "not-signed")

	if err := SignACS3(req, nil, akID, akSecret, fixedTime, fixedNonce); err != nil {
		t.Fatalf("SignACS3(GET): %v", err)
	}

	emptyHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if got := req.Header.Get("x-acs-date"); got != "2026-12-05T03:00:00Z" {
		t.Fatalf("x-acs-date mismatch: got %q", got)
	}
	if got := req.Header.Get("x-acs-content-sha256"); got != emptyHash {
		t.Fatalf("x-acs-content-sha256 mismatch: got %q", got)
	}
	if got := req.Header.Get("x-acs-signature-nonce"); got != fixedNonce {
		t.Fatalf("x-acs-signature-nonce mismatch: got %q", got)
	}

	// 手工按阿里云 ACS3-HMAC-SHA256 规范计算期望签名向量
	expectedCanon := strings.Join([]string{
		"GET",
		"/2023-03-30/functions/my-fn/async-tasks/tpjob-42",
		"a=1&a=2&b=hello%20world&tilde=~ok",
		"host:123456.cn-hangzhou-internal.fc.aliyuncs.com\n" +
			"x-acs-action:GetAsyncTask\n" +
			"x-acs-content-sha256:" + emptyHash + "\n" +
			"x-acs-date:2026-12-05T03:00:00Z\n" +
			"x-acs-signature-nonce:" + fixedNonce + "\n" +
			"x-acs-version:2023-03-30\n",
		"host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version",
		emptyHash,
	}, "\n")

	canonSum := sha256.Sum256([]byte(expectedCanon))
	stringToSign := "ACS3-HMAC-SHA256\n" + hex.EncodeToString(canonSum[:])
	mac := hmac.New(sha256.New, []byte(akSecret))
	mac.Write([]byte(stringToSign))
	expectedSig := hex.EncodeToString(mac.Sum(nil))
	expectedAuth := fmt.Sprintf(
		"ACS3-HMAC-SHA256 Credential=%s,SignedHeaders=%s,Signature=%s",
		akID,
		"host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version",
		expectedSig,
	)

	if got := req.Header.Get("Authorization"); got != expectedAuth {
		t.Fatalf("GET Authorization mismatch:\ngot:  %s\nwant: %s", got, expectedAuth)
	}

	// POST 请求含非空 JSON body 且无 query
	body := []byte(`{"jobId":1,"instanceId":99}`)
	postReq, err := http.NewRequest(http.MethodPost, "https://fn.cn-hangzhou.fcapp.run/worker/runJob", strings.NewReader(string(body)))
	if err != nil {
		t.Fatalf("NewRequest(POST): %v", err)
	}
	if err := SignACS3(postReq, body, akID, akSecret, fixedTime, fixedNonce); err != nil {
		t.Fatalf("SignACS3(POST): %v", err)
	}
	bodySum := sha256.Sum256(body)
	bodyHash := hex.EncodeToString(bodySum[:])
	postCanon := strings.Join([]string{
		"POST",
		"/worker/runJob",
		"",
		"host:fn.cn-hangzhou.fcapp.run\n" +
			"x-acs-content-sha256:" + bodyHash + "\n" +
			"x-acs-date:2026-12-05T03:00:00Z\n" +
			"x-acs-signature-nonce:" + fixedNonce + "\n",
		"host;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce",
		bodyHash,
	}, "\n")
	pCanonSum := sha256.Sum256([]byte(postCanon))
	pMac := hmac.New(sha256.New, []byte(akSecret))
	pMac.Write([]byte("ACS3-HMAC-SHA256\n" + hex.EncodeToString(pCanonSum[:])))
	expectedPostAuth := fmt.Sprintf(
		"ACS3-HMAC-SHA256 Credential=%s,SignedHeaders=host;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce,Signature=%s",
		akID,
		hex.EncodeToString(pMac.Sum(nil)),
	)
	if got := postReq.Header.Get("Authorization"); got != expectedPostAuth {
		t.Fatalf("POST Authorization mismatch:\ngot:  %s\nwant: %s", got, expectedPostAuth)
	}
}

func TestSendHTTPTrigger(t *testing.T) {
	var (
		gotMethod      string
		gotInvType     string
		gotTaskID      string
		gotCustomHdr   string
		gotAuthHdr     string
		gotBodyBytes   []byte
		respStatusCode = http.StatusAccepted
		redirectTarget string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotInvType = r.Header.Get("x-fc-invocation-type")
		gotTaskID = r.Header.Get("x-fc-async-task-id")
		gotCustomHdr = r.Header.Get("X-Custom-Token")
		gotAuthHdr = r.Header.Get("Authorization")
		gotBodyBytes, _ = io.ReadAll(r.Body)

		if redirectTarget != "" {
			http.Redirect(w, r, redirectTarget, http.StatusFound)
			return
		}
		w.Header().Set("x-fc-request-id", "req-abc-123")
		w.WriteHeader(respStatusCode)
		if respStatusCode >= 400 {
			_, _ = w.Write([]byte(`{"ErrorCode":"AsyncTaskError","ErrorMessage":"simulated failure"}`))
		}
	}))
	defer srv.Close()

	makeJob := func(authType string) *domain.Job {
		cfg := fmt.Sprintf(`{
			"trigger_url": %q,
			"auth_type": %q,
			"trigger_headers": { "X-Custom-Token": "tok-xyz" },
			"account_id": "123456",
			"region": "cn-hangzhou",
			"function_name": "worker-fn",
			"access_key_id": "LTAI5tDemo",
			"access_key_secret": "TopSecretNeverLeak",
			"task_id_prefix": "tpjob",
			"dispatch_timeout_sec": 5
		}`, srv.URL+"/worker/runJob", authType)
		return &domain.Job{
			ID:             77,
			ExecuteType:    Type,
			JobParams:      `{"mode":"full"}`,
			ScheduleExpr:   "0 0 * * *",
			ExecutorConfig: cfg,
		}
	}

	ins := &domain.Instance{
		ID:                888,
		JobID:             77,
		JobInstanceParams: `{"batch":1}`,
	}

	d := New(WithHTTPClient(srv.Client()))

	// PickTarget 校验（含超长函数名截断 <=128 字节）
	targetAddr, proto, ok := d.PickTarget(makeJob("anonymous"), ins)
	if !ok || proto != Type || targetAddr != "aliyun-fc://cn-hangzhou/worker-fn" {
		t.Fatalf("PickTarget 异常: addr=%q proto=%q ok=%v", targetAddr, proto, ok)
	}
	longFnJob := &domain.Job{
		ID:          78,
		ExecuteType: Type,
		ExecutorConfig: fmt.Sprintf(`{
			"trigger_url": "https://demo.fcapp.run/worker/runJob",
			"account_id": "123456",
			"region": "cn-hangzhou",
			"function_name": %q,
			"access_key_id": "ak",
			"access_key_secret": "sk"
		}`, strings.Repeat("a", 128)),
	}
	longAddr, _, ok := d.PickTarget(longFnJob, ins)
	if !ok || len(longAddr) > 128 {
		t.Fatalf("PickTarget 超长地址应安全截断 <=128 字节: ok=%v len=%d", ok, len(longAddr))
	}

	// 1. anonymous 模式 202 成功
	if err := d.Send(context.Background(), targetAddr, proto, makeJob("anonymous"), ins); err != nil {
		t.Fatalf("anonymous Send 202 应成功: %v", err)
	}
	if gotMethod != http.MethodPost {
		t.Fatalf("期望 POST, got %s", gotMethod)
	}
	if gotInvType != "Async" {
		t.Fatalf("期望 x-fc-invocation-type=Async, got %q", gotInvType)
	}
	if gotTaskID != "tpjob-888" {
		t.Fatalf("期望 x-fc-async-task-id=tpjob-888, got %q", gotTaskID)
	}
	if gotCustomHdr != "tok-xyz" {
		t.Fatalf("期望自定义头 X-Custom-Token=tok-xyz, got %q", gotCustomHdr)
	}
	if gotAuthHdr != "" {
		t.Fatalf("anonymous 模式不应带 Authorization, got %q", gotAuthHdr)
	}
	if strings.Contains(string(gotBodyBytes), "TopSecretNeverLeak") {
		t.Fatalf("请求体绝不可包含 access_key_secret: %s", string(gotBodyBytes))
	}
	var runReq dispatch.PowerJobRunReq
	if err := json.Unmarshal(gotBodyBytes, &runReq); err != nil {
		t.Fatalf("解析 PowerJobRunReq 失败: %v", err)
	}
	if runReq.JobID != 77 || runReq.InstanceId != 888 || runReq.JobParams != `{"mode":"full"}` || runReq.InstanceParams != `{"batch":1}` {
		t.Fatalf("PowerJobRunReq 字段不匹配: %+v", runReq)
	}

	// 2. function 模式应携带 ACS3-HMAC-SHA256 Authorization
	if err := d.Send(context.Background(), targetAddr, proto, makeJob("function"), ins); err != nil {
		t.Fatalf("function Send 202 应成功: %v", err)
	}
	if !strings.HasPrefix(gotAuthHdr, "ACS3-HMAC-SHA256 Credential=LTAI5tDemo,SignedHeaders=") {
		t.Fatalf("function 模式应携带合法 ACS3 签名头, got %q", gotAuthHdr)
	}

	// 3. 409 / 500 应返回 error
	for _, code := range []int{http.StatusConflict, http.StatusInternalServerError} {
		respStatusCode = code
		if err := d.Send(context.Background(), targetAddr, proto, makeJob("anonymous"), ins); err == nil {
			t.Fatalf("状态码 %d 应返回 error", code)
		}
	}

	// 4. 302 重定向应拒绝并返回 error
	respStatusCode = http.StatusAccepted
	redirectTarget = srv.URL + "/redirected"
	if err := d.Send(context.Background(), targetAddr, proto, makeJob("anonymous"), ins); err == nil {
		t.Fatalf("302 重定向应被禁止并返回 error")
	}
}

func TestProbeInstanceAndThrottle(t *testing.T) {
	var (
		callCount   atomic.Int32
		respStatus  atomic.Int32
		respPayload atomic.Value
	)
	respStatus.Store(http.StatusOK)
	respPayload.Store(`{"status":"Running"}`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		if r.Method != http.MethodGet {
			t.Errorf("GetAsyncTask 期望 GET, got %s", r.Method)
		}
		if r.Header.Get("x-acs-action") != "GetAsyncTask" || r.Header.Get("x-acs-version") != "2023-03-30" {
			t.Errorf("缺少控制面头: action=%q version=%q", r.Header.Get("x-acs-action"), r.Header.Get("x-acs-version"))
		}
		if !strings.HasPrefix(r.Header.Get("Authorization"), "ACS3-HMAC-SHA256 ") {
			t.Errorf("缺少 ACS3 签名: %q", r.Header.Get("Authorization"))
		}
		w.WriteHeader(int(respStatus.Load()))
		_, _ = w.Write([]byte(respPayload.Load().(string)))
	}))
	defer srv.Close()

	now := time.Date(2026, 12, 5, 4, 0, 0, 0, time.UTC)
	d := New(
		WithHTTPClient(srv.Client()),
		WithClock(func() time.Time { return now }),
	)

	job := &domain.Job{
		ID:          10,
		ExecuteType: Type,
		ExecutorConfig: fmt.Sprintf(`{
			"trigger_url": "https://demo.fcapp.run/worker/runJob",
			"account_id": "123456",
			"region": "cn-hangzhou",
			"function_name": "worker-fn",
			"qualifier": "LATEST",
			"access_key_id": "LTAI5tDemo",
			"access_key_secret": "SecretForProbe",
			"api_endpoint": %q,
			"poll_interval_sec": 30
		}`, srv.URL),
	}

	// 1. 活跃态全部映射为 ProbeAlive
	for i, st := range []string{"Enqueued", "Dequeued", "Running", "Retrying", "Stopping"} {
		respStatus.Store(http.StatusOK)
		respPayload.Store(fmt.Sprintf(`{"status":%q}`, st))
		ins := &domain.Instance{ID: int64(100 + i), TriggerTime: now.Add(-10 * time.Second)}
		res := d.ProbeInstance(context.Background(), job, ins)
		if res.State != domain.ProbeAlive {
			t.Fatalf("status=%s 期望 ProbeAlive, got %+v", st, res)
		}
	}

	// 2. 失败态映射为 ProbeFailed 并透传 taskErrorMessage
	for i, st := range []string{"Failed", "Expired", "Invalid"} {
		respStatus.Store(http.StatusOK)
		respPayload.Store(fmt.Sprintf(`{"status":%q,"taskErrorMessage":"OOMKilled"}`, st))
		ins := &domain.Instance{ID: int64(200 + i), TriggerTime: now.Add(-10 * time.Second)}
		res := d.ProbeInstance(context.Background(), job, ins)
		if res.State != domain.ProbeFailed || !strings.Contains(res.Reason, "OOMKilled") {
			t.Fatalf("status=%s 期望 ProbeFailed 且含 OOMKilled, got %+v", st, res)
		}
	}

	// 3. Stopped -> ProbeStopped
	respStatus.Store(http.StatusOK)
	respPayload.Store(`{"status":"Stopped"}`)
	res := d.ProbeInstance(context.Background(), job, &domain.Instance{ID: 300, TriggerTime: now.Add(-10 * time.Second)})
	if res.State != domain.ProbeStopped {
		t.Fatalf("Stopped 期望 ProbeStopped, got %+v", res)
	}

	// 4. Succeeded 15s 宽限（Review Focus #5）
	endWithin := now.Add(-10 * time.Second).UnixMilli()
	respStatus.Store(http.StatusOK)
	respPayload.Store(fmt.Sprintf(`{"status":"Succeeded","endTime":%d}`, endWithin))
	res = d.ProbeInstance(context.Background(), job, &domain.Instance{ID: 400, TriggerTime: now.Add(-2 * time.Minute)})
	if res.State != domain.ProbeAlive {
		t.Fatalf("Succeeded 15s 内期望 ProbeAlive, got %+v", res)
	}

	endExpired := now.Add(-16 * time.Second).UnixMilli()
	respPayload.Store(fmt.Sprintf(`{"status":"Succeeded","endTime":%d}`, endExpired))
	res = d.ProbeInstance(context.Background(), job, &domain.Instance{ID: 401, TriggerTime: now.Add(-2 * time.Minute)})
	if res.State != domain.ProbeFailed || !strings.Contains(res.Reason, "未回报终态") {
		t.Fatalf("Succeeded 超 15s 期望 ProbeFailed 且含未回报终态提示, got %+v", res)
	}

	// 5. 404 60s 宽限（Review Focus #5）
	respStatus.Store(http.StatusNotFound)
	respPayload.Store(`{"ErrorCode":"AsyncTaskNotFound"}`)
	res = d.ProbeInstance(context.Background(), job, &domain.Instance{ID: 500, TriggerTime: now.Add(-30 * time.Second)})
	if res.State != domain.ProbeUnknown {
		t.Fatalf("404 60s 内期望 ProbeUnknown, got %+v", res)
	}
	res = d.ProbeInstance(context.Background(), job, &domain.Instance{ID: 501, TriggerTime: now.Add(-61 * time.Second)})
	if res.State != domain.ProbeFailed {
		t.Fatalf("404 超 60s 期望 ProbeFailed, got %+v", res)
	}

	// 6. 500 / 429 -> ProbeUnknown
	for i, code := range []int{http.StatusInternalServerError, http.StatusTooManyRequests} {
		respStatus.Store(int32(code))
		respPayload.Store(`{"ErrorCode":"Throttling"}`)
		res = d.ProbeInstance(context.Background(), job, &domain.Instance{ID: int64(600 + i), TriggerTime: now.Add(-5 * time.Minute)})
		if res.State != domain.ProbeUnknown {
			t.Fatalf("HTTP %d 期望 ProbeUnknown, got %+v", code, res)
		}
	}

	// 7. 节流：poll_interval_sec=30s 窗口内连调两次只触发 1 次 HTTP 请求，超过窗口后再触发第 2 次
	respStatus.Store(http.StatusOK)
	respPayload.Store(`{"status":"Running"}`)
	before := callCount.Load()
	throttledIns := &domain.Instance{ID: 700, TriggerTime: now.Add(-5 * time.Second)}
	res1 := d.ProbeInstance(context.Background(), job, throttledIns)
	now = now.Add(10 * time.Second)
	res2 := d.ProbeInstance(context.Background(), job, throttledIns)
	if res1.State != domain.ProbeAlive || res2.State != domain.ProbeAlive {
		t.Fatalf("节流期内均应返回 ProbeAlive: %+v %+v", res1, res2)
	}
	if got := callCount.Load() - before; got != 1 {
		t.Fatalf("30s 窗口内连调两次应仅触发 1 次 HTTP 请求，实际 %d", got)
	}
	now = now.Add(25 * time.Second) // 累计 35s > 30s
	_ = d.ProbeInstance(context.Background(), job, throttledIns)
	if got := callCount.Load() - before; got != 2 {
		t.Fatalf("超过 30s 节流窗口后应触发第 2 次 HTTP 请求，实际 %d", got)
	}

	// 8. 网络错误 -> ProbeUnknown
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()
	netErrJob := &domain.Job{
		ID:          11,
		ExecuteType: Type,
		ExecutorConfig: fmt.Sprintf(`{
			"trigger_url": "https://demo.fcapp.run/worker/runJob",
			"account_id": "123456",
			"region": "cn-hangzhou",
			"function_name": "worker-fn",
			"access_key_id": "LTAI5tDemo",
			"access_key_secret": "SecretForProbe",
			"api_endpoint": %q
		}`, closedURL),
	}
	res = d.ProbeInstance(context.Background(), netErrJob, &domain.Instance{ID: 800, TriggerTime: now.Add(-5 * time.Minute)})
	if res.State != domain.ProbeUnknown {
		t.Fatalf("网络错误期望 ProbeUnknown, got %+v", res)
	}
}

func TestStopAsyncTask(t *testing.T) {
	var (
		gotMethod  string
		gotPath    string
		gotQuery   string
		gotAction  string
		gotVersion string
		gotAuth    string
		statusCode = http.StatusOK
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.EscapedPath()
		gotQuery = r.URL.RawQuery
		gotAction = r.Header.Get("x-acs-action")
		gotVersion = r.Header.Get("x-acs-version")
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(statusCode)
	}))
	defer srv.Close()

	d := New(WithHTTPClient(srv.Client()))
	job := &domain.Job{
		ID:          20,
		ExecuteType: Type,
		ExecutorConfig: fmt.Sprintf(`{
			"trigger_url": "https://demo.fcapp.run/worker/runJob",
			"account_id": "123456",
			"region": "cn-hangzhou",
			"function_name": "worker-fn",
			"qualifier": "PROD",
			"access_key_id": "LTAI5tDemo",
			"access_key_secret": "SecretForStop",
			"api_endpoint": %q,
			"task_id_prefix": "myjob"
		}`, srv.URL),
	}
	ins := &domain.Instance{ID: 999}

	// 200 正常停止
	if err := d.Stop(context.Background(), job, ins); err != nil {
		t.Fatalf("Stop 200 应成功: %v", err)
	}
	if gotMethod != http.MethodPut {
		t.Fatalf("期望 PUT, got %s", gotMethod)
	}
	if gotPath != "/2023-03-30/functions/worker-fn/async-tasks/myjob-999/stop" {
		t.Fatalf("路径不匹配: %s", gotPath)
	}
	if gotQuery != "qualifier=PROD" {
		t.Fatalf("query 不匹配: %s", gotQuery)
	}
	if gotAction != "StopAsyncTask" || gotVersion != "2023-03-30" {
		t.Fatalf("控制面头不匹配: action=%q version=%q", gotAction, gotVersion)
	}
	if !strings.HasPrefix(gotAuth, "ACS3-HMAC-SHA256 ") {
		t.Fatalf("缺少 ACS3 签名头: %q", gotAuth)
	}

	// 404 幂等成功
	statusCode = http.StatusNotFound
	if err := d.Stop(context.Background(), job, ins); err != nil {
		t.Fatalf("Stop 404 应视为幂等成功, got %v", err)
	}

	// 500 返回错误
	statusCode = http.StatusInternalServerError
	if err := d.Stop(context.Background(), job, ins); err == nil {
		t.Fatalf("Stop 500 应返回 error")
	}
}
