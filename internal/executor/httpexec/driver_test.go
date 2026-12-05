package httpexec

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
	"tp-job/internal/json5util"
	"tp-job/internal/workerreg"
)

func TestHTTPDriverMetaAndConfig(t *testing.T) {
	d := New(nil)

	if !d.UsesHeartbeatRegistry() {
		t.Fatalf("HTTPDriver 必须声明 UsesHeartbeatRegistry() == true")
	}
	meta := d.Meta()
	if meta.Type != Type || meta.ConfigRequired {
		t.Fatalf("Meta 异常: %+v", meta)
	}
	if _, err := json5util.ToJSON(meta.ConfigTemplate); err != nil {
		t.Fatalf("默认模板必须是合法 JSON5: %v", err)
	}

	// VerifyConfig 合法场景
	for _, raw := range []string{
		"",
		"   \n\t ",
		"{}",
		"{\n  // comment only\n}",
		meta.ConfigTemplate,
	} {
		if err := d.VerifyConfig(raw); err != nil {
			t.Fatalf("期望 VerifyConfig(%q) 通过，got %v", raw, err)
		}
	}

	// VerifyConfig 非法场景
	for _, raw := range []string{
		`{"unknown":1}`,
		`{bad`,
		`null`,
		`[]`,
		`"str"`,
	} {
		if err := d.VerifyConfig(raw); err == nil {
			t.Fatalf("期望 VerifyConfig(%q) 失败，但返回 nil", raw)
		}
	}

	// MergeSecrets / SanitizeConfig 原样透传
	sample := "{\n  // note\n}"
	merged, err := d.MergeSecrets("{}", sample)
	if err != nil || merged != sample {
		t.Fatalf("MergeSecrets 应原样透传: merged=%q err=%v", merged, err)
	}
	if got := d.SanitizeConfig(sample); got != sample {
		t.Fatalf("SanitizeConfig 应原样透传: got=%q", got)
	}

	// ProbeInstance / Stop 语义
	if res := d.ProbeInstance(context.Background(), &domain.Job{}, &domain.Instance{}); res.State != domain.ProbeUnknown {
		t.Fatalf("ProbeInstance 应返回 ProbeUnknown, got %+v", res)
	}
	if err := d.Stop(context.Background(), &domain.Job{}, &domain.Instance{}); err != nil {
		t.Fatalf("Stop 应为 no-op 返回 nil, got %v", err)
	}
}

func TestHTTPDriverPickTargetAndSend(t *testing.T) {
	var gotPath string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	reg := workerreg.New(time.Minute, nil)
	reg.Heartbeat(workerreg.WorkerInfo{
		AppID:           1,
		WorkerAddress:   addr,
		AcceptNotTagJob: true,
		Protocol:        workerreg.ProtocolPowerJob,
	})

	exec := dispatch.New(reg, 5*time.Second)
	d := New(exec)

	job := &domain.Job{
		ID:          42,
		AppID:       1,
		ExecuteType: Type,
		JobParams:   "jp",
	}
	ins := &domain.Instance{
		ID:                99,
		JobID:             42,
		AppID:             1,
		JobInstanceParams: "ip",
	}

	target, proto, ok := d.PickTarget(job, ins)
	if !ok || target != addr || proto != workerreg.ProtocolPowerJob {
		t.Fatalf("PickTarget 异常: target=%q proto=%q ok=%v", target, proto, ok)
	}

	if err := d.Send(context.Background(), target, proto, job, ins); err != nil {
		t.Fatalf("Send 失败: %v", err)
	}
	if gotPath != "/worker/runJob" {
		t.Fatalf("期望派发到 /worker/runJob, got %q", gotPath)
	}
	var runReq dispatch.PowerJobRunReq
	if err := json.Unmarshal(gotBody, &runReq); err != nil {
		t.Fatalf("解析派发体失败: %v", err)
	}
	if runReq.JobID != 42 || runReq.InstanceId != 99 || runReq.JobParams != "jp" || runReq.InstanceParams != "ip" {
		t.Fatalf("派发体内容不匹配: %+v", runReq)
	}
}
