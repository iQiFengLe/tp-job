package domain

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestStatusTerminal(t *testing.T) {
	for _, s := range []string{StatusSuccess, StatusFailed, StatusTimeout, StatusSkipped, StatusCanceled, StatusStopped} {
		if !StatusTerminal(s) {
			t.Errorf("%q 应为终态", s)
		}
	}
	for _, s := range []string{StatusQueued, StatusWaitingReceive, StatusRunning} {
		if StatusTerminal(s) {
			t.Errorf("%q 不应为终态", s)
		}
	}
	if StatusTerminal("hacked") {
		t.Error("非法状态不应判为终态")
	}
}

func TestStatusValid(t *testing.T) {
	for _, s := range []string{StatusQueued, StatusWaitingReceive, StatusRunning, StatusSuccess,
		StatusFailed, StatusTimeout, StatusSkipped, StatusCanceled, StatusStopped} {
		if !StatusValid(s) {
			t.Errorf("%q 应合法", s)
		}
	}
	if StatusValid("hacked") {
		t.Error("非法状态不应通过校验")
	}
	if got := TerminalStatuses(); len(got) != 6 {
		t.Errorf("终态应为 6 个, got %d (%v)", len(got), got)
	}
}

func TestStatusRetryable(t *testing.T) {
	for _, s := range []string{StatusFailed, StatusTimeout} {
		if !StatusRetryable(s) {
			t.Errorf("%q 应可重试", s)
		}
	}
	for _, s := range []string{StatusQueued, StatusWaitingReceive, StatusRunning, StatusSuccess,
		StatusSkipped, StatusCanceled, StatusStopped} {
		if StatusRetryable(s) {
			t.Errorf("%q 不应可重试", s)
		}
	}
}

func TestRootOf(t *testing.T) {
	if got := RootOf(nil); got != 0 {
		t.Errorf("nil 应返回 0, got %d", got)
	}
	root := &Instance{ID: 7, RootInstanceID: 0}
	if got := RootOf(root); got != 7 {
		t.Errorf("root 自身应返回 ID=7, got %d", got)
	}
	retry := &Instance{ID: 9, RootInstanceID: 7}
	if got := RootOf(retry); got != 7 {
		t.Errorf("重试实例应返回链首 id=7, got %d", got)
	}
}

func TestNormalizeProgress(t *testing.T) {
	valid := []struct {
		in   float64
		want float64
	}{
		{0, 0},
		{100, 100},
		{33.3336, 33.334},
		{33.3334, 33.333},
		{45.125, 45.125},
		{math.Copysign(0, -1), 0},
	}
	for _, tc := range valid {
		got, err := NormalizeProgress(tc.in)
		if err != nil {
			t.Fatalf("NormalizeProgress(%v) 应成功, got err=%v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("NormalizeProgress(%v) = %v, want %v", tc.in, got, tc.want)
		}
		if got == 0 && math.Signbit(got) {
			t.Errorf("NormalizeProgress(%v) 不应返回 -0", tc.in)
		}
	}

	invalid := []float64{-0.001, 100.001, math.NaN(), math.Inf(1), math.Inf(-1)}
	for _, in := range invalid {
		if _, err := NormalizeProgress(in); err == nil {
			t.Errorf("NormalizeProgress(%v) 应拒绝", in)
		}
	}
}

func TestValidateCallbackHeaders(t *testing.T) {
	got, err := ValidateCallbackHeaders(map[string]string{
		"x-api-key":     "abc",
		"Authorization": "Bearer 1",
	}, false)
	if err != nil {
		t.Fatalf("合法头应通过: %v", err)
	}
	want := map[string]string{
		"X-Api-Key":     "abc",
		"Authorization": "Bearer 1",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("归一化结果不符: got %v want %v", got, want)
	}

	// 任务级禁止空值, 实例级允许空值(删除语义)
	if _, err := ValidateCallbackHeaders(map[string]string{"X-Foo": ""}, false); err == nil {
		t.Error("allowEmptyValue=false 时空值应拒绝")
	}
	gotEmpty, err := ValidateCallbackHeaders(map[string]string{"x-foo": ""}, true)
	if err != nil || gotEmpty["X-Foo"] != "" || len(gotEmpty) != 1 {
		t.Errorf("allowEmptyValue=true 时空值应允许并归一化: got=%v err=%v", gotEmpty, err)
	}

	// 非法键/值/保留头/大小写重复冲突
	badCases := []struct {
		name string
		h    map[string]string
	}{
		{"空键", map[string]string{"": "v"}},
		{"空白键", map[string]string{"   ": "v"}},
		{"含空格键", map[string]string{"X Bad": "v"}},
		{"含冒号键", map[string]string{"X:Bad": "v"}},
		{"值含CR", map[string]string{"X-A": "a\rb"}},
		{"值含LF", map[string]string{"X-A": "a\nb"}},
		{"保留Host", map[string]string{"host": "evil"}},
		{"保留Content-Length", map[string]string{"Content-Length": "10"}},
		{"保留Transfer-Encoding", map[string]string{"Transfer-Encoding": "chunked"}},
		{"保留Connection", map[string]string{"Connection": "close"}},
		{"保留Content-Type", map[string]string{"content-type": "text/plain"}},
		{"保留Event-ID", map[string]string{"x-taskschedule-event-id": "spoof"}},
		{"大小写重复冲突", map[string]string{"x-dup": "1", "X-Dup": "2"}},
	}
	for _, tc := range badCases {
		if _, err := ValidateCallbackHeaders(tc.h, true); err == nil {
			t.Errorf("%s 应拒绝", tc.name)
		}
	}

	// 超数量上限(33 > 32)
	tooMany := make(map[string]string, 33)
	for i := 0; i < 33; i++ {
		tooMany[fmt.Sprintf("X-K-%d", i)] = "v"
	}
	if _, err := ValidateCallbackHeaders(tooMany, false); err == nil {
		t.Error("超过 32 个头应拒绝")
	}

	// 超字节上限(> 16KB)
	tooBig := map[string]string{"X-Big": strings.Repeat("a", 16*1024)}
	if _, err := ValidateCallbackHeaders(tooBig, false); err == nil {
		t.Error("序列化超过 16KB 应拒绝")
	}
}

func TestMergeAndCodecCallbackHeaders(t *testing.T) {
	merged := MergeCallbackHeaders(
		map[string]string{"x-api-key": "def", "X-Keep": "1", "X-Only-Job": "j"},
		map[string]string{"X-API-KEY": "dyn", "x-keep": "", "X-Only-Ins": "i"},
	)
	want := map[string]string{
		"X-Api-Key":  "dyn",
		"X-Only-Job": "j",
		"X-Only-Ins": "i",
	}
	if !reflect.DeepEqual(merged, want) {
		t.Fatalf("MergeCallbackHeaders = %v, want %v", merged, want)
	}

	if enc := EncodeCallbackHeaders(nil); enc != "" {
		t.Errorf("空 map 应编码为空串, got %q", enc)
	}
	raw := EncodeCallbackHeaders(want)
	if dec := DecodeCallbackHeaders(raw); !reflect.DeepEqual(dec, want) {
		t.Errorf("往返解码不符: got %v want %v", dec, want)
	}
	if dec := DecodeCallbackHeaders("{bad"); dec != nil {
		t.Errorf("非法 JSON 应返回 nil, got %v", dec)
	}

	job := &Job{Options: JobOptions{CallbackHeaders: want}.JSON()}
	if !reflect.DeepEqual(job.ParseOptions().CallbackHeaders, want) {
		t.Errorf("JobOptions CallbackHeaders 往返不符: %+v", job.ParseOptions())
	}

	ins := &Instance{CallbackHeaders: raw}
	if !reflect.DeepEqual(ins.ParseCallbackHeaders(), want) {
		t.Errorf("Instance.ParseCallbackHeaders 不符: %+v", ins.ParseCallbackHeaders())
	}
	if CallbackEventProgress != "progress" {
		t.Errorf("CallbackEventProgress 应为 progress, got %q", CallbackEventProgress)
	}
}

func TestValidateCallbackHeadersRejectsControlChars(t *testing.T) {
	// 允许水平制表符 \t (RFC 9110 §5.5)
	if _, err := ValidateCallbackHeaders(map[string]string{"X-Tab": "a\tb"}, false); err != nil {
		t.Errorf("合法 \\t 不应被拒: %v", err)
	}
	for _, ch := range []string{"\x00", "\x07", "\x0b", "\x1f", "\x7f"} {
		if _, err := ValidateCallbackHeaders(map[string]string{"X-Ctrl": "a" + ch + "b"}, false); err == nil {
			t.Errorf("控制字符 %q 应被拒绝", ch)
		}
	}
}

func TestUnmarshalStrictHeadersRejectsNullAndNonString(t *testing.T) {
	for _, raw := range []string{`{"X-A":null}`, `{"X-A":123}`, `{"X-A":true}`, `{"X-A":{}}`, `"not-obj"`, `[1]`} {
		if _, err := UnmarshalStrictHeaders([]byte(raw)); err == nil {
			t.Errorf("UnmarshalStrictHeaders(%s) 应拒绝非字符串值/非对象", raw)
		}
	}
	got, err := UnmarshalStrictHeaders([]byte(`{"X-A":"v","X-Del":""}`))
	if err != nil || got["X-A"] != "v" || got["X-Del"] != "" || len(got) != 2 {
		t.Fatalf("合法字符串键值应解析成功: got=%v err=%v", got, err)
	}
}
