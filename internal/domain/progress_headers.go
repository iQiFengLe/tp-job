package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
)

const (
	// CallbackEventProgress 进度主动推送事件的 event_status(非实例状态机状态)。
	CallbackEventProgress = "progress"

	MaxCallbackHeadersCount = 32
	MaxCallbackHeadersBytes = 16 * 1024
)

// NormalizeProgress 校验进度值在 [0,100] 且非 NaN/Inf, 并四舍五入归一化至最多 3 位小数(消除 -0)。
func NormalizeProgress(p float64) (float64, error) {
	if math.IsNaN(p) || math.IsInf(p, 0) || p < 0 || p > 100 {
		return 0, fmt.Errorf("progress 必须在 0~100 之间, got %v", p)
	}
	v := math.Round(p*1000) / 1000
	if v == 0 {
		v = 0 // 消除 -0
	}
	return v, nil
}

// ValidateCallbackHeaders 校验并按 http.CanonicalHeaderKey 归一化自定义回调 HTTP Headers。
//   - allowEmptyValue=false(任务级默认): 禁止空值;
//   - allowEmptyValue=true(实例级覆盖): 允许 "" 表示删除/抑制任务级同名默认头。
//
// 空 map 返回 nil, nil。
func ValidateCallbackHeaders(h map[string]string, allowEmptyValue bool) (map[string]string, error) {
	if len(h) == 0 {
		return nil, nil
	}
	if len(h) > MaxCallbackHeadersCount {
		return nil, fmt.Errorf("callback_headers 最多允许 %d 项", MaxCallbackHeadersCount)
	}
	out := make(map[string]string, len(h))
	for rawKey, val := range h {
		key := strings.TrimSpace(rawKey)
		if key == "" || key != rawKey || !isValidHeaderName(key) {
			return nil, fmt.Errorf("非法 callback header 名称 %q", rawKey)
		}
		if isReservedCallbackHeader(key) {
			return nil, fmt.Errorf("不允许设置保留 callback header %q", key)
		}
		if strings.ContainsAny(val, "\r\n") {
			return nil, fmt.Errorf("callback header %q 的值不能包含换行符", key)
		}
		if !allowEmptyValue && val == "" {
			return nil, fmt.Errorf("callback header %q 的值不能为空", key)
		}
		canon := http.CanonicalHeaderKey(key)
		if _, dup := out[canon]; dup {
			return nil, fmt.Errorf("callback header %q 存在大小写重复键", key)
		}
		out[canon] = val
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxCallbackHeadersBytes {
		return nil, fmt.Errorf("callback_headers 总长度超过上限 %d 字节", MaxCallbackHeadersBytes)
	}
	return out, nil
}

// MergeCallbackHeaders 合并任务级默认头与实例级覆盖头(大小写不敏感,按 CanonicalHeaderKey 归一化):
// 实例级非空值覆盖/新增;实例级空串 "" 删除对应任务级默认头。
func MergeCallbackHeaders(jobHeaders, instanceHeaders map[string]string) map[string]string {
	if len(jobHeaders) == 0 && len(instanceHeaders) == 0 {
		return nil
	}
	out := make(map[string]string, len(jobHeaders)+len(instanceHeaders))
	for k, v := range jobHeaders {
		key := strings.TrimSpace(k)
		if key == "" || v == "" {
			continue
		}
		out[http.CanonicalHeaderKey(key)] = v
	}
	for k, v := range instanceHeaders {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		canon := http.CanonicalHeaderKey(key)
		if v == "" {
			delete(out, canon)
		} else {
			out[canon] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// EncodeCallbackHeaders 序列化为 DB 存储 JSON;空 map 返回 ""。
func EncodeCallbackHeaders(h map[string]string) string {
	if len(h) == 0 {
		return ""
	}
	b, err := json.Marshal(h)
	if err != nil || string(b) == "{}" {
		return ""
	}
	return string(b)
}

// DecodeCallbackHeaders 解析 DB 存储的 callback headers JSON;空/非法返回 nil。
func DecodeCallbackHeaders(raw string) map[string]string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(raw), &m); err != nil || len(m) == 0 {
		return nil
	}
	return m
}

// isValidHeaderName 按 RFC 7230 token 规则校验 HTTP Header 名称。
func isValidHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		default:
			return false
		}
	}
	return true
}

func isReservedCallbackHeader(name string) bool {
	switch strings.ToLower(name) {
	case "host", "content-length", "transfer-encoding", "connection", "content-type", "x-taskschedule-event-id":
		return true
	}
	return false
}
