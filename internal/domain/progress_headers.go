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
		if hasInvalidHeaderValueChar(val) {
			return nil, fmt.Errorf("callback header %q 的值包含非法控制字符", key)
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

// StrictHeaders 严格字符串键值 map:反序列化 JSON 时拒绝对象内 null/数字/布尔/数组/嵌套对象值,
// 防止 Go encoding/json 把 {"X-Api-Key":null} 静默解成 "" 进而触发实例级“删除默认头”语义。
type StrictHeaders map[string]string

func (h *StrictHeaders) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "null" {
		*h = nil
		return nil
	}
	m, err := UnmarshalStrictHeaders(data)
	if err != nil {
		return err
	}
	*h = StrictHeaders(m)
	return nil
}

// UnmarshalStrictHeaders 严格解析 JSON 对象为 map[string]string:要求顶层必须是 JSON 对象,
// 且每个值必须是 JSON 字符串(显式拒绝 null / 数字 / 布尔 / 对象 / 数组)。
func UnmarshalStrictHeaders(data []byte) (map[string]string, error) {
	trimmed := strings.TrimSpace(string(data))
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("callback_headers 必须是 JSON 对象")
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		vt := strings.TrimSpace(string(v))
		if len(vt) == 0 || vt[0] != '"' {
			return nil, fmt.Errorf("callback header %q 的值必须是字符串", k)
		}
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			return nil, fmt.Errorf("callback header %q 的值解析失败: %w", k, err)
		}
		out[k] = s
	}
	return out, nil
}

// hasInvalidHeaderValueChar 按 RFC 9110 §5.5 拒绝除水平制表符(\t)外的 ASCII 控制字符(含 \r/\n/0x00~0x1f/0x7f)。
func hasInvalidHeaderValueChar(val string) bool {
	for i := 0; i < len(val); i++ {
		b := val[i]
		if (b < 0x20 && b != '\t') || b == 0x7f {
			return true
		}
	}
	return false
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
