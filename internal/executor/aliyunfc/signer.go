package aliyunfc

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	acs3Algorithm = "ACS3-HMAC-SHA256"
	acs3Version   = "2023-03-30"
)

// SignACS3 使用纯 Go 标准库对 HTTP 请求执行阿里云 OpenAPI V3 (ACS3-HMAC-SHA256) 签名。
// 会注入/覆盖 host、x-acs-date、x-acs-signature-nonce、x-acs-content-sha256 与 Authorization 请求头。
func SignACS3(req *http.Request, body []byte, accessKeyID, accessKeySecret string, now time.Time, nonce string) error {
	if req == nil || req.URL == nil {
		return errors.New("acs3: 请求或 URL 不能为空")
	}
	if accessKeyID == "" || accessKeySecret == "" {
		return errors.New("acs3: accessKeyID 与 accessKeySecret 不能为空")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	if nonce == "" {
		nonce = uuid.NewString()
	}

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	if host == "" {
		return errors.New("acs3: 请求缺少 Host")
	}
	req.Host = host

	hashedPayload := sha256Hex(body)
	acsDate := now.Format("2006-01-02T15:04:05Z")

	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set("Host", host)
	req.Header.Set("x-acs-date", acsDate)
	req.Header.Set("x-acs-signature-nonce", nonce)
	req.Header.Set("x-acs-content-sha256", hashedPayload)

	method := strings.ToUpper(req.Method)
	if method == "" {
		method = http.MethodGet
	}

	canonicalURI := req.URL.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}

	canonicalQuery := buildCanonicalQuery(req.URL.Query())
	canonicalHeaders, signedHeaders := buildCanonicalHeaders(host, req.Header)

	canonicalRequest := method + "\n" +
		canonicalURI + "\n" +
		canonicalQuery + "\n" +
		canonicalHeaders + "\n" +
		signedHeaders + "\n" +
		hashedPayload

	stringToSign := acs3Algorithm + "\n" + sha256Hex([]byte(canonicalRequest))
	signature := hmacSHA256Hex(accessKeySecret, stringToSign)

	auth := fmt.Sprintf("%s Credential=%s,SignedHeaders=%s,Signature=%s",
		acs3Algorithm, accessKeyID, signedHeaders, signature)
	req.Header.Set("Authorization", auth)
	return nil
}

func buildCanonicalQuery(values map[string][]string) string {
	if len(values) == 0 {
		return ""
	}
	type kv struct {
		k string
		v string
	}
	pairs := make([]kv, 0, len(values))
	for rawKey, vals := range values {
		ek := percentEncodeRFC3986(rawKey)
		if len(vals) == 0 {
			pairs = append(pairs, kv{k: ek, v: ""})
			continue
		}
		for _, rawVal := range vals {
			pairs = append(pairs, kv{k: ek, v: percentEncodeRFC3986(rawVal)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})

	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func buildCanonicalHeaders(host string, hdr http.Header) (canonicalHeaders, signedHeaders string) {
	collected := make(map[string][]string)
	collected["host"] = []string{strings.TrimSpace(host)}

	for rawKey, vals := range hdr {
		lower := strings.ToLower(rawKey)
		if !strings.HasPrefix(lower, "x-acs-") {
			continue
		}
		for _, v := range vals {
			collected[lower] = append(collected[lower], strings.TrimSpace(v))
		}
	}

	keys := make([]string, 0, len(collected))
	for k := range collected {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var ch strings.Builder
	for _, k := range keys {
		ch.WriteString(k)
		ch.WriteByte(':')
		ch.WriteString(strings.Join(collected[k], ","))
		ch.WriteByte('\n')
	}
	return ch.String(), strings.Join(keys, ";")
}

// percentEncodeRFC3986 按 RFC 3986 对字符进行百分号编码：仅保留 A-Z a-z 0-9 - _ . ~，空格编码为 %20。
func percentEncodeRFC3986(s string) string {
	const hexUpper = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexUpper[c>>4])
			b.WriteByte(hexUpper[c&0x0f])
		}
	}
	return b.String()
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256Hex(secret, payload string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}
