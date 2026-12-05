package secretbox

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
)

const encPrefix = "enc:v1:"

// Box 基于 SHA-256 派生密钥的 AES-256-GCM 敏感配置加密盒。
// 未配置 secretKey 时处于未启用状态（明文透传），读库时仍可识别 "enc:v1:" 密文前缀并拒绝静默损坏。
type Box struct {
	gcm cipher.AEAD
}

// New 构造加密盒；secretKey 为空或纯空白时返回未启用盒。
func New(secretKey string) *Box {
	if strings.TrimSpace(secretKey) == "" {
		return &Box{}
	}
	sum := sha256.Sum256([]byte(secretKey))
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		// 32 字节密钥对 AES-256 必然合法，不会触发
		panic(fmt.Sprintf("secretbox: aes.NewCipher failed: %v", err))
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		panic(fmt.Sprintf("secretbox: cipher.NewGCM failed: %v", err))
	}
	return &Box{gcm: gcm}
}

// Enabled 返回当前是否已启用落盘加密。
func (b *Box) Enabled() bool {
	return b != nil && b.gcm != nil
}

// Seal 将明文配置加密为 "enc:v1:<base64(nonce||ciphertext)>" 格式。
// 空串直接返回 ""；未启用加密时原样返回明文。
func (b *Box) Seal(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	if !b.Enabled() {
		return plain, nil
	}
	nonce := make([]byte, b.gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("生成加密随机数失败: %w", err)
	}
	sealed := b.gcm.Seal(nonce, nonce, []byte(plain), nil)
	return encPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

// Open 读取持久化配置并按需解密。
// 不带 "enc:v1:" 前缀时视为历史明文直接返回；带前缀时必须启用且使用匹配密钥解密。
func (b *Box) Open(stored string) (string, error) {
	if !strings.HasPrefix(stored, encPrefix) {
		return stored, nil
	}
	if !b.Enabled() {
		return "", errors.New("配置已加密落盘，但未配置 security.secret_key / TP_JOB_SECRET_KEY")
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(stored, encPrefix))
	if err != nil {
		return "", fmt.Errorf("密文 base64 解码失败: %w", err)
	}
	nonceSize := b.gcm.NonceSize()
	if len(raw) < nonceSize {
		return "", errors.New("密文长度非法")
	}
	plain, err := b.gcm.Open(nil, raw[:nonceSize], raw[nonceSize:], nil)
	if err != nil {
		return "", fmt.Errorf("密文解密失败（密钥不匹配或密文损坏）: %w", err)
	}
	return string(plain), nil
}
