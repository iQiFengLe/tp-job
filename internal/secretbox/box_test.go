package secretbox

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestBoxSealOpenRoundtrip(t *testing.T) {
	b := New("my-secret")
	if !b.Enabled() {
		t.Fatal("expected Enabled() == true for non-empty secret key")
	}

	plain := `{ // 注释
  "access_key_secret": "s3cr3t-value"
}`
	c1, err := b.Seal(plain)
	if err != nil {
		t.Fatalf("Seal #1 failed: %v", err)
	}
	c2, err := b.Seal(plain)
	if err != nil {
		t.Fatalf("Seal #2 failed: %v", err)
	}

	if !strings.HasPrefix(c1, "enc:v1:") || !strings.HasPrefix(c2, "enc:v1:") {
		t.Fatalf("expected enc:v1: prefix, got c1=%q c2=%q", c1, c2)
	}
	if c1 == c2 {
		t.Fatalf("expected distinct ciphertexts due to random nonce, both got %q", c1)
	}

	o1, err := b.Open(c1)
	if err != nil || o1 != plain {
		t.Fatalf("Open(c1) = (%q, %v), want (%q, nil)", o1, err, plain)
	}
	o2, err := b.Open(c2)
	if err != nil || o2 != plain {
		t.Fatalf("Open(c2) = (%q, %v), want (%q, nil)", o2, err, plain)
	}

	// 空串不加密，直接原样返回
	emptySealed, err := b.Seal("")
	if err != nil || emptySealed != "" {
		t.Fatalf("Seal(\"\") = (%q, %v), want (\"\", nil)", emptySealed, err)
	}
	emptyOpened, err := b.Open("")
	if err != nil || emptyOpened != "" {
		t.Fatalf("Open(\"\") = (%q, %v), want (\"\", nil)", emptyOpened, err)
	}

	// 兼容读取历史明文
	legacyPlain, err := b.Open(`{"a":1}`)
	if err != nil || legacyPlain != `{"a":1}` {
		t.Fatalf("Open legacy plaintext = (%q, %v), want (%q, nil)", legacyPlain, err, `{"a":1}`)
	}
}

func TestBoxPlaintextFallback(t *testing.T) {
	for _, key := range []string{"", "   \t\n"} {
		b := New(key)
		if b.Enabled() {
			t.Fatalf("expected Enabled() == false for key %q", key)
		}
		got, err := b.Seal("abc")
		if err != nil || got != "abc" {
			t.Fatalf("Seal(\"abc\") = (%q, %v), want (\"abc\", nil)", got, err)
		}
		opened, err := b.Open("abc")
		if err != nil || opened != "abc" {
			t.Fatalf("Open(\"abc\") = (%q, %v), want (\"abc\", nil)", opened, err)
		}
	}
}

func TestBoxErrors(t *testing.T) {
	b := New("correct-key")
	cipherText, err := b.Seal("top-secret-config")
	if err != nil {
		t.Fatalf("Seal failed: %v", err)
	}

	t.Run("disabled box cannot open ciphertext", func(t *testing.T) {
		if _, err := New("").Open(cipherText); err == nil {
			t.Fatal("expected error when opening ciphertext without key")
		}
	})

	t.Run("wrong key cannot open ciphertext", func(t *testing.T) {
		if _, err := New("wrong-key").Open(cipherText); err == nil {
			t.Fatal("expected error when opening ciphertext with wrong key")
		}
	})

	t.Run("corrupted base64 returns error", func(t *testing.T) {
		if _, err := b.Open("enc:v1:!!!not-valid-base64!!!"); err == nil {
			t.Fatal("expected error for corrupted base64")
		}
	})

	t.Run("truncated ciphertext shorter than nonce returns error", func(t *testing.T) {
		short := "enc:v1:" + base64.StdEncoding.EncodeToString([]byte("short"))
		if _, err := b.Open(short); err == nil {
			t.Fatal("expected error for truncated ciphertext")
		}
	})
}
