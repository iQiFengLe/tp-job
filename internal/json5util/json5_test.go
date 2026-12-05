package json5util

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestToJSON(t *testing.T) {
	t.Run("valid json5 features", func(t *testing.T) {
		input := `{
			// 单行注释：包含引号 'a' "b" 和逗号 ,
			/* 多行
			   块注释 */
			trigger_url: 'https://a.com/run?x=1&y=2',
			single_escaped: 'it\'s a \"test\" \\path\n\u0041\x42',
			multiline: "hello \
world",
			trailing: [1, 2, -3.5, +4, .5, 5., 0x10,],
			nested: { $id: true, _flag: false, empty: null, },
		}`

		got, err := ToJSON(input)
		if err != nil {
			t.Fatalf("ToJSON failed: %v", err)
		}

		var obj map[string]any
		if err := json.Unmarshal(got, &obj); err != nil {
			t.Fatalf("result is not valid JSON: %v\nraw: %s", err, string(got))
		}

		if obj["trigger_url"] != "https://a.com/run?x=1&y=2" {
			t.Fatalf("unexpected trigger_url: %#v", obj["trigger_url"])
		}
		if obj["single_escaped"] != "it's a \"test\" \\path\nAB" {
			t.Fatalf("unexpected single_escaped: %#v", obj["single_escaped"])
		}
		if obj["multiline"] != "hello world" {
			t.Fatalf("unexpected multiline: %#v", obj["multiline"])
		}
		arr, ok := obj["trailing"].([]any)
		if !ok || len(arr) != 7 {
			t.Fatalf("unexpected trailing array: %#v", obj["trailing"])
		}
		wantNums := []float64{1, 2, -3.5, 4, 0.5, 5, 16}
		for i, want := range wantNums {
			if arr[i] != want {
				t.Fatalf("trailing[%d]: got %#v, want %v", i, arr[i], want)
			}
		}
	})

	t.Run("invalid json5 inputs", func(t *testing.T) {
		cases := []struct {
			name  string
			input string
		}{
			{"empty", "   \n// only comment\n"},
			{"unterminated double quote", `{"a": "unclosed}`},
			{"unterminated single quote", `{'a': 'unclosed}`},
			{"unescaped newline in string", "{\"a\": \"line1\nline2\"}"},
			{"unterminated block comment", `{ /* comment without end "a": 1 }`},
			{"isolated comma", `,`},
			{"leading comma in array", `[, 1]`},
			{"double comma in object", `{a: 1,, b: 2}`},
			{"double comma in array", `[1,,2]`},
			{"unknown bare value", `{a: foo}`},
			{"illegal character", `{a: @}`},
			{"trailing garbage", `{}{}`},
			{"missing colon", `{a 1}`},
			{"unclosed brace", `{a: 1`},
			{"unclosed bracket", `[1, 2`},
			{"invalid escape unicode", `{"a": "\u123"}`},
			{"invalid escape hex", `{"a": "\x1"}`},
			{"invalid number", `{a: 01}`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if out, err := ToJSON(tc.input); err == nil {
					t.Fatalf("expected error for %q, got valid JSON: %s", tc.input, string(out))
				}
			})
		}
	})
}

func TestUnmarshalStrict(t *testing.T) {
	type sampleCfg struct {
		TriggerURL      string            `json:"trigger_url"`
		AccessKeySecret string            `json:"access_key_secret"`
		Headers         map[string]string `json:"headers,omitempty"`
	}

	t.Run("valid strict unmarshal", func(t *testing.T) {
		var cfg sampleCfg
		raw := `{
			// 配置注释
			trigger_url: 'https://fc.example.com/run',
			"access_key_secret": "sec-123",
			headers: { "X-Test": "1", },
		}`
		if err := UnmarshalStrict(raw, &cfg); err != nil {
			t.Fatalf("UnmarshalStrict failed: %v", err)
		}
		if cfg.TriggerURL != "https://fc.example.com/run" || cfg.AccessKeySecret != "sec-123" || cfg.Headers["X-Test"] != "1" {
			t.Fatalf("unexpected decoded struct: %+v", cfg)
		}
	})

	t.Run("reject unknown field", func(t *testing.T) {
		var cfg sampleCfg
		if err := UnmarshalStrict(`{ triggerUrl: "x" }`, &cfg); err == nil {
			t.Fatal("expected error for unknown field triggerUrl, got nil")
		}
	})

	t.Run("reject concatenated documents", func(t *testing.T) {
		var cfg sampleCfg
		if err := UnmarshalStrict(`{}{} `, &cfg); err == nil {
			t.Fatal("expected error for multiple JSON documents, got nil")
		}
	})
}

func TestReplaceTopLevelStringField(t *testing.T) {
	t.Run("preserve comments indentation nested same key and replace single-quoted escaped value", func(t *testing.T) {
		raw := "{\r\n" +
			"  // 注释中出现 \"access_key_secret\": \"fake-in-line-comment\"\r\n" +
			"  /* 块注释中出现\r\n" +
			"     'access_key_secret': 'fake-in-block-comment'\r\n" +
			"  */\r\n" +
			"  \"trigger_headers\": {\r\n" +
			"    \"access_key_secret\": \"nested\",\r\n" +
			"  },\r\n" +
			"  'access_key_secret': 'old\\'val\\\\1', // 行尾注释保留\r\n" +
			"  trigger_url: 'https://example.com',\r\n" +
			"}\r\n"

		want := "{\r\n" +
			"  // 注释中出现 \"access_key_secret\": \"fake-in-line-comment\"\r\n" +
			"  /* 块注释中出现\r\n" +
			"     'access_key_secret': 'fake-in-block-comment'\r\n" +
			"  */\r\n" +
			"  \"trigger_headers\": {\r\n" +
			"    \"access_key_secret\": \"nested\",\r\n" +
			"  },\r\n" +
			"  'access_key_secret': \"******\", // 行尾注释保留\r\n" +
			"  trigger_url: 'https://example.com',\r\n" +
			"}\r\n"

		updated, found, err := ReplaceTopLevelStringField(raw, "access_key_secret", "******")
		if err != nil {
			t.Fatalf("ReplaceTopLevelStringField error: %v", err)
		}
		if !found {
			t.Fatal("expected found=true")
		}
		if updated != want {
			t.Fatalf("byte-for-byte mismatch:\ngot:\n%q\nwant:\n%q", updated, want)
		}
	})

	t.Run("double-quoted and unquoted key with special chars in newVal", func(t *testing.T) {
		raw := "{\n  // keep\n  access_key_secret: \"old\\\"val\\\\2\",\n}"
		newSecret := `s3cr"et\with&special'chars`
		updated, found, err := ReplaceTopLevelStringField(raw, "access_key_secret", newSecret)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !found {
			t.Fatal("expected found=true")
		}
		if !strings.Contains(updated, "// keep") {
			t.Fatalf("comment lost: %s", updated)
		}
		var out struct {
			AccessKeySecret string `json:"access_key_secret"`
		}
		if err := UnmarshalStrict(updated, &out); err != nil {
			t.Fatalf("updated json5 invalid: %v\n%s", err, updated)
		}
		if out.AccessKeySecret != newSecret {
			t.Fatalf("got %q, want %q", out.AccessKeySecret, newSecret)
		}
	})

	t.Run("key absent at top level", func(t *testing.T) {
		raw := `{"trigger_headers": {"access_key_secret": "nested"}}`
		updated, found, err := ReplaceTopLevelStringField(raw, "access_key_secret", "******")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if found {
			t.Fatal("expected found=false when key only exists in nested object")
		}
		if updated != raw {
			t.Fatalf("expected raw unchanged, got %q", updated)
		}
	})

	t.Run("non-string top-level value returns found=false", func(t *testing.T) {
		raw := `{"access_key_secret": 12345}`
		updated, found, err := ReplaceTopLevelStringField(raw, "access_key_secret", "******")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if found {
			t.Fatal("expected found=false for non-string value")
		}
		if updated != raw {
			t.Fatalf("expected raw unchanged, got %q", updated)
		}
	})

	t.Run("invalid json5 returns error", func(t *testing.T) {
		if _, _, err := ReplaceTopLevelStringField(`{"access_key_secret": "unterminated`, "access_key_secret", "******"); err == nil {
			t.Fatal("expected error for invalid json5")
		}
	})

	t.Run("deep nested array object and duplicate top-level keys", func(t *testing.T) {
		raw := `{arr: [{access_key_secret: "deep"}], "access_key_secret": "s1", 'access_key_secret': 's2'}`
		want := `{arr: [{access_key_secret: "deep"}], "access_key_secret": "******", 'access_key_secret': "******"}`
		updated, found, err := ReplaceTopLevelStringField(raw, "access_key_secret", "******")
		if err != nil || !found || updated != want {
			t.Fatalf("got (%q, %v, %v), want (%q, true, nil)", updated, found, err, want)
		}
	})
}

func TestInsertTopLevelStringField(t *testing.T) {
	t.Run("insert into non-empty object preserving comment", func(t *testing.T) {
		raw := `{ /* c */ "a": 1 }`
		updated, err := InsertTopLevelStringField(raw, "access_key_secret", "sec")
		if err != nil {
			t.Fatalf("InsertTopLevelStringField failed: %v", err)
		}
		if !strings.Contains(updated, "/* c */") {
			t.Fatalf("comment not preserved: %s", updated)
		}
		var out struct {
			A               int    `json:"a"`
			AccessKeySecret string `json:"access_key_secret"`
		}
		if err := UnmarshalStrict(updated, &out); err != nil {
			t.Fatalf("UnmarshalStrict failed on %q: %v", updated, err)
		}
		if out.A != 1 || out.AccessKeySecret != "sec" {
			t.Fatalf("unexpected decoded struct: %+v", out)
		}
	})

	t.Run("insert into empty object with comment", func(t *testing.T) {
		raw := "// header\n{\n  /* empty */\n}"
		updated, err := InsertTopLevelStringField(raw, "access_key_secret", "sec-2")
		if err != nil {
			t.Fatalf("InsertTopLevelStringField failed: %v", err)
		}
		if !strings.Contains(updated, "// header") || !strings.Contains(updated, "/* empty */") {
			t.Fatalf("comments not preserved: %s", updated)
		}
		var out struct {
			AccessKeySecret string `json:"access_key_secret"`
		}
		if err := UnmarshalStrict(updated, &out); err != nil {
			t.Fatalf("UnmarshalStrict failed on %q: %v", updated, err)
		}
		if out.AccessKeySecret != "sec-2" {
			t.Fatalf("got %q, want %q", out.AccessKeySecret, "sec-2")
		}
	})

	t.Run("reject non-object root", func(t *testing.T) {
		if _, err := InsertTopLevelStringField(`[1, 2]`, "a", "b"); err == nil {
			t.Fatal("expected error for array root")
		}
	})
}
