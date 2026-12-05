package json5util

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

type tokenKind int

const (
	tokLBrace tokenKind = iota
	tokRBrace
	tokLBracket
	tokRBracket
	tokColon
	tokComma
	tokString
	tokIdent
	tokNumber
)

type token struct {
	kind  tokenKind
	start int
	end   int
	val   string // tokString 存解码后内容；tokNumber 存标准化后的 JSON 数字文本；tokIdent 存原始标识符
}

// ToJSON 将合法的 JSON5 文本转换为标准 RFC 8259 JSON 字节切片。
func ToJSON(input string) ([]byte, error) {
	tokens, err := lex(input)
	if err != nil {
		return nil, err
	}
	if len(tokens) == 0 {
		return nil, errors.New("JSON5 内容为空")
	}
	p := &parser{tokens: tokens}
	if err := p.parseValue(); err != nil {
		return nil, err
	}
	if p.pos != len(p.tokens) {
		return nil, fmt.Errorf("JSON5 末尾存在多余符号(偏移 %d)", p.tokens[p.pos].start)
	}
	return p.buf.Bytes(), nil
}

// UnmarshalStrict 将 JSON5 严格解码到 dst：禁止未知字段、禁止多个顶层文档拼接。
func UnmarshalStrict(input string, dst any) error {
	b, err := ToJSON(input)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("JSON5 包含多余内容")
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("JSON5 包含多余内容")
	}
	return nil
}

// ReplaceTopLevelStringField 在 JSON5 文本的顶层对象中查找 key，
// 定位其字符串值字面量的字节区间 [start, end)，并将其替换为 JSON 编码后的 newVal。
// 其余所有注释、空白、换行、缩进及嵌套同名键均按字节原封不动保留。
// 若顶层不存在该 key 或值非字符串类型，返回 (raw, false, nil)。
func ReplaceTopLevelStringField(raw, key, newVal string) (updated string, found bool, err error) {
	tokens, err := lex(raw)
	if err != nil {
		return "", false, err
	}
	if len(tokens) == 0 {
		return "", false, errors.New("JSON5 内容为空")
	}
	// 先做完整语法校验，确保后续遍历安全且拒绝非法 JSON5。
	p := &parser{tokens: tokens}
	if err := p.parseValue(); err != nil {
		return "", false, err
	}
	if p.pos != len(tokens) {
		return "", false, fmt.Errorf("JSON5 末尾存在多余符号(偏移 %d)", tokens[p.pos].start)
	}

	if tokens[0].kind != tokLBrace {
		return raw, false, nil
	}

	type span struct{ start, end int }
	var spans []span

	pos := 1
	for pos < len(tokens) && tokens[pos].kind != tokRBrace {
		keyTok := tokens[pos]
		pos++ // consume key
		pos++ // consume ':'
		valIdx := pos
		skipValue(tokens, &pos)

		if keyTok.val == key && tokens[valIdx].kind == tokString {
			spans = append(spans, span{start: tokens[valIdx].start, end: tokens[valIdx].end})
		}
		if pos < len(tokens) && tokens[pos].kind == tokComma {
			pos++
		}
	}

	if len(spans) == 0 {
		return raw, false, nil
	}

	encoded := marshalJSONString(newVal)
	out := raw
	for i := len(spans) - 1; i >= 0; i-- {
		s := spans[i]
		out = out[:s.start] + encoded + out[s.end:]
	}
	return out, true, nil
}

// InsertTopLevelStringField 在合法 JSON5 顶层对象的左花括号 '{' 后插入一对字符串键值，
// 保留既有注释与成员结构。
func InsertTopLevelStringField(raw, key, newVal string) (updated string, err error) {
	tokens, err := lex(raw)
	if err != nil {
		return "", err
	}
	if len(tokens) == 0 {
		return "", errors.New("JSON5 内容为空")
	}
	p := &parser{tokens: tokens}
	if err := p.parseValue(); err != nil {
		return "", err
	}
	if p.pos != len(tokens) {
		return "", fmt.Errorf("JSON5 末尾存在多余符号(偏移 %d)", tokens[p.pos].start)
	}
	if len(tokens) < 2 || tokens[0].kind != tokLBrace {
		return "", errors.New("JSON5 顶层必须为对象")
	}

	insertPos := tokens[0].end
	empty := tokens[1].kind == tokRBrace
	kEnc := marshalJSONString(key)
	vEnc := marshalJSONString(newVal)
	comma := ","
	if empty {
		comma = ""
	}

	var insertion string
	switch {
	case strings.HasPrefix(raw[insertPos:], "\r\n"):
		insertion = "\r\n  " + kEnc + ": " + vEnc + comma
	case strings.HasPrefix(raw[insertPos:], "\n"):
		insertion = "\n  " + kEnc + ": " + vEnc + comma
	case empty:
		insertion = " " + kEnc + ": " + vEnc + " "
	default:
		insertion = " " + kEnc + ": " + vEnc + ","
	}
	return raw[:insertPos] + insertion + raw[insertPos:], nil
}

func skipValue(tokens []token, pos *int) {
	if *pos >= len(tokens) {
		return
	}
	switch tokens[*pos].kind {
	case tokLBrace:
		*pos++
		for *pos < len(tokens) && tokens[*pos].kind != tokRBrace {
			*pos++ // key
			*pos++ // ':'
			skipValue(tokens, pos)
			if *pos < len(tokens) && tokens[*pos].kind == tokComma {
				*pos++
			}
		}
		if *pos < len(tokens) {
			*pos++ // '}'
		}
	case tokLBracket:
		*pos++
		for *pos < len(tokens) && tokens[*pos].kind != tokRBracket {
			skipValue(tokens, pos)
			if *pos < len(tokens) && tokens[*pos].kind == tokComma {
				*pos++
			}
		}
		if *pos < len(tokens) {
			*pos++ // ']'
		}
	default:
		*pos++
	}
}

type parser struct {
	tokens []token
	pos    int
	buf    bytes.Buffer
}

func (p *parser) parseValue() error {
	if p.pos >= len(p.tokens) {
		return errors.New("JSON5 意外结束，缺少值")
	}
	tok := p.tokens[p.pos]
	switch tok.kind {
	case tokLBrace:
		return p.parseObject()
	case tokLBracket:
		return p.parseArray()
	case tokString:
		p.pos++
		p.buf.WriteString(marshalJSONString(tok.val))
		return nil
	case tokNumber:
		p.pos++
		p.buf.WriteString(tok.val)
		return nil
	case tokIdent:
		switch tok.val {
		case "true", "false", "null":
			p.pos++
			p.buf.WriteString(tok.val)
			return nil
		default:
			return fmt.Errorf("JSON5 非法字面量 %q(偏移 %d)", tok.val, tok.start)
		}
	default:
		return fmt.Errorf("JSON5 意外符号(偏移 %d)", tok.start)
	}
}

func (p *parser) parseObject() error {
	p.pos++ // '{'
	p.buf.WriteByte('{')
	first := true
	for {
		if p.pos >= len(p.tokens) {
			return errors.New("JSON5 未闭合的对象 '{'")
		}
		if p.tokens[p.pos].kind == tokRBrace {
			p.pos++
			p.buf.WriteByte('}')
			return nil
		}
		if !first {
			p.buf.WriteByte(',')
		}
		first = false

		keyTok := p.tokens[p.pos]
		if keyTok.kind != tokString && keyTok.kind != tokIdent {
			return fmt.Errorf("JSON5 对象键必须为字符串或标识符(偏移 %d)", keyTok.start)
		}
		p.pos++
		p.buf.WriteString(marshalJSONString(keyTok.val))

		if p.pos >= len(p.tokens) || p.tokens[p.pos].kind != tokColon {
			return fmt.Errorf("JSON5 对象键 %q 后缺少 ':'(偏移 %d)", keyTok.val, keyTok.end)
		}
		p.pos++
		p.buf.WriteByte(':')

		if err := p.parseValue(); err != nil {
			return err
		}

		if p.pos >= len(p.tokens) {
			return errors.New("JSON5 未闭合的对象 '{'")
		}
		switch p.tokens[p.pos].kind {
		case tokComma:
			p.pos++
			// 允许尾逗号：若紧跟 '}' 则下一轮循环闭合
		case tokRBrace:
			// 下一轮循环闭合
		default:
			return fmt.Errorf("JSON5 对象成员后缺少 ',' 或 '}'(偏移 %d)", p.tokens[p.pos].start)
		}
	}
}

func (p *parser) parseArray() error {
	p.pos++ // '['
	p.buf.WriteByte('[')
	first := true
	for {
		if p.pos >= len(p.tokens) {
			return errors.New("JSON5 未闭合的数组 '['")
		}
		if p.tokens[p.pos].kind == tokRBracket {
			p.pos++
			p.buf.WriteByte(']')
			return nil
		}
		if !first {
			p.buf.WriteByte(',')
		}
		first = false

		if err := p.parseValue(); err != nil {
			return err
		}

		if p.pos >= len(p.tokens) {
			return errors.New("JSON5 未闭合的数组 '['")
		}
		switch p.tokens[p.pos].kind {
		case tokComma:
			p.pos++
			// 允许尾逗号
		case tokRBracket:
			// 下一轮循环闭合
		default:
			return fmt.Errorf("JSON5 数组元素后缺少 ',' 或 ']'(偏移 %d)", p.tokens[p.pos].start)
		}
	}
}

func marshalJSONString(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	out := buf.String()
	return strings.TrimSuffix(out, "\n")
}

func lex(input string) ([]token, error) {
	var tokens []token
	i := 0
	n := len(input)

	for i < n {
		// 跳过空白与注释
		if err := skipSpaceAndComments(input, &i); err != nil {
			return nil, err
		}
		if i >= n {
			break
		}

		start := i
		ch := input[i]
		switch ch {
		case '{':
			tokens = append(tokens, token{kind: tokLBrace, start: start, end: i + 1})
			i++
		case '}':
			tokens = append(tokens, token{kind: tokRBrace, start: start, end: i + 1})
			i++
		case '[':
			tokens = append(tokens, token{kind: tokLBracket, start: start, end: i + 1})
			i++
		case ']':
			tokens = append(tokens, token{kind: tokRBracket, start: start, end: i + 1})
			i++
		case ':':
			tokens = append(tokens, token{kind: tokColon, start: start, end: i + 1})
			i++
		case ',':
			tokens = append(tokens, token{kind: tokComma, start: start, end: i + 1})
			i++
		case '"', '\'':
			val, end, err := lexString(input, i)
			if err != nil {
				return nil, err
			}
			tokens = append(tokens, token{kind: tokString, start: start, end: end, val: val})
			i = end
		case '+', '-', '.', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			val, end, err := lexNumber(input, i)
			if err != nil {
				return nil, err
			}
			tokens = append(tokens, token{kind: tokNumber, start: start, end: end, val: val})
			i = end
		default:
			r, size := utf8.DecodeRuneInString(input[i:])
			if r == utf8.RuneError && size == 1 {
				return nil, fmt.Errorf("JSON5 包含非法 UTF-8 字节(偏移 %d)", i)
			}
			if isIdentStart(r) {
				i += size
				for i < n {
					nr, nsize := utf8.DecodeRuneInString(input[i:])
					if !isIdentPart(nr) {
						break
					}
					i += nsize
				}
				tokens = append(tokens, token{kind: tokIdent, start: start, end: i, val: input[start:i]})
			} else {
				return nil, fmt.Errorf("JSON5 非法字符 %q(偏移 %d)", r, i)
			}
		}
	}

	return tokens, nil
}

func skipSpaceAndComments(input string, pos *int) error {
	n := len(input)
	for *pos < n {
		c := input[*pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' {
			*pos++
			continue
		}
		if c == '/' && *pos+1 < n {
			next := input[*pos+1]
			if next == '/' {
				*pos += 2
				for *pos < n {
					r, sz := utf8.DecodeRuneInString(input[*pos:])
					if r == '\n' || r == '\r' || r == '\u2028' || r == '\u2029' {
						break
					}
					*pos += sz
				}
				continue
			}
			if next == '*' {
				start := *pos
				*pos += 2
				closed := false
				for *pos+1 < n {
					if input[*pos] == '*' && input[*pos+1] == '/' {
						*pos += 2
						closed = true
						break
					}
					*pos++
				}
				if !closed {
					return fmt.Errorf("JSON5 未闭合的块注释(偏移 %d)", start)
				}
				continue
			}
		}
		if c >= 0x80 {
			r, sz := utf8.DecodeRuneInString(input[*pos:])
			if r == '\uFEFF' || r == '\u2028' || r == '\u2029' || unicode.IsSpace(r) {
				*pos += sz
				continue
			}
		}
		break
	}
	return nil
}

func lexString(input string, start int) (string, int, error) {
	quote := input[start]
	i := start + 1
	n := len(input)
	var b strings.Builder

	for i < n {
		c := input[i]
		if c == quote {
			return b.String(), i + 1, nil
		}
		if c == '\n' || c == '\r' {
			return "", 0, fmt.Errorf("JSON5 字符串内不允许未转义换行(偏移 %d)", i)
		}
		if c == '\\' {
			i++
			if i >= n {
				return "", 0, fmt.Errorf("JSON5 未闭合的字符串转义(偏移 %d)", start)
			}
			esc := input[i]
			switch esc {
			case '\r':
				// 行续行：\ + \r\n 或 \ + \r
				i++
				if i < n && input[i] == '\n' {
					i++
				}
			case '\n':
				// 行续行：\ + \n
				i++
			case '"', '\'', '\\', '/':
				b.WriteByte(esc)
				i++
			case 'b':
				b.WriteByte('\b')
				i++
			case 'f':
				b.WriteByte('\f')
				i++
			case 'n':
				b.WriteByte('\n')
				i++
			case 'r':
				b.WriteByte('\r')
				i++
			case 't':
				b.WriteByte('\t')
				i++
			case 'v':
				b.WriteByte('\v')
				i++
			case '0':
				if i+1 < n && input[i+1] >= '0' && input[i+1] <= '9' {
					return "", 0, fmt.Errorf("JSON5 不允许八进制转义(偏移 %d)", i-1)
				}
				b.WriteByte(0)
				i++
			case '1', '2', '3', '4', '5', '6', '7', '8', '9':
				return "", 0, fmt.Errorf("JSON5 非法数字转义(偏移 %d)", i-1)
			case 'x':
				if i+3 > n {
					return "", 0, fmt.Errorf("JSON5 不完整的 \\x 转义(偏移 %d)", i-1)
				}
				v, err := strconv.ParseUint(input[i+1:i+3], 16, 8)
				if err != nil {
					return "", 0, fmt.Errorf("JSON5 非法 \\x 转义(偏移 %d)", i-1)
				}
				b.WriteRune(rune(v))
				i += 3
			case 'u':
				if i+5 > n {
					return "", 0, fmt.Errorf("JSON5 不完整的 \\u 转义(偏移 %d)", i-1)
				}
				v1, err := strconv.ParseUint(input[i+1:i+5], 16, 16)
				if err != nil {
					return "", 0, fmt.Errorf("JSON5 非法 \\u 转义(偏移 %d)", i-1)
				}
				r1 := rune(v1)
				i += 5
				if utf16.IsSurrogate(r1) && i+6 <= n && input[i] == '\\' && input[i+1] == 'u' {
					if v2, err2 := strconv.ParseUint(input[i+2:i+6], 16, 16); err2 == nil {
						r2 := rune(v2)
						if dec := utf16.DecodeRune(r1, r2); dec != unicode.ReplacementChar {
							r1 = dec
							i += 6
						}
					}
				}
				b.WriteRune(r1)
			default:
				r, sz := utf8.DecodeRuneInString(input[i:])
				if r == '\u2028' || r == '\u2029' {
					// Unicode 行分隔符行续行
					i += sz
				} else {
					b.WriteRune(r)
					i += sz
				}
			}
			continue
		}
		r, sz := utf8.DecodeRuneInString(input[i:])
		if r == utf8.RuneError && sz == 1 {
			return "", 0, fmt.Errorf("JSON5 字符串包含非法 UTF-8 字节(偏移 %d)", i)
		}
		b.WriteRune(r)
		i += sz
	}

	return "", 0, fmt.Errorf("JSON5 未闭合的字符串(偏移 %d)", start)
}

func lexNumber(input string, start int) (string, int, error) {
	i := start
	n := len(input)

	sign := ""
	if input[i] == '+' || input[i] == '-' {
		if input[i] == '-' {
			sign = "-"
		}
		i++
		if i >= n {
			return "", 0, fmt.Errorf("JSON5 非法数字(偏移 %d)", start)
		}
	}

	// 十六进制整数 0x... / 0X...
	if input[i] == '0' && i+1 < n && (input[i+1] == 'x' || input[i+1] == 'X') {
		i += 2
		hexStart := i
		for i < n && isHexDigit(input[i]) {
			i++
		}
		if i == hexStart {
			return "", 0, fmt.Errorf("JSON5 非法十六进制数字(偏移 %d)", start)
		}
		if err := ensureNumberBoundary(input, i, start); err != nil {
			return "", 0, err
		}
		bi := new(big.Int)
		if _, ok := bi.SetString(input[hexStart:i], 16); !ok {
			return "", 0, fmt.Errorf("JSON5 十六进制数字解析失败(偏移 %d)", start)
		}
		if sign == "-" && bi.Sign() != 0 {
			return "-" + bi.String(), i, nil
		}
		return bi.String(), i, nil
	}

	intStart := i
	if i < n && input[i] == '0' {
		i++
		if i < n && input[i] >= '0' && input[i] <= '9' {
			return "", 0, fmt.Errorf("JSON5 不允许前导零数字(偏移 %d)", start)
		}
	} else {
		for i < n && input[i] >= '0' && input[i] <= '9' {
			i++
		}
	}
	intPart := input[intStart:i]

	hasDot := false
	fracPart := ""
	if i < n && input[i] == '.' {
		hasDot = true
		i++
		fracStart := i
		for i < n && input[i] >= '0' && input[i] <= '9' {
			i++
		}
		fracPart = input[fracStart:i]
	}

	if intPart == "" && fracPart == "" {
		return "", 0, fmt.Errorf("JSON5 非法数字(偏移 %d)", start)
	}

	expPart := ""
	if i < n && (input[i] == 'e' || input[i] == 'E') {
		expStart := i
		i++
		if i < n && (input[i] == '+' || input[i] == '-') {
			i++
		}
		digStart := i
		for i < n && input[i] >= '0' && input[i] <= '9' {
			i++
		}
		if i == digStart {
			return "", 0, fmt.Errorf("JSON5 非法指数格式(偏移 %d)", start)
		}
		expPart = input[expStart:i]
	}

	if err := ensureNumberBoundary(input, i, start); err != nil {
		return "", 0, err
	}

	// 规范化为标准 JSON 数字：补齐前导 0（.5 -> 0.5），去除孤立尾点（5. -> 5）
	if intPart == "" {
		intPart = "0"
	}
	var out strings.Builder
	out.WriteString(sign)
	out.WriteString(intPart)
	if hasDot && fracPart != "" {
		out.WriteByte('.')
		out.WriteString(fracPart)
	}
	out.WriteString(expPart)
	return out.String(), i, nil
}

func ensureNumberBoundary(input string, pos, start int) error {
	if pos >= len(input) {
		return nil
	}
	c := input[pos]
	if c == '.' || (c >= '0' && c <= '9') {
		return fmt.Errorf("JSON5 非法数字格式(偏移 %d)", start)
	}
	r, _ := utf8.DecodeRuneInString(input[pos:])
	if isIdentStart(r) {
		return fmt.Errorf("JSON5 非法数字后缀(偏移 %d)", start)
	}
	return nil
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func isIdentStart(r rune) bool {
	return r == '$' || r == '_' || unicode.IsLetter(r)
}

func isIdentPart(r rune) bool {
	return isIdentStart(r) || unicode.IsDigit(r) || unicode.In(r, unicode.Mn, unicode.Mc, unicode.Pc) || r == '\u200C' || r == '\u200D'
}
