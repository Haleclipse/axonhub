// 职责: 将统一 llm.Request 映射为 Devin GetChatMessage 的 JSON 线格式请求（含系统提示改写、工具说明搬移、推理签名回放与缓存键推导）。
// 关联文件:
//   llm/transformer/devin/wire.go
//   llm/transformer/devin/catalog.go
//   llm/transformer/devin/outbound.go
//   llm/model.go
//   llm/tools.go
// 注意事项:
//   只有开头连续的 system/developer 消息进入 system_prompt；第 2 段起拆为带 cache_breakpoint 的首条 user 消息，
//   对话中途的 system 原地转为 user（若在工具调用/结果之间则延后），保证缓存前缀与工具配对稳定。
//   工具说明与参数说明从 schema 中剥离并搬移至系统提示末尾 # Tool descriptions 段（96KB 软上限 / 256KB 硬上限），
//   否则上游会报 MCP configuration issue 或 internal error。
//   cprdevin.v1./v2./part.v1. 推理续接材料按账号与模型作用域校验，跨账号/模型自动丢弃签名避免被上游拒绝。

package devin

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/transformer"
)

const (
	defaultNamespace        = "functions"
	reasoningPrefixV1       = "cprdevin.v1."
	reasoningPrefixV2       = "cprdevin.v2."
	reasoningPartPrefix     = "cprdevin.part.v1."
	compactionPrefix        = "cprdevin.compact.v1."
	emptyToolResult         = "{}"
	cacheKeyMinSystemBytes  = 4096
	cacheKeyPrefixBytes     = 16 * 1024
	paramDocChars           = 240
	paramLinesCap           = 64
	paramDepthCap           = 3
	toolSectionSoftBytes    = 96_000
	toolSectionHardBytes    = 256_000
	toolSectionCompactChars = 400

	foreignSummaryNote = "[Context note: the earlier part of this conversation was compacted by another service, and that summary cannot be read here. Treat the remaining messages as the available context; re-read files or ask the user if earlier details are needed.]"
	summaryPrefix      = "Another language model started to solve this problem and produced a summary of its thinking process. You also have access to the state of the tools that were used by that language model. Use this to build on the work that has already been done and avoid duplicating work. Here is the summary produced by the other language model, use the information in this summary to assist with your own analysis:"
	omittedAttachNote  = "[attachment omitted: remote image, file or audio is not supported here]"
)

var droppedLines = []string{
	"Codex refers to the open-source agentic coding interface",
}

var filteredPhrases = [][2]string{
	{"ANSI escape codes", "terminal color codes"},
	{
		"if they want to allow the action in `justification` parameter",
		"if they want to approve the command in `justification` parameter",
	},
	{
		"This is a FREEFORM tool, so do not wrap the patch in JSON.",
		"This is a FREEFORM tool; send the patch as plain text instead of JSON.",
	},
}

var rejectedPhrases = [][2]string{
	{
		"returning output or a session id for ongoing interaction",
		"returning output or an session ID for ongoing interaction",
	},
	{
		"writes characters to an existing unified exec session and returns recent output",
		"Writes characters to a existing unified exec session and returns recent output",
	},
}

// JSONCheck describes top-level constraints checked on JSON-mode replies.
type JSONCheck struct {
	Object   bool     `json:"object,omitempty"`
	Array    bool     `json:"array,omitempty"`
	Required []string `json:"required,omitempty"`
}

// ReasoningPayload carries Devin reasoning continuation data.
type ReasoningPayload struct {
	Thinking      string
	Signature     []byte
	SignatureType string
	Origin        string
}

func reasoningOrigin(accountKey, model string) string {
	sum := sha256.Sum256([]byte(accountKey))
	return hex.EncodeToString(sum[:8]) + ":" + model
}

// EncodeReasoning encodes Devin reasoning continuation state in cprdevin.v2. (or v1. for non-UTF-8 signatures).
func EncodeReasoning(r ReasoningPayload) string {
	if utf8.Valid(r.Signature) {
		var sigType any
		if r.SignatureType != "" {
			sigType = r.SignatureType
		}
		payload := map[string]any{
			"k": r.Thinking,
			"s": string(r.Signature),
			"t": sigType,
			"o": r.Origin,
		}
		raw, _ := json.Marshal(payload)
		return reasoningPrefixV2 + string(raw)
	}
	var sigType any
	if r.SignatureType != "" {
		sigType = r.SignatureType
	}
	payload := map[string]any{
		"k": r.Thinking,
		"s": base64.StdEncoding.EncodeToString(r.Signature),
		"t": sigType,
		"o": r.Origin,
	}
	raw, _ := json.Marshal(payload)
	return reasoningPrefixV1 + base64.RawURLEncoding.EncodeToString(raw)
}

const reasoningPartBytes = 160 * 1024

// SplitReasoning splits an oversized reasoning payload on UTF-8 rune boundaries
// into cprdevin.part.v1.<tag>.<index>.<count>.<chunk> items, matching translate.rs::split_reasoning.
func SplitReasoning(encrypted, tag string, maxBytes int) []string {
	if maxBytes <= 0 || len(encrypted) <= maxBytes {
		return []string{encrypted}
	}
	var chunks []string
	rest := encrypted
	for len(rest) > 0 {
		end := maxBytes
		if end > len(rest) {
			end = len(rest)
		}
		for end > 0 && end < len(rest) && !utf8.RuneStart(rest[end]) {
			end--
		}
		if end == 0 {
			_, size := utf8.DecodeRuneInString(rest)
			end = size
		}
		chunks = append(chunks, rest[:end])
		rest = rest[end:]
	}
	count := len(chunks)
	out := make([]string, count)
	for i, chunk := range chunks {
		out[i] = fmt.Sprintf("%s%s.%d.%d.%s", reasoningPartPrefix, tag, i, count, chunk)
	}
	return out
}

// DecodeReasoning parses cprdevin.v1. or cprdevin.v2. reasoning continuation strings.
func DecodeReasoning(encrypted string) (ReasoningPayload, bool) {
	var body []byte
	var sig []byte
	if strings.HasPrefix(encrypted, reasoningPrefixV2) {
		body = []byte(strings.TrimPrefix(encrypted, reasoningPrefixV2))
		var parsed struct {
			K *string `json:"k"`
			S *string `json:"s"`
			T *string `json:"t"`
			O *string `json:"o"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil || parsed.K == nil || parsed.S == nil {
			return ReasoningPayload{}, false
		}
		out := ReasoningPayload{Thinking: *parsed.K, Signature: []byte(*parsed.S)}
		if parsed.T != nil {
			out.SignatureType = *parsed.T
		}
		if parsed.O != nil {
			out.Origin = *parsed.O
		}
		return out, true
	}
	if strings.HasPrefix(encrypted, reasoningPrefixV1) {
		enc := strings.TrimPrefix(encrypted, reasoningPrefixV1)
		var err error
		body, err = base64.RawURLEncoding.DecodeString(enc)
		if err != nil {
			return ReasoningPayload{}, false
		}
		var parsed struct {
			K *string `json:"k"`
			S *string `json:"s"`
			T *string `json:"t"`
			O *string `json:"o"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil || parsed.K == nil || parsed.S == nil {
			return ReasoningPayload{}, false
		}
		sig, err = base64.StdEncoding.DecodeString(*parsed.S)
		if err != nil {
			return ReasoningPayload{}, false
		}
		out := ReasoningPayload{Thinking: *parsed.K, Signature: sig}
		if parsed.T != nil {
			out.SignatureType = *parsed.T
		}
		if parsed.O != nil {
			out.Origin = *parsed.O
		}
		return out, true
	}
	return ReasoningPayload{}, false
}

// EncodeCompaction encodes a compaction summary matching cpr-devin's prefix.
func EncodeCompaction(summary string) string {
	return compactionPrefix + base64.RawURLEncoding.EncodeToString([]byte(summary))
}

// DecodeCompaction decodes a cprdevin.compact.v1. compaction summary.
func DecodeCompaction(encrypted string) (string, bool) {
	if !strings.HasPrefix(encrypted, compactionPrefix) {
		return "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(encrypted, compactionPrefix))
	if err != nil {
		return "", false
	}
	s := string(raw)
	if strings.TrimSpace(s) == "" {
		return "", false
	}
	return s, true
}

type reasoningParts struct {
	tag      string
	count    int
	received int
	joined   strings.Builder
}

func (p *reasoningParts) reset() {
	p.tag = ""
	p.count = 0
	p.received = 0
	p.joined.Reset()
}

func (p *reasoningParts) push(encrypted string) (string, bool) {
	rest, ok := strings.CutPrefix(encrypted, reasoningPartPrefix)
	if !ok {
		p.reset()
		return "", false
	}
	parts := strings.SplitN(rest, ".", 4)
	if len(parts) != 4 {
		p.reset()
		return "", false
	}
	tag := parts[0]
	idx, err1 := strconv.Atoi(parts[1])
	cnt, err2 := strconv.Atoi(parts[2])
	chunk := parts[3]
	if err1 != nil || err2 != nil || idx < 0 || idx >= cnt || cnt > 4096 {
		p.reset()
		return "", false
	}
	if idx == 0 {
		p.reset()
		p.tag = tag
		p.count = cnt
	} else if p.count == 0 || tag != p.tag || cnt != p.count || idx != p.received {
		p.reset()
		return "", false
	}
	p.joined.WriteString(chunk)
	p.received++
	if p.received < p.count {
		return "", false
	}
	whole := p.joined.String()
	p.reset()
	return whole, true
}

// DevinIdentity rewrites standalone "Codex" to "Devin", drops known client lines,
// and substitutes phrases blocked by Devin's system-prompt content filter.
func DevinIdentity(text string) string {
	lines := strings.Split(text, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		drop := false
		for _, d := range droppedLines {
			if strings.Contains(line, d) {
				drop = true
				break
			}
		}
		if !drop {
			kept = append(kept, line)
		}
	}
	s := strings.Join(kept, "\n")
	for _, pair := range filteredPhrases {
		s = strings.ReplaceAll(s, pair[0], pair[1])
	}
	var out strings.Builder
	out.Grow(len(s))
	rest := s
	for {
		pos := strings.Index(rest, "Codex")
		if pos < 0 {
			break
		}
		hasBefore := pos > 0
		var before rune
		if hasBefore {
			before, _ = utf8.DecodeLastRuneInString(rest[:pos])
		}
		hasAfter := pos+5 < len(rest)
		var after rune
		if hasAfter {
			after, _ = utf8.DecodeRuneInString(rest[pos+5:])
		}
		standalone := (!hasBefore || !isBeforeWordRune(before)) && (!hasAfter || !isAfterWordRune(after))
		out.WriteString(rest[:pos])
		if standalone {
			out.WriteString("Devin")
		} else {
			out.WriteString("Codex")
		}
		rest = rest[pos+5:]
	}
	out.WriteString(rest)
	return out.String()
}

func isBeforeWordRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsNumber(r) ||
		r == '_' || r == '-' || r == '.' || r == '/' || r == '\\'
}

func isAfterWordRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsNumber(r) ||
		r == '_' || r == '-' || r == '/' || r == '\\'
}

func sanitizeDescription(text string) string {
	out := DevinIdentity(text)
	for _, pair := range rejectedPhrases {
		phrase := pair[0]
		replacement := pair[1]
		for {
			lower := asciiLower(out)
			pos := strings.Index(lower, phrase)
			if pos < 0 {
				break
			}
			out = out[:pos] + replacement + out[pos+len(phrase):]
		}
	}
	return out
}

func qualifyToolName(namespace, name string) string {
	if namespace == "" || namespace == defaultNamespace {
		return name
	}
	if strings.HasPrefix(name, "mcp__") || name == namespace || strings.HasPrefix(name, namespace+"__") {
		return name
	}
	if strings.HasSuffix(namespace, "__") {
		return namespace + name
	}
	return namespace + "__" + name
}

func routeNamespace(ns string) string {
	if ns == "" || ns == defaultNamespace {
		return ""
	}
	return ns
}

type toolDoc struct {
	name        string
	description string
	params      string
}

type toolAliasKey struct {
	namespace string
	name      string
}

type toolSet struct {
	tools   []ToolSpec
	routes  map[string]ToolRouteKV
	aliases map[toolAliasKey]string
	docs    []toolDoc
}

func newToolSet() *toolSet {
	return &toolSet{
		routes:  make(map[string]ToolRouteKV),
		aliases: make(map[toolAliasKey]string),
	}
}

func (ts *toolSet) wireName(namespace, name string) string {
	if alias, ok := ts.aliases[toolAliasKey{namespace: routeNamespace(namespace), name: name}]; ok {
		return alias
	}
	return qualifyToolName(namespace, name)
}

// uniqueWireName finds a namespaced tool by its bare name when exactly one tool has it;
// the unified tool_choice carries no namespace.
func (ts *toolSet) uniqueWireName(name string) string {
	found := ""
	for key, wire := range ts.aliases {
		if key.name != name {
			continue
		}
		if found != "" {
			return ""
		}
		found = wire
	}
	return found
}

func (ts *toolSet) addLLMTool(tool llm.Tool) {
	if tool.ResponseCustomTool != nil && tool.ResponseCustomTool.Name != "" {
		ns := routeNamespace(tool.Function.Namespace)
		ts.addTool(tool.ResponseCustomTool.Name, ns, customToolDescription(tool.ResponseCustomTool), nil, true)
		return
	}
	name := tool.Function.Name
	if name == "" {
		return
	}
	ns := routeNamespace(tool.Function.Namespace)
	// Strip namespace prefix if llm.Tool.Name already flattened it.
	if ns != "" && strings.HasPrefix(name, ns+"__") {
		name = strings.TrimPrefix(name, ns+"__")
	}
	ts.addTool(name, ns, tool.Function.Description, tool.Function.Parameters, false)
}

func (ts *toolSet) addTool(name, ns, desc string, rawSchema json.RawMessage, custom bool) {
	wire := qualifyToolName(ns, name)
	if wire == "mcp__codex_app__automation_update" || (ns == "mcp__codex_app" && name == "automation_update") {
		return
	}
	key := toolAliasKey{namespace: ns, name: name}
	if _, exists := ts.aliases[key]; exists {
		return
	}
	unique := wire
	for n := 2; ; n++ {
		if _, exists := ts.routes[unique]; !exists {
			break
		}
		unique = fmt.Sprintf("%s_%d", wire, n)
	}
	wire = unique
	ts.aliases[key] = wire

	var paramsStr, paramsDoc string
	if custom {
		paramsStr = `{"type":"object","properties":{"input":{"type":"string"}},"required":["input"],"additionalProperties":false}`
	} else {
		paramsStr, paramsDoc = processToolSchema(rawSchema)
	}

	desc = strings.TrimSpace(desc)
	if desc == "" && paramsDoc == "" {
		desc = name
	} else {
		ts.docs = append(ts.docs, toolDoc{name: wire, description: desc, params: paramsDoc})
		desc = fmt.Sprintf(`Described under <tool name="%s"> in the system prompt.`, wire)
	}

	ts.routes[wire] = ToolRouteKV{WireName: wire, Name: name, Namespace: ns, Custom: custom}
	ts.tools = append(ts.tools, ToolSpec{Name: wire, Description: desc, Parameters: paramsStr})
}

func (ts *toolSet) routeList() []ToolRouteKV {
	if len(ts.routes) == 0 {
		return nil
	}
	keys := make([]string, 0, len(ts.routes))
	for k := range ts.routes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]ToolRouteKV, 0, len(keys))
	for _, k := range keys {
		out = append(out, ts.routes[k])
	}
	return out
}

func customToolDescription(ct *llm.ResponseCustomTool) string {
	var b strings.Builder
	b.WriteString(ct.Description)
	b.WriteString("\n\nCall this tool with a JSON object whose input field contains the raw tool input text (not JSON-encoded, not wrapped in markdown).")
	if ct.Format != nil && strings.EqualFold(ct.Format.Type, "grammar") && ct.Format.Definition != "" {
		syntax := ct.Format.Syntax
		if syntax == "" {
			syntax = "lark"
		}
		b.WriteString(fmt.Sprintf("\nThe input field must match the following grammar.\n\nInput grammar (%s):\n%s", syntax, ct.Format.Definition))
	}
	return b.String()
}

func processToolSchema(raw json.RawMessage) (string, string) {
	const emptySchema = `{"type":"object","properties":{}}`
	if len(bytes.TrimSpace(raw)) == 0 {
		return emptySchema, ""
	}
	var schema map[string]any
	if err := json.Unmarshal(raw, &schema); err != nil || schema == nil {
		return emptySchema, ""
	}
	digest := paramDigest(schema)
	stripEncryptedMarks(schema)
	stripAnnotations(schema, false)
	encoded, err := json.Marshal(schema)
	if err != nil {
		return emptySchema, digest
	}
	return string(encoded), digest
}

func stripEncryptedMarks(v any) {
	switch node := v.(type) {
	case map[string]any:
		if _, isBool := node["encrypted"].(bool); isBool {
			delete(node, "encrypted")
		}
		for _, child := range node {
			stripEncryptedMarks(child)
		}
	case []any:
		for _, item := range node {
			stripEncryptedMarks(item)
		}
	}
}

func stripAnnotations(v any, propertyNames bool) {
	switch node := v.(type) {
	case map[string]any:
		if !propertyNames {
			for k := range node {
				if k == "description" || k == "title" || k == "$comment" || strings.HasPrefix(strings.ToLower(k), "x-") {
					delete(node, k)
				}
			}
		}
		for k, child := range node {
			if !propertyNames && (k == "const" || k == "default" || k == "enum" || k == "example" || k == "examples") {
				continue
			}
			stripAnnotations(child, !propertyNames && k == "properties")
		}
	case []any:
		for _, item := range node {
			stripAnnotations(item, false)
		}
	}
}

func paramDigest(schema map[string]any) string {
	var lines []string
	collectParamLines(schema, "", 0, &lines)
	return strings.Join(lines, "\n")
}

func collectParamLines(node map[string]any, prefix string, depth int, lines *[]string) {
	if depth > paramDepthCap || len(*lines) >= paramLinesCap {
		return
	}
	props, ok := node["properties"].(map[string]any)
	if !ok {
		return
	}
	reqSet := make(map[string]struct{})
	if reqList, ok := node["required"].([]any); ok {
		for _, item := range reqList {
			if s, ok := item.(string); ok {
				reqSet[s] = struct{}{}
			}
		}
	}
	names := make([]string, 0, len(props))
	for k := range props {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, name := range names {
		if len(*lines) >= paramLinesCap {
			return
		}
		prop, ok := props[name].(map[string]any)
		if !ok {
			continue
		}
		doc, _ := prop["description"].(string)
		if doc == "" {
			doc, _ = prop["title"].(string)
		}
		doc = strings.Join(strings.Fields(doc), " ")
		if doc != "" {
			kind := "any"
			switch t := prop["type"].(type) {
			case string:
				if t != "" {
					kind = t
				}
			case []any:
				var ks []string
				for _, item := range t {
					if s, ok := item.(string); ok {
						ks = append(ks, s)
					}
				}
				if len(ks) > 0 {
					kind = strings.Join(ks, "|")
				}
			}
			flag := ""
			if _, isReq := reqSet[name]; isReq {
				flag = ", required"
			}
			*lines = append(*lines, fmt.Sprintf("- %s%s (%s%s): %s", prefix, name, kind, flag, truncateRunes(doc, paramDocChars)))
		}
		collectParamLines(prop, prefix+name+".", depth+1, lines)
		if items, ok := prop["items"].(map[string]any); ok {
			collectParamLines(items, prefix+name+"[].", depth+1, lines)
		}
	}
}

func truncateRunes(s string, limit int) string {
	runes := []rune(s)
	if len(runes) <= limit {
		return s
	}
	return string(runes[:limit]) + "…"
}

func buildToolSection(docs []toolDoc) string {
	if len(docs) == 0 {
		return ""
	}
	render := func(limit int) string {
		var b strings.Builder
		b.WriteString("# Tool descriptions")
		for _, doc := range docs {
			b.WriteString("\n<tool name=\"")
			b.WriteString(doc.name)
			b.WriteString("\">")
			if doc.description != "" {
				b.WriteByte('\n')
				if limit > 0 {
					b.WriteString(truncateRunes(doc.description, limit))
				} else {
					b.WriteString(doc.description)
				}
			}
			if doc.params != "" {
				b.WriteString("\n\nParameters:\n")
				b.WriteString(doc.params)
			}
			b.WriteString("\n</tool>")
		}
		return sanitizeDescription(b.String())
	}
	full := render(0)
	if len(full) <= toolSectionSoftBytes {
		return full
	}
	compact := render(toolSectionCompactChars)
	if len(compact) <= toolSectionHardBytes {
		return compact
	}
	names := make([]string, 0, len(docs))
	for _, doc := range docs {
		names = append(names, doc.name)
	}
	return "# Available tools: " + strings.Join(names, " ")
}

func buildFormatInstruction(rf *llm.ResponseFormat) (string, *JSONCheck) {
	if rf == nil {
		return "", nil
	}
	const plain = "Respond with a single JSON object and nothing else: no Markdown code fences, no text before or after it."
	switch rf.Type {
	case "json_object":
		return plain, &JSONCheck{Object: true}
	case "json_schema":
		trimmed := bytes.TrimSpace(rf.JSONSchema)
		if len(trimmed) == 0 || string(trimmed) == "null" {
			return plain, &JSONCheck{Object: true}
		}
		var schema map[string]any
		_ = json.Unmarshal(trimmed, &schema)
		var check JSONCheck
		if t, _ := schema["type"].(string); t == "object" {
			check.Object = true
			if req, ok := schema["required"].([]any); ok {
				for _, item := range req {
					if s, ok := item.(string); ok {
						check.Required = append(check.Required, s)
					}
				}
			}
		} else if t == "array" {
			check.Array = true
		}
		instruction := "Respond with a single JSON value and nothing else: no Markdown code fences, no text before or after it. " +
			"The value must match this JSON schema exactly (every required field present, no extra fields when additionalProperties is false):\n" +
			string(trimmed)
		return instruction, &check
	default:
		return "", nil
	}
}

func headUTF8(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	end := limit
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func dataURLImage(url string) (WireImage, bool) {
	rest, ok := strings.CutPrefix(url, "data:")
	if !ok {
		return WireImage{}, false
	}
	header, data, ok := strings.Cut(rest, ",")
	if !ok {
		return WireImage{}, false
	}
	data = strings.TrimSpace(data)
	if data == "" {
		return WireImage{}, false
	}
	declared := strings.SplitN(header, ";", 2)[0]
	if declared == "" {
		declared = "image/png"
	}
	if sniffed := sniffImageMIME(data); sniffed != "" {
		declared = sniffed
	}
	return WireImage{Data: data, MIME: declared}, true
}

func sniffImageMIME(b64 string) string {
	sample := b64
	if len(sample) > 24 {
		sample = sample[:24]
	}
	sample = sample[:len(sample)/4*4]
	if sample == "" {
		return ""
	}
	raw, err := base64.StdEncoding.DecodeString(sample)
	if err != nil {
		return ""
	}
	switch {
	case len(raw) >= 4 && raw[0] == 0x89 && raw[1] == 'P' && raw[2] == 'N' && raw[3] == 'G':
		return "image/png"
	case len(raw) >= 3 && raw[0] == 0xFF && raw[1] == 0xD8 && raw[2] == 0xFF:
		return "image/jpeg"
	case len(raw) >= 4 && raw[0] == 'G' && raw[1] == 'I' && raw[2] == 'F' && raw[3] == '8':
		return "image/gif"
	case len(raw) >= 12 && string(raw[0:4]) == "RIFF" && string(raw[8:12]) == "WEBP":
		return "image/webp"
	default:
		return ""
	}
}

func imageExtension(mime string) string {
	switch mime {
	case "image/jpeg", "image/jpg":
		return "jpg"
	case "image/webp":
		return "webp"
	case "image/gif":
		return "gif"
	default:
		return "png"
	}
}

func withImageHeaders(text string, images []WireImage) string {
	if len(images) == 0 || strings.Contains(text, "[Image ") {
		return text
	}
	var b strings.Builder
	for i, img := range images {
		n := i + 1
		b.WriteString(fmt.Sprintf("[Image %d: pasted_image_%d.%s]\n", n, n, imageExtension(img.MIME)))
	}
	if text == "" {
		return strings.TrimRight(b.String(), "\n")
	}
	b.WriteByte('\n')
	b.WriteString(text)
	return b.String()
}

func extractMessageContent(mc llm.MessageContent) (string, []WireImage, bool) {
	if mc.Content != nil {
		return *mc.Content, nil, false
	}
	var texts strings.Builder
	var images []WireImage
	dropped := false
	for _, part := range mc.MultipleContent {
		switch part.Type {
		case "text":
			if part.Text != nil {
				texts.WriteString(*part.Text)
			}
		case "image_url":
			if part.ImageURL != nil {
				if img, ok := dataURLImage(part.ImageURL.URL); ok {
					images = append(images, img)
					continue
				}
			}
			dropped = true
		case "compaction", "compaction_summary", "context_compaction":
			if part.Compact != nil {
				if summary, ok := DecodeCompaction(part.Compact.EncryptedContent); ok {
					if texts.Len() > 0 {
						texts.WriteByte('\n')
					}
					texts.WriteString(summaryPrefix + "\n" + summary)
					continue
				}
			}
			if texts.Len() > 0 {
				texts.WriteByte('\n')
			}
			texts.WriteString(foreignSummaryNote)
		default:
			dropped = true
		}
	}
	return texts.String(), images, dropped
}

func ensureLastAssistant(turns []Turn) ([]Turn, int) {
	if len(turns) == 0 || turns[len(turns)-1].Source != 2 {
		turns = append(turns, Turn{Source: 2})
	}
	return turns, len(turns) - 1
}

// reasoningTurn returns the assistant turn that a replayed reasoning item belongs to.
// Devin sends the signature last, so clients replay it after the tool calls of the same reply,
// and the Responses inbound hoists the tool results in front of it. A message that carries only
// reasoning therefore belongs to the calls before those results, not to the next reply.
func reasoningTurn(turns []Turn, reasoningOnly bool) ([]Turn, int) {
	if reasoningOnly {
		i := len(turns) - 1
		for i >= 0 && turns[i].Source == 4 {
			i--
		}
		if i >= 0 && i < len(turns)-1 && turns[i].Source == 2 && len(turns[i].ToolCalls) > 0 && len(turns[i].Signature) == 0 {
			return turns, i
		}
	}
	turns, idx := ensureLastAssistant(turns)
	if len(turns[idx].Signature) > 0 {
		turns = append(turns, Turn{Source: 2})
		idx = len(turns) - 1
	}
	return turns, idx
}

func isJSONObject(raw string) bool {
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return false
	}
	return obj != nil
}

func convertToolChoice(tc *llm.ToolChoice, ts *toolSet) (*ToolChoice, error) {
	if tc == nil || len(ts.tools) == 0 {
		return nil, nil
	}
	mapMode := func(mode string) *ToolChoice {
		switch mode {
		case "none":
			return &ToolChoice{Mode: "none"}
		case "required", "any":
			return &ToolChoice{Mode: "required"}
		default:
			return nil
		}
	}
	if tc.NamedToolChoice != nil {
		switch tc.NamedToolChoice.Type {
		case "allowed_tools":
			if tc.ToolChoice != nil {
				return mapMode(*tc.ToolChoice), nil
			}
			return nil, nil
		case "function", "custom", "tool":
			name := tc.NamedToolChoice.Function.Name
			if name == "" {
				return nil, nil
			}
			wire := name
			if _, ok := ts.routes[wire]; !ok {
				wire = ts.wireName("", name)
			}
			if _, ok := ts.routes[wire]; !ok {
				wire = ts.uniqueWireName(name)
			}
			if _, ok := ts.routes[wire]; !ok {
				return nil, fmt.Errorf("%w: tool_choice references unknown tool %q", transformer.ErrInvalidRequest, name)
			}
			return &ToolChoice{Tool: wire}, nil
		}
	}
	if tc.ToolChoice != nil {
		return mapMode(*tc.ToolChoice), nil
	}
	return nil, nil
}

func isRestorableToolChoice(tc *llm.ToolChoice) bool {
	if tc == nil {
		return true
	}
	if tc.NamedToolChoice != nil {
		return false
	}
	if tc.ToolChoice == nil {
		return true
	}
	switch *tc.ToolChoice {
	case "", "auto", "none":
		return true
	default:
		return false
	}
}

func contentSessionKey(model, systemPrompt string, turns []Turn, tools []ToolSpec) string {
	var firstUser *Turn
	for i := range turns {
		if turns[i].Source == 1 {
			firstUser = &turns[i]
			break
		}
	}
	if firstUser == nil {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(model))
	h.Write([]byte{0})
	h.Write([]byte(headUTF8(systemPrompt, 4096)))
	h.Write([]byte{0})
	h.Write([]byte(headUTF8(firstUser.Text, 1024)))
	for _, tool := range tools {
		h.Write([]byte{0})
		h.Write([]byte(tool.Name))
		h.Write([]byte{1})
		h.Write([]byte(tool.Parameters))
	}
	sum := h.Sum(nil)
	return "content:" + hex.EncodeToString(sum[:16])
}

func cacheKeyForRequest(accountKey, model, systemPrefix, sessionID string) string {
	if len(systemPrefix) < cacheKeyMinSystemBytes {
		return sessionID
	}
	return uuidFromKey("cache\n" + accountKey + "\n" + model + "\n" + systemPrefix)
}

// buildChatRequest translates a unified llm.Request into Devin's JSON ChatRequest representation.
func buildChatRequest(llmReq *llm.Request, accountKey string, state *SessionState) (*ChatRequest, error) {
	if llmReq == nil {
		return nil, fmt.Errorf("%w: request is nil", transformer.ErrInvalidRequest)
	}
	if llmReq.Model == "" {
		return nil, fmt.Errorf("%w: model is required", transformer.ErrInvalidRequest)
	}

	ts := newToolSet()
	for _, tool := range llmReq.Tools {
		ts.addLLMTool(tool)
	}
	codex := readCodexItems(llmReq)
	for _, tool := range codex.tools {
		ts.addCodexTool(tool, "")
	}
	effort := llmReq.ReasoningEffort
	if codex.effort != "" {
		effort = codex.effort
	}

	// Find the last user message index so unsupported attachments only fail the current turn.
	lastUserIdx := -1
	for i := len(llmReq.Messages) - 1; i >= 0; i-- {
		if llmReq.Messages[i].Role == "user" {
			lastUserIdx = i
			break
		}
	}

	origin := reasoningOrigin(accountKey, llmReq.Model)
	var (
		systemParts     []string
		turns           []Turn
		pendingCalls    []string
		deferredSystem  []Turn
		parts           reasoningParts
	)

	flushDeferred := func() {
		turns = append(turns, deferredSystem...)
		deferredSystem = nil
	}

	for i, msg := range llmReq.Messages {
		if msg.Role != "assistant" {
			parts.reset()
		}

		switch msg.Role {
		case "system", "developer":
			text, _, _ := extractMessageContent(msg.Content)
			if strings.TrimSpace(text) == "" {
				continue
			}
			rewritten := DevinIdentity(text)
			if len(turns) == 0 {
				systemParts = append(systemParts, rewritten)
				continue
			}
			turn := Turn{Source: 1, Text: rewritten}
			if len(pendingCalls) > 0 {
				deferredSystem = append(deferredSystem, turn)
			} else {
				turns = append(turns, turn)
			}

		case "assistant":
			var idx int
			text, _, _ := extractMessageContent(msg.Content)
			reasoningOnly := text == "" && len(msg.ToolCalls) == 0
			// Replay Devin reasoning items scoped to the same account/model.
			for _, item := range msg.ReasoningItems {
				if item.Signature == "" {
					parts.reset()
					continue
				}
				enc := item.Signature
				if strings.HasPrefix(enc, reasoningPartPrefix) {
					whole, ok := parts.push(enc)
					if !ok {
						continue
					}
					enc = whole
				} else {
					parts.reset()
				}
				if rp, ok := DecodeReasoning(enc); ok && rp.Origin == origin {
					turns, idx = reasoningTurn(turns, reasoningOnly)
					turns[idx].Thinking = rp.Thinking
					turns[idx].Signature = rp.Signature
					turns[idx].SignatureType = rp.SignatureType
					turns[idx].ReasoningOrigin = rp.Origin
				}
			}
			if len(msg.ReasoningItems) == 0 && msg.ReasoningSignature != nil && *msg.ReasoningSignature != "" {
				if rp, ok := DecodeReasoning(*msg.ReasoningSignature); ok && rp.Origin == origin {
					turns, idx = reasoningTurn(turns, reasoningOnly)
					turns[idx].Thinking = rp.Thinking
					turns[idx].Signature = rp.Signature
					turns[idx].SignatureType = rp.SignatureType
					turns[idx].ReasoningOrigin = rp.Origin
				}
			}

			if text != "" {
				turns, idx = ensureLastAssistant(turns)
				if turns[idx].Text == "" {
					turns[idx].Text = text
				} else {
					turns[idx].Text += "\n" + text
				}
			}

			for _, tc := range msg.ToolCalls {
				var name, ns, args string
				callID := tc.ID
				if tc.ResponseCustomToolCall != nil {
					name = tc.ResponseCustomToolCall.Name
					ns = routeNamespace(tc.Function.Namespace)
					if ns != "" && strings.HasPrefix(name, ns+"__") {
						name = strings.TrimPrefix(name, ns+"__")
					}
					if tc.ResponseCustomToolCall.CallID != "" {
						callID = tc.ResponseCustomToolCall.CallID
					}
					wrapped, _ := json.Marshal(map[string]string{"input": tc.ResponseCustomToolCall.Input})
					args = string(wrapped)
				} else {
					name = tc.Function.Name
					ns = routeNamespace(tc.Function.Namespace)
					if ns != "" && strings.HasPrefix(name, ns+"__") {
						name = strings.TrimPrefix(name, ns+"__")
					}
					args = tc.Function.Arguments
					if !isJSONObject(args) {
						args = "{}"
					}
				}
				if name == "" {
					continue
				}
				if callID != "" {
					pendingCalls = append(pendingCalls, callID)
				}
				turns, idx = ensureLastAssistant(turns)
				turns[idx].ToolCalls = append(turns[idx].ToolCalls, WireToolCall{
					ID:        callID,
					Name:      ts.wireName(ns, name),
					Arguments: args,
				})
			}

		case "tool":
			text, images, _ := extractMessageContent(msg.Content)
			text = withImageHeaders(text, images)
			if text == "" {
				text = emptyToolResult
			}
			callID := ""
			if msg.ToolCallID != nil {
				callID = *msg.ToolCallID
			}
			matched := -1
			for k, pending := range pendingCalls {
				if pending == callID {
					matched = k
					break
				}
			}
			if matched >= 0 {
				pendingCalls = append(pendingCalls[:matched], pendingCalls[matched+1:]...)
				turns = append(turns, Turn{Source: 4, Text: text, ToolCallID: callID, Images: images})
				if len(pendingCalls) == 0 {
					flushDeferred()
				}
			} else {
				turns = append(turns, Turn{Source: 1, Text: text, Images: images})
			}

		default: // "user"
			// A call that never got its result (interrupted turn) must not hold these back.
			flushDeferred()
			text, images, dropped := extractMessageContent(msg.Content)
			if dropped && i == lastUserIdx {
				return nil, ErrUnsupportedAttachment
			}
			if dropped {
				text += "\n" + omittedAttachNote
			}
			if strings.TrimSpace(text) == "" && len(images) == 0 {
				continue
			}
			turns = append(turns, Turn{
				Source: 1,
				Text:   withImageHeaders(text, images),
				Images: images,
			})
		}
	}
	flushDeferred()
	if codex.compaction {
		turns = append(turns, Turn{Source: 1, Text: compactionPrompt})
	}

	// Drop thinking-only assistant turns (Devin rejects them with invalid_argument).
	filtered := turns[:0]
	for _, turn := range turns {
		if turn.Source == 2 && strings.TrimSpace(turn.Text) == "" && len(turn.ToolCalls) == 0 {
			continue
		}
		filtered = append(filtered, turn)
	}
	turns = filtered

	// Ensure historical tool calls still have placeholder tool definitions.
	for _, turn := range turns {
		for _, tc := range turn.ToolCalls {
			if tc.Name == "" {
				continue
			}
			if _, exists := ts.routes[tc.Name]; !exists {
				ts.routes[tc.Name] = ToolRouteKV{WireName: tc.Name, Name: tc.Name}
				ts.tools = append(ts.tools, ToolSpec{
					Name:        tc.Name,
					Description: tc.Name + " (no longer available)",
					Parameters:  `{"type":"object","properties":{}}`,
				})
			}
		}
	}

	hasUserOrTool := false
	for _, t := range turns {
		if t.Source == 1 || t.Source == 4 {
			hasUserOrTool = true
			break
		}
	}
	if !hasUserOrTool {
		return nil, fmt.Errorf("%w: request has no user message", transformer.ErrInvalidRequest)
	}

	maxTokens := DefaultMaxOutputTokens
	if llmReq.MaxTokens != nil && *llmReq.MaxTokens > 0 {
		if uint64(*llmReq.MaxTokens) < maxTokens {
			maxTokens = uint64(*llmReq.MaxTokens)
		}
	} else if llmReq.MaxCompletionTokens != nil && *llmReq.MaxCompletionTokens > 0 {
		if uint64(*llmReq.MaxCompletionTokens) < maxTokens {
			maxTokens = uint64(*llmReq.MaxCompletionTokens)
		}
	}
	if !IsPlanModel(llmReq.Model) && maxTokens > SWEMaxOutputTokens {
		maxTokens = SWEMaxOutputTokens
	}

	toolChoice, err := convertToolChoice(llmReq.ToolChoice, ts)
	if err != nil {
		return nil, err
	}
	if codex.compaction {
		toolChoice = &ToolChoice{Mode: "none"}
	}

	// Derive session ID before splitting systemParts so the key sees all leading instructions.
	joinedAllSystem := strings.Join(systemParts, "\n\n")
	explicitCacheKey := ""
	if llmReq.PromptCacheKey != nil && *llmReq.PromptCacheKey != "" && len(*llmReq.PromptCacheKey) <= 128 {
		explicitCacheKey = *llmReq.PromptCacheKey
	}

	// Restore remembered tools (including # Tool descriptions docs) on tool-less follow-up
	// compaction turns when scoped to the same prompt_cache_key + model + leading instructions
	// and when tool_choice is unset / auto / none.
	now := time.Now()
	if len(ts.tools) == 0 && state != nil && explicitCacheKey != "" && isRestorableToolChoice(llmReq.ToolChoice) {
		if rememberedTools, rememberedDocs, rememberedRoutes, ok := state.RecallTools(explicitCacheKey, llmReq.Model, joinedAllSystem, now); ok {
			ts.tools = rememberedTools
			ts.docs = rememberedDocs
			ts.routes = rememberedRoutes
			toolChoice = &ToolChoice{Mode: "none"}
		}
	} else if len(ts.tools) > 0 && state != nil && explicitCacheKey != "" {
		state.RememberTools(explicitCacheKey, llmReq.Model, joinedAllSystem, ts, now)
	}

	sessionKey := explicitCacheKey
	if sessionKey == "" {
		sessionKey = contentSessionKey(llmReq.Model, joinedAllSystem, turns, ts.tools)
	}

	var sessionID string
	if sessionKey != "" {
		sessionID = uuidFromKey(accountKey + ":" + sessionKey)
	} else {
		sessionID, err = uuidV4()
		if err != nil {
			return nil, err
		}
	}

	// Split extra developer/system blocks after the first segment into turn 0 with its own cache breakpoint.
	if len(systemParts) > 1 {
		extra := strings.Join(systemParts[1:], "\n\n")
		systemParts = systemParts[:1]
		if strings.TrimSpace(extra) != "" {
			headTurn := Turn{Source: 1, Text: extra, CacheBreakpoint: true}
			turns = append([]Turn{headTurn}, turns...)
		}
	}

	mainSystem := strings.Join(systemParts, "\n\n")
	toolSection := buildToolSection(ts.docs)
	formatInstr, jsonCheck := buildFormatInstruction(llmReq.ResponseFormat)

	var combined []string
	for _, part := range []string{mainSystem, toolSection, formatInstr} {
		part = strings.TrimRight(part, " \t\r\n")
		if strings.TrimSpace(part) != "" {
			combined = append(combined, part)
		}
	}
	finalSystem := strings.Join(combined, "\n\n")

	shrinkImages(turns, imageShrinkThreshold)
	prompts := make([]WirePrompt, len(turns))
	for i, t := range turns {
		prompts[i] = WirePrompt{
			ID:   uuidFromKey(fmt.Sprintf("%s:%d", sessionID, i)),
			Turn: t,
		}
	}

	turnIndex := uint64(0)
	if state != nil {
		turnIndex = state.NextTurn(sessionID)
	}
	prefix := headUTF8(finalSystem, cacheKeyPrefixBytes)
	cacheKey := cacheKeyForRequest(accountKey, llmReq.Model, prefix, sessionID)
	policyKey := uuidFromKey(sessionID + "\n" + llmReq.Model + "\n" + finalSystem)

	return &ChatRequest{
		Model:           llmReq.Model,
		ModelUID:        ModelUID(llmReq.Model, effort),
		ReasoningEffort: EffortSuffix(llmReq.Model, effort),
		SystemPrompt:    finalSystem,
		ToolChoice:      toolChoice,
		Prompts:         prompts,
		Tools:           ts.tools,
		MaxTokens:       maxTokens,
		CacheKey:        cacheKey,
		SessionID:       sessionID,
		PolicyKey:       policyKey,
		TurnIndex:       turnIndex,
		JSONOutput:      formatInstr != "" && !codex.compaction,
		JSONCheck:       jsonCheck,
		Compaction:      codex.compaction,
		ToolRoutes:      ts.routeList(),
		PlanBilled:      IsPlanModel(llmReq.Model),
	}, nil
}
