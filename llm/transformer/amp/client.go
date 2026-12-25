// 职责: 实现 Amp HTTP 客户端（/api/internal?*、/api/thread-actors、RivetKit threadActor HTTP 子路由）及模型目录、费用路由与上下文分析查询。
// 关联文件:
//   llm/transformer/amp/constants.go
//   llm/transformer/amp/auth.go
//   llm/transformer/amp/session.go
//   llm/transformer/amp/outbound.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   超过 25600 字节的请求体自动 gzip 压缩以对齐官方 CLI。
//   收到 HTTP 401 时最多自动触发一次 ForceRefresh 并重放请求。
//   threadDisplayCostInfo 使用 markdown:true + details:true 返回 Model Routing 表格，用于准确识别订阅路由与付费额度消耗。

package amp

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"

	"github.com/looplj/axonhub/llm/httpclient"
)

const gzipThresholdBytes = 25600

// Client wraps authenticated HTTP calls against ampcode.com and RivetKit threadActor gateway routes.
type Client struct {
	Tokens     *TokenProvider
	HTTPClient *http.Client
}

// NewClient creates a Client bound to Tokens and an optional *httpclient.HttpClient (for proxy/TLS settings).
func NewClient(tokens *TokenProvider, hc *httpclient.HttpClient) *Client {
	var native *http.Client
	if hc != nil {
		native = hc.GetNativeClient()
	}
	if native == nil && tokens != nil {
		native = tokens.httpClient
	}
	if native == nil {
		native = &http.Client{}
	}
	return &Client{
		Tokens:     tokens,
		HTTPClient: native,
	}
}

// AgentDefinition matches Amp's V6e schema (agent-definition).
type AgentDefinition struct {
	Kind                      string   `json:"kind"`
	Name                      string   `json:"name,omitempty"`
	Model                     string   `json:"model"`
	Instructions              string   `json:"instructions"`
	OmitDefaultSystemPrompt   *bool    `json:"omitDefaultSystemPrompt,omitempty"`
	Tools                     any      `json:"tools,omitempty"`
	ReasoningEffort           string   `json:"reasoningEffort,omitempty"`
	CompactionThresholdTokens int      `json:"compactionThresholdTokens,omitempty"`
	Features                  []string `json:"features,omitempty"`
}

// ThreadAgent matches Amp's custom-agent threadAgent payload.
type ThreadAgent struct {
	Type               string           `json:"type"` // "custom-agent"
	Definition         *AgentDefinition `json:"definition,omitempty"`
	PluginAgentModeKey string           `json:"pluginAgentModeKey,omitempty"`
}

// ThreadMeta configures initial thread visibility.
type ThreadMeta struct {
	Visibility     string   `json:"visibility"`
	SharedGroupIDs []string `json:"sharedGroupIDs"`
}

// CreateThreadActorRequest is the request body for POST /api/thread-actors.
type CreateThreadActorRequest struct {
	ThreadID         string       `json:"threadId,omitempty"`
	ExecutorType     string       `json:"executorType,omitempty"`
	AgentMode        string       `json:"agentMode,omitempty"`
	ThreadAgent      *ThreadAgent `json:"threadAgent,omitempty"`
	ReasoningEffort  string       `json:"reasoningEffort,omitempty"`
	Features         []string     `json:"features,omitempty"`
	ThreadMeta       *ThreadMeta  `json:"threadMeta,omitempty"`
	UsesThreadActors bool         `json:"usesThreadActors,omitempty"`
}

// ThreadActorCredentials is the response body from POST /api/thread-actors.
type ThreadActorCredentials struct {
	ThreadID         string `json:"threadId"`
	WSToken          string `json:"wsToken"`
	UsesDtw          bool   `json:"usesDtw"`
	UsesThreadActors bool   `json:"usesThreadActors"`
	ExecutorType     string `json:"executorType"`
	OwnerUserID      string `json:"ownerUserId"`
	ThreadVersion    int    `json:"threadVersion"`
	AgentMode        string `json:"agentMode,omitempty"`
	PoolName         string `json:"poolName,omitempty"`
	Capability       string `json:"capability,omitempty"`
}

// InternalEnvelope wraps /api/internal?* RPC responses.
type InternalEnvelope struct {
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// CostBreakdown breaks down Amp credit usage by bucket.
type CostBreakdown struct {
	FreeUSD         float64 `json:"freeUSD"`
	PaidUSD         float64 `json:"paidUSD"`
	SubscriptionUSD float64 `json:"subscriptionUSD"`
}

// ThreadDisplayCostInfo models POST /api/internal?threadDisplayCostInfo results.
type ThreadDisplayCostInfo struct {
	Title                string         `json:"title,omitempty"`
	TotalCostUSD         *float64       `json:"totalCostUSD,omitempty"`
	CostBreakdown        *CostBreakdown `json:"costBreakdown,omitempty"`
	Coverage             *string        `json:"coverage,omitempty"`
	SubscriptionPlan     *string        `json:"subscriptionPlan,omitempty"`
	CostBreakdownURL     string         `json:"costBreakdownURL,omitempty"`
	UsedModelProviderKey *bool          `json:"usedModelProviderKey,omitempty"`
	EstimatedBYOKCostUSD *float64       `json:"estimatedBYOKCostUSD,omitempty"`
	DisplayText          string         `json:"displayText,omitempty"`
}

// ModelRoutingEntry is one parsed row from threadDisplayCostInfo's "## Model Routing" table.
type ModelRoutingEntry struct {
	ModelID  string `json:"model_id"`
	Purpose  string `json:"purpose"`
	Routing  string `json:"routing"`
	Requests string `json:"requests,omitempty"`
	Cost     string `json:"cost,omitempty"`
}

// ContextAnalysisSection represents one section in GET /context-analysis.
type ContextAnalysisSection struct {
	ID         string  `json:"id,omitempty"`
	Name       string  `json:"name"`
	Tokens     int64   `json:"tokens"`
	Percentage float64 `json:"percentage"`
}

// ContextAnalysis models GET /actors/gateway/threadActor/request/context-analysis.
type ContextAnalysis struct {
	Scope            string                   `json:"scope,omitempty"`
	Model            string                   `json:"model,omitempty"`
	ModelDisplayName string                   `json:"modelDisplayName,omitempty"`
	MaxContextTokens int64                    `json:"maxContextTokens,omitempty"`
	TotalTokens      int64                    `json:"totalTokens,omitempty"`
	FreeSpace        int64                    `json:"freeSpace,omitempty"`
	CompactionCount  int64                    `json:"compactionCount,omitempty"`
	Sections         []ContextAnalysisSection `json:"sections,omitempty"`
	ToolCounts       *struct {
		Builtin int `json:"builtin"`
		MCP     int `json:"mcp"`
		Total   int `json:"total"`
	} `json:"toolCounts,omitempty"`
}

// ModelProviderKey represents one active/inactive entry from listModelProviderKeys.
type ModelProviderKey struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Type     string `json:"type"`
	Active   bool   `json:"active"`
	Priority int    `json:"priority"`
}

func (c *Client) doAuthedJSON(ctx context.Context, method, fullURL string, bodyBytes []byte, extraHeaders map[string]string) (int, []byte, error) {
	sendOnce := func(tok string) (int, []byte, error) {
		var bodyReader io.Reader
		useGzip := false
		if len(bodyBytes) > 0 {
			if len(bodyBytes) > gzipThresholdBytes && strings.Contains(fullURL, "/api/internal?") {
				var buf bytes.Buffer
				gz := gzip.NewWriter(&buf)
				if _, err := gz.Write(bodyBytes); err != nil {
					return 0, nil, err
				}
				if err := gz.Close(); err != nil {
					return 0, nil, err
				}
				bodyReader = bytes.NewReader(buf.Bytes())
				useGzip = true
			} else {
				bodyReader = bytes.NewReader(bodyBytes)
			}
		}

		req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
		if err != nil {
			return 0, nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("User-Agent", c.Tokens.UserAgent())
		if len(bodyBytes) > 0 {
			req.Header.Set("Content-Type", "application/json")
			if useGzip {
				req.Header.Set("Content-Encoding", "gzip")
			}
		}
		c.Tokens.ApplyAmpHeaders(req.Header)
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}

		resp, err := c.HTTPClient.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()

		respBody, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		if err != nil {
			return resp.StatusCode, nil, err
		}
		return resp.StatusCode, respBody, nil
	}

	tok, err := c.Tokens.GetToken(ctx)
	if err != nil {
		return 0, nil, err
	}
	status, respBody, err := sendOnce(tok)
	if err != nil {
		return 0, nil, err
	}
	if status == http.StatusUnauthorized {
		if refreshed, rerr := c.Tokens.ForceRefresh(ctx, tok); rerr == nil && refreshed != "" {
			return sendOnce(refreshed)
		}
	}
	return status, respBody, nil
}

// CallInternal invokes POST /api/internal?<method>.
func (c *Client) CallInternal(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if params == nil {
		params = map[string]any{}
	}
	payload, err := json.Marshal(map[string]any{
		"method": method,
		"params": params,
	})
	if err != nil {
		return nil, err
	}
	u := c.Tokens.BaseURL() + "/api/internal?" + url.QueryEscape(method)
	status, body, err := c.doAuthedJSON(ctx, http.MethodPost, u, payload, nil)
	if err != nil {
		return nil, fmt.Errorf("amp internal %s: %w", method, err)
	}
	var env InternalEnvelope
	if json.Unmarshal(body, &env) == nil {
		if !env.OK && env.Error != nil {
			return nil, fmt.Errorf("amp internal %s error [%s]: %s", method, env.Error.Code, env.Error.Message)
		}
		if env.OK {
			return env.Result, nil
		}
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("amp internal %s HTTP %d: %s", method, status, strings.TrimSpace(string(body)))
	}
	return body, nil
}

// ListAgentModes fetches model picker agent modes from Amp.
func (c *Client) ListAgentModes(ctx context.Context) (json.RawMessage, error) {
	return c.CallInternal(ctx, "listAgentModes", map[string]any{"client": "model-picker"})
}

// GetAgentModelCatalog fetches the full Amp agent model catalog.
func (c *Client) GetAgentModelCatalog(ctx context.Context) (json.RawMessage, error) {
	return c.CallInternal(ctx, "getAgentModelCatalog", map[string]any{})
}

// ListModelProviderKeys fetches user-configured model provider connections (ChatGPT/Claude/BYOK).
func (c *Client) ListModelProviderKeys(ctx context.Context) ([]ModelProviderKey, error) {
	raw, err := c.CallInternal(ctx, "listModelProviderKeys", map[string]any{"target": "user"})
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Keys []ModelProviderKey `json:"keys"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	return parsed.Keys, nil
}

// FetchModels returns available provider/model IDs from Amp (listAgentModes + getAgentModelCatalog).
func (c *Client) FetchModels(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	var ordered []string
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" || !strings.Contains(id, "/") {
			// Skip alias modes like "low", "medium", "high", "ultra" that are not provider/model IDs.
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		ordered = append(ordered, id)
	}

	var firstErr error
	if raw, err := c.ListAgentModes(ctx); err == nil {
		var modes []struct {
			Key         string `json:"key"`
			PickerModel *struct {
				Model string `json:"model"`
			} `json:"pickerModel"`
		}
		if json.Unmarshal(raw, &modes) == nil {
			for _, m := range modes {
				if m.PickerModel != nil && m.PickerModel.Model != "" {
					add(m.PickerModel.Model)
				} else {
					add(m.Key)
				}
			}
		}
	} else {
		firstErr = err
	}

	if raw, err := c.GetAgentModelCatalog(ctx); err == nil {
		var cat struct {
			Models []struct {
				ID string `json:"id"`
			} `json:"models"`
		}
		if json.Unmarshal(raw, &cat) == nil {
			var extras []string
			for _, m := range cat.Models {
				if _, exists := seen[m.ID]; !exists && strings.Contains(m.ID, "/") {
					extras = append(extras, m.ID)
				}
			}
			sort.Strings(extras)
			for _, id := range extras {
				add(id)
			}
		}
	} else if firstErr == nil {
		firstErr = err
	}

	if len(ordered) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return ordered, nil
}

// GetThreadDisplayCostInfo queries POST /api/internal?threadDisplayCostInfo with markdown + details enabled.
func (c *Client) GetThreadDisplayCostInfo(ctx context.Context, threadID string) (*ThreadDisplayCostInfo, error) {
	raw, err := c.CallInternal(ctx, "threadDisplayCostInfo", map[string]any{
		"threadID": threadID,
		"markdown": true,
		"details":  true,
	})
	if err != nil {
		return nil, err
	}
	var info ThreadDisplayCostInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, fmt.Errorf("decode threadDisplayCostInfo: %w", err)
	}
	return &info, nil
}

// ArchiveThread marks threadID as archived.
func (c *Client) ArchiveThread(ctx context.Context, threadID string) error {
	_, err := c.CallInternal(ctx, "archiveThread", map[string]any{
		"thread":   threadID,
		"archived": true,
	})
	return err
}

// DeleteThread deletes threadID permanently.
func (c *Client) DeleteThread(ctx context.Context, threadID string) error {
	_, err := c.CallInternal(ctx, "deleteThread", map[string]any{
		"thread": threadID,
	})
	return err
}

// AttachThreadActor calls POST /api/thread-actors for an existing threadID to mint a fresh wsToken
// and optionally attach a ThreadAgent (omitting create-only fields like executorType/threadMeta,
// matching Amp CLI's Vo(threadId, ...)).
func (c *Client) AttachThreadActor(ctx context.Context, threadID string, threadAgent *ThreadAgent) (*ThreadActorCredentials, error) {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return nil, fmt.Errorf("threadID is required to attach thread actor")
	}
	return c.CreateOrAttachThreadActor(ctx, CreateThreadActorRequest{
		ThreadID:    threadID,
		ThreadAgent: threadAgent,
	})
}

// CreateOrAttachThreadActor calls POST /api/thread-actors.
func (c *Client) CreateOrAttachThreadActor(ctx context.Context, req CreateThreadActorRequest) (*ThreadActorCredentials, error) {
	if req.ThreadAgent != nil && req.ThreadAgent.Definition != nil {
		if ts, ok := req.ThreadAgent.Definition.Tools.([]string); ok && ts == nil {
			req.ThreadAgent.Definition.Tools = []string{}
		}
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	u := c.Tokens.BaseURL() + "/api/thread-actors"
	status, body, err := c.doAuthedJSON(ctx, http.MethodPost, u, payload, nil)
	if err != nil {
		return nil, fmt.Errorf("POST /api/thread-actors: %w", err)
	}
	if status < 200 || status >= 300 {
		return nil, &httpclient.Error{
			StatusCode: status,
			Body:       body,
			Method:     http.MethodPost,
			URL:        u,
		}
	}
	var creds ThreadActorCredentials
	if err := json.Unmarshal(body, &creds); err != nil {
		return nil, fmt.Errorf("decode thread-actor credentials: %w", err)
	}
	if creds.ThreadID == "" || creds.WSToken == "" {
		return nil, fmt.Errorf("thread-actor response missing threadId or wsToken")
	}
	return &creds, nil
}

// ThreadActorGatewayRequestURL constructs the RivetKit HTTP gateway URL for a threadActor sub-route.
func (c *Client) ThreadActorGatewayRequestURL(threadID, actorPath string) string {
	actorPath = strings.TrimPrefix(actorPath, "/")
	rvtTok := RivetTokenForURL(c.Tokens.BaseURL())
	q := url.Values{}
	q.Set("rvt-namespace", "default")
	q.Set("rvt-method", "get")
	q.Set("rvt-key", threadID)
	q.Set("rvt-token", rvtTok)
	q.Set("rvt-skip-ready-wait", "true")
	return fmt.Sprintf("%s/actors/gateway/threadActor/request/%s?%s", c.Tokens.BaseURL(), actorPath, q.Encode())
}

// ThreadActorFetch sends an HTTP request to a threadActor sub-route (e.g. "/import", "/context-analysis").
func (c *Client) ThreadActorFetch(ctx context.Context, threadID, method, actorPath string, bodyObj any, connParams any) (int, []byte, error) {
	var bodyBytes []byte
	var err error
	if bodyObj != nil {
		bodyBytes, err = json.Marshal(bodyObj)
		if err != nil {
			return 0, nil, err
		}
	}
	extra := map[string]string{
		"x-rivet-token":           RivetTokenForURL(c.Tokens.BaseURL()),
		"x-rivet-skip-ready-wait": "1",
	}
	if connParams != nil {
		if b, merr := json.Marshal(connParams); merr == nil {
			extra["x-rivet-conn-params"] = string(b)
		}
	}
	u := c.ThreadActorGatewayRequestURL(threadID, actorPath)
	return c.doAuthedJSON(ctx, method, u, bodyBytes, extra)
}

// ImportThreadMessages calls POST /actors/gateway/threadActor/request/import on a brand-new threadActor.
func (c *Client) ImportThreadMessages(ctx context.Context, creds *ThreadActorCredentials, threadPayload map[string]any) (int, []byte, error) {
	return c.ThreadActorFetch(ctx, creds.ThreadID, http.MethodPost, "/import", map[string]any{
		"thread": threadPayload,
	}, map[string]any{
		"wsToken":   creds.WSToken,
		"transport": "json-rpc",
	})
}

// GetContextAnalysis calls GET /actors/gateway/threadActor/request/context-analysis.
func (c *Client) GetContextAnalysis(ctx context.Context, threadID string) (*ContextAnalysis, error) {
	status, body, err := c.ThreadActorFetch(ctx, threadID, http.MethodGet, "/context-analysis", nil, nil)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("amp context-analysis HTTP %d", status)
	}
	var env struct {
		OK       bool             `json:"ok"`
		Analysis *ContextAnalysis `json:"analysis"`
		Error    string           `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("decode context-analysis: %w", err)
	}
	if !env.OK || env.Analysis == nil {
		if env.Error != "" {
			return nil, fmt.Errorf("amp context-analysis error: %s", env.Error)
		}
		return nil, fmt.Errorf("amp context-analysis returned empty analysis")
	}
	return env.Analysis, nil
}

var markdownLinkRe = regexp.MustCompile(`\[([^\]]+)\]\([^)]+\)`)

// ParseCostInfoRouting extracts structured Model Routing entries, a concise billing route label,
// and whether paid Amp credits were billed from ThreadDisplayCostInfo.
func ParseCostInfoRouting(info *ThreadDisplayCostInfo) (entries []ModelRoutingEntry, billingRoute string, paidCreditsUsed bool) {
	if info == nil {
		return nil, "", false
	}
	if info.TotalCostUSD != nil && *info.TotalCostUSD > 0 {
		paidCreditsUsed = true
	}
	if info.CostBreakdown != nil && info.CostBreakdown.PaidUSD > 0 {
		paidCreditsUsed = true
	}

	// Parse "## Model Routing" markdown table when displayText is present.
	if info.DisplayText != "" {
		lines := strings.Split(info.DisplayText, "\n")
		inRouting := false
		for _, line := range lines {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "## ") {
				inRouting = strings.EqualFold(trimmed, "## Model Routing")
				continue
			}
			if !inRouting || !strings.HasPrefix(trimmed, "|") {
				continue
			}
			cols := splitMarkdownTableRow(trimmed)
			if len(cols) < 3 {
				continue
			}
			// Skip header and separator rows.
			if strings.EqualFold(cols[0], "Model ID") || strings.HasPrefix(cols[0], "---") {
				continue
			}
			routingLabel := markdownLinkRe.ReplaceAllString(cols[2], "$1")
			entry := ModelRoutingEntry{
				ModelID: cols[0],
				Purpose: cols[1],
				Routing: strings.TrimSpace(routingLabel),
			}
			if len(cols) >= 4 {
				entry.Requests = cols[3]
			}
			if len(cols) >= 5 {
				entry.Cost = cols[4]
			}
			entries = append(entries, entry)
		}
	}

	// Derive a concise billing_route prioritizing Agent rows over Thread Title rows.
	pickRouting := ""
	for _, e := range entries {
		if strings.EqualFold(e.Purpose, "Agent") && e.Routing != "" {
			pickRouting = e.Routing
			break
		}
	}
	if pickRouting == "" && len(entries) > 0 {
		pickRouting = entries[0].Routing
	}

	lower := strings.ToLower(pickRouting)
	switch {
	case strings.Contains(lower, "chatgpt") || strings.Contains(lower, "codex"):
		billingRoute = "chatgpt_subscription"
	case strings.Contains(lower, "claude"):
		billingRoute = "claude_subscription"
	case strings.Contains(lower, "copilot"):
		billingRoute = "github_copilot"
	case strings.Contains(lower, "google") || strings.Contains(lower, "ultra"):
		billingRoute = "google_ai_ultra"
	case strings.Contains(lower, "via "):
		billingRoute = "byok:" + strings.TrimSpace(strings.TrimPrefix(lower, "via "))
	case paidCreditsUsed:
		billingRoute = "amp_credits"
	case info.Coverage != nil && *info.Coverage != "":
		billingRoute = *info.Coverage
	case strings.Contains(strings.ToLower(info.DisplayText), "chatgpt was used"):
		billingRoute = "chatgpt_subscription"
	case strings.Contains(strings.ToLower(info.DisplayText), "claude was used"):
		billingRoute = "claude_subscription"
	case info.TotalCostUSD != nil && *info.TotalCostUSD == 0:
		billingRoute = "amp_free_or_zero"
	}

	return entries, billingRoute, paidCreditsUsed
}

func splitMarkdownTableRow(row string) []string {
	trimmed := strings.Trim(strings.TrimSpace(row), "|")
	parts := strings.Split(trimmed, "|")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		out = append(out, strings.TrimSpace(p))
	}
	return out
}
