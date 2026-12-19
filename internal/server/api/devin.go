// 职责: 提供 Devin 渠道管理接口：CLI PKCE 登录换令牌、ChatGPT 两段式 OAuth 关联/共享开关、运行统计与手动暂停/恢复。
// 关联文件:
//   internal/server/api/devin_auth.go
//   internal/server/api/fx_module.go
//   internal/server/routes.go
//   internal/server/biz/channel_llm_devin.go
//   llm/transformer/devin/outbound.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   所有外部请求均经代理并禁用 30x 重定向，避免会话令牌外泄。
//   ChatGPT 关联所需的网页会话令牌仅保存在内存（TTL 30 分钟），并在保存前核对与 CLI 令牌属于同一 user_id。
//   不得将授权码、verifier、网页令牌或原始错误正文写入日志或客户端错误响应。

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/pkg/xcache"
	"github.com/looplj/axonhub/internal/scopes"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/transformer/devin"
)

const (
	devinPendingTTL = 10 * time.Minute
	devinSessionTTL = 30 * time.Minute
	devinHTTPTimeout = 20 * time.Second
)

// DevinHandlersParams injects dependencies for DevinHandlers.
type DevinHandlersParams struct {
	fx.In

	CacheConfig    xcache.Config
	HttpClient     *httpclient.HttpClient
	ChannelService *biz.ChannelService
}

// DevinHandlers serves authenticated admin endpoints for Devin channels.
type DevinHandlers struct {
	pkceCache      xcache.Cache[devinPKCEState]
	httpClient     *httpclient.HttpClient
	channelService *biz.ChannelService
	appBaseURL     string
	apiBaseURL     string
	codeiumBaseURL string

	mu       sync.Mutex
	pending  map[int]devinChatGPTPending
	sessions map[int]devinChatGPTSession
}

type devinPKCEState struct {
	Verifier  string `json:"verifier"`
	CreatedAt int64  `json:"created_at"`
}

type devinChatGPTPending struct {
	kind         string // "verify" or "link"
	csrf         string
	verifier     string
	linkState    string
	connectionID string
	createdAt    time.Time
}

type devinChatGPTSession struct {
	webToken  string
	createdAt time.Time
}

// NewDevinHandlers constructs DevinHandlers.
func NewDevinHandlers(params DevinHandlersParams) *DevinHandlers {
	return &DevinHandlers{
		pkceCache:      xcache.NewFromConfig[devinPKCEState](params.CacheConfig),
		httpClient:     params.HttpClient,
		channelService: params.ChannelService,
		appBaseURL:     devinAppBaseURL,
		apiBaseURL:     devinAPIBaseURL,
		codeiumBaseURL: devin.DefaultBaseURL,
		pending:        make(map[int]devinChatGPTPending),
		sessions:       make(map[int]devinChatGPTSession),
	}
}

func devinPKCECacheKey(state string) string {
	return "devin:oauth:" + state
}

func (h *DevinHandlers) pruneLocked(now time.Time) {
	for id, p := range h.pending {
		if now.Sub(p.createdAt) >= devinPendingTTL {
			delete(h.pending, id)
		}
	}
	for id, s := range h.sessions {
		if now.Sub(s.createdAt) >= devinSessionTTL {
			delete(h.sessions, id)
		}
	}
}

func (h *DevinHandlers) verifiedUntilMs(channelID int) *int64 {
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(now)
	s, ok := h.sessions[channelID]
	if !ok {
		return nil
	}
	ms := s.createdAt.Add(devinSessionTTL).UnixMilli()
	return &ms
}

func (h *DevinHandlers) getSessionToken(channelID int) (string, bool) {
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(now)
	s, ok := h.sessions[channelID]
	if !ok {
		return "", false
	}
	return s.webToken, true
}

func (h *DevinHandlers) takePending(channelID int, cb devinCallback, wantVerify bool) (devinChatGPTPending, error) {
	wantKind := "link"
	if wantVerify {
		wantKind = "verify"
	}
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(now)
	p, ok := h.pending[channelID]
	if !ok || p.kind != wantKind {
		return devinChatGPTPending{}, errors.New("no pending authorization for this channel; generate a new link")
	}
	if cb.HasSt && !strings.HasSuffix(cb.State, p.csrf) {
		return devinChatGPTPending{}, errors.New("callback state does not match the latest authorization link")
	}
	delete(h.pending, channelID)
	return p, nil
}

func (h *DevinHandlers) buildClient(proxy *httpclient.ProxyConfig) (*httpclient.HttpClient, func()) {
	hc := h.httpClient
	cleanup := func() {}
	if proxy != nil {
		hc = h.httpClient.WithProxy(proxy)
		cleanup = hc.CloseIdleConnections
	}
	return hc.WithRejectRedirects(), cleanup
}

func (h *DevinHandlers) callJSON(
	ctx context.Context,
	hc *httpclient.HttpClient,
	method, requestURL, token string,
	body any,
	orgID string,
) (int, []byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, devinHTTPTimeout)
	defer cancel()

	builder := httpclient.NewRequestBuilder().
		WithMethod(method).
		WithURL(requestURL).
		WithHeader("Accept", "application/json").
		WithHeader("User-Agent", "")
	if token != "" {
		builder = builder.WithBearerToken(token)
	}
	if orgID != "" {
		builder = builder.WithHeader("x-cog-org-id", orgID)
	}
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		builder = builder.WithHeader("Content-Type", "application/json").WithBody(payload)
	}
	resp, err := hc.Do(reqCtx, builder.Build())
	if err != nil {
		if httpErr, ok := errors.AsType[*httpclient.Error](err); ok {
			return httpErr.StatusCode, httpErr.Body, nil
		}
		return 0, nil, err
	}
	return resp.StatusCode, resp.Body, nil
}

func requireDevinScope(c *gin.Context, required scopes.ScopeSlug) bool {
	if !scopes.UserHasScope(c.Request.Context(), required) {
		JSONError(c, http.StatusForbidden, fmt.Errorf("permission denied: %s required", required))
		return false
	}
	return true
}

func parseDevinChannelID(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, errors.New("invalid channel id")
	}
	if id, err := strconv.Atoi(trimmed); err == nil && id > 0 {
		return id, nil
	}
	guid, err := objects.ParseGUID(trimmed)
	if err != nil || guid.ID <= 0 || (guid.Type != "" && !strings.EqualFold(guid.Type, "Channel")) {
		return 0, errors.New("invalid channel id")
	}
	return guid.ID, nil
}

func (h *DevinHandlers) lookupDevinChannel(c *gin.Context, required scopes.ScopeSlug) (*biz.Channel, string, bool) {
	if !requireDevinScope(c, required) {
		return nil, "", false
	}
	id, err := parseDevinChannelID(c.Param("id"))
	if err != nil {
		JSONError(c, http.StatusBadRequest, errors.New("invalid channel id"))
		return nil, "", false
	}
	ch, err := h.channelService.GetChannel(c.Request.Context(), id)
	if err != nil || ch == nil {
		JSONError(c, http.StatusNotFound, errors.New("channel not found"))
		return nil, "", false
	}
	if ch.Type != channel.TypeDevin {
		JSONError(c, http.StatusBadRequest, errors.New("channel is not a devin channel"))
		return nil, "", false
	}
	token := ""
	for _, candidate := range ch.Credentials.GetAllAPIKeys() {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			token = trimmed
			break
		}
	}
	return ch, token, true
}

func (h *DevinHandlers) proxyOf(ch *biz.Channel) *httpclient.ProxyConfig {
	if ch != nil && ch.Settings != nil {
		return ch.Settings.Proxy
	}
	return nil
}

func (h *DevinHandlers) fetchSelf(ctx context.Context, hc *httpclient.HttpClient, token string) (userID, userName, orgID string, status int, err error) {
	status, body, err := h.callJSON(ctx, hc, http.MethodGet, h.apiBaseURL+"/v3/self", token, nil, "")
	if err != nil {
		return "", "", "", 0, err
	}
	if status != http.StatusOK {
		return "", "", "", status, nil
	}
	var payload struct {
		UserID   string `json:"user_id"`
		UserName string `json:"user_name"`
		OrgID    string `json:"org_id"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", "", "", status, err
	}
	return strings.TrimSpace(payload.UserID), strings.TrimSpace(payload.UserName), strings.TrimSpace(payload.OrgID), status, nil
}

func (h *DevinHandlers) fetchEmail(ctx context.Context, hc *httpclient.HttpClient, token, userID string) string {
	reqCtx, cancel := context.WithTimeout(ctx, devinHTTPTimeout)
	defer cancel()
	reqBytes := devin.EncodeUserStatusRequest(devin.Identity{
		ClientVersion: devin.DefaultClientVersion,
		Token:         token,
		OS:            "linux",
		Fingerprint:   devin.DeviceFingerprint(userID),
	})
	req := httpclient.NewRequestBuilder().
		WithMethod(http.MethodPost).
		WithURL(strings.TrimRight(h.codeiumBaseURL, "/") + devin.UserStatusPath).
		WithHeader("Authorization", "Basic "+token+"-"+token).
		WithHeader("Content-Type", "application/proto").
		WithHeader("Connect-Protocol-Version", "1").
		WithHeader("Accept", "*/*").
		WithHeader("User-Agent", "").
		WithBody(bytes.Clone(reqBytes)).
		Build()
	resp, err := hc.Do(reqCtx, req)
	if err != nil || resp.StatusCode != http.StatusOK {
		return ""
	}
	return devin.ParseUserStatus(resp.Body).Email
}

func (h *DevinHandlers) connection(ctx context.Context, hc *httpclient.HttpClient, kind string) (clientID, connID string) {
	status, body, err := h.callJSON(ctx, hc, http.MethodPost, h.appBaseURL+"/api/auth1/connections", "", map[string]string{"product": "devin"}, "")
	if err == nil && status == http.StatusOK {
		var parsed any
		if json.Unmarshal(body, &parsed) == nil {
			if c, i, ok := findDevinConnection(parsed, kind); ok {
				return c, i
			}
		}
	}
	if kind == "google" {
		return devinFallbackGID, devinFallbackGConn
	}
	return devinFallbackOAIID, devinFallbackOAIConn
}

func devinRefusal(status int, body []byte) string {
	var parsed struct {
		Detail  any    `json:"detail"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &parsed)
	if detailMap, ok := parsed.Detail.(map[string]any); ok {
		if code, ok := detailMap["code"].(string); ok && code != "" {
			switch code {
			case "openai_link_required":
				return "Devin requires linking a ChatGPT account first"
			case "openai_sso_required":
				return "This ChatGPT account requires enterprise SSO sign-in"
			case "openai_identity_mismatch":
				return "This ChatGPT account does not match the Devin account"
			default:
				return fmt.Sprintf("Devin rejected the request (HTTP %d): %s", status, code)
			}
		}
	}
	msg := ""
	if s, ok := parsed.Detail.(string); ok {
		msg = s
	} else {
		msg = parsed.Message
	}
	if len(msg) > 160 {
		msg = msg[:160]
	}
	if msg == "" {
		return fmt.Sprintf("Devin rejected the request (HTTP %d)", status)
	}
	return fmt.Sprintf("Devin rejected the request (HTTP %d): %s", status, msg)
}

// StartOAuth generates a Devin CLI PKCE login URL.
// POST /admin/devin/oauth/start
func (h *DevinHandlers) StartOAuth(c *gin.Context) {
	if !requireDevinScope(c, scopes.ScopeWriteChannels) {
		return
	}
	pkce, err := newDevinPKCE()
	if err != nil {
		JSONError(c, http.StatusInternalServerError, err)
		return
	}
	now := time.Now()
	if err := h.pkceCache.Set(
		c.Request.Context(),
		devinPKCECacheKey(pkce.State),
		devinPKCEState{Verifier: pkce.Verifier, CreatedAt: now.Unix()},
		xcache.WithExpiration(devinPendingTTL),
	); err != nil {
		JSONError(c, http.StatusInternalServerError, errors.New("failed to save login session"))
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"session_id":    pkce.State,
		"auth_url":      devinCLIAuthURL(pkce),
		"expires_at_ms": now.Add(devinPendingTTL).UnixMilli(),
	})
}

type devinExchangeRequest struct {
	SessionID string                  `json:"session_id" binding:"required"`
	Input     string                  `json:"input" binding:"required"`
	Proxy     *httpclient.ProxyConfig `json:"proxy,omitempty"`
}

// Exchange exchanges a pasted Devin CLI authorization code (or normalizes a pasted token).
// POST /admin/devin/oauth/exchange
func (h *DevinHandlers) Exchange(c *gin.Context) {
	if !requireDevinScope(c, scopes.ScopeWriteChannels) {
		return
	}
	ctx := c.Request.Context()
	var req devinExchangeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		JSONError(c, http.StatusBadRequest, errors.New("invalid request format"))
		return
	}
	cacheKey := devinPKCECacheKey(req.SessionID)
	saved, err := h.pkceCache.Get(ctx, cacheKey)
	if err != nil || saved.Verifier == "" {
		JSONError(c, http.StatusBadRequest, errors.New("login session expired or not found; restart login"))
		return
	}
	pasted, err := parseDevinPasted(req.Input, req.SessionID)
	if err != nil {
		JSONError(c, http.StatusBadRequest, err)
		return
	}

	hc, cleanup := h.buildClient(req.Proxy)
	defer cleanup()

	var token string
	if pasted.kind == devinPastedToken {
		token = formatDevinToken(pasted.value)
	} else {
		status, body, callErr := h.callJSON(
			ctx, hc, http.MethodPost, h.apiBaseURL+"/auth/cli/token", "",
			map[string]string{"code": pasted.value, "code_verifier": saved.Verifier}, "",
		)
		if callErr != nil {
			JSONError(c, http.StatusBadGateway, errors.New("failed to reach Devin token endpoint"))
			return
		}
		if status < 200 || status >= 300 {
			JSONError(c, http.StatusBadRequest, errors.New("Devin rejected the authorization code"))
			return
		}
		var tokenResp struct {
			Token string `json:"token"`
		}
		if json.Unmarshal(body, &tokenResp) != nil || strings.TrimSpace(tokenResp.Token) == "" {
			JSONError(c, http.StatusBadGateway, errors.New("Devin token response was missing token"))
			return
		}
		token = formatDevinToken(tokenResp.Token)
	}

	_ = h.pkceCache.Delete(ctx, cacheKey)

	userID, userName, _, status, err := h.fetchSelf(ctx, hc, token)
	if err != nil {
		JSONError(c, http.StatusBadGateway, errors.New("failed to verify Devin session token"))
		return
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		JSONError(c, http.StatusUnauthorized, errors.New("Devin rejected this session token"))
		return
	}
	if status < 200 || status >= 300 || userID == "" {
		JSONError(c, http.StatusBadGateway, errors.New("failed to read Devin profile"))
		return
	}
	email := h.fetchEmail(ctx, hc, token, userID)

	c.JSON(http.StatusOK, gin.H{
		"token":     token,
		"user_id":   userID,
		"user_name": userName,
		"email":     email,
	})
}

// GetChannelStatus returns runtime counters, pause state, and ChatGPT verification TTL for a Devin channel.
// GET /admin/devin/channels/:id/status
func (h *DevinHandlers) GetChannelStatus(c *gin.Context) {
	ch, token, ok := h.lookupDevinChannel(c, scopes.ScopeReadChannels)
	if !ok {
		return
	}
	snap := biz.GetDevinRuntimeSnapshot(ch.ID)
	if token != "" && (c.Query("refresh") == "1" || snap.Plan == "") {
		hc, cleanup := h.buildClient(h.proxyOf(ch))
		clientVersion := devin.DefaultClientVersion
		if ch.Settings != nil && ch.Settings.Devin != nil && strings.TrimSpace(ch.Settings.Devin.ClientVersion) != "" {
			clientVersion = strings.TrimSpace(ch.Settings.Devin.ClientVersion)
		}
		baseURL := ch.BaseURL
		if strings.TrimSpace(baseURL) == "" {
			baseURL = h.codeiumBaseURL
		}
		if st, code, _, err := devin.FetchUserStatusWithClient(c.Request.Context(), hc, baseURL, token, clientVersion, ""); err == nil && code == http.StatusOK && st.Plan != "" {
			biz.RecordDevinUserStatus(ch.ID, st)
			snap = biz.GetDevinRuntimeSnapshot(ch.ID)
		}
		cleanup()
	}
	now := time.Now()
	var manualUntil *time.Time
	manualReason := ""
	if ch.Settings != nil && ch.Settings.Devin != nil {
		manualUntil = ch.Settings.Devin.PausedUntil
		manualReason = ch.Settings.Devin.PauseReason
	}
	c.JSON(http.StatusOK, gin.H{
		"runtime":                   snap,
		"paused":                    biz.IsDevinChannelPaused(ch.Channel, now),
		"manual_paused_until":       manualUntil,
		"manual_pause_reason":       manualReason,
		"chatgpt_verified_until_ms": h.verifiedUntilMs(ch.ID),
		"now_ms":                    now.UnixMilli(),
	})
}

type devinPauseRequest struct {
	Minutes int `json:"minutes"`
}

// PauseChannel manually pauses routing for a Devin channel in runtime state.
// POST /admin/devin/channels/:id/pause
func (h *DevinHandlers) PauseChannel(c *gin.Context) {
	ch, _, ok := h.lookupDevinChannel(c, scopes.ScopeWriteChannels)
	if !ok {
		return
	}
	var req devinPauseRequest
	_ = c.ShouldBindJSON(&req)
	minutes := req.Minutes
	if minutes <= 0 {
		if ch.Settings != nil && ch.Settings.Devin != nil && ch.Settings.Devin.FallbackCooldownMinutes != nil && *ch.Settings.Devin.FallbackCooldownMinutes > 0 {
			minutes = *ch.Settings.Devin.FallbackCooldownMinutes
		} else {
			minutes = int(devin.DefaultFallbackCooldown / time.Minute)
		}
	}
	if minutes > 1440 {
		minutes = 1440
	}
	until := time.Now().Add(time.Duration(minutes) * time.Minute)
	biz.SetDevinRuntimePause(ch.ID, until, string(devin.PauseReasonManual))
	c.JSON(http.StatusOK, gin.H{"ok": true, "paused_until": until})
}

// ResumeChannel clears any runtime pause for a Devin channel.
// POST /admin/devin/channels/:id/resume
func (h *DevinHandlers) ResumeChannel(c *gin.Context) {
	ch, _, ok := h.lookupDevinChannel(c, scopes.ScopeWriteChannels)
	if !ok {
		return
	}
	biz.ClearDevinRuntimePause(ch.ID)
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// ChatGPTVerifyStart generates step-1 Google login URL to obtain a web session token for ChatGPT linking.
// POST /admin/devin/channels/:id/chatgpt/verify/start
func (h *DevinHandlers) ChatGPTVerifyStart(c *gin.Context) {
	ch, token, ok := h.lookupDevinChannel(c, scopes.ScopeWriteChannels)
	if !ok {
		return
	}
	if token == "" {
		JSONError(c, http.StatusBadRequest, errors.New("channel has no Devin session token"))
		return
	}
	hc, cleanup := h.buildClient(h.proxyOf(ch))
	defer cleanup()
	clientID, connID := h.connection(c.Request.Context(), hc, "google")
	pkce, err := newDevinPKCE()
	if err != nil {
		JSONError(c, http.StatusInternalServerError, err)
		return
	}
	state, csrf, err := devinNewWebState()
	if err != nil {
		JSONError(c, http.StatusInternalServerError, err)
		return
	}
	now := time.Now()
	h.mu.Lock()
	h.pruneLocked(now)
	h.pending[ch.ID] = devinChatGPTPending{
		kind:         "verify",
		csrf:         csrf,
		verifier:     pkce.Verifier,
		connectionID: connID,
		createdAt:    now,
	}
	h.mu.Unlock()
	c.JSON(http.StatusOK, gin.H{
		"auth_url":      devinGoogleURL(clientID, state, pkce.Challenge),
		"expires_at_ms": now.Add(devinPendingTTL).UnixMilli(),
	})
}

type devinPastedCallbackRequest struct {
	Pasted string `json:"pasted" binding:"required"`
}

// ChatGPTVerifyFinish exchanges the Google callback URL and verifies it matches the channel's Devin user_id.
// POST /admin/devin/channels/:id/chatgpt/verify/finish
func (h *DevinHandlers) ChatGPTVerifyFinish(c *gin.Context) {
	ch, cliToken, ok := h.lookupDevinChannel(c, scopes.ScopeWriteChannels)
	if !ok {
		return
	}
	if cliToken == "" {
		JSONError(c, http.StatusBadRequest, errors.New("channel has no Devin session token"))
		return
	}
	var req devinPastedCallbackRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		JSONError(c, http.StatusBadRequest, errors.New("invalid request format"))
		return
	}
	cb, err := parseDevinCallback(req.Pasted)
	if err != nil {
		JSONError(c, http.StatusBadRequest, err)
		return
	}
	pending, err := h.takePending(ch.ID, cb, true)
	if err != nil {
		JSONError(c, http.StatusBadRequest, err)
		return
	}

	ctx := c.Request.Context()
	hc, cleanup := h.buildClient(h.proxyOf(ch))
	defer cleanup()

	status, body, err := h.callJSON(ctx, hc, http.MethodPost, h.appBaseURL+"/api/auth1/google/exchange", "", map[string]string{
		"code":          cb.Code,
		"mode":          "login",
		"code_verifier": pending.verifier,
		"redirect_uri":  devinWebCallbackURL,
		"connection_id": pending.connectionID,
	}, "")
	if err != nil {
		JSONError(c, http.StatusBadGateway, errors.New("failed to reach Devin auth endpoint"))
		return
	}
	if status < 200 || status >= 300 {
		JSONError(c, http.StatusBadRequest, errors.New(devinRefusal(status, body)))
		return
	}
	var sess struct {
		Status string `json:"status"`
		Token  string `json:"token"`
		UserID string `json:"user_id"`
	}
	_ = json.Unmarshal(body, &sess)
	if sess.Status == "" {
		sess.Status = "authenticated"
	}
	if sess.Status != "authenticated" || sess.Token == "" || sess.UserID == "" {
		JSONError(c, http.StatusBadRequest, fmt.Errorf("Devin did not complete login (status=%s)", sess.Status))
		return
	}

	expectedUser, _, _, selfStatus, selfErr := h.fetchSelf(ctx, hc, cliToken)
	if selfErr != nil || selfStatus != http.StatusOK || expectedUser == "" {
		JSONError(c, http.StatusBadGateway, errors.New("failed to read current Devin user id for verification"))
		return
	}
	actualUser, _, _, webStatus, webErr := h.fetchSelf(ctx, hc, sess.Token)
	if webErr != nil || webStatus != http.StatusOK || actualUser == "" {
		actualUser = sess.UserID
	}
	if actualUser != expectedUser {
		JSONError(c, http.StatusBadRequest, errors.New("Google login belongs to a different Devin account"))
		return
	}

	now := time.Now()
	h.mu.Lock()
	h.sessions[ch.ID] = devinChatGPTSession{webToken: sess.Token, createdAt: now}
	h.mu.Unlock()
	c.JSON(http.StatusOK, gin.H{
		"verified":          true,
		"verified_until_ms": now.Add(devinSessionTTL).UnixMilli(),
	})
}

// ChatGPTLinkStart generates step-2 OpenAI OAuth authorization URL.
// POST /admin/devin/channels/:id/chatgpt/link/start
func (h *DevinHandlers) ChatGPTLinkStart(c *gin.Context) {
	ch, _, ok := h.lookupDevinChannel(c, scopes.ScopeWriteChannels)
	if !ok {
		return
	}
	webToken, ok := h.getSessionToken(ch.ID)
	if !ok {
		JSONError(c, http.StatusBadRequest, errors.New("complete step 1 (verify Devin account) first"))
		return
	}
	ctx := c.Request.Context()
	hc, cleanup := h.buildClient(h.proxyOf(ch))
	defer cleanup()

	clientID, connID := h.connection(ctx, hc, "openai")
	status, body, err := h.callJSON(ctx, hc, http.MethodPost, h.appBaseURL+"/api/auth1/openai/link/start", webToken, map[string]string{
		"connection_id": connID,
	}, "")
	if err != nil {
		JSONError(c, http.StatusBadGateway, errors.New("failed to start ChatGPT link"))
		return
	}
	if status == http.StatusUnauthorized {
		h.mu.Lock()
		delete(h.sessions, ch.ID)
		h.mu.Unlock()
		JSONError(c, http.StatusUnauthorized, errors.New("verification session expired; repeat step 1"))
		return
	}
	if status < 200 || status >= 300 {
		JSONError(c, http.StatusBadRequest, errors.New(devinRefusal(status, body)))
		return
	}
	var started struct {
		LinkState     string `json:"link_state"`
		CodeChallenge string `json:"code_challenge"`
		Nonce         string `json:"nonce"`
	}
	if json.Unmarshal(body, &started) != nil || started.LinkState == "" || started.CodeChallenge == "" || started.Nonce == "" {
		JSONError(c, http.StatusBadGateway, errors.New("Devin reply missed link_state, code_challenge, or nonce"))
		return
	}
	state, csrf, err := devinNewWebState()
	if err != nil {
		JSONError(c, http.StatusInternalServerError, err)
		return
	}
	now := time.Now()
	h.mu.Lock()
	h.pruneLocked(now)
	h.pending[ch.ID] = devinChatGPTPending{
		kind:         "link",
		csrf:         csrf,
		linkState:    started.LinkState,
		connectionID: connID,
		createdAt:    now,
	}
	h.mu.Unlock()
	c.JSON(http.StatusOK, gin.H{
		"auth_url":      devinOpenAIURL(clientID, state, started.CodeChallenge, started.Nonce),
		"expires_at_ms": now.Add(devinPendingTTL).UnixMilli(),
	})
}

// ChatGPTLinkFinish completes OpenAI linking and enables openai-token-sharing.
// POST /admin/devin/channels/:id/chatgpt/link/finish
func (h *DevinHandlers) ChatGPTLinkFinish(c *gin.Context) {
	ch, cliToken, ok := h.lookupDevinChannel(c, scopes.ScopeWriteChannels)
	if !ok {
		return
	}
	var req devinPastedCallbackRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		JSONError(c, http.StatusBadRequest, errors.New("invalid request format"))
		return
	}
	cb, err := parseDevinCallback(req.Pasted)
	if err != nil {
		JSONError(c, http.StatusBadRequest, err)
		return
	}
	webToken, ok := h.getSessionToken(ch.ID)
	if !ok {
		JSONError(c, http.StatusBadRequest, errors.New("verification session expired; repeat step 1"))
		return
	}
	pending, err := h.takePending(ch.ID, cb, false)
	if err != nil {
		JSONError(c, http.StatusBadRequest, err)
		return
	}

	ctx := c.Request.Context()
	hc, cleanup := h.buildClient(h.proxyOf(ch))
	defer cleanup()

	status, body, err := h.callJSON(ctx, hc, http.MethodPost, h.appBaseURL+"/api/auth1/openai/link", webToken, map[string]string{
		"code":          cb.Code,
		"link_state":    pending.linkState,
		"redirect_uri":  devinWebCallbackURL,
		"connection_id": pending.connectionID,
	}, "")
	if err != nil {
		JSONError(c, http.StatusBadGateway, errors.New("failed to complete ChatGPT link"))
		return
	}
	if status < 200 || status >= 300 {
		JSONError(c, http.StatusBadRequest, errors.New(devinRefusal(status, body)))
		return
	}
	var linked struct {
		Email string `json:"email"`
	}
	_ = json.Unmarshal(body, &linked)
	sharing := h.updateSharing(ctx, hc, cliToken, true)
	c.JSON(http.StatusOK, gin.H{
		"linked":  true,
		"email":   linked.Email,
		"sharing": sharing,
	})
}

func (h *DevinHandlers) updateSharing(ctx context.Context, hc *httpclient.HttpClient, cliToken string, enabled bool) gin.H {
	if cliToken == "" {
		return gin.H{"error": "channel has no Devin session token"}
	}
	payload := map[string]any{"enabled": enabled}
	orgID := ""
	if enabled {
		if _, _, fetchedOrg, status, err := h.fetchSelf(ctx, hc, cliToken); err == nil && status == http.StatusOK && validDevinOrgID(fetchedOrg) {
			orgID = fetchedOrg
			payload["org_id"] = orgID
		}
	}
	status, body, err := h.callJSON(ctx, hc, http.MethodPut, h.apiBaseURL+"/users/openai-token-sharing", cliToken, payload, orgID)
	if err != nil {
		return gin.H{"error": "failed to reach Devin sharing endpoint"}
	}
	if status < 200 || status >= 300 {
		return gin.H{"error": devinRefusal(status, body)}
	}
	var view struct {
		Status  any  `json:"status"`
		Error   any  `json:"error"`
		IsOwner *bool `json:"is_owner"`
	}
	_ = json.Unmarshal(body, &view)
	return gin.H{"status": view.Status, "error": view.Error, "is_owner": view.IsOwner}
}

// GetChatGPTSharing reads /users/openai-token-sharing status.
// GET /admin/devin/channels/:id/chatgpt/sharing
func (h *DevinHandlers) GetChatGPTSharing(c *gin.Context) {
	ch, cliToken, ok := h.lookupDevinChannel(c, scopes.ScopeReadChannels)
	if !ok {
		return
	}
	if cliToken == "" {
		JSONError(c, http.StatusBadRequest, errors.New("channel has no Devin session token"))
		return
	}
	hc, cleanup := h.buildClient(h.proxyOf(ch))
	defer cleanup()
	status, body, err := h.callJSON(c.Request.Context(), hc, http.MethodGet, h.apiBaseURL+"/users/openai-token-sharing", cliToken, nil, "")
	if err != nil {
		JSONError(c, http.StatusBadGateway, errors.New("failed to reach Devin sharing endpoint"))
		return
	}
	if status != http.StatusOK {
		JSONError(c, http.StatusBadGateway, fmt.Errorf("Devin sharing API returned HTTP %d", status))
		return
	}
	var view struct {
		Status  any   `json:"status"`
		Error   any   `json:"error"`
		IsOwner *bool `json:"is_owner"`
	}
	_ = json.Unmarshal(body, &view)
	c.JSON(http.StatusOK, gin.H{"status": view.Status, "error": view.Error, "is_owner": view.IsOwner})
}

type devinSharingRequest struct {
	Enabled bool `json:"enabled"`
}

// SetChatGPTSharing enables or disables ChatGPT token sharing.
// POST /admin/devin/channels/:id/chatgpt/sharing
func (h *DevinHandlers) SetChatGPTSharing(c *gin.Context) {
	ch, cliToken, ok := h.lookupDevinChannel(c, scopes.ScopeWriteChannels)
	if !ok {
		return
	}
	var req devinSharingRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		JSONError(c, http.StatusBadRequest, errors.New("invalid request format"))
		return
	}
	hc, cleanup := h.buildClient(h.proxyOf(ch))
	defer cleanup()
	res := h.updateSharing(c.Request.Context(), hc, cliToken, req.Enabled)
	if errMsg, hasErr := res["error"].(string); hasErr && errMsg != "" {
		JSONError(c, http.StatusBadRequest, errors.New(errMsg))
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true, "sharing": res})
}
