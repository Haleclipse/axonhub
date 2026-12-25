// 职责: 提供 Amp 渠道管理员 PKCE OAuth 接口（/admin/amp/oauth/start 与 /admin/amp/oauth/exchange），支持经代理完成 oauth-config 拉取与授权码换令牌。
// 关联文件:
//   internal/server/api/amp_auth.go
//   internal/server/api/fx_module.go
//   internal/server/routes.go
//   llm/transformer/amp/auth.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   必须校验 scopes.ScopeWriteChannels 权限。
//   支持两种换票路径：amp-auth.* 走 /api/auth/cli-redeem，其他 WorkOS code 走 <apiURL>/user_management/authenticate 并上报 /api/auth/cli-complete。
//   所有外部 HTTP 请求禁用重定向且使用渠道代理（若提供），严禁在错误响应中回显令牌或 verifier。

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/looplj/axonhub/internal/pkg/xcache"
	"github.com/looplj/axonhub/internal/scopes"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/oauth"
	"github.com/looplj/axonhub/llm/transformer/amp"
)

const (
	ampOAuthPendingTTL  = 10 * time.Minute
	ampOAuthHTTPTimeout = 25 * time.Second
)

// AmpHandlersParams injects dependencies for AmpHandlers.
type AmpHandlersParams struct {
	fx.In

	CacheConfig xcache.Config
	HttpClient  *httpclient.HttpClient
}

// AmpHandlers serves admin PKCE OAuth endpoints for Amp channels.
type AmpHandlers struct {
	stateCache      xcache.Cache[ampOAuthSession]
	httpClient      *httpclient.HttpClient
	exchangeLocksMu sync.Mutex
	exchangeLocks   map[string]*ampExchangeLock
}

type ampExchangeLock struct {
	sem  chan struct{}
	refs int
}

type ampOAuthSession struct {
	CodeVerifier      string `json:"code_verifier"`
	CodeChallenge     string `json:"code_challenge"`
	State             string `json:"state"`
	RedirectURI       string `json:"redirect_uri"`
	BaseURL           string `json:"base_url"`
	ClientID          string `json:"client_id"`
	APIURL            string `json:"api_url"`
	CLICodeRedemption bool   `json:"cli_code_redemption"`
	CreatedAt         int64  `json:"created_at"`
}

// NewAmpHandlers constructs AmpHandlers.
func NewAmpHandlers(params AmpHandlersParams) *AmpHandlers {
	return &AmpHandlers{
		stateCache:    xcache.NewFromConfig[ampOAuthSession](params.CacheConfig),
		httpClient:    params.HttpClient,
		exchangeLocks: make(map[string]*ampExchangeLock),
	}
}

func ampOAuthCacheKey(sessionID string) string {
	return "amp:oauth:" + sessionID
}

func (h *AmpHandlers) acquireExchangeLock(ctx context.Context, sessionID string) (func(), error) {
	h.exchangeLocksMu.Lock()
	lock, ok := h.exchangeLocks[sessionID]
	if !ok {
		lock = &ampExchangeLock{sem: make(chan struct{}, 1)}
		h.exchangeLocks[sessionID] = lock
	}
	lock.refs++
	h.exchangeLocksMu.Unlock()

	select {
	case lock.sem <- struct{}{}:
		return func() {
			<-lock.sem
			h.exchangeLocksMu.Lock()
			lock.refs--
			if lock.refs == 0 {
				delete(h.exchangeLocks, sessionID)
			}
			h.exchangeLocksMu.Unlock()
		}, nil
	case <-ctx.Done():
		h.exchangeLocksMu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(h.exchangeLocks, sessionID)
		}
		h.exchangeLocksMu.Unlock()
		return nil, ctx.Err()
	}
}

func (h *AmpHandlers) nativeHTTPClient(proxy *httpclient.ProxyConfig) *http.Client {
	hc := h.httpClient
	if hc == nil {
		hc = httpclient.NewHttpClient()
	}
	if proxy != nil && proxy.Type != "" {
		hc = hc.WithProxy(proxy)
	}
	hc = hc.WithRejectRedirects()
	native := hc.GetNativeClient()
	cp := *native
	cp.Timeout = ampOAuthHTTPTimeout
	return &cp
}

func validateAmpOAuthBaseURL(raw string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return amp.DefaultBaseURL, nil
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" {
		return "", errors.New("invalid Amp base URL")
	}
	if u.Scheme != "https" && !isLoopbackHost(u.Hostname()) {
		return "", errors.New("Amp base URL must use HTTPS")
	}
	return trimmed, nil
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return h == "localhost" || h == "127.0.0.1" || h == "::1"
}

// StartAmpOAuthRequest is the request body for POST /admin/amp/oauth/start.
type StartAmpOAuthRequest struct {
	BaseURL string                  `json:"base_url,omitempty"`
	Proxy   *httpclient.ProxyConfig `json:"proxy,omitempty"`
}

// StartAmpOAuthResponse is the response body for POST /admin/amp/oauth/start.
type StartAmpOAuthResponse struct {
	SessionID string `json:"session_id"`
	AuthURL   string `json:"auth_url"`
}

// StartOAuth creates a PKCE session against Amp's /api/auth/oauth-config and returns the authorize URL.
// POST /admin/amp/oauth/start.
func (h *AmpHandlers) StartOAuth(c *gin.Context) {
	if !requireChannelWriteScope(c) {
		return
	}
	ctx := c.Request.Context()

	var req StartAmpOAuthRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
			JSONError(c, http.StatusBadRequest, errors.New("invalid request format"))
			return
		}
	}

	baseURL, err := validateAmpOAuthBaseURL(req.BaseURL)
	if err != nil {
		JSONError(c, http.StatusBadRequest, err)
		return
	}

	nativeClient := h.nativeHTTPClient(req.Proxy)
	cfg, err := amp.FetchOAuthConfig(ctx, nativeClient, baseURL, amp.DefaultCLIVersion)
	if err != nil {
		JSONError(c, http.StatusBadGateway, fmt.Errorf("failed to fetch Amp OAuth configuration: %w", err))
		return
	}

	pkce, err := newAmpPKCE()
	if err != nil {
		JSONError(c, http.StatusInternalServerError, err)
		return
	}

	authURL := buildAmpAuthorizeURL(baseURL, pkce, cfg.CLICodeRedemption)
	if authURL == "" {
		JSONError(c, http.StatusInternalServerError, errors.New("failed to build Amp authorization URL"))
		return
	}

	session := ampOAuthSession{
		CodeVerifier:      pkce.Verifier,
		CodeChallenge:     pkce.Challenge,
		State:             pkce.State,
		RedirectURI:       pkce.RedirectURI,
		BaseURL:           baseURL,
		ClientID:          cfg.ClientID,
		APIURL:            cfg.APIURL,
		CLICodeRedemption: cfg.CLICodeRedemption,
		CreatedAt:         time.Now().Unix(),
	}
	if err := h.stateCache.Set(ctx, ampOAuthCacheKey(pkce.State), session, xcache.WithExpiration(ampOAuthPendingTTL)); err != nil {
		JSONError(c, http.StatusInternalServerError, fmt.Errorf("failed to persist Amp OAuth session: %w", err))
		return
	}

	c.JSON(http.StatusOK, StartAmpOAuthResponse{
		SessionID: pkce.State,
		AuthURL:   authURL,
	})
}

// ExchangeAmpOAuthRequest is the request body for POST /admin/amp/oauth/exchange.
type ExchangeAmpOAuthRequest struct {
	SessionID   string                  `json:"session_id" binding:"required"`
	CallbackURL string                  `json:"callback_url" binding:"required"`
	Proxy       *httpclient.ProxyConfig `json:"proxy,omitempty"`
}

// ExchangeAmpOAuthResponse is the response body for POST /admin/amp/oauth/exchange.
type ExchangeAmpOAuthResponse struct {
	Credentials string `json:"credentials"`
	Email       string `json:"email,omitempty"`
}

// Exchange redeems an Amp callback URL or authorization code for normalized OAuthCredentials JSON.
// POST /admin/amp/oauth/exchange.
func (h *AmpHandlers) Exchange(c *gin.Context) {
	if !requireChannelWriteScope(c) {
		return
	}
	ctx := c.Request.Context()

	var req ExchangeAmpOAuthRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		JSONError(c, http.StatusBadRequest, errors.New("invalid request format"))
		return
	}

	release, err := h.acquireExchangeLock(ctx, req.SessionID)
	if err != nil {
		JSONError(c, http.StatusRequestTimeout, err)
		return
	}
	defer release()

	cacheKey := ampOAuthCacheKey(req.SessionID)
	session, err := h.stateCache.Get(ctx, cacheKey)
	if err != nil {
		JSONError(c, http.StatusBadRequest, errors.New("invalid or expired Amp OAuth session"))
		return
	}

	code, err := parseAmpCallbackInput(req.CallbackURL, session.State)
	if err != nil {
		JSONError(c, http.StatusBadRequest, err)
		return
	}

	nativeClient := h.nativeHTTPClient(req.Proxy)
	creds, email, err := redeemAmpCode(ctx, nativeClient, session, code)
	if err != nil {
		JSONError(c, http.StatusBadGateway, err)
		return
	}

	encoded, err := creds.ToJSON()
	if err != nil {
		JSONError(c, http.StatusInternalServerError, errors.New("failed to serialize Amp OAuth credentials"))
		return
	}

	_ = h.stateCache.Delete(ctx, cacheKey)

	c.JSON(http.StatusOK, ExchangeAmpOAuthResponse{
		Credentials: encoded,
		Email:       email,
	})
}

func redeemAmpCode(ctx context.Context, client *http.Client, session ampOAuthSession, code string) (*oauth.OAuthCredentials, string, error) {
	var (
		httpReq *http.Request
		err     error
		usedAmp = strings.HasPrefix(code, ampAuthCodePrefix)
	)

	if usedAmp {
		body, _ := json.Marshal(map[string]any{
			"code":         code,
			"verifier":     session.CodeVerifier,
			"redirect_uri": session.RedirectURI,
		})
		httpReq, err = http.NewRequestWithContext(ctx, http.MethodPost, session.BaseURL+"/api/auth/cli-redeem", bytes.NewReader(body))
		if err != nil {
			return nil, "", err
		}
		httpReq.Header.Set("Content-Type", "application/json")
	} else {
		form := url.Values{}
		form.Set("grant_type", "authorization_code")
		form.Set("code", code)
		form.Set("code_verifier", session.CodeVerifier)
		form.Set("client_id", session.ClientID)
		httpReq, err = http.NewRequestWithContext(ctx, http.MethodPost, session.APIURL+"/user_management/authenticate", strings.NewReader(form.Encode()))
		if err != nil {
			return nil, "", err
		}
		httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	httpReq.Header.Set("User-Agent", amp.DefaultUserAgent(amp.DefaultCLIVersion))

	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, "", fmt.Errorf("amp OAuth token exchange request failed: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var parsed struct {
		AccessToken      string `json:"access_token"`
		RefreshToken     string `json:"refresh_token"`
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
		User             *struct {
			Email string `json:"email"`
		} `json:"user"`
	}
	_ = json.Unmarshal(body, &parsed)

	if resp.StatusCode != http.StatusOK || strings.TrimSpace(parsed.AccessToken) == "" || strings.TrimSpace(parsed.RefreshToken) == "" {
		errCode := strings.TrimSpace(parsed.Error)
		if errCode == "" {
			errCode = fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
		if desc := strings.TrimSpace(parsed.ErrorDescription); desc != "" {
			if len(desc) > 200 {
				desc = desc[:200]
			}
			return nil, "", fmt.Errorf("amp OAuth exchange failed (%s): %s", errCode, desc)
		}
		return nil, "", fmt.Errorf("amp OAuth exchange failed (%s)", errCode)
	}

	creds := &oauth.OAuthCredentials{
		AccessToken:  strings.TrimSpace(parsed.AccessToken),
		RefreshToken: strings.TrimSpace(parsed.RefreshToken),
		ClientID:     session.ClientID,
		TokenType:    "Bearer",
	}
	if exp, ok := amp.JWTExpiry(creds.AccessToken); ok {
		creds.ExpiresAt = exp
	} else {
		creds.ExpiresAt = time.Now().Add(5 * time.Minute)
	}

	// Best-effort completion report matching Amp CLI for direct WorkOS redemptions.
	if !usedAmp && session.CodeChallenge != "" {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		completeBody, _ := json.Marshal(map[string]string{"challenge": session.CodeChallenge})
		if creq, cerr := http.NewRequestWithContext(cctx, http.MethodPost, session.BaseURL+"/api/auth/cli-complete", bytes.NewReader(completeBody)); cerr == nil {
			creq.Header.Set("Authorization", "Bearer "+creds.AccessToken)
			creq.Header.Set("Content-Type", "application/json")
			creq.Header.Set("User-Agent", amp.DefaultUserAgent(amp.DefaultCLIVersion))
			if cresp, cerr := client.Do(creq); cerr == nil {
				_, _ = io.Copy(io.Discard, cresp.Body)
				_ = cresp.Body.Close()
			}
		}
		cancel()
	}

	email := ""
	if parsed.User != nil {
		email = strings.TrimSpace(parsed.User.Email)
	}
	return creds, email, nil
}

func requireChannelWriteScope(c *gin.Context) bool {
	if !scopes.UserHasScope(c.Request.Context(), scopes.ScopeWriteChannels) {
		JSONError(c, http.StatusForbidden, errors.New("insufficient permissions: write_channels required"))
		return false
	}
	return true
}
