// 职责: 解析 Amp 凭证（OAuth JSON / secrets.json / 静态 API Key / 原始 Refresh Token），管理 5 分钟 WorkOS JWT 刷新与设备指纹头。
// 关联文件:
//   llm/transformer/amp/constants.go
//   llm/transformer/amp/client.go
//   llm/oauth/token_provider.go
//   internal/server/biz/channel_llm_amp.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   WorkOS refresh_token 为单次旋转令牌，每次刷新成功后必须立即触发 OnRefreshed 持久化新令牌对。
//   若持久化返回 oauth.CredentialConflictError，必须采纳并发胜出方的凭证，防止覆盖更新的旋转令牌。
//   严禁在日志或错误文本中输出 access_token、refresh_token 或原始凭证内容。

package amp

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/oauth"
)

const (
	// Refresh JWT when remaining TTL <= 120s (matching Amp CLI).
	tokenRefreshSkew = 120 * time.Second
	authHTTPTimeout  = 25 * time.Second
)

// OAuthConfig mirrors GET <baseURL>/api/auth/oauth-config.
type OAuthConfig struct {
	ClientID            string `json:"clientID"`
	APIURL              string `json:"apiURL"`
	DeviceLoginPath     string `json:"deviceLoginPath,omitempty"`
	CLICodeRedemption   bool   `json:"cliCodeRedemption"`
	CLIDeviceRedemption bool   `json:"cliDeviceRedemption"`
}

// FetchOAuthConfig retrieves WorkOS OAuth configuration from an Amp server.
func FetchOAuthConfig(ctx context.Context, httpClient *http.Client, baseURL, clientVersion string) (*OAuthConfig, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = DefaultBaseURL
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: authHTTPTimeout}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/auth/oauth-config", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", DefaultUserAgent(clientVersion))

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch amp oauth-config: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("amp oauth-config returned HTTP %d", resp.StatusCode)
	}

	var cfg OAuthConfig
	if err := json.Unmarshal(body, &cfg); err != nil {
		return nil, fmt.Errorf("decode amp oauth-config: %w", err)
	}
	if strings.TrimSpace(cfg.ClientID) == "" || strings.TrimSpace(cfg.APIURL) == "" {
		return nil, errors.New("amp oauth-config missing clientID or apiURL")
	}
	cfg.APIURL = strings.TrimRight(strings.TrimSpace(cfg.APIURL), "/")
	return &cfg, nil
}

// ParseCredentials parses any supported Amp credential input:
//   - AxonHub OAuthCredentials JSON ({"access_token":"...","refresh_token":"..."})
//   - Amp CLI secrets.json ({"apiKey@https://ampcode.com/":"...","oauth-refresh-token@https://ampcode.com/":"..."})
//   - Static Amp API key (sgamp_*)
//   - Raw WorkOS JWT (eyJ*.*.*)
//   - Raw WorkOS refresh token string
//
// It returns normalized OAuthCredentials and staticKey=true when the credential is a non-refreshable static API key.
func ParseCredentials(raw, baseURL string) (*oauth.OAuthCredentials, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, false, errors.New("amp credentials are empty")
	}

	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = DefaultBaseURL
	}

	if strings.HasPrefix(trimmed, "{") {
		// Try AxonHub standard OAuthCredentials JSON first.
		var rawMap map[string]any
		if err := json.Unmarshal([]byte(trimmed), &rawMap); err != nil {
			return nil, false, fmt.Errorf("invalid amp credentials JSON: %w", err)
		}

		// Detect Amp CLI secrets.json keys: "apiKey@https://ampcode.com/" & "oauth-refresh-token@https://ampcode.com/".
		secretAccess, secretRefresh := extractAmpSecretsJSON(rawMap, base)
		if secretAccess != "" || secretRefresh != "" {
			creds := &oauth.OAuthCredentials{
				AccessToken:  secretAccess,
				RefreshToken: secretRefresh,
				TokenType:    "Bearer",
			}
			if exp, ok := JWTExpiry(secretAccess); ok {
				creds.ExpiresAt = exp
			}
			isStatic := secretRefresh == "" && !IsJWT(secretAccess)
			return creds, isStatic, nil
		}

		// Standard OAuth JSON (access_token and/or refresh_token).
		var creds oauth.OAuthCredentials
		if err := json.Unmarshal([]byte(trimmed), &creds); err != nil {
			return nil, false, fmt.Errorf("invalid amp oauth JSON: %w", err)
		}
		creds.AccessToken = strings.TrimSpace(creds.AccessToken)
		creds.RefreshToken = strings.TrimSpace(creds.RefreshToken)
		creds.ClientID = strings.TrimSpace(creds.ClientID)
		if creds.TokenType == "" {
			creds.TokenType = "Bearer"
		}
		if creds.AccessToken == "" && creds.RefreshToken == "" {
			return nil, false, errors.New("amp credentials JSON must contain access_token or refresh_token")
		}
		if creds.ExpiresAt.IsZero() && creds.AccessToken != "" {
			if exp, ok := JWTExpiry(creds.AccessToken); ok {
				creds.ExpiresAt = exp
			}
		}
		isStatic := creds.RefreshToken == "" && !IsJWT(creds.AccessToken)
		return &creds, isStatic, nil
	}

	// Static Amp API key (sgamp_*)
	if strings.HasPrefix(trimmed, "sgamp_") {
		return &oauth.OAuthCredentials{
			AccessToken: trimmed,
			TokenType:   "Bearer",
		}, true, nil
	}

	// Raw JWT access token without refresh token
	if IsJWT(trimmed) {
		creds := &oauth.OAuthCredentials{
			AccessToken: trimmed,
			TokenType:   "Bearer",
		}
		if exp, ok := JWTExpiry(trimmed); ok {
			creds.ExpiresAt = exp
		}
		return creds, false, nil
	}

	// Raw WorkOS refresh token pasted directly by operator
	return &oauth.OAuthCredentials{
		RefreshToken: trimmed,
		TokenType:    "Bearer",
	}, false, nil
}

func extractAmpSecretsJSON(rawMap map[string]any, baseURL string) (accessToken, refreshToken string) {
	urlKey := strings.TrimRight(baseURL, "/") + "/"
	getStr := func(key string) string {
		if v, ok := rawMap[key].(string); ok {
			return strings.TrimSpace(v)
		}
		return ""
	}
	accessToken = getStr("apiKey@" + urlKey)
	refreshToken = getStr("oauth-refresh-token@" + urlKey)
	if accessToken != "" || refreshToken != "" {
		return accessToken, refreshToken
	}
	// Fallback: match any apiKey@* / oauth-refresh-token@* key in secrets.json.
	for k, v := range rawMap {
		sv, ok := v.(string)
		if !ok {
			continue
		}
		sv = strings.TrimSpace(sv)
		if sv == "" {
			continue
		}
		if accessToken == "" && strings.HasPrefix(k, "apiKey@") {
			accessToken = sv
		} else if refreshToken == "" && strings.HasPrefix(k, "oauth-refresh-token@") {
			refreshToken = sv
		}
	}
	return accessToken, refreshToken
}

// TokenProviderParams configures an Amp TokenProvider.
type TokenProviderParams struct {
	BaseURL       string
	ClientVersion string
	Hostname      string
	Credentials   *oauth.OAuthCredentials
	StaticKey     bool
	HTTPClient    *httpclient.HttpClient
	OnRefreshed   func(ctx context.Context, refreshed *oauth.OAuthCredentials) error
}

// TokenProvider manages Amp OAuth/API-key authentication, automatic WorkOS JWT refresh,
// atomic rotated-token persistence, and consistent X-Amp-* device headers.
type TokenProvider struct {
	mu                sync.Mutex
	baseURL           string
	clientVersion     string
	httpClient        *http.Client
	staticKey         bool
	creds             *oauth.OAuthCredentials
	oauthCfg          *OAuthConfig
	installationID    string
	deviceFingerprint string
	onRefreshed       func(ctx context.Context, refreshed *oauth.OAuthCredentials) error
}

// NewTokenProvider constructs an Amp TokenProvider.
func NewTokenProvider(params TokenProviderParams) (*TokenProvider, error) {
	if params.Credentials == nil {
		return nil, errors.New("amp credentials are required")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(params.BaseURL), "/")
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	clientVersion := strings.TrimSpace(params.ClientVersion)
	if clientVersion == "" {
		clientVersion = DefaultCLIVersion
	}
	hostname := strings.TrimSpace(params.Hostname)
	if hostname == "" {
		hostname = DefaultHostname
	}

	var nativeClient *http.Client
	if params.HTTPClient != nil {
		nativeClient = params.HTTPClient.GetNativeClient()
	}
	if nativeClient == nil {
		nativeClient = &http.Client{Timeout: 60 * time.Second}
	}

	credsCopy := *params.Credentials
	if credsCopy.ExpiresAt.IsZero() && credsCopy.AccessToken != "" {
		if exp, ok := JWTExpiry(credsCopy.AccessToken); ok {
			credsCopy.ExpiresAt = exp
		}
	}

	seed := hostname + "|" + baseURL
	if credsCopy.ClientID != "" {
		seed += "|" + credsCopy.ClientID
	}

	return &TokenProvider{
		baseURL:           baseURL,
		clientVersion:     clientVersion,
		httpClient:        nativeClient,
		staticKey:         params.StaticKey,
		creds:             &credsCopy,
		installationID:    deterministicUUID(seed),
		deviceFingerprint: computeDeviceFingerprint(hostname),
		onRefreshed:       params.OnRefreshed,
	}, nil
}

func (p *TokenProvider) BaseURL() string           { return p.baseURL }
func (p *TokenProvider) ClientVersion() string     { return p.clientVersion }
func (p *TokenProvider) UserAgent() string         { return DefaultUserAgent(p.clientVersion) }
func (p *TokenProvider) InstallationID() string    { return p.installationID }
func (p *TokenProvider) DeviceFingerprint() string { return p.deviceFingerprint }

// Get implements oauth.TokenGetter and returns fresh credentials, refreshing if expired/expiring.
func (p *TokenProvider) Get(ctx context.Context) (*oauth.OAuthCredentials, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.staticKey {
		cp := *p.creds
		return &cp, nil
	}

	if p.creds.AccessToken != "" {
		if !IsJWT(p.creds.AccessToken) && p.creds.RefreshToken == "" {
			cp := *p.creds
			return &cp, nil
		}
		exp := p.creds.ExpiresAt
		if exp.IsZero() {
			if parsed, ok := JWTExpiry(p.creds.AccessToken); ok {
				exp = parsed
				p.creds.ExpiresAt = parsed
			}
		}
		if !exp.IsZero() && time.Until(exp) > tokenRefreshSkew {
			cp := *p.creds
			return &cp, nil
		}
	}

	if p.creds.RefreshToken == "" {
		if p.creds.AccessToken != "" {
			cp := *p.creds
			return &cp, nil
		}
		return nil, errors.New("amp access token expired and no refresh token available")
	}

	if err := p.refreshLocked(ctx); err != nil {
		return nil, err
	}
	cp := *p.creds
	return &cp, nil
}

// GetToken returns a valid Bearer access token string.
func (p *TokenProvider) GetToken(ctx context.Context) (string, error) {
	creds, err := p.Get(ctx)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(creds.AccessToken) == "" {
		return "", errors.New("amp access token is empty")
	}
	return creds.AccessToken, nil
}

// ForceRefresh unconditionally rotates the OAuth token (used on HTTP 401 retry).
func (p *TokenProvider) ForceRefresh(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.staticKey || p.creds.RefreshToken == "" {
		return "", errors.New("cannot refresh amp token: no refresh token configured")
	}
	if err := p.refreshLocked(ctx); err != nil {
		return "", err
	}
	return p.creds.AccessToken, nil
}

func (p *TokenProvider) refreshLocked(ctx context.Context) error {
	if p.oauthCfg == nil {
		cfg, err := FetchOAuthConfig(ctx, p.httpClient, p.baseURL, p.clientVersion)
		if err != nil {
			return err
		}
		p.oauthCfg = cfg
	}

	clientID := p.oauthCfg.ClientID
	if p.creds.ClientID != "" {
		clientID = p.creds.ClientID
	}

	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", p.creds.RefreshToken)
	form.Set("client_id", clientID)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.oauthCfg.APIURL+"/user_management/authenticate", strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", p.UserAgent())

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("amp oauth refresh request failed: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var parsed struct {
		AccessToken      string `json:"access_token"`
		RefreshToken     string `json:"refresh_token"`
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
	}
	_ = json.Unmarshal(body, &parsed)

	if resp.StatusCode != http.StatusOK || parsed.AccessToken == "" || parsed.RefreshToken == "" {
		errCode := parsed.Error
		if errCode == "" {
			errCode = fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
		if parsed.ErrorDescription != "" {
			return fmt.Errorf("amp oauth refresh failed (%s): %s", errCode, parsed.ErrorDescription)
		}
		return fmt.Errorf("amp oauth refresh failed (%s)", errCode)
	}

	refreshed := &oauth.OAuthCredentials{
		AccessToken:  parsed.AccessToken,
		RefreshToken: parsed.RefreshToken,
		ClientID:     clientID,
		TokenType:    "Bearer",
	}
	if exp, ok := JWTExpiry(parsed.AccessToken); ok {
		refreshed.ExpiresAt = exp
	} else {
		refreshed.ExpiresAt = time.Now().Add(5 * time.Minute)
	}

	p.creds = refreshed

	if p.onRefreshed != nil {
		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := p.onRefreshed(persistCtx, refreshed); err != nil {
			var conflictErr *oauth.CredentialConflictError
			if errors.As(err, &conflictErr) && conflictErr.Credentials != nil {
				cp := *conflictErr.Credentials
				p.creds = &cp
			}
			// Do not fail the active request if DB persistence hits transient contention;
			// in-memory credentials are already rotated.
		}
	}

	return nil
}

// ApplyAmpHeaders sets Amp CLI telemetry/version headers on outbound HTTP and WebSocket requests.
func (p *TokenProvider) ApplyAmpHeaders(h http.Header, executeMode bool) {
	if h == nil {
		return
	}
	h.Set("X-Amp-Client-Version", p.clientVersion)
	h.Set("X-Amp-Client-Type", "cli")
	h.Set("X-Amp-Client-Application", "CLI")
	h.Set("X-Amp-Client-Bundle", "cli")
	if p.installationID != "" {
		h.Set("X-Amp-Installation-Id", p.installationID)
	}
	if p.deviceFingerprint != "" {
		h.Set("X-Amp-Device-Fingerprint", p.deviceFingerprint)
	}
	if executeMode {
		h.Set("X-Amp-Execute-Mode", "true")
	}
}

// IsJWT reports whether token has a three-segment JWT shape.
func IsJWT(tok string) bool {
	parts := strings.Split(tok, ".")
	return len(parts) == 3 && parts[0] != "" && parts[1] != "" && parts[2] != ""
}

// JWTExpiry extracts the exp claim from a JWT access token.
func JWTExpiry(tok string) (time.Time, bool) {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp <= 0 {
		return time.Time{}, false
	}
	return time.Unix(claims.Exp, 0), true
}

func computeDeviceFingerprint(hostname string) string {
	raw := fmt.Sprintf("v1|%s|%s|%s", DefaultOS, DefaultCPUArch, hostname)
	sum := sha256.Sum256([]byte(raw))
	return "v1:fp_" + hex.EncodeToString(sum[:])
}

func deterministicUUID(seed string) string {
	return uuid.NewSHA1(uuid.NameSpaceDNS, []byte("axonhub.amp."+seed)).String()
}
