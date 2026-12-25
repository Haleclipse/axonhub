// 职责: 验证 Amp PKCE OAuth 管理员接口的权限校验、oauth-config 获取、两种换票路径（cli-redeem 与 WorkOS）及防重放机制。
// 关联文件:
//   internal/server/api/amp.go
//   internal/server/api/amp_auth.go
// 遵循的 Rules:
//   .agents/rules/go-general.md

package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/contexts"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/pkg/xcache"
	"github.com/looplj/axonhub/internal/scopes"
	"github.com/looplj/axonhub/llm/httpclient"
)

func makeAmpTestJWT(exp time.Time) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	payload, _ := json.Marshal(map[string]any{"exp": exp.Unix(), "sub": "user_amp"})
	body := base64.RawURLEncoding.EncodeToString(payload)
	return hdr + "." + body + ".sig"
}

func withAmpScopes(req *http.Request, slugs ...scopes.ScopeSlug) *http.Request {
	s := make([]string, len(slugs))
	for i, slug := range slugs {
		s[i] = string(slug)
	}
	user := &ent.User{ID: 1, Scopes: s}
	return req.WithContext(contexts.WithUser(req.Context(), user))
}

func TestAmpHandlers_PKCEFlow_AmpRedeemAndWorkOS(t *testing.T) {
	gin.SetMode(gin.TestMode)

	accessJWT := makeAmpTestJWT(time.Now().Add(5 * time.Minute))
	var cliCompleteCalled bool

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/auth/oauth-config":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clientID":          "client_amp_test",
				"apiURL":            srv.URL,
				"cliCodeRedemption": true,
			})
		case "/api/auth/cli-redeem":
			var body map[string]string
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			require.Equal(t, "amp-auth.code123", body["code"])
			require.NotEmpty(t, body["verifier"])
			require.Contains(t, body["redirect_uri"], "http://127.0.0.1:")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  accessJWT,
				"refresh_token": "rt_amp_redeem",
				"user":          map[string]any{"email": "user@example.com"},
			})
		case "/user_management/authenticate":
			require.NoError(t, r.ParseForm())
			require.Equal(t, "authorization_code", r.Form.Get("grant_type"))
			require.Equal(t, "workos_code_456", r.Form.Get("code"))
			require.Equal(t, "client_amp_test", r.Form.Get("client_id"))
			require.NotEmpty(t, r.Form.Get("code_verifier"))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  accessJWT,
				"refresh_token": "rt_workos_redeem",
			})
		case "/api/auth/cli-complete":
			cliCompleteCalled = true
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	h := NewAmpHandlers(AmpHandlersParams{
		CacheConfig: xcache.Config{Mode: xcache.ModeMemory},
		HttpClient:  httpclient.NewHttpClient(),
	})

	router := gin.New()
	router.POST("/admin/amp/oauth/start", h.StartOAuth)
	router.POST("/admin/amp/oauth/exchange", h.Exchange)

	// 1. Scope enforcement: read_channels alone must fail with 403.
	wForbidden := httptest.NewRecorder()
	router.ServeHTTP(wForbidden, withAmpScopes(
		httptest.NewRequest(http.MethodPost, "/admin/amp/oauth/start", bytes.NewBufferString(`{}`)),
		scopes.ScopeReadChannels,
	))
	require.Equal(t, http.StatusForbidden, wForbidden.Code)

	// 2. Start + Exchange via amp-auth.* callback URL + replay rejection.
	startPayload, _ := json.Marshal(StartAmpOAuthRequest{BaseURL: srv.URL})
	wStart := httptest.NewRecorder()
	router.ServeHTTP(wStart, withAmpScopes(
		httptest.NewRequest(http.MethodPost, "/admin/amp/oauth/start", bytes.NewReader(startPayload)),
		scopes.ScopeWriteChannels,
	))
	require.Equal(t, http.StatusOK, wStart.Code)
	var startResp StartAmpOAuthResponse
	require.NoError(t, json.Unmarshal(wStart.Body.Bytes(), &startResp))
	require.NotEmpty(t, startResp.SessionID)
	parsedAuthURL, err := url.Parse(startResp.AuthURL)
	require.NoError(t, err)
	require.Equal(t, "/auth/cli/authorize", parsedAuthURL.Path)
	require.Equal(t, "amp", parsedAuthURL.Query().Get("redeem"))
	require.Equal(t, startResp.SessionID, parsedAuthURL.Query().Get("state"))
	require.NotEmpty(t, parsedAuthURL.Query().Get("challenge"))

	callbackURL := "http://127.0.0.1:" + parsedAuthURL.Query().Get("port") + "/callback?code=amp-auth.code123&state=" + url.QueryEscape(startResp.SessionID)
	exPayload, _ := json.Marshal(ExchangeAmpOAuthRequest{
		SessionID:   startResp.SessionID,
		CallbackURL: callbackURL,
	})
	wEx := httptest.NewRecorder()
	router.ServeHTTP(wEx, withAmpScopes(
		httptest.NewRequest(http.MethodPost, "/admin/amp/oauth/exchange", bytes.NewReader(exPayload)),
		scopes.ScopeWriteChannels,
	))
	require.Equal(t, http.StatusOK, wEx.Code)
	var exResp ExchangeAmpOAuthResponse
	require.NoError(t, json.Unmarshal(wEx.Body.Bytes(), &exResp))
	require.Contains(t, exResp.Credentials, `"refresh_token":"rt_amp_redeem"`)
	require.Equal(t, "user@example.com", exResp.Email)

	// Replay must fail because session was deleted after redemption.
	wReplay := httptest.NewRecorder()
	router.ServeHTTP(wReplay, withAmpScopes(
		httptest.NewRequest(http.MethodPost, "/admin/amp/oauth/exchange", bytes.NewReader(exPayload)),
		scopes.ScopeWriteChannels,
	))
	require.Equal(t, http.StatusBadRequest, wReplay.Code)

	// 3. Direct WorkOS code exchange + cli-complete notification.
	wStart2 := httptest.NewRecorder()
	router.ServeHTTP(wStart2, withAmpScopes(
		httptest.NewRequest(http.MethodPost, "/admin/amp/oauth/start", bytes.NewReader(startPayload)),
		scopes.ScopeWriteChannels,
	))
	require.Equal(t, http.StatusOK, wStart2.Code)
	var startResp2 StartAmpOAuthResponse
	require.NoError(t, json.Unmarshal(wStart2.Body.Bytes(), &startResp2))

	exPayload2, _ := json.Marshal(ExchangeAmpOAuthRequest{
		SessionID:   startResp2.SessionID,
		CallbackURL: "workos_code_456",
	})
	wEx2 := httptest.NewRecorder()
	router.ServeHTTP(wEx2, withAmpScopes(
		httptest.NewRequest(http.MethodPost, "/admin/amp/oauth/exchange", bytes.NewReader(exPayload2)),
		scopes.ScopeWriteChannels,
	))
	require.Equal(t, http.StatusOK, wEx2.Code)
	require.True(t, cliCompleteCalled)
	require.Contains(t, wEx2.Body.String(), "rt_workos_redeem")
}
