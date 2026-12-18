package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/contexts"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/pkg/xcache"
	"github.com/looplj/axonhub/internal/scopes"
	"github.com/looplj/axonhub/llm/httpclient"
)

func withUserScopes(req *http.Request, userScopes ...scopes.ScopeSlug) *http.Request {
	raw := make([]string, len(userScopes))
	for i, s := range userScopes {
		raw[i] = string(s)
	}
	return req.WithContext(contexts.WithUser(req.Context(), &ent.User{Scopes: raw}))
}

func TestDevinPKCEChallenge_RFC7636Vector(t *testing.T) {
	const verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	require.Equal(t, "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM", devinPKCEChallenge(verifier))
}

func TestDevinAuthURLs_Parity(t *testing.T) {
	pkce := devinPKCE{Challenge: "ch", State: "st"}
	require.Equal(
		t,
		"https://app.devin.ai/auth/cli/continue?state=st&prompt=select_account&code_challenge=ch&code_challenge_method=S256&cli_pkce_marker=1",
		devinCLIAuthURL(pkce),
	)
	require.Equal(
		t,
		"https://auth.openai.com/api/accounts/authorize?client_id=oaiapp_x&redirect_uri=https%3A%2F%2Fauth.devin.ai%2Flogin%2Fcallback&scope=openid%20profile%20email%20resource.invoke%20chatgpt.tokens.use.obo%20offline_access&state=auth1-app.devin.ai.123e4567-e89b-12d3-a456-426614174000&response_type=code&resource=https%3A%2F%2Fapi.openai.com%2Fv1&force_reconsent=true&code_challenge=abc-_&code_challenge_method=S256&nonce=n0nce",
		devinOpenAIURL("oaiapp_x", "auth1-app.devin.ai.123e4567-e89b-12d3-a456-426614174000", "abc-_", "n0nce"),
	)
	require.Equal(
		t,
		"https://accounts.google.com/o/oauth2/v2/auth?client_id=g.apps.googleusercontent.com&redirect_uri=https%3A%2F%2Fauth.devin.ai%2Flogin%2Fcallback&scope=openid%20email%20profile&state=auth1-app.devin.ai.s&response_type=code&prompt=select_account&code_challenge=ch&code_challenge_method=S256",
		devinGoogleURL("g.apps.googleusercontent.com", "auth1-app.devin.ai.s", "ch"),
	)
}

func TestDevinParsePastedAndFormatToken(t *testing.T) {
	p, err := parseDevinPasted("  abc123_XYZ-9 ", "s")
	require.NoError(t, err)
	require.Equal(t, devinPasted{kind: devinPastedCode, value: "abc123_XYZ-9"}, p)

	p, err = parseDevinPasted("http://127.0.0.1:1/callback?code=ab%2Bc&state=s1", "s1")
	require.NoError(t, err)
	require.Equal(t, devinPasted{kind: devinPastedCode, value: "ab+c"}, p)

	_, err = parseDevinPasted("http://127.0.0.1:1/callback?code=ab&state=other", "s1")
	require.Error(t, err)

	_, err = parseDevinPasted("http://x/cb?error=access_denied", "s1")
	require.Error(t, err)

	p, err = parseDevinPasted("eyJhbGciOi.x.y", "s")
	require.NoError(t, err)
	require.Equal(t, devinPasted{kind: devinPastedToken, value: "eyJhbGciOi.x.y"}, p)
	require.Equal(t, "devin-session-token$eyJabc", formatDevinToken("eyJabc"))
	require.Equal(t, "devin-session-token$eyJabc", formatDevinToken("devin-session-token$eyJabc"))

	_, err = parseDevinPasted("", "s")
	require.Error(t, err)
	_, err = parseDevinPasted("hello world", "s")
	require.Error(t, err)
}

func TestDevinParseCallbackAndFindConnection(t *testing.T) {
	cb, err := parseDevinCallback("https://app.devin.ai/auth/callback?code=4%2F0Ab_x&scope=email&state=auth1-app.devin.ai.uuid-1")
	require.NoError(t, err)
	require.Equal(t, devinCallback{Code: "4/0Ab_x", State: "auth1-app.devin.ai.uuid-1", HasSt: true}, cb)

	_, err = parseDevinCallback("https://x/cb?error=access_denied&state=s")
	require.Error(t, err)

	var reply any
	require.NoError(t, json.Unmarshal([]byte(`{
		"connections": [
			{"id":"email","type":"email","client_id":null},
			{"id":"openai-devin","type":"openai","client_id":"oaiapp_y"},
			{"id":"google-devin","type":"google","client_id":"g1"}
		]
	}`), &reply))
	cid, id, ok := findDevinConnection(reply, "openai")
	require.True(t, ok)
	require.Equal(t, "oaiapp_y", cid)
	require.Equal(t, "openai-devin", id)
	_, _, ok = findDevinConnection(reply, "github")
	require.False(t, ok)
}

func TestDevinHandlers_PKCEStartAndExchange(t *testing.T) {
	gin.SetMode(gin.TestMode)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/auth/cli/token":
			require.Equal(t, http.MethodPost, r.Method)
			var body map[string]string
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			require.Equal(t, "auth-code-1", body["code"])
			require.NotEmpty(t, body["code_verifier"])
			_, _ = w.Write([]byte(`{"token":"eyJmock.jwt.token"}`))
		case "/v3/self":
			require.Equal(t, "Bearer devin-session-token$eyJmock.jwt.token", r.Header.Get("Authorization"))
			_, _ = w.Write([]byte(`{"user_id":"user-42","user_name":"alice","org_id":"org-0123456789abcdef0123456789abcdef"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	h := NewDevinHandlers(DevinHandlersParams{
		CacheConfig: xcache.Config{Mode: xcache.ModeMemory},
		HttpClient:  httpclient.NewHttpClient(),
	})
	h.apiBaseURL = srv.URL
	h.codeiumBaseURL = srv.URL

	r := gin.New()
	r.POST("/admin/devin/oauth/start", h.StartOAuth)
	r.POST("/admin/devin/oauth/exchange", h.Exchange)

	startW := httptest.NewRecorder()
	r.ServeHTTP(startW, withUserScopes(httptest.NewRequest(http.MethodPost, "/admin/devin/oauth/start", bytes.NewReader([]byte(`{}`))), scopes.ScopeWriteChannels))
	require.Equal(t, http.StatusOK, startW.Code)
	var startResp struct {
		SessionID string `json:"session_id"`
		AuthURL   string `json:"auth_url"`
	}
	require.NoError(t, json.Unmarshal(startW.Body.Bytes(), &startResp))
	require.NotEmpty(t, startResp.SessionID)
	require.Contains(t, startResp.AuthURL, "cli_pkce_marker=1")

	exBody, _ := json.Marshal(map[string]string{
		"session_id": startResp.SessionID,
		"input":      "auth-code-1",
	})
	exW := httptest.NewRecorder()
	r.ServeHTTP(exW, withUserScopes(httptest.NewRequest(http.MethodPost, "/admin/devin/oauth/exchange", bytes.NewReader(exBody)), scopes.ScopeWriteChannels))
	require.Equal(t, http.StatusOK, exW.Code)
	var exResp struct {
		Token    string `json:"token"`
		UserID   string `json:"user_id"`
		UserName string `json:"user_name"`
	}
	require.NoError(t, json.Unmarshal(exW.Body.Bytes(), &exResp))
	require.Equal(t, "devin-session-token$eyJmock.jwt.token", exResp.Token)
	require.Equal(t, "user-42", exResp.UserID)
	require.Equal(t, "alice", exResp.UserName)

	// Reusing the same session must fail because the entry was deleted after exchange.
	exW2 := httptest.NewRecorder()
	r.ServeHTTP(exW2, withUserScopes(httptest.NewRequest(http.MethodPost, "/admin/devin/oauth/exchange", bytes.NewReader(exBody)), scopes.ScopeWriteChannels))
	require.Equal(t, http.StatusBadRequest, exW2.Code)
}

func TestDevinHandlers_ScopeEnforcementAndGUIDParsing(t *testing.T) {
	// Channel ID parser accepts both integer IDs and Relay Channel GUIDs.
	id, err := parseDevinChannelID("42")
	require.NoError(t, err)
	require.Equal(t, 42, id)

	guidID, err := parseDevinChannelID("gid://axonhub/Channel/42")
	require.NoError(t, err)
	require.Equal(t, 42, guidID)

	_, err = parseDevinChannelID("0")
	require.Error(t, err)
	_, err = parseDevinChannelID("not-an-id")
	require.Error(t, err)
	_, err = parseDevinChannelID("gid://axonhub/User/42")
	require.Error(t, err)

	gin.SetMode(gin.TestMode)
	h := NewDevinHandlers(DevinHandlersParams{
		CacheConfig: xcache.Config{Mode: xcache.ModeMemory},
		HttpClient:  httpclient.NewHttpClient(),
	})
	r := gin.New()
	r.POST("/admin/devin/oauth/start", h.StartOAuth)
	r.POST("/admin/devin/oauth/exchange", h.Exchange)
	r.GET("/admin/devin/channels/:id/status", h.GetChannelStatus)
	r.POST("/admin/devin/channels/:id/pause", h.PauseChannel)

	// Read-only user is rejected on write endpoints.
	for _, tc := range []struct {
		method string
		path   string
		scope  scopes.ScopeSlug
	}{
		{http.MethodPost, "/admin/devin/oauth/start", scopes.ScopeReadChannels},
		{http.MethodPost, "/admin/devin/oauth/exchange", scopes.ScopeReadChannels},
		{http.MethodPost, "/admin/devin/channels/1/pause", scopes.ScopeReadChannels},
		{http.MethodGet, "/admin/devin/channels/1/status", scopes.ScopeReadAPIKeys},
	} {
		w := httptest.NewRecorder()
		req := withUserScopes(httptest.NewRequest(tc.method, tc.path, bytes.NewReader([]byte(`{}`))), tc.scope)
		r.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code, "%s %s should require proper channel scope", tc.method, tc.path)
	}
}
