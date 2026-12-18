// 职责: 实现 Devin CLI PKCE 与 ChatGPT 关联 OAuth 所需的纯函数（PKCE 参数生成、授权链接拼装、回调/令牌解析、RFC 3986 编码）。
// 关联文件:
//   internal/server/api/devin.go
//   internal/server/api/devin_test.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   参数顺序与编码（%20 而非 +）严格对齐 cpr-devin 0.8.32/src/devin_auth.rs 与 src/chatgpt_link.rs。
//   错误文本仅返回固定提示或截断的错误码，不得包含令牌、授权码或 verifier。

package api

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/google/uuid"
)

const (
	devinAppBaseURL      = "https://app.devin.ai"
	devinAPIBaseURL      = "https://api.devin.ai"
	devinWebCallbackURL  = "https://auth.devin.ai/login/callback"
	devinWebStatePrefix  = "auth1-app.devin.ai."
	devinTokenPrefix     = "devin-session-token$"
	devinOpenAIAuthURL   = "https://auth.openai.com/api/accounts/authorize"
	devinOpenAIScope     = "openid profile email resource.invoke chatgpt.tokens.use.obo offline_access"
	devinGoogleAuthURL   = "https://accounts.google.com/o/oauth2/v2/auth"
	devinGoogleScope     = "openid email profile"
	devinFallbackOAIID   = "oaiapp_sM97PAyWJkKnotfQdh08eh7O"
	devinFallbackOAIConn = "openai-devin"
	devinFallbackGID     = "686954959906-ta39pvm0f0hmc71nbou45j6c0liulmfe.apps.googleusercontent.com"
	devinFallbackGConn   = "google-devin"
)

type devinPKCE struct {
	Verifier  string
	Challenge string
	State     string
}

func newDevinPKCE() (devinPKCE, error) {
	verifierBytes := make([]byte, 64)
	if _, err := rand.Read(verifierBytes); err != nil {
		return devinPKCE{}, fmt.Errorf("failed to generate random verifier: %w", err)
	}
	stateBytes := make([]byte, 16)
	if _, err := rand.Read(stateBytes); err != nil {
		return devinPKCE{}, fmt.Errorf("failed to generate random state: %w", err)
	}
	verifier := base64.RawURLEncoding.EncodeToString(verifierBytes)
	challenge := devinPKCEChallenge(verifier)
	return devinPKCE{
		Verifier:  verifier,
		Challenge: challenge,
		State:     hex.EncodeToString(stateBytes),
	}, nil
}

func devinPKCEChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func devinCLIAuthURL(pkce devinPKCE) string {
	return fmt.Sprintf(
		"%s/auth/cli/continue?state=%s&prompt=select_account&code_challenge=%s&code_challenge_method=S256&cli_pkce_marker=1",
		devinAppBaseURL, pkce.State, pkce.Challenge,
	)
}

func devinNewWebState() (state, csrf string, err error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return "", "", err
	}
	csrf = id.String()
	return devinWebStatePrefix + csrf, csrf, nil
}

type devinQueryPair struct {
	key   string
	value string
}

func devinEncodeRFC3986(value string) string {
	var b strings.Builder
	b.Grow(len(value))
	const hexDigits = "0123456789ABCDEF"
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
		}
	}
	return b.String()
}

func devinBuildURL(base string, pairs []devinQueryPair) string {
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = p.key + "=" + devinEncodeRFC3986(p.value)
	}
	return base + "?" + strings.Join(parts, "&")
}

func devinOpenAIURL(clientID, state, codeChallenge, nonce string) string {
	return devinBuildURL(devinOpenAIAuthURL, []devinQueryPair{
		{"client_id", clientID},
		{"redirect_uri", devinWebCallbackURL},
		{"scope", devinOpenAIScope},
		{"state", state},
		{"response_type", "code"},
		{"resource", "https://api.openai.com/v1"},
		{"force_reconsent", "true"},
		{"code_challenge", codeChallenge},
		{"code_challenge_method", "S256"},
		{"nonce", nonce},
	})
}

func devinGoogleURL(clientID, state, codeChallenge string) string {
	return devinBuildURL(devinGoogleAuthURL, []devinQueryPair{
		{"client_id", clientID},
		{"redirect_uri", devinWebCallbackURL},
		{"scope", devinGoogleScope},
		{"state", state},
		{"response_type", "code"},
		{"prompt", "select_account"},
		{"code_challenge", codeChallenge},
		{"code_challenge_method", "S256"},
	})
}

func formatDevinToken(raw string) string {
	token := strings.TrimSpace(raw)
	if strings.HasPrefix(token, devinTokenPrefix) {
		return token
	}
	if strings.HasPrefix(token, "eyJ") {
		return devinTokenPrefix + token
	}
	return token
}

type devinPastedKind int

const (
	devinPastedCode devinPastedKind = iota + 1
	devinPastedToken
)

type devinPasted struct {
	kind  devinPastedKind
	value string
}

func parseDevinPasted(input, expectedState string) (devinPasted, error) {
	trimmed := strings.TrimSpace(strings.Trim(strings.TrimSpace(input), `"'`))
	if trimmed == "" {
		return devinPasted{}, errors.New("pasted input is empty")
	}
	if strings.HasPrefix(trimmed, devinTokenPrefix) || strings.HasPrefix(trimmed, "eyJ") {
		return devinPasted{kind: devinPastedToken, value: trimmed}, nil
	}
	if strings.Contains(trimmed, "code=") || strings.Contains(trimmed, "error=") {
		query := trimmed
		if _, rest, ok := strings.Cut(trimmed, "?"); ok {
			query = rest
		}
		if before, _, ok := strings.Cut(query, "#"); ok {
			query = before
		}
		var (
			code     string
			hasCode  bool
			state    string
			hasState bool
		)
		for _, pair := range strings.Split(query, "&") {
			name, val, _ := strings.Cut(pair, "=")
			switch name {
			case "code":
				decoded, err := url.QueryUnescape(val)
				if err != nil {
					decoded = val
				}
				code = decoded
				hasCode = true
			case "state":
				decoded, err := url.QueryUnescape(val)
				if err != nil {
					decoded = val
				}
				state = decoded
				hasState = true
			case "error":
				return devinPasted{}, errors.New("authorization returned an error; please retry login")
			}
		}
		if hasState && state != expectedState {
			return devinPasted{}, errors.New("authorization code does not belong to the active login session")
		}
		if hasCode && code != "" {
			return devinPasted{kind: devinPastedCode, value: code}, nil
		}
		return devinPasted{}, errors.New("authorization code not found in pasted URL")
	}
	if len(trimmed) <= 512 && !strings.ContainsAny(trimmed, " \t\r\n/?#=") {
		return devinPasted{kind: devinPastedCode, value: trimmed}, nil
	}
	return devinPasted{}, errors.New("unrecognized input: paste the authorization code or callback URL")
}

type devinCallback struct {
	Code  string
	State string
	HasSt bool
}

func parseDevinCallback(input string) (devinCallback, error) {
	trimmed := strings.TrimSpace(strings.Trim(strings.TrimSpace(input), `"'`))
	if trimmed == "" {
		return devinCallback{}, errors.New("pasted callback URL is empty")
	}
	query := trimmed
	if _, rest, ok := strings.Cut(trimmed, "?"); ok {
		query = rest
	}
	if before, _, ok := strings.Cut(query, "#"); ok {
		query = before
	}
	var (
		code    string
		state   string
		hasSt   bool
		errCode string
	)
	for _, pair := range strings.Split(query, "&") {
		name, val, _ := strings.Cut(pair, "=")
		decoded, err := url.QueryUnescape(val)
		if err != nil {
			decoded = val
		}
		switch name {
		case "code":
			code = decoded
		case "state":
			state = decoded
			hasSt = true
		case "error":
			errCode = decoded
		}
	}
	if errCode != "" {
		if errCode == "access_denied" {
			return devinCallback{}, errors.New("authorization was denied")
		}
		if len(errCode) > 80 {
			errCode = errCode[:80]
		}
		return devinCallback{}, fmt.Errorf("authorization returned error: %s", errCode)
	}
	if code == "" || len(code) > 2048 {
		return devinCallback{}, errors.New("callback URL is missing a valid code parameter")
	}
	return devinCallback{Code: code, State: state, HasSt: hasSt}, nil
}

func findDevinConnection(value any, kind string) (clientID, connectionID string, ok bool) {
	switch v := value.(type) {
	case map[string]any:
		t, _ := v["type"].(string)
		cid, _ := v["client_id"].(string)
		id, _ := v["id"].(string)
		if t == kind && cid != "" && id != "" {
			return cid, id, true
		}
		for _, child := range v {
			if c, i, found := findDevinConnection(child, kind); found {
				return c, i, true
			}
		}
	case []any:
		for _, item := range v {
			if c, i, found := findDevinConnection(item, kind); found {
				return c, i, true
			}
		}
	}
	return "", "", false
}

func validDevinOrgID(id string) bool {
	if len(id) != 36 || !strings.HasPrefix(id, "org-") {
		return false
	}
	for i := 4; i < len(id); i++ {
		b := id[i]
		if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
			return false
		}
	}
	return true
}
