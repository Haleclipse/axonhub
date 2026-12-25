// 职责: 提供 Amp CLI PKCE OAuth 流程的纯函数工具（PKCE verifier/challenge/state 生成、授权链接构造、回调链接或授权码解析）。
// 关联文件:
//   internal/server/api/amp.go
//   internal/server/api/amp_test.go
//   llm/transformer/amp/auth.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   授权链接参数顺序与含义严格对齐 Amp CLI (/auth/cli/authorize?challenge=...&port=...&redeem=amp&state=...)。
//   错误文本不得包含授权码、verifier 或令牌明文。

package api

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"strconv"
	"strings"
)

const (
	ampAuthCodePrefix = "amp-auth."
	ampMinLoopPort    = 40000
	ampLoopPortRange  = 20000
)

type ampPKCE struct {
	Verifier    string
	Challenge   string
	State       string
	Port        int
	RedirectURI string
}

func newAmpPKCE() (ampPKCE, error) {
	verifierBytes := make([]byte, 32)
	if _, err := rand.Read(verifierBytes); err != nil {
		return ampPKCE{}, fmt.Errorf("failed to generate PKCE verifier: %w", err)
	}
	stateBytes := make([]byte, 32)
	if _, err := rand.Read(stateBytes); err != nil {
		return ampPKCE{}, fmt.Errorf("failed to generate OAuth state: %w", err)
	}
	portOffset, err := rand.Int(rand.Reader, big.NewInt(ampLoopPortRange))
	if err != nil {
		return ampPKCE{}, fmt.Errorf("failed to generate callback port: %w", err)
	}
	port := ampMinLoopPort + int(portOffset.Int64())

	verifier := base64.RawURLEncoding.EncodeToString(verifierBytes)
	sum := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])
	state := base64.RawURLEncoding.EncodeToString(stateBytes)

	return ampPKCE{
		Verifier:    verifier,
		Challenge:   challenge,
		State:       state,
		Port:        port,
		RedirectURI: fmt.Sprintf("http://127.0.0.1:%d/callback", port),
	}, nil
}

func buildAmpAuthorizeURL(baseURL string, pkce ampPKCE, cliCodeRedemption bool) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	u, err := url.Parse(base + "/auth/cli/authorize")
	if err != nil {
		return ""
	}
	q := u.Query()
	q.Set("challenge", pkce.Challenge)
	q.Set("port", strconv.Itoa(pkce.Port))
	if cliCodeRedemption {
		q.Set("redeem", "amp")
	}
	q.Set("state", pkce.State)
	u.RawQuery = q.Encode()
	return u.String()
}

// parseAmpCallbackInput accepts either a full loopback callback URL (http://127.0.0.1:<port>/callback?code=...&state=...)
// or a pasted authorization code directly (e.g. amp-auth.* or WorkOS code).
func parseAmpCallbackInput(input, expectedState string) (string, error) {
	trimmed := strings.TrimSpace(strings.Trim(strings.TrimSpace(input), `"'`))
	if trimmed == "" {
		return "", errors.New("callback URL or authorization code is empty")
	}

	if strings.Contains(trimmed, "code=") || strings.Contains(trimmed, "error=") || strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		query := trimmed
		if parsed, err := url.Parse(trimmed); err == nil && parsed.RawQuery != "" {
			query = parsed.RawQuery
		} else if _, rest, ok := strings.Cut(trimmed, "?"); ok {
			query = rest
		}
		if before, _, ok := strings.Cut(query, "#"); ok {
			query = before
		}
		values, err := url.ParseQuery(query)
		if err != nil {
			return "", errors.New("failed to parse callback URL query parameters")
		}
		if errCode := strings.TrimSpace(values.Get("error")); errCode != "" {
			if errCode == "access_denied" {
				return "", errors.New("authorization was denied in the browser")
			}
			return "", errors.New("authorization returned an error; please retry login")
		}
		if st := strings.TrimSpace(values.Get("state")); st != "" && expectedState != "" && st != expectedState {
			return "", errors.New("callback state does not match the active OAuth session")
		}
		code := strings.TrimSpace(values.Get("code"))
		if code == "" {
			return "", errors.New("authorization code not found in callback URL")
		}
		return code, nil
	}

	if len(trimmed) <= 1024 && !strings.ContainsAny(trimmed, " \t\r\n/?#=") {
		return trimmed, nil
	}
	return "", errors.New("unrecognized input: paste the full callback URL or authorization code")
}
