package provider_quota

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm/httpclient"
)

func TestValidDevinOrgID(t *testing.T) {
	require.True(t, validDevinOrgID("org-0123456789abcdef0123456789abcdef"))
	require.False(t, validDevinOrgID("org-0123456789ABCDEF0123456789abcdef"))
	require.False(t, validDevinOrgID("org-../../x"))
	require.False(t, validDevinOrgID("org-short"))
	require.False(t, validDevinOrgID(""))
}

func TestDevinQuotaChecker_SupportsChannel(t *testing.T) {
	checker := NewDevinQuotaChecker(httpclient.NewHttpClient())

	require.False(t, checker.SupportsChannel(nil))
	require.False(t, checker.SupportsChannel(&ent.Channel{Type: channel.TypeOpenai, Credentials: objects.ChannelCredentials{APIKey: "tok"}}))
	require.False(t, checker.SupportsChannel(&ent.Channel{Type: channel.TypeDevin}))
	require.True(t, checker.SupportsChannel(&ent.Channel{
		Type:        channel.TypeDevin,
		Credentials: objects.ChannelCredentials{APIKey: "devin-session-token$eyJ.test"},
	}))
}

func TestDevinQuotaChecker_CheckQuotaAndCache(t *testing.T) {
	const (
		orgID = "org-0123456789abcdef0123456789abcdef"
		token = "devin-session-token$cache-test-token"
	)
	evictDevinOrgID(token)
	t.Cleanup(func() { evictDevinOrgID(token) })

	futureWeekly := time.Now().Add(72 * time.Hour).UTC().Truncate(time.Second).Format(time.RFC3339)
	futureDaily := time.Now().Add(6 * time.Hour).UTC().Truncate(time.Second).Format(time.RFC3339)

	var selfCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "Bearer "+token, r.Header.Get("Authorization"))
		switch r.URL.Path {
		case "/v3/self":
			selfCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"org_id":"` + orgID + `","email":"secret@example.com"}`))
		case "/" + orgID + "/billing/quota/usage":
			require.Equal(t, orgID, r.Header.Get("x-cog-org-id"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"weekly_percentage": 42.5,
				"weekly_reset_at": "` + futureWeekly + `",
				"daily_percentage": 85,
				"daily_reset_at": "` + futureDaily + `",
				"hide_daily_quota": false,
				"overage_balance": 12.5
			}`))
		case "/" + orgID + "/billing/quota/my-on-demand-usage":
			require.Equal(t, orgID, r.Header.Get("x-cog-org-id"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"on_demand_total_dollars": 3.75,
				"cycle_start": "2026-12-01T00:00:00Z",
				"cycle_end": "2027-01-01T00:00:00Z"
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	checker := &DevinQuotaChecker{
		httpClient: httpclient.NewHttpClient(),
		apiBaseURL: srv.URL,
	}
	ch := &ent.Channel{
		Type:        channel.TypeDevin,
		Credentials: objects.ChannelCredentials{APIKey: token},
	}

	got, err := checker.CheckQuota(context.Background(), ch)
	require.NoError(t, err)
	require.Equal(t, "devin", got.ProviderType)
	require.Equal(t, "warning", got.Status)
	require.True(t, got.Ready)
	require.Len(t, got.Limits, 2)
	require.Equal(t, QuotaWindowWeekly, got.Limits[0].Window)
	require.InDelta(t, 0.425, got.Limits[0].UsageRatio, 1e-9)
	require.Equal(t, QuotaWindowDaily, got.Limits[1].Window)
	require.InDelta(t, 0.85, got.Limits[1].UsageRatio, 1e-9)

	// Sensitive identity fields must not be leaked into persisted RawData.
	require.NotContains(t, got.RawData, "org_id")
	require.NotContains(t, got.RawData, "email")
	require.Equal(t, 42.5, got.RawData["weekly_percentage"])
	require.Equal(t, 85.0, got.RawData["daily_percentage"])
	require.Equal(t, 12.5, got.RawData["overage_balance"])
	require.Equal(t, 3.75, got.RawData["on_demand_spent"])
	require.Equal(t, "2026-12-01T00:00:00Z", got.RawData["cycle_start"])
	require.Equal(t, "2027-01-01T00:00:00Z", got.RawData["cycle_end"])

	// Second call must reuse cached org_id.
	_, err = checker.CheckQuota(context.Background(), ch)
	require.NoError(t, err)
	require.Equal(t, int32(1), selfCalls.Load())
}

func TestDevinQuotaChecker_HideDailyAndOptionalOnDemandFailure(t *testing.T) {
	const (
		orgID = "org-abcdef0123456789abcdef0123456789"
		token = "devin-session-token$hide-daily-token"
	)
	evictDevinOrgID(token)
	t.Cleanup(func() { evictDevinOrgID(token) })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/self":
			_, _ = w.Write([]byte(`{"org_id":"` + orgID + `"}`))
		case "/" + orgID + "/billing/quota/usage":
			_, _ = w.Write([]byte(`{
				"weekly_percentage": 15,
				"daily_percentage": 100,
				"hide_daily_quota": true
			}`))
		case "/" + orgID + "/billing/quota/my-on-demand-usage":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	checker := &DevinQuotaChecker{httpClient: httpclient.NewHttpClient(), apiBaseURL: srv.URL}
	got, err := checker.CheckQuota(context.Background(), &ent.Channel{
		Type:        channel.TypeDevin,
		Credentials: objects.ChannelCredentials{APIKey: token},
	})
	require.NoError(t, err)
	require.Equal(t, "available", got.Status)
	require.Len(t, got.Limits, 1)
	require.Equal(t, QuotaWindowWeekly, got.Limits[0].Window)
	require.Equal(t, true, got.RawData["hide_daily"])
	require.NotContains(t, got.RawData, "on_demand_spent")
}

func TestDevinQuotaChecker_UnauthorizedEvictsOrgCacheAndReturnsInvalidCreds(t *testing.T) {
	const (
		orgID = "org-11111111111111111111111111111111"
		token = "devin-session-token$unauth-token"
	)
	evictDevinOrgID(token)
	t.Cleanup(func() { evictDevinOrgID(token) })

	var selfCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/self":
			selfCalls.Add(1)
			_, _ = w.Write([]byte(`{"org_id":"` + orgID + `"}`))
		case "/" + orgID + "/billing/quota/usage":
			w.WriteHeader(http.StatusUnauthorized)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	checker := &DevinQuotaChecker{httpClient: httpclient.NewHttpClient(), apiBaseURL: srv.URL}
	ch := &ent.Channel{
		Type:        channel.TypeDevin,
		Credentials: objects.ChannelCredentials{APIKey: token},
	}

	_, err := checker.CheckQuota(context.Background(), ch)
	require.ErrorIs(t, err, ErrInvalidCredentials)

	// Cache was evicted on 401 so /v3/self is queried again.
	_, err = checker.CheckQuota(context.Background(), ch)
	require.ErrorIs(t, err, ErrInvalidCredentials)
	require.Equal(t, int32(2), selfCalls.Load())
}

func TestDevinQuotaChecker_StrictCapsExhaustionWhileLenientExhausts(t *testing.T) {
	const (
		orgID = "org-22222222222222222222222222222222"
		token = "devin-session-token$strict-cap-token"
	)
	evictDevinOrgID(token)
	t.Cleanup(func() { evictDevinOrgID(token) })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/self":
			_, _ = w.Write([]byte(`{"org_id":"` + orgID + `"}`))
		case "/" + orgID + "/billing/quota/usage":
			_, _ = w.Write([]byte(`{
				"weekly_percentage": 100,
				"daily_percentage": 100,
				"hide_daily_quota": false
			}`))
		case "/" + orgID + "/billing/quota/my-on-demand-usage":
			w.WriteHeader(http.StatusNotFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	checker := &DevinQuotaChecker{httpClient: httpclient.NewHttpClient(), apiBaseURL: srv.URL}

	// Default (strict) mode keeps ChatGPT-plan channel routable even at 100% Devin credits usage.
	strictCh := &ent.Channel{
		Type:        channel.TypeDevin,
		Credentials: objects.ChannelCredentials{APIKey: token},
	}
	gotStrict, err := checker.CheckQuota(context.Background(), strictCh)
	require.NoError(t, err)
	require.Equal(t, "warning", gotStrict.Status)
	require.True(t, gotStrict.Ready)
	require.Len(t, gotStrict.Limits, 2)
	require.InDelta(t, devinStrictPlanUsageCap, gotStrict.Limits[0].UsageRatio, 1e-9)
	require.InDelta(t, devinStrictPlanUsageCap, gotStrict.Limits[1].UsageRatio, 1e-9)
	require.Equal(t, 100.0, gotStrict.RawData["weekly_percentage"])
	require.Equal(t, 100.0, gotStrict.RawData["daily_percentage"])

	// Lenient mode marks 100% Devin credits usage as exhausted.
	lenientCh := &ent.Channel{
		Type:        channel.TypeDevin,
		Credentials: objects.ChannelCredentials{APIKey: token},
		Settings: &objects.ChannelSettings{
			Devin: &objects.ChannelDevinSettings{FallbackMode: "lenient"},
		},
	}
	gotLenient, err := checker.CheckQuota(context.Background(), lenientCh)
	require.NoError(t, err)
	require.Equal(t, "exhausted", gotLenient.Status)
	require.False(t, gotLenient.Ready)
	require.InDelta(t, 1.0, gotLenient.Limits[0].UsageRatio, 1e-9)
}
