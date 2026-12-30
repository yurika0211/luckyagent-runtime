package credentials

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

const mapFixtureKey = "SANDBOX-TENCENT-654321-FIXTURE"

type mapTransportFunc func(*http.Request) (*http.Response, error)

func (f mapTransportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func mapFixture(t *testing.T) (*Store, PluginGrant, Action) {
	t.Helper()
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	ctx := context.Background()
	if err := s.ImportTencentMapKey(ctx, "maps-fixture", []byte(mapFixtureKey)); err != nil {
		t.Fatal(err)
	}
	if err := s.ImportTencentMapKey(ctx, "maps-fixture", []byte("SECOND-KEY-TEST-REJECTED")); err == nil {
		t.Fatal("replaced an existing record")
	}
	g := PluginGrant{Trusted: true, Name: TencentMapPlugin, Service: TencentMapPlugin, Scope: TencentMapScope,
		Version: "0.2.0", Digest: "fixture-bundle", Installed: "fixture-install", Permission: TencentMapPermission, Purpose: tencentMapPurpose, Field: "api_key"}.ForPrincipal("owner-a")
	if err := s.BindPlugin(ctx, g, "maps-fixture"); err != nil {
		t.Fatal(err)
	}
	g, err = s.PinPlugin(ctx, g)
	if err != nil {
		t.Fatal(err)
	}
	action, err := s.PinAction(ctx, Action{Principal: "owner-a", Session: "session-incarnation-a", Caller: "ws/tencent-map",
		Operation: "tmap_geocode", Scope: TencentMapScope, Plugin: &g, Parameters: map[string]any{"address": "模拟地址", "region": "北京"}})
	if err != nil {
		t.Fatal(err)
	}
	return s, g, action
}

func TestTencentMapRoutes(t *testing.T) {
	tests := []struct{ op, input, path, key, value string }{
		{"tmap_geocode", "{ \"address\":\"野餐 A&B\" }", "/ws/geocoder/v1/", "address", "野餐 A&B"},
		{"tmap_reverse_geocode", "{ \"location\":\"39.9,116.3\", \"getPoi\":true, \"poiOptions\":\"radius=500\" }", "/ws/geocoder/v1/", "get_poi", "1"},
		{"tmap_search", "{ \"keyword\":\"公园\", \"nearby\":{\"location\":\"39.9,116.3\",\"radius\":500} }", "/ws/place/v1/search", "boundary", "nearby(39.9,116.3,500)"},
		{"tmap_suggest", "{ \"keyword\":\"公园\", \"region\":\"北京\", \"regionFix\":true }", "/ws/place/v1/suggestion", "region_fix", "1"},
		{"tmap_place_detail", "{ \"id\":\"poi-456\" }", "/ws/place/v1/detail", "id", "poi-456"},
		{"tmap_direction", "{ \"mode\":\"transit\", \"from\":\"39.91,116.3\", \"to\":\"39.92,116.4\" }", "/ws/direction/v1/transit/", "from", "39.91,116.3"},
		{"tmap_distance", "{ \"from\":[\"39.91,116.3\"], \"to\":[\"39.92,116.4\"] }", "/ws/distance/v1/matrix", "to", "39.92,116.4"},
		{"tmap_ip_location", "{ \"ip\":\"1.1.1.1\" }", "/ws/location/v1/ip", "ip", "1.1.1.1"},
		{"tmap_district", "{}", "/ws/district/v1/list", "output", "json"},
		{"tmap_district", "{ \"action\":\"children\", \"id\":\"110000\" }", "/ws/district/v1/getchildren", "id", "110000"},
		{"tmap_district", "{ \"action\":\"search\", \"keyword\":\"北京\" }", "/ws/district/v1/search", "keyword", "北京"},
		{"tmap_weather", "{ \"adcode\":\"110000\", \"type\":\"future\" }", "/ws/weather/v1/", "type", "future"},
		{"tmap_static_map", "{ \"center\":\"39.91,116.3\", \"saveTo\":\"map.png\" }", "/ws/staticmap/v1/get", "size", "600*400"},
		{"tmap_coord_convert", "{ \"locations\":[\"39.91,116.3\"] }", "/ws/coord/v1/translate", "type", "1"},
	}
	for _, tt := range tests {
		t.Run(tt.op+"/"+tt.path, func(t *testing.T) {
			var args map[string]any
			if err := json.Unmarshal([]byte(tt.input), &args); err != nil {
				t.Fatal(err)
			}
			path, q, err := tencentMapRequest(tt.op, args)
			if err != nil || path != tt.path || q.Get(tt.key) != tt.value || q.Has("key") || q.Has("sig") || q.Has("saveTo") {
				t.Fatalf("unexpected compiled request, path=%s err=%v query=%v", path, err, q)
			}
		})
	}
	for _, tt := range []struct{ op, input string }{
		{"tmap_geocode", "{ \"key\":\"forged\", \"address\":\"public\" }"},
		{"tmap_geocode", "{ \"url\":\"https://example.invalid/\", \"address\":\"public\" }"},
		{"tmap_geocode", "{ \"address\":42 }"},
		{"tmap_reverse_geocode", "{ \"location\":\"999,0\" }"},
		{"tmap_search", "{ \"keyword\":\"公园\", \"boundary\":\"nearby(39.9,116.3,10001)\" }"},
		{"tmap_search", "{ \"keyword\":\"公园\", \"nearby\":{\"location\":\"39.9,116.3\",\"extra\":\"forged\"} }"},
		{"tmap_suggest", "{ \"keyword\":\"公园\", \"pageSize\":21 }"},
		{"tmap_direction", "{ \"mode\":\"driving/../../\", \"from\":\"39.91,116.3\", \"to\":\"39.92,116.4\" }"},
		{"tmap_ip_location", "{ \"ip\":\"127.0.0.1\" }"},
		{"tmap_district", "{ \"action\":\"list\", \"id\":\"110000\" }"},
		{"tmap_static_map", "{ \"center\":\"39.91,116.3\", \"saveTo\":\"../map.png\" }"},
		{"tmap_static_map", "{ \"center\":\"39.91,116.3\", \"markers\":\"https://example.invalid/icon\" }"},
	} {
		var args map[string]any
		if err := json.Unmarshal([]byte(tt.input), &args); err != nil {
			t.Fatal(err)
		}
		if err := TencentMapArguments(tt.op, args); err == nil {
			t.Errorf("accepted unsupported %s input %s", tt.op, tt.input)
		}
	}
}

func TestTencentMapBindingApprovalAndRedaction(t *testing.T) {
	s, g, op := mapFixture(t)
	parent := context.Background()
	live := func() bool { return true }
	ctx := WithApprovedAction(parent, op, false, live)

	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Method != "GET" || r.URL.Path != "/ws/geocoder/v1/" || r.URL.Query().Get("address") != "模拟地址" ||
			r.URL.Query().Get("key") != mapFixtureKey || r.Header.Get("Referer") != "" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected fixed-provider request")
		}
		w.Header().Set("X-Private", mapFixtureKey)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": 0, "message": mapFixtureKey, "result": map[string]any{
			"location": map[string]float64{"lat": 39.9, "lng": 116.3}, "key": mapFixtureKey,
			"title": mapFixtureKey, "address": base64.StdEncoding.EncodeToString([]byte(mapFixtureKey)),
			"request_url": "https://apis.map.qq.com/ws/?key=" + mapFixtureKey, mapFixtureKey: "redact",
		}})
	}))
	defer server.Close()
	loopback, _ := url.Parse(server.URL)
	transport := mapTransportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme != "https" || r.URL.Host != tencentMapHost || r.URL.User != nil {
			t.Error("unexpected authority")
			return nil, ErrRestricted
		}
		clone := r.Clone(r.Context())
		copied := *clone.URL
		copied.Scheme, copied.Host = loopback.Scheme, loopback.Host
		clone.URL = &copied
		clone.Host = loopback.Host
		return http.DefaultTransport.RoundTrip(clone)
	})
	assertDenied := func(c context.Context, grant PluginGrant, name string, params map[string]any, verify func() bool) {
		t.Helper()
		if _, err := s.tencentMap(c, grant, name, params, verify, transport); !errors.Is(err, ErrRestricted) {
			t.Errorf("expected restricted, got %v", err)
		}
	}
	assertDenied(parent, g, op.Operation, op.Parameters, live)
	assertDenied(ctx, g.ForPrincipal("owner-b"), op.Operation, op.Parameters, live)
	foreign := g
	foreign.Name = "second-plugin"
	assertDenied(ctx, foreign, op.Operation, op.Parameters, live)
	assertDenied(ctx, g, "tmap_suggest", op.Parameters, live)
	assertDenied(ctx, g, op.Operation, map[string]any{"address": "参数有变化", "region": "北京"}, live)
	assertDenied(ctx, g, op.Operation, op.Parameters, func() bool { return false })
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assertDenied(canceled, g, op.Operation, op.Parameters, live)
	if hits.Load() != 0 {
		t.Fatal("a denied request contacted the provider")
	}
	result, err := s.tencentMap(ctx, g, op.Operation, op.Parameters, live, transport)
	if err != nil || !bytes.Contains(result.Data, []byte("39.9")) || bytes.Contains(result.Data, []byte(mapFixtureKey)) ||
		bytes.Contains(result.Data, []byte(base64.StdEncoding.EncodeToString([]byte(mapFixtureKey)))) || bytes.Contains(result.Data, []byte("https://")) {
		t.Fatalf("unexpected safe result: %v %s", err, result.Data)
	}
	if err := s.Remember(parent, op, "allow_session"); err != nil {
		t.Fatal(err)
	}
	newSession := op
	newSession.Session = "session-incarnation-b"
	if allowed, err := s.RuleDecision(parent, newSession); err != nil || allowed {
		t.Fatal("session approval escaped its incarnation")
	}
	if err := s.UnbindPluginFor(parent, TencentMapPlugin, "owner-a"); err != nil {
		t.Fatal(err)
	}
	if err := s.BindPlugin(parent, g, "maps-fixture"); err != nil {
		t.Fatal(err)
	}
	assertDenied(ctx, g, op.Operation, op.Parameters, live)
	if hits.Load() != 1 {
		t.Fatal("revoked binding reached provider")
	}
}

func TestTencentMapRedirectAndErrorBoundary(t *testing.T) {
	s, g, op := mapFixture(t)
	live := func() bool { return true }
	ctx := WithApprovedAction(context.Background(), op, false, live)
	hits := 0
	transport := mapTransportFunc(func(req *http.Request) (*http.Response, error) {
		hits++
		if req.URL.Host != tencentMapHost {
			t.Fatal("followed redirect")
		}
		return &http.Response{StatusCode: 302, Header: http.Header{"Location": {"https://redirect.invalid/?key=" + mapFixtureKey}}, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	_, err := s.tencentMap(ctx, g, op.Operation, op.Parameters, live, transport)
	if err == nil || strings.Contains(err.Error(), mapFixtureKey) || hits != 1 {
		t.Fatalf("redirect not contained: %v %d", err, hits)
	}
	transport = mapTransportFunc(func(req *http.Request) (*http.Response, error) {
		return nil, errors.New(req.URL.String())
	})
	if _, err := s.tencentMap(ctx, g, op.Operation, op.Parameters, live, transport); !errors.Is(err, ErrTencentMapUnavailable) {
		t.Fatal("transport error leaked")
	}
	if _, err := tencentMapTransport().(*http.Transport).DialContext(ctx, "tcp", "127.0.0.1:443"); !errors.Is(err, ErrRestricted) {
		t.Fatal("unexpected dial destination")
	}
	if _, err := tencentMapTransport().(*http.Transport).DialContext(ctx, "tcp", tencentMapHost+":8443"); !errors.Is(err, ErrRestricted) {
		t.Fatal("unexpected dial port")
	}
	transport = mapTransportFunc(func(req *http.Request) (*http.Response, error) {
		if err := s.UnbindPluginFor(ctx, TencentMapPlugin, "owner-a"); err != nil {
			t.Fatal(err)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{\"status\":0,\"result\":{\"title\":\"公园\"}}"))}, nil
	})
	if out, err := s.tencentMap(ctx, g, op.Operation, op.Parameters, live, transport); !errors.Is(err, ErrRestricted) || out.Data != nil {
		t.Fatal("published data after revocation")
	}
}

func TestTencentMapCredentialIsBrokerOnly(t *testing.T) {
	s, _, _ := mapFixture(t)
	ctx := context.Background()
	if err := s.WithScopedCredential(ctx, "maps-fixture", TencentMapScope, func([]byte) error {
		t.Fatal("broker-only key passed to terminal")
		return nil
	}); err == nil {
		t.Fatal("generic credential read succeeded")
	}
	req, _ := http.NewRequest("GET", "https://"+tencentMapHost+"/ws", nil)
	err := s.WithHTTP(ctx, "maps-fixture", req, &http.Client{}, tencentMapAuth, TencentMapScope, func([]byte) error {
		t.Fatal("broker-only key passed to generic transport")
		return nil
	})
	if err == nil {
		t.Fatal("generic HTTP succeeded")
	}
	recipes, err := s.FindRecipe(ctx, "synthetic", TencentMapPlugin, TencentMapScope)
	if err != nil || strings.Contains(recipes, mapFixtureKey) || strings.Contains(recipes, "url_template") || !strings.Contains(recipes, TencentMapStatus) {
		t.Fatalf("unexpected safe metadata %v %s", err, recipes)
	}
}
