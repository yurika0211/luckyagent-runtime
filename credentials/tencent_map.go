package credentials

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image/png"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const tencentMapMaxResponse = 2 << 20

var ErrTencentMapArguments = errors.New("腾讯地图参数无效，请检查该操作的字段、格式和范围")
var ErrTencentMapUnavailable = errors.New("腾讯地图服务暂不可用")

var tencentMapKeyPattern = regexp.MustCompile("^[A-Za-z0-9-]{20,80}$")

func tencentMapRecipe() Recipe {
	return Recipe{Alias: TencentMapPlugin, Service: TencentMapPlugin, Purpose: tencentMapPurpose,
		Host: tencentMapHost, Path: "/ws", Method: http.MethodGet, Auth: tencentMapAuth, Scope: TencentMapScope}
}

// ImportTencentMapKey is the local operator input boundary. It does not replace
// records or make the service key available through generic HTTP or terminal.
func (s *Store) ImportTencentMapKey(ctx context.Context, id string, value []byte) error {
	id, err := ValidateID(id)
	if err != nil || !tencentMapKeyPattern.Match(value) || strings.Contains(id, string(value)) {
		return ErrProfile
	}
	e := envelope{Recipe: tencentMapRecipe(), Value: string(value), State: "active"}
	if !e.valid(id) {
		return ErrProfile
	}
	ctx = context.WithValue(ensureContext(ctx), createOnly{}, true)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ErrRestricted
	}
	defer tx.Rollback()
	if s.save(ctx, tx, id, e, "import") != nil || tx.Commit() != nil {
		return ErrRestricted
	}
	return nil
}

type TencentMapResult struct {
	Data json.RawMessage
	PNG  []byte
}

func tencentMapTransport() http.RoundTripper {
	transport := restrictedTransport()
	dial := transport.DialContext
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != tencentMapHost+":443" {
			return nil, ErrRestricted
		}
		return dial(ctx, network, address)
	}
	return transport
}

// TencentMap executes a fixed service adapter from an approved installation,
// operation and exact arguments. The actual URL is never returned or logged.
func (s *Store) TencentMap(ctx context.Context, grant PluginGrant, operation string, args map[string]any, verify func() bool) (TencentMapResult, error) {
	return s.tencentMap(ctx, grant, operation, args, verify, tencentMapTransport())
}

func (s *Store) tencentMap(parent context.Context, grant PluginGrant, operation string, args map[string]any, verify func() bool, transport http.RoundTripper) (TencentMapResult, error) {
	var out TencentMapResult
	permit, ok := parent.Value(approvalKey{}).(approvedAction)
	if !ok || permit.action.Plugin == nil || *permit.action.Plugin != grant || !grant.IsTencentMap() ||
		grant.revision == "" || permit.action.Operation != operation || !sameMapArguments(permit.action.Parameters, args) || verify == nil {
		return out, ErrRestricted
	}
	path, query, err := tencentMapRequest(operation, permit.action.Parameters)
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(parent, 18*time.Second)
	defer cancel()
	if ctx.Err() != nil || !verify() {
		return out, ErrRestricted
	}
	id, key, err := s.authorizeTencentMap(ctx, grant, verify)
	if err != nil {
		return out, err
	}
	defer zero(key)
	if ctx.Err() != nil || !verify() {
		return out, ErrRestricted
	}
	endpoint := url.URL{Scheme: "https", Host: tencentMapHost, Path: path}
	query.Set("key", string(key))
	endpoint.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return out, ErrRestricted
	}
	client := http.Client{Transport: transport, CheckRedirect: noRedirect}
	response, err := client.Do(req)
	if err != nil {
		return out, ErrTencentMapUnavailable
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return out, fmt.Errorf("腾讯地图服务返回 HTTP %d", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, tencentMapMaxResponse+1))
	if err != nil || len(body) > tencentMapMaxResponse {
		return out, ErrTencentMapUnavailable
	}
	defer zero(body)
	if operation == "tmap_direction" {
		query.Set("mode", strings.Trim(path[len("/ws/direction/v1/"):], "/"))
	}
	out, err = mapResponse(operation, query, response.Header.Get("Content-Type"), body, key)
	if err != nil {
		return TencentMapResult{}, err
	}
	// Revocation or cancellation during an already authorized request prevents
	// its result from being published to the turn.
	if s.checkTencentMapResult(ctx, grant, id, verify) != nil {
		return TencentMapResult{}, ErrRestricted
	}
	return out, nil
}

func (s *Store) authorizeTencentMap(ctx context.Context, grant PluginGrant, verify func() bool) (string, []byte, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", nil, ErrRestricted
	}
	defer tx.Rollback()
	id, _, recipe, err := s.binding(ctx, tx, grant)
	if err != nil || recipe != tencentMapRecipe() || s.checkApproval(ctx, tx, id) != nil || !verify() {
		return "", nil, ErrRestricted
	}
	e, err := s.loadManaged(ctx, tx, id)
	if err != nil || e.State != "active" || e.OAuth != nil || e.Recipe != recipe || !tencentMapKeyPattern.MatchString(e.Value) || ctx.Err() != nil {
		return "", nil, ErrRestricted
	}
	// Commit linearizes dispatch with binding, rule and credential revocation.
	if audit(ctx, tx, id, "plugin_tencent_map") != nil || tx.Commit() != nil {
		return "", nil, ErrRestricted
	}
	return id, []byte(e.Value), nil
}

func (s *Store) checkTencentMapResult(ctx context.Context, grant PluginGrant, id string, verify func() bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ErrRestricted
	}
	defer tx.Rollback()
	current, _, _, err := s.binding(ctx, tx, grant)
	if err != nil || current != id || s.checkApproval(ctx, tx, id) != nil || ctx.Err() != nil || !verify() {
		return ErrRestricted
	}
	return nil
}

func mapResponse(operation string, query url.Values, contentType string, body, key []byte) (TencentMapResult, error) {
	var out TencentMapResult
	media, _, _ := mime.ParseMediaType(contentType)
	if operation == "tmap_static_map" && media == "image/png" {
		// Strip all provider-supplied ancillary chunks and bound decoded pixels.
		cfg, err := png.DecodeConfig(bytes.NewReader(body))
		if err != nil || cfg.Width < 1 || cfg.Height < 1 || cfg.Width > 2048 || cfg.Height > 2048 {
			return out, ErrTencentMapUnavailable
		}
		img, err := png.Decode(bytes.NewReader(body))
		if err != nil {
			return out, ErrTencentMapUnavailable
		}
		var pngBytes bytes.Buffer
		if png.Encode(&pngBytes, img) != nil || pngBytes.Len() > tencentMapMaxResponse || bytes.Contains(pngBytes.Bytes(), key) {
			return out, ErrTencentMapUnavailable
		}
		return TencentMapResult{PNG: pngBytes.Bytes()}, nil
	}
	var envelope struct {
		Status    *int `json:"status"`
		Result    any  `json:"result"`
		Data      any  `json:"data"`
		Locations any  `json:"locations"`
		Count     *int `json:"count"`
	}
	if json.Unmarshal(body, &envelope) != nil || envelope.Status == nil {
		return out, ErrTencentMapUnavailable
	}
	if status := *envelope.Status; status != 0 {
		if status < 1 || status > 9999 {
			return out, ErrTencentMapUnavailable
		}
		return out, fmt.Errorf("腾讯地图服务返回代码 %d", status)
	}
	if operation == "tmap_static_map" {
		return out, ErrTencentMapUnavailable
	}
	var value any = envelope.Result
	switch operation {
	case "tmap_search":
		pois, _ := envelope.Data.([]any)
		if pois == nil {
			pois = []any{}
		}
		count := len(pois)
		if envelope.Count != nil && *envelope.Count >= 0 && *envelope.Count <= 10000000 {
			count = *envelope.Count
		}
		value = map[string]any{"scope": query.Get("boundary"), "count": count, "pois": pois}
	case "tmap_suggest":
		value = envelope.Data
	case "tmap_place_detail":
		if value == nil {
			value = envelope.Data
		}
	case "tmap_coord_convert":
		if value == nil {
			value = envelope.Locations
		}
	case "tmap_direction":
		value = mapDirectionResult(query, envelope.Result)
	}
	if value == nil {
		switch operation {
		case "tmap_suggest", "tmap_coord_convert", "tmap_district":
			value = []any{}
		default:
			value = map[string]any{}
		}
	}
	safe, err := json.Marshal(mapResponseScrubber(key).scrub(value, 0))
	if err != nil || len(safe) > tencentMapMaxResponse || bytes.Contains(safe, key) {
		return out, ErrTencentMapUnavailable
	}
	return TencentMapResult{Data: safe}, nil
}

func mapDirectionResult(query url.Values, value any) map[string]any {
	result, _ := value.(map[string]any)
	routes, _ := result["routes"].([]any)
	mode := query.Get("mode")
	out := map[string]any{"from": query.Get("from"), "to": query.Get("to"), "routes": len(routes), "raw": result}
	if mode != "" {
		out["mode"] = mode
	}
	if len(routes) == 0 {
		return out
	}
	best, _ := routes[0].(map[string]any)
	out["distance_m"] = best["distance"]
	out["duration_s"] = best["duration"]
	steps, _ := best["steps"].([]any)
	summary := []any{}
	for _, item := range steps[:min(40, len(steps))] {
		step, _ := item.(map[string]any)
		for _, field := range []string{"instruction", "road_name", "title", "vehicle"} {
			if text, ok := step[field].(string); ok && text != "" {
				summary = append(summary, text)
				break
			}
		}
	}
	out["summary"] = summary
	return out
}

type mapScrubber struct {
	secret, encoded, plainBase64, hex string
}

func mapResponseScrubber(key []byte) mapScrubber {
	return mapScrubber{string(key), base64.StdEncoding.EncodeToString(key), base64.RawURLEncoding.EncodeToString(key), hex.EncodeToString(key)}
}

func (s mapScrubber) sensitive(value string) bool {
	for range 2 {
		lower := strings.ToLower(value)
		if strings.Contains(value, s.secret) || strings.Contains(value, s.encoded) || strings.Contains(value, s.plainBase64) ||
			strings.Contains(lower, s.hex) || strings.Contains(lower, "key=") || strings.Contains(lower, "sig=") ||
			strings.Contains(lower, "token=") || strings.Contains(lower, "authorization:") {
			return true
		}
		decoded, err := url.QueryUnescape(value)
		if err != nil || decoded == value {
			break
		}
		value = decoded
	}
	return false
}

func (s mapScrubber) scrub(value any, depth int) any {
	if depth > 18 {
		return nil
	}
	switch v := value.(type) {
	case string:
		if s.sensitive(v) {
			return "[已遮盖]"
		}
	case []any:
		for i, item := range v {
			v[i] = s.scrub(item, depth+1)
		}
	case map[string]any:
		for name, item := range v {
			switch strings.ToLower(name) {
			case "key", "sig", "sk", "api_key", "authorization", "cookie", "access_token", "refresh_token", "url", "request_url", "request_id":
				delete(v, name)
				continue
			}
			if s.sensitive(name) {
				delete(v, name)
			} else {
				v[name] = s.scrub(item, depth+1)
			}
		}
	}
	return value
}
