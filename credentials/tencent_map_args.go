package credentials

import (
	"encoding/json"
	"math"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	toolkit "github.com/yurika0211/luckyagent-tools"
)

const (
	TencentMapPlugin     = "tencent-map"
	TencentMapScope      = "tencent-map"
	TencentMapPermission = "tencent_map.read"
	TencentMapStatus     = "tmap_status"
	tencentMapPurpose    = "maps-read"
	tencentMapHost       = "apis.map.qq.com"
	tencentMapAuth       = "tencent_map_key"
)

type TencentMapTool struct {
	Name        string
	Description string
	Parameters  map[string]toolkit.Param
}

func TencentMapTools() []TencentMapTool {
	str := func(desc string, required bool) toolkit.Param {
		return toolkit.Param{Type: "string", Description: desc, Required: required}
	}
	num := func(desc string) toolkit.Param { return toolkit.Param{Type: "integer", Description: desc} }
	flag := func(desc string) toolkit.Param { return toolkit.Param{Type: "boolean", Description: desc} }
	coords := func(desc string, max int, required bool) toolkit.Param {
		return toolkit.Param{Type: "array", Description: desc, Required: required, Schema: map[string]any{
			"items": map[string]any{"type": "string"}, "minItems": 1, "maxItems": max,
		}}
	}
	enum := func(desc string, values ...string) toolkit.Param {
		return toolkit.Param{Type: "string", Description: desc, Schema: map[string]any{"enum": values}}
	}
	const latLng = "纬度,经度"
	return []TencentMapTool{
		{TencentMapStatus, "查看本连接的腾讯地图绑定状态。", nil},
		{"tmap_geocode", "腾讯地图地理编码。把地址转换为经纬度。", map[string]toolkit.Param{
			"address": str("地址", true), "region": str("城市", false), "policy": num("0 严格，1 宽松"),
		}},
		{"tmap_reverse_geocode", "腾讯地图逆地址解析。按坐标查询地址和可选周边地点。", map[string]toolkit.Param{
			"location": str(latLng, true), "getPoi": flag("返回周边地点"), "poiOptions": str("可选，如 radius=500;page_size=5", false),
		}},
		{"tmap_search", "腾讯地图地点搜索。选择城市、附近范围或明确的矩形范围。", map[string]toolkit.Param{
			"keyword": str("地点类别或名称", true), "region": str("城市", false),
			"nearby": {Type: "object", Description: "附近搜索", Schema: map[string]any{
				"properties": map[string]any{"location": map[string]any{"type": "string"}, "radius": map[string]any{"type": "integer"}},
				"required":   []string{"location"}, "additionalProperties": false,
			}},
			"boundary": str("例如 region(北京,0) / nearby(39.9,116.3,1000) / rectangle(39.8,116.3,39.9,116.4)", false),
			"filter":   str("类别过滤，如 category=美食", false), "orderby": str("例如 _distance 或 price", false),
			"pageSize": num("每页最多 20 条"), "pageIndex": num("页码 1 至 100"),
		}},
		{"tmap_suggest", "腾讯地图关键词输入提示。", map[string]toolkit.Param{
			"keyword": str("关键词", true), "region": str("城市", false), "location": str(latLng, false),
			"regionFix": flag("限制在指定城市"), "pageSize": num("每页最多 20 条"), "pageIndex": num("页码 1 至 100"),
		}},
		{"tmap_place_detail", "查询腾讯地图地点详情。", map[string]toolkit.Param{"id": str("地点 ID", true)}},
		{"tmap_direction", "腾讯地图路线规划。返回距离、耗时和路线步骤。", map[string]toolkit.Param{
			"mode": enum("出行方式，默认驾车", "driving", "walking", "bicycling", "transit", "ebicycling"),
			"from": str("起点 "+latLng, true), "to": str("终点 "+latLng, true),
			"waypoints": coords("途经点", 30, false), "policy": num("路线策略编号"),
			"depTime": str("公交出发时间 YYYY-MM-DD HH:MM:SS", false),
		}},
		{"tmap_distance", "腾讯地图批量驾车或步行距离。", map[string]toolkit.Param{
			"mode": enum("方式，默认驾车", "driving", "walking"),
			"from": coords("起点列表，纬度,经度", 25, true), "to": coords("终点列表，纬度,经度", 25, true),
		}},
		{"tmap_ip_location", "腾讯地图 IP 定位。省略 IP 时使用服务端出口地址。", map[string]toolkit.Param{"ip": str("公开 IP 地址", false)}},
		{"tmap_district", "腾讯地图行政区划列表、下级查询和名称搜索。", map[string]toolkit.Param{
			"action": enum("默认 list", "list", "children", "search"), "id": str("父级行政区划编码", false),
			"keyword": str("区划名称", false), "pageSize": num("每页最多 20 条"), "pageIndex": num("页码 1 至 100"),
		}},
		{"tmap_weather", "按行政区划编码查询腾讯地图天气。", map[string]toolkit.Param{
			"adcode": str("六位行政区划编码", true), "type": enum("默认 now", "now", "future"),
		}},
		{"tmap_static_map", "获取腾讯静态地图 PNG。可用 saveTo 指定工作区内新建的 PNG 文件名。", map[string]toolkit.Param{
			"center": str(latLng, true), "zoom": num("1 至 18，默认 12"), "size": str("尺寸，如 600*400", false),
			"scale": num("1 或 2"), "markers": str("例如 size::mid|color:0xff0000|label:A|39.9,116.3", false),
			"saveTo": str("文件名，如 map.png", false),
		}},
		{"tmap_coord_convert", "腾讯地图坐标系转换。", map[string]toolkit.Param{
			"locations": coords(latLng, 100, true), "type": num("源坐标系编号 1 至 6，默认 1"),
		}},
	}
}

var tencentMapTools = TencentMapTools()

func (g PluginGrant) IsTencentMap() bool {
	return g.Name == TencentMapPlugin && g.Service == TencentMapPlugin && g.Scope == TencentMapScope &&
		g.Purpose == tencentMapPurpose && g.Field == "api_key" && g.Permission == TencentMapPermission
}

type mapArguments struct {
	values map[string]any
	query  url.Values
	bad    bool
}

func (a *mapArguments) text(name string, maxBytes int, required bool) string {
	raw, present := a.values[name]
	if !present {
		a.bad = a.bad || required
		return ""
	}
	value, ok := raw.(string)
	value = strings.TrimSpace(value)
	if !ok || len(value) > maxBytes || strings.IndexFunc(value, unicode.IsControl) >= 0 || (required && value == "") {
		a.bad = true
		return ""
	}
	return value
}

func (a *mapArguments) integer(name string, min, max, fallback int) int {
	raw, present := a.values[name]
	if !present {
		return fallback
	}
	n, ok := raw.(float64)
	if !ok || math.Trunc(n) != n || n < float64(min) || n > float64(max) || math.IsNaN(n) {
		a.bad = true
		return fallback
	}
	return int(n)
}

func (a *mapArguments) flag(name string) string {
	if raw, present := a.values[name]; present {
		value, ok := raw.(bool)
		a.bad = a.bad || !ok
		if value {
			return "1"
		}
	}
	return "0"
}

func (a *mapArguments) enum(name, fallback string, choices ...string) string {
	value := a.text(name, 16, false)
	if value == "" {
		return fallback
	}
	for _, item := range choices {
		if item == value {
			return value
		}
	}
	a.bad = true
	return fallback
}

func (a *mapArguments) set(name, value string) {
	if value != "" {
		a.query.Set(name, value)
	}
}

func (a *mapArguments) putInt(name, queryKey string, min, max, fallback int) {
	if value := a.integer(name, min, max, fallback); value >= min {
		a.query.Set(queryKey, strconv.Itoa(value))
	}
}

func (a *mapArguments) pagination() {
	a.putInt("pageSize", "page_size", 1, 20, 10)
	a.putInt("pageIndex", "page_index", 1, 100, 1)
}

func normalizedCoordinates(s string) (string, bool) {
	lat, lng, ok := strings.Cut(s, ",")
	if !ok {
		return "", false
	}
	north, e1 := strconv.ParseFloat(strings.TrimSpace(lat), 64)
	east, e2 := strconv.ParseFloat(strings.TrimSpace(lng), 64)
	if e1 != nil || e2 != nil || math.IsNaN(north) || math.IsNaN(east) || math.Abs(north) > 90 || math.Abs(east) > 180 {
		return "", false
	}
	decimal := func(v float64) string {
		n := math.Round(v*1e6) / 1e6
		return strconv.FormatFloat(n, 'f', -1, 64)
	}
	return decimal(north) + "," + decimal(east), true
}

func (a *mapArguments) point(name string, required bool) string {
	s := a.text(name, 64, required)
	if s == "" {
		return ""
	}
	coord, ok := normalizedCoordinates(s)
	a.bad = a.bad || !ok
	return coord
}

func (a *mapArguments) points(name string, max int, required bool) []string {
	raw, present := a.values[name]
	if !present {
		a.bad = a.bad || required
		return nil
	}
	items, ok := raw.([]any)
	if !ok || len(items) > max || required && len(items) == 0 {
		a.bad = true
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		s, str := item.(string)
		coord, valid := normalizedCoordinates(s)
		if !str || len(s) > 64 || !valid {
			a.bad = true
			return nil
		}
		out = append(out, coord)
	}
	return out
}

var (
	mapRegion      = regexp.MustCompile(`^[\pL\pN ._-]{1,64}$`)
	mapCategory    = regexp.MustCompile(`^category(?:=|<>)[\pL\pN _|,.-]{1,96}$`)
	mapSort        = regexp.MustCompile(`^(_distance|price|rating)( (asc|desc))?$`)
	mapPOI         = regexp.MustCompile(`^[A-Za-z0-9_-]{1,96}$`)
	mapAdcode      = regexp.MustCompile(`^[0-9]{6}$`)
	mapFilename    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\.png$`)
	mapMarkerStyle = regexp.MustCompile(`^(size::?(small|mid|large)|color:0x[0-9a-fA-F]{6}|label:[A-Z0-9])$`)
)

func (a *mapArguments) region(name string) string {
	value := a.text(name, 192, false)
	if value != "" && !mapRegion.MatchString(value) {
		a.bad = true
	}
	return value
}

func (a *mapArguments) searchBoundary() string {
	boundary := a.text("boundary", 220, false)
	region := a.region("region")
	nearby, present := a.values["nearby"]
	if boundary != "" {
		a.bad = a.bad || region != "" || present
		kind, body, ok := strings.Cut(boundary, "(")
		parts := strings.Split(strings.TrimSuffix(body, ")"), ",")
		if ok && strings.HasSuffix(body, ")") {
			switch {
			case kind == "region" && len(parts) == 2:
				if mapRegion.MatchString(parts[0]) && (parts[1] == "0" || parts[1] == "1") {
					return boundary
				}
			case kind == "nearby" && len(parts) == 3:
				point, coordOK := normalizedCoordinates(strings.Join(parts[:2], ","))
				radius, err := strconv.Atoi(parts[2])
				if coordOK && err == nil && radius >= 1 && radius <= 10000 {
					return "nearby(" + point + "," + strconv.Itoa(radius) + ")"
				}
			case kind == "rectangle" && len(parts) == 4:
				from, fOK := normalizedCoordinates(strings.Join(parts[:2], ","))
				to, tOK := normalizedCoordinates(strings.Join(parts[2:], ","))
				if fOK && tOK {
					return "rectangle(" + from + "," + to + ")"
				}
			}
		}
	} else if present && region == "" {
		fields, ok := nearby.(map[string]any)
		if ok {
			nested := mapArguments{values: fields}
			for k := range fields {
				nested.bad = nested.bad || k != "location" && k != "radius"
			}
			loc := nested.point("location", true)
			radius := nested.integer("radius", 1, 10000, 1000)
			if !nested.bad {
				return "nearby(" + loc + "," + strconv.Itoa(radius) + ")"
			}
		}
	} else if !present && region != "" {
		return "region(" + region + ",0)"
	}
	a.bad = true
	return ""
}

func (a *mapArguments) poiOptions() string {
	options := a.text("poiOptions", 160, false)
	if options == "" {
		return ""
	}
	seen := map[string]bool{}
	for _, option := range strings.Split(options, ";") {
		key, value, ok := strings.Cut(option, "=")
		if !ok || seen[key] {
			a.bad = true
			break
		}
		seen[key] = true
		n, err := strconv.Atoi(value)
		switch key {
		case "address_format":
			a.bad = a.bad || value != "short" && value != "long"
		case "radius":
			a.bad = a.bad || err != nil || n < 1 || n > 5000
		case "page_size":
			a.bad = a.bad || err != nil || n < 1 || n > 20
		case "page_index":
			a.bad = a.bad || err != nil || n < 1 || n > 100
		default:
			a.bad = true
		}
	}
	return options
}

func (a *mapArguments) size() string {
	size := a.text("size", 12, false)
	if size == "" {
		return "600*400"
	}
	w, h, ok := strings.Cut(size, "*")
	width, e1 := strconv.Atoi(w)
	height, e2 := strconv.Atoi(h)
	a.bad = a.bad || !ok || e1 != nil || e2 != nil || width < 48 || width > 1024 || height < 48 || height > 1024
	return size
}

func (a *mapArguments) markers() string {
	markers := a.text("markers", 768, false)
	if markers == "" {
		return ""
	}
	var count int
	for _, marker := range strings.Split(markers, "|") {
		if _, ok := normalizedCoordinates(marker); ok {
			count++
		} else if !mapMarkerStyle.MatchString(marker) {
			a.bad = true
		}
	}
	a.bad = a.bad || count == 0 || count > 20
	return markers
}

// TencentMapArguments validates the exact input before the interactive approval.
// The parser is shared with the final authorization and request builder.
func TencentMapArguments(operation string, args map[string]any) error {
	_, _, err := tencentMapRequest(operation, args)
	return err
}

func tencentMapRequest(operation string, args map[string]any) (string, url.Values, error) {
	var spec *TencentMapTool
	for i := range tencentMapTools {
		if tencentMapTools[i].Name == operation {
			spec = &tencentMapTools[i]
			break
		}
	}
	if spec == nil || operation == TencentMapStatus {
		return "", nil, ErrRestricted
	}
	for key := range args {
		if _, ok := spec.Parameters[key]; !ok {
			return "", nil, ErrTencentMapArguments
		}
	}
	a := mapArguments{values: args, query: url.Values{"output": {"json"}}}
	var path string
	switch operation {
	case "tmap_geocode":
		path = "/ws/geocoder/v1/"
		a.set("address", a.text("address", 384, true))
		a.set("region", a.region("region"))
		a.putInt("policy", "policy", 0, 1, -1)
	case "tmap_reverse_geocode":
		path = "/ws/geocoder/v1/"
		a.set("location", a.point("location", true))
		flag := a.flag("getPoi")
		a.set("get_poi", flag)
		options := a.poiOptions()
		if options != "" && flag != "1" {
			a.bad = true
		}
		a.set("poi_options", options)
	case "tmap_search":
		path = "/ws/place/v1/search"
		a.set("keyword", a.text("keyword", 192, true))
		a.set("boundary", a.searchBoundary())
		filter, sortBy := a.text("filter", 128, false), a.text("orderby", 24, false)
		a.bad = a.bad || filter != "" && !mapCategory.MatchString(filter) || sortBy != "" && !mapSort.MatchString(sortBy)
		a.set("filter", filter)
		a.set("orderby", sortBy)
		a.pagination()
	case "tmap_suggest":
		path = "/ws/place/v1/suggestion"
		a.set("keyword", a.text("keyword", 192, true))
		region, fix := a.region("region"), a.flag("regionFix")
		a.bad = a.bad || fix == "1" && region == ""
		a.set("region", region)
		a.set("location", a.point("location", false))
		a.set("region_fix", fix)
		a.pagination()
	case "tmap_place_detail":
		path = "/ws/place/v1/detail"
		id := a.text("id", 96, true)
		a.bad = a.bad || !mapPOI.MatchString(id)
		a.set("id", id)
	case "tmap_direction":
		mode := a.enum("mode", "driving", "driving", "walking", "bicycling", "transit", "ebicycling")
		path = "/ws/direction/v1/" + mode + "/"
		a.set("from", a.point("from", true))
		a.set("to", a.point("to", true))
		points := a.points("waypoints", 30, false)
		depart := a.text("depTime", 19, false)
		if depart != "" {
			_, err := time.Parse("2006-01-02 15:04:05", depart)
			a.bad = a.bad || mode != "transit" || err != nil
		}
		a.bad = a.bad || len(points) > 0 && (mode == "walking" || mode == "transit")
		a.set("waypoints", strings.Join(points, ";"))
		a.set("dep_time", depart)
		a.putInt("policy", "policy", 0, 20, -1)
	case "tmap_distance":
		path = "/ws/distance/v1/matrix"
		a.set("mode", a.enum("mode", "driving", "driving", "walking"))
		from, to := a.points("from", 25, true), a.points("to", 25, true)
		a.bad = a.bad || len(from)*len(to) > 100
		a.set("from", strings.Join(from, ";"))
		a.set("to", strings.Join(to, ";"))
	case "tmap_ip_location":
		path = "/ws/location/v1/ip"
		if value := a.text("ip", 45, false); value != "" {
			ip, err := netip.ParseAddr(value)
			ip = ip.Unmap()
			a.bad = a.bad || err != nil || ip.Zone() != "" || !ip.IsGlobalUnicast() || ip.IsPrivate()
			a.set("ip", ip.String())
		}
	case "tmap_district":
		switch a.enum("action", "list", "list", "children", "search") {
		case "children":
			path = "/ws/district/v1/getchildren"
			id := a.text("id", 6, true)
			a.bad = a.bad || !mapAdcode.MatchString(id) || a.has("keyword", "pageSize", "pageIndex")
			a.set("id", id)
		case "search":
			path = "/ws/district/v1/search"
			a.bad = a.bad || a.has("id")
			a.set("keyword", a.text("keyword", 192, true))
			a.pagination()
		default:
			path = "/ws/district/v1/list"
			a.bad = a.bad || a.has("id", "keyword", "pageSize", "pageIndex")
		}
	case "tmap_weather":
		path = "/ws/weather/v1/"
		adcode := a.text("adcode", 6, true)
		a.bad = a.bad || !mapAdcode.MatchString(adcode)
		a.set("adcode", adcode)
		a.set("type", a.enum("type", "now", "now", "future"))
	case "tmap_static_map":
		path = "/ws/staticmap/v1/get"
		a.set("center", a.point("center", true))
		a.putInt("zoom", "zoom", 1, 18, 12)
		a.putInt("scale", "scale", 1, 2, 1)
		a.set("size", a.size())
		a.set("markers", a.markers())
		if a.has("saveTo") {
			save := a.text("saveTo", 68, true)
			a.bad = a.bad || !mapFilename.MatchString(save) || strings.Contains(save, "..")
		}
	case "tmap_coord_convert":
		path = "/ws/coord/v1/translate"
		a.set("locations", strings.Join(a.points("locations", 100, true), ";"))
		a.putInt("type", "type", 1, 6, 1)
	}
	if a.bad || path == "" || len(a.query.Encode()) > 8192 {
		return "", nil, ErrTencentMapArguments
	}
	return path, a.query, nil
}

func (a *mapArguments) has(names ...string) bool {
	for _, name := range names {
		if _, present := a.values[name]; present {
			return true
		}
	}
	return false
}

func sameMapArguments(a, b map[string]any) bool {
	x, errA := json.Marshal(a)
	y, errB := json.Marshal(b)
	return errA == nil && errB == nil && string(x) == string(y)
}
