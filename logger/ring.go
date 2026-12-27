package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	defaultRingCapacity = 2000
	redactedValue       = "[REDACTED]"
)

var globalRing *ringBuffer

// LogEntry is a structured, redacted log record stored in the bounded ring buffer.
type LogEntry struct {
	Seq       uint64         `json:"seq"`
	Timestamp time.Time      `json:"timestamp"`
	Level     string         `json:"level"`
	Message   string         `json:"message"`
	Component string         `json:"component,omitempty"`
	Attrs     map[string]any `json:"attrs,omitempty"`
}

// LogQuery filters ring-buffered log entries.
type LogQuery struct {
	Level     string     `json:"level,omitempty"`
	Component string     `json:"component,omitempty"`
	Contains  string     `json:"contains,omitempty"`
	Since     *time.Time `json:"since,omitempty"`
	Until     *time.Time `json:"until,omitempty"`
	AfterSeq  uint64     `json:"after_seq,omitempty"`
	Limit     int        `json:"limit,omitempty"`
}

// QueryLogs returns matching redacted log entries from the active ring buffer
// along with the latest sequence number seen by the buffer.
func QueryLogs(q LogQuery) ([]LogEntry, uint64) {
	ring := currentRing()
	if ring == nil {
		return nil, 0
	}
	return ring.query(q)
}

// ExportLogs exports matching redacted log entries in "ndjson" or "json" format.
func ExportLogs(q LogQuery, format string) ([]byte, error) {
	entries, _ := QueryLogs(q)
	return encodeExportLogs(entries, format)
}

// RingStats returns the current entry count, ring capacity, and latest sequence number.
func RingStats() (count, capacity int, latestSeq uint64) {
	ring := currentRing()
	if ring == nil {
		return 0, 0, 0
	}
	return ring.stats()
}

func currentRing() *ringBuffer {
	globalMu.RLock()
	defer globalMu.RUnlock()
	return globalRing
}

func encodeExportLogs(entries []LogEntry, format string) ([]byte, error) {
	safe := make([]LogEntry, len(entries))
	for i, entry := range entries {
		safe[i] = redactEntry(entry)
	}
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "ndjson":
		if len(safe) == 0 {
			return []byte{}, nil
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		for _, entry := range safe {
			if err := enc.Encode(entry); err != nil {
				return nil, err
			}
		}
		return buf.Bytes(), nil
	case "json":
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(safe); err != nil {
			return nil, err
		}
		return bytes.TrimSpace(buf.Bytes()), nil
	default:
		return nil, fmt.Errorf("unsupported log export format %q", format)
	}
}

type ringBuffer struct {
	mu       sync.RWMutex
	entries  []LogEntry
	capacity int
	start    int
	count    int
	seq      uint64
}

func newRingBuffer(capacity int) *ringBuffer {
	if capacity <= 0 {
		capacity = defaultRingCapacity
	}
	return &ringBuffer{
		entries:  make([]LogEntry, capacity),
		capacity: capacity,
	}
}

func (r *ringBuffer) append(entry LogEntry) LogEntry {
	redacted := redactEntry(entry)
	r.mu.Lock()
	defer r.mu.Unlock()

	r.seq++
	redacted.Seq = r.seq
	if r.count < r.capacity {
		idx := (r.start + r.count) % r.capacity
		r.entries[idx] = redacted
		r.count++
	} else {
		r.entries[r.start] = redacted
		r.start = (r.start + 1) % r.capacity
	}
	return cloneEntry(redacted)
}

func (r *ringBuffer) stats() (count, capacity int, latestSeq uint64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.count, r.capacity, r.seq
}

func (r *ringBuffer) query(q LogQuery) ([]LogEntry, uint64) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	wantLevel := normalizeLevelName(q.Level)
	wantComponent := strings.TrimSpace(q.Component)
	wantContains := strings.ToLower(strings.TrimSpace(q.Contains))

	matched := make([]LogEntry, 0, min(r.count, max(q.Limit, 16)))
	for i := 0; i < r.count; i++ {
		idx := (r.start + i) % r.capacity
		entry := r.entries[idx]

		if q.AfterSeq > 0 && entry.Seq <= q.AfterSeq {
			continue
		}
		if wantLevel != "" && normalizeLevelName(entry.Level) != wantLevel {
			continue
		}
		if wantComponent != "" && !strings.EqualFold(entry.Component, wantComponent) {
			continue
		}
		if q.Since != nil && entry.Timestamp.Before(*q.Since) {
			continue
		}
		if q.Until != nil && entry.Timestamp.After(*q.Until) {
			continue
		}
		if wantContains != "" && !entryContains(entry, wantContains) {
			continue
		}
		matched = append(matched, cloneEntry(entry))
	}

	if q.Limit > 0 && len(matched) > q.Limit {
		if q.AfterSeq > 0 {
			matched = matched[:q.Limit]
		} else {
			matched = matched[len(matched)-q.Limit:]
		}
	}
	return matched, r.seq
}

func normalizeLevelName(level string) string {
	s := strings.ToLower(strings.TrimSpace(level))
	if s == "warning" {
		return "warn"
	}
	return s
}

func entryContains(entry LogEntry, needleLower string) bool {
	if strings.Contains(strings.ToLower(entry.Message), needleLower) ||
		strings.Contains(strings.ToLower(entry.Component), needleLower) ||
		strings.Contains(strings.ToLower(entry.Level), needleLower) {
		return true
	}
	for k, v := range entry.Attrs {
		if strings.Contains(strings.ToLower(k), needleLower) {
			return true
		}
		if strings.Contains(strings.ToLower(fmt.Sprint(v)), needleLower) {
			return true
		}
	}
	return false
}

type groupedAttr struct {
	groups []string
	attr   slog.Attr
}

type ringHandler struct {
	ring     *ringBuffer
	level    slog.Leveler
	preAttrs []groupedAttr
	groups   []string
}

func newRingHandler(ring *ringBuffer, level slog.Leveler) *ringHandler {
	return &ringHandler{
		ring:  ring,
		level: level,
	}
}

func (h *ringHandler) Enabled(_ context.Context, level slog.Level) bool {
	if h.level == nil {
		return true
	}
	return level >= h.level.Level()
}

func (h *ringHandler) Handle(_ context.Context, record slog.Record) error {
	if h.ring == nil {
		return nil
	}

	ts := record.Time
	if ts.IsZero() {
		ts = time.Now()
	}

	entry := LogEntry{
		Timestamp: ts.UTC(),
		Level:     normalizeLevelName(record.Level.String()),
		Message:   record.Message,
	}
	attrs := make(map[string]any, len(h.preAttrs)+record.NumAttrs())

	collect := func(groups []string, attr slog.Attr) {
		extractAttr(groups, attr, &entry.Component, attrs)
	}
	for _, pa := range h.preAttrs {
		collect(pa.groups, pa.attr)
	}
	record.Attrs(func(attr slog.Attr) bool {
		collect(h.groups, attr)
		return true
	})

	if len(attrs) > 0 {
		entry.Attrs = attrs
	}
	h.ring.append(entry)
	return nil
}

func (h *ringHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	cp := *h
	cp.preAttrs = slices.Clone(h.preAttrs)
	groups := slices.Clone(h.groups)
	for _, a := range attrs {
		cp.preAttrs = append(cp.preAttrs, groupedAttr{
			groups: groups,
			attr:   a,
		})
	}
	return &cp
}

func (h *ringHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	cp := *h
	cp.groups = append(slices.Clone(h.groups), name)
	return &cp
}

func extractAttr(groups []string, attr slog.Attr, component *string, out map[string]any) {
	attr.Value = attr.Value.Resolve()
	if attr.Equal(slog.Attr{}) {
		return
	}
	if attr.Value.Kind() == slog.KindGroup {
		nextGroups := groups
		if attr.Key != "" {
			nextGroups = append(slices.Clone(groups), attr.Key)
		}
		for _, child := range attr.Value.Group() {
			extractAttr(nextGroups, child, component, out)
		}
		return
	}
	key := attr.Key
	if len(groups) > 0 {
		prefix := strings.Join(groups, ".")
		if key != "" {
			key = prefix + "." + key
		} else {
			key = prefix
		}
	}
	if key == "" {
		return
	}
	val := slogValueToAny(attr.Value)
	if len(groups) == 0 && strings.EqualFold(attr.Key, "component") {
		*component = fmt.Sprint(val)
		return
	}
	out[key] = val
}

func slogValueToAny(v slog.Value) any {
	switch v.Kind() {
	case slog.KindString:
		return v.String()
	case slog.KindBool:
		return v.Bool()
	case slog.KindInt64:
		return v.Int64()
	case slog.KindUint64:
		return v.Uint64()
	case slog.KindFloat64:
		return v.Float64()
	case slog.KindDuration:
		return v.Duration().String()
	case slog.KindTime:
		return v.Time().UTC()
	case slog.KindAny:
		anyVal := v.Any()
		if err, ok := anyVal.(error); ok {
			return err.Error()
		}
		if s, ok := anyVal.(fmt.Stringer); ok {
			return s.String()
		}
		return anyVal
	default:
		return v.String()
	}
}

type multiHandler struct {
	handlers []slog.Handler
}

func newMultiHandler(handlers ...slog.Handler) *multiHandler {
	out := make([]slog.Handler, 0, len(handlers))
	for _, h := range handlers {
		if h != nil {
			out = append(out, h)
		}
	}
	return &multiHandler{handlers: out}
}

func (m *multiHandler) Enabled(ctx context.Context, level slog.Level) bool {
	for _, h := range m.handlers {
		if h.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (m *multiHandler) Handle(ctx context.Context, record slog.Record) error {
	var errs []error
	for _, h := range m.handlers {
		if h.Enabled(ctx, record.Level) {
			if err := h.Handle(ctx, record.Clone()); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (m *multiHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Handler, len(m.handlers))
	for i, h := range m.handlers {
		next[i] = h.WithAttrs(attrs)
	}
	return &multiHandler{handlers: next}
}

func (m *multiHandler) WithGroup(name string) slog.Handler {
	next := make([]slog.Handler, len(m.handlers))
	for i, h := range m.handlers {
		next[i] = h.WithGroup(name)
	}
	return &multiHandler{handlers: next}
}

var (
	reURLUserPass = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@]+):([^/\s@]+)@`)
	reQuerySecret = regexp.MustCompile(`(?i)([?&\s]|^)((?:[a-z0-9_.-]*(?:api_key|apikey|api-key|token|secret|password|passwd)|key)=)([^&\s#"']+)`)
	reBearerAuth  = regexp.MustCompile(`(?i)\b(Bearer)\s+[A-Za-z0-9._~+/=-]+`)
	reBasicAuth   = regexp.MustCompile(`(?i)\b(Basic)\s+[A-Za-z0-9+/=:_-]{4,}`)
	reSkToken     = regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{4,}`)
	reGhpToken    = regexp.MustCompile(`\bghp_[A-Za-z0-9_]{4,}`)
	reGhoToken    = regexp.MustCompile(`\bgho_[A-Za-z0-9_]{4,}`)
	reXoxToken    = regexp.MustCompile(`\bxox[a-zA-Z][-_A-Za-z0-9]{4,}`)
	reAIzaToken   = regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{6,}`)
)

var sensitiveExactKeys = map[string]struct{}{
	"api_key":       {},
	"apikey":        {},
	"authorization": {},
	"auth":          {},
	"token":         {},
	"secret":        {},
	"password":      {},
	"passwd":        {},
	"cookie":        {},
	"set_cookie":    {},
	"credential":    {},
	"credentials":   {},
	"private_key":   {},
}

var sensitiveWordTokens = map[string]struct{}{
	"apikey":        {},
	"authorization": {},
	"secret":        {},
	"password":      {},
	"passwd":        {},
	"cookie":        {},
	"credential":    {},
	"credentials":   {},
}

func isSensitiveKey(key string) bool {
	trimmed := strings.TrimSpace(key)
	if trimmed == "" {
		return false
	}
	for _, seg := range strings.Split(trimmed, ".") {
		words := splitIdentifierWords(seg)
		if len(words) == 0 {
			continue
		}
		joined := strings.Join(words, "_")
		if _, ok := sensitiveExactKeys[joined]; ok {
			return true
		}
		for i, w := range words {
			if _, ok := sensitiveWordTokens[w]; ok {
				return true
			}
			if i+1 < len(words) {
				pair := w + "_" + words[i+1]
				if pair == "api_key" || pair == "private_key" || pair == "set_cookie" {
					return true
				}
			}
		}
		last := words[len(words)-1]
		if last == "token" || last == "auth" || words[0] == "auth" {
			return true
		}
	}
	return false
}

func splitIdentifierWords(seg string) []string {
	var words []string
	var cur strings.Builder
	runes := []rune(strings.TrimSpace(seg))
	flush := func() {
		if cur.Len() > 0 {
			words = append(words, strings.ToLower(cur.String()))
			cur.Reset()
		}
	}
	for i, r := range runes {
		if r == '_' || r == '-' || unicode.IsSpace(r) {
			flush()
			continue
		}
		if i > 0 && unicode.IsUpper(r) {
			prev := runes[i-1]
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
				flush()
			}
		}
		cur.WriteRune(r)
	}
	flush()
	return words
}

func redactString(s string) string {
	if s == "" {
		return s
	}
	s = reURLUserPass.ReplaceAllString(s, "${1}${2}:"+redactedValue+"@")
	s = reQuerySecret.ReplaceAllString(s, "${1}${2}"+redactedValue)
	s = reBearerAuth.ReplaceAllString(s, "${1} "+redactedValue)
	s = reBasicAuth.ReplaceAllString(s, "${1} "+redactedValue)
	s = reSkToken.ReplaceAllString(s, redactedValue)
	s = reGhpToken.ReplaceAllString(s, redactedValue)
	s = reGhoToken.ReplaceAllString(s, redactedValue)
	s = reXoxToken.ReplaceAllString(s, redactedValue)
	s = reAIzaToken.ReplaceAllString(s, redactedValue)
	return s
}

func redactValue(v any) any {
	switch val := v.(type) {
	case nil:
		return nil
	case string:
		return redactString(val)
	case []string:
		out := make([]string, len(val))
		for i, item := range val {
			out[i] = redactString(item)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = redactValue(item)
		}
		return out
	case map[string]any:
		return redactAttrs(val)
	case map[string]string:
		if val == nil {
			return nil
		}
		out := make(map[string]string, len(val))
		for k, item := range val {
			if isSensitiveKey(k) {
				out[k] = redactedValue
			} else {
				out[k] = redactString(item)
			}
		}
		return out
	case map[string][]string:
		if val == nil {
			return nil
		}
		out := make(map[string]any, len(val))
		for k, items := range val {
			if isSensitiveKey(k) {
				out[k] = redactedValue
				continue
			}
			cloned := make([]string, len(items))
			for i, item := range items {
				cloned[i] = redactString(item)
			}
			out[k] = cloned
		}
		return out
	case []map[string]any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = redactAttrs(item)
		}
		return out
	case []map[string]string:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = redactValue(item)
		}
		return out
	case error:
		return redactString(val.Error())
	default:
		return redactReflectValue(v)
	}
}

func redactReflectValue(v any) any {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return nil
	}
	switch rv.Kind() {
	case reflect.String:
		return redactString(rv.String())
	case reflect.Map:
		if rv.IsNil() {
			return nil
		}
		if rv.Type().Key().Kind() != reflect.String {
			return v
		}
		out := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			k := iter.Key().String()
			if isSensitiveKey(k) {
				out[k] = redactedValue
			} else {
				out[k] = redactValue(iter.Value().Interface())
			}
		}
		return out
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			return nil
		}
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			if rv.Kind() == reflect.Slice {
				return bytes.Clone(rv.Bytes())
			}
			return v
		}
		if rv.Type().Elem().Kind() == reflect.String {
			out := make([]string, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				out[i] = redactString(rv.Index(i).String())
			}
			return out
		}
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = redactValue(rv.Index(i).Interface())
		}
		return out
	default:
		return v
	}
}

func redactAttrs(attrs map[string]any) map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]any, len(attrs))
	for k, v := range attrs {
		if isSensitiveKey(k) {
			out[k] = redactedValue
		} else {
			out[k] = redactValue(v)
		}
	}
	return out
}

func redactEntry(entry LogEntry) LogEntry {
	entry.Message = redactString(entry.Message)
	entry.Component = redactString(entry.Component)
	entry.Attrs = redactAttrs(entry.Attrs)
	return entry
}

func cloneEntry(entry LogEntry) LogEntry {
	cp := entry
	if entry.Attrs != nil {
		cp.Attrs = cloneMap(entry.Attrs)
	}
	return cp
}

func cloneMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = cloneAny(v)
	}
	return out
}

func cloneAny(v any) any {
	switch val := v.(type) {
	case nil:
		return nil
	case map[string]any:
		return cloneMap(val)
	case map[string]string:
		if val == nil {
			return nil
		}
		out := make(map[string]string, len(val))
		for k, item := range val {
			out[k] = item
		}
		return out
	case map[string][]string:
		if val == nil {
			return nil
		}
		out := make(map[string][]string, len(val))
		for k, items := range val {
			out[k] = slices.Clone(items)
		}
		return out
	case []map[string]any:
		if val == nil {
			return nil
		}
		out := make([]map[string]any, len(val))
		for i, item := range val {
			out[i] = cloneMap(item)
		}
		return out
	case []map[string]string:
		if val == nil {
			return nil
		}
		out := make([]map[string]string, len(val))
		for i, item := range val {
			if item != nil {
				cp := make(map[string]string, len(item))
				for k, s := range item {
					cp[k] = s
				}
				out[i] = cp
			}
		}
		return out
	case []any:
		if val == nil {
			return nil
		}
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = cloneAny(item)
		}
		return out
	case []string:
		return slices.Clone(val)
	case []byte:
		return bytes.Clone(val)
	default:
		return cloneReflectAny(v)
	}
}

func cloneReflectAny(v any) any {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return nil
	}
	switch rv.Kind() {
	case reflect.Map:
		if rv.IsNil() {
			return nil
		}
		if rv.Type().Key().Kind() != reflect.String {
			return v
		}
		out := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			out[iter.Key().String()] = cloneAny(iter.Value().Interface())
		}
		return out
	case reflect.Slice:
		if rv.IsNil() {
			return nil
		}
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return bytes.Clone(rv.Bytes())
		}
		if rv.Type().Elem().Kind() == reflect.String {
			out := make([]string, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				out[i] = rv.Index(i).String()
			}
			return out
		}
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = cloneAny(rv.Index(i).Interface())
		}
		return out
	default:
		return v
	}
}
