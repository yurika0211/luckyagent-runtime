package credentials

import (
	"context"
	"github.com/yurika0211/luckyagent-runtime/internal/lexical"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

// PublicMatch deliberately excludes timestamps, HTTP destinations, authentication
// parameters and storage internals. Legacy records have no inferred purpose.
type PublicMatch struct {
	Ref     string `json:"credential_ref"`
	Kind    string `json:"kind"`
	Scope   string `json:"scope"`
	State   string `json:"state"`
	Alias   string `json:"alias,omitempty"`
	Service string `json:"service,omitempty"`
	Purpose string `json:"purpose,omitempty"`
}

var metadataTerm = regexp.MustCompile(`^[\pL\pN][\pL\pN_. ，。？！、?,-]{1,119}$`)

// MetadataQuery normalizes the exact scope and a short task description.
// Kind is a filter only. There is no list-all or wildcard operation.
func MetadataQuery(query, scope, kind string) (string, string, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	scope, err := NormalizeScope(scope)
	if err != nil || strings.Contains(q, " or ") || strings.Contains(q, " and 1") || !metadataTerm.MatchString(q) || !label.MatchString(scope) || (kind != "" && kind != "generic" && kind != "managed_http" && kind != NetEaseMailKind) {
		return "", "", ErrRestricted
	}
	return q, scope, nil
}

// FindMetadata is for a host-approved lookup on this store only. The host
// must authorize this exact scope and filter for every call. No secret column
// is selected. Only opted-in service and purpose labels can be embedded.
func (s *Store) FindMetadata(ctx context.Context, query, scope, kind string) ([]PublicMatch, error) {
	q, scope, err := MetadataQuery(query, scope, kind)
	if err != nil {
		return nil, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `
 WITH visible AS (
 SELECT c.id,c.kind,c.scope,
 CASE WHEN c.aad_version=1 THEN 'legacy' ELSE r.state END AS status,
 coalesce(json_extract(r.profile,'$.alias'),'') AS nickname,
 coalesce(r.service,'') AS service,coalesce(r.purpose,'') AS purpose
 FROM credentials c LEFT JOIN credential_recipes r ON c.id=r.id AND c.aad_version=2
 WHERE c.scope=? AND (?='' OR c.kind=?) AND
 ((c.aad_version=1 AND c.kind='generic') OR
 (c.aad_version=2 AND c.kind IN ('managed_http','managed_mail') AND r.state='active' AND (r.expires=0 OR r.expires>unixepoch()))))
 SELECT id,kind,scope,status,nickname,service,purpose FROM visible
 ORDER BY (lower(id)=? OR lower(nickname)=?) DESC,id LIMIT 513`, scope, kind, kind, q, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]PublicMatch, 0, 3)
	for rows.Next() {
		var m PublicMatch
		if err = rows.Scan(&m.Ref, &m.Kind, &m.Scope, &m.State, &m.Alias, &m.Service, &m.Purpose); err != nil {
			return nil, err
		}
		if _, err = ValidateID(m.Ref); err != nil {
			return nil, ErrRestricted
		}
		if (m.Kind == "managed_http" || m.Kind == NetEaseMailKind) && (!label.MatchString(m.Alias) || !label.MatchString(m.Service) || !label.MatchString(m.Purpose)) {
			return nil, ErrRestricted
		}
		out = append(out, m)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	out = rankMetadata(ctx, q, out)
	if len(out) == 0 {
		if err = audit(ctx, tx, "", "metadata_miss"); err != nil {
			return nil, err
		}
	}
	for _, m := range out {
		if err = audit(ctx, tx, m.Ref, "metadata_lookup"); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

// Exact references outrank lexical matches. The vector lane only breaks
// ties or supplies one high-confidence semantic result, never a catalog.
func rankMetadata(ctx context.Context, q string, rows []PublicMatch) []PublicMatch {
	terms := []string{}
	for _, v := range lexical.Unique(lexical.Terms(q)) {
		switch v {
		case "the", "for", "to", "my", "please", "and", "use", "find", "credential", "credentials", "generic", "managed_http", "managed_mail", "key", "token", "password", "secret":
			continue
		}
		if utf8.RuneCountInString(v) >= 2 {
			terms = append(terms, v)
		}
	}
	corpus := map[string]string{}
	var labels, refs []string
	for _, m := range rows {
		corpus[m.Ref] = strings.NewReplacer("-", " ", "_", " ").Replace(strings.Join([]string{m.Ref, m.Alias, m.Service, m.Purpose}, " "))
		if (m.Kind == "managed_http" || m.Kind == NetEaseMailKind) && publicWord.MatchString(m.Service) && publicWord.MatchString(m.Purpose) {
			labels = append(labels, m.Service+" "+m.Purpose)
			refs = append(refs, m.Ref)
		}
	}
	scores, maxScore := lexical.Scores(strings.Join(terms, " "), corpus)
	safe := len(terms) > 0 && len(terms) <= 8
	for _, word := range terms {
		safe = safe && publicWord.MatchString(word)
	}
	best := ""
	if rank, _ := ctx.Value(recipeRankerKey{}).(RecipeRanker); rank != nil && safe && len(labels) > 0 && len(labels) <= 128 {
		if idx := rank(ctx, strings.Join(terms, " "), labels); idx >= 0 && idx < len(refs) {
			best = refs[idx]
		}
	}
	weights := map[string]float64{}
	out := make([]PublicMatch, 0, len(rows))
	for _, m := range rows {
		text := strings.ToLower(corpus[m.Ref])
		weight := 0.0
		if strings.EqualFold(m.Ref, q) || strings.EqualFold(m.Alias, q) {
			weight = 10
		} else if strings.Contains(strings.ToLower(m.Ref), q) || strings.Contains(strings.ToLower(m.Alias), q) {
			weight = 5
		} else if maxScore > 0 && scores[m.Ref] > 0 {
			// One shared Han character alone is insufficient evidence.
			for _, term := range terms {
				if strings.Contains(text, term) {
					weight = scores[m.Ref] / maxScore
					break
				}
			}
		}
		if best == m.Ref {
			weight += 1.1
		}
		if weight > 0 {
			out = append(out, m)
			weights[m.Ref] = weight
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return weights[out[i].Ref] > weights[out[j].Ref] })
	return out[:min(len(out), 3)]
}
