package credentials

import (
	"context"
	"regexp"
	"strings"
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

var metadataTerm = regexp.MustCompile(`^[\pL\pN][\pL\pN_.-]{1,63}$`)

// MetadataQuery normalizes the exact scope and a single literal task keyword.
// Kind is a filter only. There is no list-all or wildcard operation.
func MetadataQuery(query, scope, kind string) (string, string, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	scope, err := NormalizeScope(scope)
	if err != nil || !metadataTerm.MatchString(q) || !label.MatchString(scope) || (kind != "" && kind != "generic" && kind != "managed_http") {
		return "", "", ErrRestricted
	}
	return q, scope, nil
}

// FindMetadata is for a host-approved lookup on this store only. The host
// must authorize this exact scope and filter for every call. No secret column
// or vector engine is consulted, including on the legacy path.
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
 (c.aad_version=2 AND c.kind='managed_http' AND r.state='active' AND (r.expires=0 OR r.expires>unixepoch()))))
 SELECT id,kind,scope,status,nickname,service,purpose FROM visible
 WHERE instr(lower(id),?)>0 OR instr(lower(nickname),?)>0 OR service=? OR purpose=?
 ORDER BY (lower(id)=? OR lower(nickname)=?) DESC,id LIMIT 3`, scope, kind, kind, q, q, q, q, q, q)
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
		if m.Kind == "managed_http" && (!label.MatchString(m.Alias) || !label.MatchString(m.Service) || !label.MatchString(m.Purpose)) {
			return nil, ErrRestricted
		}
		out = append(out, m)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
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
