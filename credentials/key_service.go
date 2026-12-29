package credentials

import (
	"context"
	"crypto/subtle"
	"errors"
	"path/filepath"
	"regexp"
	"sync"
)

// KeyService is supplied by the trusted host only. Implementations authenticate
// aad and return newly allocated buffers. They never receive payloads or KEKs.
type KeyService interface {
	Wrap(ctx context.Context, dek, aad []byte) (wrapped, nonce []byte, err error)
	Unwrap(ctx context.Context, wrapped, nonce, aad []byte) (dek []byte, err error)
}

var ErrKeyService = errors.New("credential key service unavailable")
var keyLabel = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,64}$`)

// NewStoreWithKeys selects the active write key. No migration takes place on
// open. A key id is resolved exclusively through the host's fixed allowlist.
func NewStoreWithKeys(home, active string, keys map[string]KeyService) (*Store, error) {
	services := make(map[string]KeyService, len(keys))
	for id, k := range keys {
		if id == keyID || !keyLabel.MatchString(id) || k == nil {
			return nil, ErrKeyService
		}
		services[id] = k
	}
	if active == "" {
		active = keyID
	}
	if active != keyID && services[active] == nil {
		return nil, ErrKeyService
	}
	s, err := openStore(home)
	if err != nil {
		return nil, err
	}
	s.services = services
	s.active = active
	return s, nil
}
func (s *Store) wrap(ctx context.Context, id string, dek, aad []byte) ([]byte, []byte, error) {
	if id == keyID {
		return seal(s.kek, dek, aad)
	}
	service := s.services[id]
	if service == nil {
		return nil, nil, ErrKeyService
	}
	w, n, err := service.Wrap(ctx, dek, aad)
	if err != nil || len(w) == 0 || len(n) == 0 || len(w) > 65536 || len(n) > 1024 {
		return nil, nil, ErrKeyService
	}
	check, err := s.unwrap(ctx, id, w, n, aad)
	defer zero(check)
	if err != nil || subtle.ConstantTimeCompare(check, dek) != 1 {
		return nil, nil, ErrKeyService
	}
	return w, n, nil
}
func (s *Store) unwrap(ctx context.Context, id string, w, n, aad []byte) ([]byte, error) {
	if id == keyID {
		return open(s.kek, w, n, aad)
	}
	service := s.services[id]
	if service == nil {
		return nil, ErrKeyService
	}
	dek, err := service.Unwrap(ctx, w, n, aad)
	if err != nil || len(dek) != dekSize {
		zero(dek)
		return nil, ErrKeyService
	}
	return dek, nil
}

// Rewrap moves only explicitly selected envelopes to the active key. Pass
// the old key as active to reverse the operation before removing any key.
// The existing replacement trigger clears recipe indexes on every UPDATE,
// so preserve the public index inside the same transaction.
func (s *Store) Rewrap(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return ErrRestricted
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, id := range ids {
		var kind, scope, key string
		var v int
		var w, n []byte
		if err = tx.QueryRowContext(ctx, "SELECT kind,scope,key_id,aad_version,wrapped_dek,wrap_nonce FROM credentials WHERE id=?", id).Scan(&kind, &scope, &key, &v, &w, &n); err != nil {
			return ErrKeyService
		}
		if key == s.active {
			continue
		}
		aad := wrapAssociatedData(associatedData(id, kind, scope, v))
		dek, err := s.unwrap(ctx, key, w, n, aad)
		if err != nil {
			return ErrKeyService
		}
		next, nonce, err := s.wrap(ctx, s.active, dek, aad)
		zero(dek)
		if err != nil {
			return ErrKeyService
		}
		var service, purpose, profile, state string
		var expires int64
		if v == managedVersion {
			if err = tx.QueryRowContext(ctx, "SELECT service,purpose,profile,state,expires FROM credential_recipes WHERE id=?", id).Scan(&service, &purpose, &profile, &state, &expires); err != nil {
				return ErrRestricted
			}
		}
		if _, err = tx.ExecContext(ctx, "UPDATE credentials SET wrapped_dek=?,wrap_nonce=?,key_id=? WHERE id=?", next, nonce, s.active, id); err != nil {
			return err
		}
		if v == managedVersion {
			if _, err = tx.ExecContext(ctx, "INSERT INTO credential_recipes VALUES(?,?,?,?,?,?)", id, service, purpose, profile, state, expires); err != nil {
				return err
			}
		}
		if err = audit(ctx, tx, id, "key_rewrapped"); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ConfigureKeyServices pins host-provided implementations once at startup,
// before opening any stores. No URLs, credentials or keys come from a model.
// NewStore uses the same on-disk database as NewStore.
type keyConfig struct {
	active   string
	services map[string]KeyService
}

var configured sync.Map

func ConfigureKeyServices(home, active string, services map[string]KeyService) error {
	if !filepath.IsAbs(home) {
		return ErrKeyService
	}
	s, err := NewStoreWithKeys(home, active, services)
	if err != nil {
		return err
	}
	defer s.Close()
	if _, loaded := configured.LoadOrStore(filepath.Clean(home), keyConfig{s.active, s.services}); loaded {
		return ErrKeyService
	}
	return nil
}
