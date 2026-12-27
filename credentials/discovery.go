package credentials

import (
	"context"
	"regexp"
	"strings"
)

// RecipeRanker sees only approved service/purpose labels. It returns one
// position in the supplied snapshot, or -1 for no confident match.
type RecipeRanker func(context.Context, string, []string) int
type recipeRankerKey struct{}

func WithRecipeRanker(ctx context.Context, rank RecipeRanker) context.Context {
	return context.WithValue(ctx, recipeRankerKey{}, rank)
}

// Do not vectorize IDs, paths, aliases, long opaque labels or token-shaped queries.
var publicWord = regexp.MustCompile(`^[\pL]{2,24}$`)

func (s *Store) semanticRecipe(ctx context.Context, q, scope string) (id, stamp string, err error) {
	rank, _ := ctx.Value(recipeRankerKey{}).(RecipeRanker)
	if rank == nil || !publicWord.MatchString(q) {
		return "", "", nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT r.id,c.updated_at,r.service,r.purpose
 FROM credential_recipes r JOIN credentials c USING(id)
 WHERE c.scope=? AND c.aad_version=2 AND r.state='active'
 ORDER BY r.id LIMIT 129`, scope)
	if err != nil {
		return "", "", err
	}
	defer rows.Close()
	type ref struct{ id, stamp string }
	var refs []ref
	var docs []string
	for rows.Next() {
		var key ref
		var service, purpose string
		if err = rows.Scan(&key.id, &key.stamp, &service, &purpose); err != nil {
			return "", "", err
		}
		if service == q || purpose == q {
			return "", "", nil
		}
		if !publicWord.MatchString(service) || !publicWord.MatchString(purpose) {
			continue
		}
		refs = append(refs, key)
		docs = append(docs, strings.Join([]string{service, purpose}, " "))
	}
	if err = rows.Err(); err != nil {
		return "", "", err
	}
	if len(docs) == 0 || len(docs) > 128 || ctx.Err() != nil {
		return "", "", ctx.Err()
	}
	i := rank(ctx, q, docs)
	if i < 0 || i >= len(refs) {
		return "", "", nil
	}
	return refs[i].id, refs[i].stamp, ctx.Err()
}
