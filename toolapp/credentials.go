package tool

import (
	"context"
	"fmt"
	"github.com/yurika0211/luckyagent-runtime/credentials"
	toolkit "github.com/yurika0211/luckyagent-tools"
	"net/http"
	"strings"
)

type credentialProvider struct{ homeDir string }

func (p credentialProvider) WithCredential(ctx context.Context, ref string, use func([]byte) error) error {
	if strings.TrimSpace(p.homeDir) == "" {
		return fmt.Errorf("credential home directory is unavailable")
	}
	store, err := credentials.NewStore(p.homeDir)
	if err != nil {
		return err
	}
	defer store.Close()
	return store.WithCredential(ctx, ref, use)
}
func NewEphemeralCredentialToolService(home string) *toolkit.EphemeralCredentialToolService {
	return toolkit.NewEphemeralCredentialToolService(credentialProvider{home})
}
func NewEphemeralCredentialTerminalToolService(home string) *toolkit.EphemeralCredentialTerminalToolService {
	return toolkit.NewEphemeralCredentialTerminalToolService(credentialProvider{home})
}

func (p credentialProvider) WithHTTP(ctx context.Context, id string, req *http.Request, client *http.Client, auth, scope string, use func([]byte) error) error {
	store, err := credentials.NewStore(p.homeDir)
	if err != nil {
		return err
	}
	defer store.Close()
	return store.WithHTTP(ctx, id, req, client, auth, scope, use)
}
func (p credentialProvider) FindRecipe(ctx context.Context, session, q, scope string) (string, error) {
	store, err := credentials.NewStore(p.homeDir)
	if err != nil {
		return "", err
	}
	defer store.Close()
	return store.FindRecipe(ctx, session, q, scope)
}

var _ toolkit.HTTPOnlyProvider = credentialProvider{}
var _ toolkit.RecipeFinder = credentialProvider{}

func (p credentialProvider) WithScopedCredential(ctx context.Context, id, scope string, use func([]byte) error) error {
	store, err := credentials.NewStore(p.homeDir)
	if err != nil {
		return err
	}
	defer store.Close()
	return store.WithScopedCredential(ctx, id, scope, use)
}
