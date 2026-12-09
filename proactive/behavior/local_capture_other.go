//go:build !linux

package behavior

import "context"

type noopFocusProvider struct{}

// NewOSFocusProvider returns a no-op sampler on platforms without built-in OS capture.
func NewOSFocusProvider() FocusProvider {
	return noopFocusProvider{}
}

func (noopFocusProvider) ActiveWindow(context.Context) (FocusSample, bool, error) {
	return FocusSample{}, false, nil
}
