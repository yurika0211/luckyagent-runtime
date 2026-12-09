//go:build !linux

package behavior

import "context"

type noopFocusProvider struct{}

// NewOSFocusProvider returns a no-op sampler on platforms without built-in OS capture.
func NewOSFocusProvider() FocusProvider {
	return noopFocusProvider{}
}

// NewOSFocusProviderWithPlatform returns a no-op sampler on platforms without built-in OS capture.
func NewOSFocusProviderWithPlatform(string) FocusProvider {
	return noopFocusProvider{}
}

func (noopFocusProvider) ActiveWindow(context.Context) (FocusSample, bool, error) {
	return FocusSample{}, false, nil
}

func (noopFocusProvider) ObserveWindow(context.Context) (FocusObservation, error) {
	return FocusObservation{State: FocusStateUnsupported, Reason: "platform_unsupported"}, nil
}

func (noopFocusProvider) Status() FocusProviderStatus {
	return FocusProviderStatus{
		Provider:  "noop",
		Available: false,
		State:     FocusStateUnsupported,
		Reason:    "platform_unsupported",
	}
}
