package behavior

import "fmt"

// UploadGate is the separate authorization switch in front of a remote model.
// A sealed batch stays sealed when upload is not authorized.
type UploadGate struct {
	Authorized bool
	Calls      int
}

type IntentModel interface {
	Recognize(batch Batch) error
}

func (g *UploadGate) Send(batch Batch, model IntentModel) error {
	if g == nil || !g.Authorized {
		return nil
	}
	if model == nil {
		return fmt.Errorf("intent model is required when upload is authorized")
	}
	g.Calls++
	return model.Recognize(batch)
}
