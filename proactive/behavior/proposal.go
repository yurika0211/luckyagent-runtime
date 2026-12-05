package behavior

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"unicode"
)

// ResearchProposal is a concrete research opportunity. It is not a task.
// This package records it and does not call the orchestrator.
type ResearchProposal struct {
	ProposalID        string
	Fingerprint       string
	Project           string
	Goal              string
	Question          string
	ExpectedOutput    string
	Acceptance        []string
	Evidence          []string
	SnapshotSeq       uint64
	MergeIntoExisting bool
}

// Opportunity reads one intent. Unknown, or an intent with no concrete
// question and no acceptance criteria, produces no proposal. A fingerprint
// that already has an open proposal records merge evidence and does not
// create a second proposal. Similarity is not an input: project, goal, and
// question are compared only after normalization.
func (s *Store) Opportunity(scopeID string, seq uint64, intent Intent, openFingerprints map[string]bool) (ResearchProposal, bool) {
	if intent.Unknown || strings.TrimSpace(intent.Question) == "" || len(intent.Acceptance()) == 0 {
		return ResearchProposal{}, false
	}
	fingerprint := Fingerprint(intent.Project, intent.Goal, intent.Question)
	if openFingerprints[fingerprint] {
		return ResearchProposal{
			Fingerprint:       fingerprint,
			Project:           normalizeText(intent.Project),
			Goal:              normalizeText(intent.Goal),
			Question:          normalizeText(intent.Question),
			Evidence:          append([]string(nil), intent.Evidence...),
			SnapshotSeq:       seq,
			MergeIntoExisting: true,
		}, true
	}
	return ResearchProposal{
		ProposalID:     fingerprint + ":" + itoa(seq),
		Fingerprint:    fingerprint,
		Project:        normalizeText(intent.Project),
		Goal:           normalizeText(intent.Goal),
		Question:       normalizeText(intent.Question),
		ExpectedOutput: strings.TrimSpace(intent.Goal),
		Acceptance:     intent.Acceptance(),
		Evidence:       append([]string(nil), intent.Evidence...),
		SnapshotSeq:    seq,
	}, true
}

// Fingerprint is the normalized project, goal, and question. Two intents with
// any of those three different do not share a fingerprint, however similar
// their wording is before normalization.
func Fingerprint(project, goal, question string) string {
	sum := sha256.Sum256([]byte(normalizeText(project) + "\n" + normalizeText(goal) + "\n" + normalizeText(question)))
	return hex.EncodeToString(sum[:])
}

func normalizeText(text string) string {
	fields := strings.FieldsFunc(strings.ToLower(text), unicode.IsSpace)
	return strings.Join(fields, " ")
}

func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// Acceptance is the concrete done condition carried on the intent. An empty
// list means there is no research opportunity yet.
func (intent Intent) Acceptance() []string {
	if intent.Unknown || strings.TrimSpace(intent.Question) == "" {
		return nil
	}
	return intent.AcceptanceCriteria
}
