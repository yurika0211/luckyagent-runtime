package credentials

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"strings"
	"unicode/utf8"
)

type googleMessageRef struct {
	ID       string `json:"id"`
	ThreadID string `json:"threadId,omitempty"`
}

type googleEventTime struct {
	Date     string `json:"date,omitempty"`
	DateTime string `json:"dateTime,omitempty"`
	TimeZone string `json:"timeZone,omitempty"`
}

type googleEventView struct {
	ID      string           `json:"id"`
	Summary string           `json:"summary,omitempty"`
	Status  string           `json:"status,omitempty"`
	Start   *googleEventTime `json:"start,omitempty"`
	End     *googleEventTime `json:"end,omitempty"`
}

func googleProjection(operation string, body []byte) any {
	switch operation {
	case "google_gmail_messages":
		var list struct {
			Messages []googleMessageRef `json:"messages"`
			Estimate *int64             `json:"resultSizeEstimate,omitempty"`
		}
		if json.Unmarshal(body, &list) != nil || (list.Estimate != nil && *list.Estimate < 0) {
			return nil
		}
		for _, m := range list.Messages {
			if m.ID == "" {
				return nil
			}
		}
		if list.Messages == nil {
			list.Messages = []googleMessageRef{}
		}
		return list
	case "google_gmail_message":
		var msg struct {
			googleMessageRef
			Payload *struct {
				Headers []struct {
					Name  string `json:"name"`
					Value string `json:"value"`
				} `json:"headers"`
			} `json:"payload,omitempty"`
		}
		if json.Unmarshal(body, &msg) != nil || msg.ID == "" {
			return nil
		}
		if msg.Payload != nil {
			headers := msg.Payload.Headers[:0]
			for _, h := range msg.Payload.Headers {
				switch strings.ToLower(h.Name) {
				case "subject", "from", "date":
					headers = append(headers, h)
				}
			}
			msg.Payload.Headers = headers
		}
		return msg
	case "google_calendar_events":
		var list struct {
			Items []googleEventView `json:"items"`
		}
		if json.Unmarshal(body, &list) != nil {
			return nil
		}
		for _, event := range list.Items {
			if event.ID == "" {
				return nil
			}
		}
		if list.Items == nil {
			list.Items = []googleEventView{}
		}
		return list
	case "google_calendar_event":
		var event googleEventView
		if json.Unmarshal(body, &event) != nil || event.ID == "" {
			return nil
		}
		return event
	}
	return nil
}

func googleResponse(operation, media string, body []byte, secrets ...string) (json.RawMessage, error) {
	kind, params, err := mime.ParseMediaType(media)
	if err != nil || kind != "application/json" || len(params) > 1 || (len(params) == 1 && !strings.EqualFold(params["charset"], "utf-8")) {
		return nil, ErrGoogleUnavailable
	}
	// A provider error must never look like a successful empty list.
	var envelope *struct {
		Error json.RawMessage `json:"error"`
	}
	if !utf8.Valid(body) || json.Unmarshal(body, &envelope) != nil || envelope == nil || envelope.Error != nil {
		return nil, ErrGoogleUnavailable
	}
	view := googleProjection(operation, body)
	if view == nil {
		return nil, ErrGoogleUnavailable
	}
	out, err := json.Marshal(view)
	if err != nil || len(out) > 256<<10 {
		return nil, ErrGoogleUnavailable
	}

	// Check both wire bytes and decoded strings: JSON escaping can hide a
	// reflected credential, including inside an otherwise allowed header.
	var guards []mapScrubber
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if bytes.Contains(out, []byte(secret)) {
			return nil, ErrGoogleUnavailable
		}
		guards = append(guards, mapResponseScrubber([]byte(secret)))
	}
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		token, err := dec.Token()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, ErrGoogleUnavailable
		}
		if value, ok := token.(string); ok {
			for _, guard := range guards {
				if guard.sensitive(value) {
					return nil, ErrGoogleUnavailable
				}
			}
		}
	}
}
