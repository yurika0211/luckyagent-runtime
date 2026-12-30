package credentials

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGoogleResponseProjection(t *testing.T) {
	for _, tc := range []struct{ op, body, want string }{
		{"google_gmail_messages", `{}`, `{"messages":[]}`},
		{"google_gmail_messages", `{"resultSizeEstimate":0}`, `{"messages":[],"resultSizeEstimate":0}`},
		{"google_gmail_messages",
			`{"messages":[{"id":"m","threadId":"t","snippet":"private"}],"resultSizeEstimate":1,"nextPageToken":"private"}`,
			`{"messages":[{"id":"m","threadId":"t"}],"resultSizeEstimate":1}`},
		{"google_gmail_message",
			`{"id":"m","threadId":"t","raw":"private","payload":{"body":{"data":"private"},"headers":[
                {"name":"Bcc","value":"private"},{"name":"Subject","value":"ok","extra":"private"},
                {"name":"from","value":"sender"},{"name":"Date","value":"today"},{"name":"X-Other","value":"private"}]}}`,
			`{"id":"m","threadId":"t","payload":{"headers":[{"name":"Subject","value":"ok"},{"name":"from","value":"sender"},{"name":"Date","value":"today"}]}}`},
		{"google_calendar_events", `{}`, `{"items":[]}`},
		{"google_calendar_events",
			`{"items":[{"id":"e","summary":"demo","start":{"date":"2030-01-01","extra":"private"},"attendees":["private"]}],"organizer":"private"}`,
			`{"items":[{"id":"e","summary":"demo","start":{"date":"2030-01-01"}}]}`},
		{"google_calendar_event",
			`{"id":"e","status":"confirmed","end":{"dateTime":"2030-01-01T01:00:00Z","timeZone":"UTC"},"description":"private"}`,
			`{"id":"e","status":"confirmed","end":{"dateTime":"2030-01-01T01:00:00Z","timeZone":"UTC"}}`},
	} {
		got, err := googleResponse(tc.op, "application/json; charset=UTF-8", []byte(tc.body), "", "private")
		require.NoError(t, err)
		require.JSONEq(t, tc.want, string(got))
	}
}

func TestGoogleResponseRejectsUnsafeResults(t *testing.T) {
	const secret = "synthetic<&key"
	const jsonType = "application/json"
	for _, tc := range []struct{ op, media, body string }{
		{"unknown", jsonType, `{}`},
		{"google_gmail_messages", "text/html", `{}`},
		{"google_gmail_messages", "application/json; charset=invalid", `{}`},
		{"google_gmail_messages", jsonType, `null`},
		{"google_gmail_messages", jsonType, `{"error":{"message":"provider detail"}}`},
		{"google_gmail_messages", jsonType, `{"messages":[{}]}`},
		{"google_gmail_message", jsonType, `{}`},
		{"google_calendar_event", jsonType, `{"id":"e"}{}`},
		{"google_calendar_events", jsonType, `{"items":[{"id":"e","start":"wrong"}]}`},
		{"google_calendar_events", jsonType, `{"items":[{"id":"synthetic<&key"}]}`},
		{"google_gmail_message", jsonType, `{"id":"m","payload":{"headers":[{"name":"Subject","value":"synthetic\u003c\u0026key"}]}}`},
		{"google_calendar_event", jsonType, `{"id":"e","summary":"synthetic%3C%26key"}`},
		{"google_gmail_messages", jsonType, `{"messages":[{"id":"` + base64.StdEncoding.EncodeToString([]byte(secret)) + `"}]}`},
		// Escaping expands an otherwise small input beyond the output bound.
		{"google_calendar_event", jsonType, `{"id":"e","summary":"` + strings.Repeat("<", 45000) + `"}`},
	} {
		got, err := googleResponse(tc.op, tc.media, []byte(tc.body), "unrelated", secret)
		require.ErrorIs(t, err, ErrGoogleUnavailable)
		require.Nil(t, got)
	}
}
