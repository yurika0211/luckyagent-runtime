package session

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
)

const MainConversationPrefix = "la-main-"

const conversationDeliverySchema = `
CREATE TABLE IF NOT EXISTS main_conversations (
	owner TEXT PRIMARY KEY,
	session_id TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS conversation_delivery (
	sequence INTEGER PRIMARY KEY AUTOINCREMENT,
	session_id TEXT NOT NULL,
	task_id TEXT NOT NULL,
	status TEXT NOT NULL,
	delivery_scope_id TEXT NOT NULL DEFAULT '',
	payload TEXT NOT NULL,
	observed_at INTEGER NOT NULL,
	UNIQUE (session_id, task_id)
);
CREATE INDEX IF NOT EXISTS conversation_delivery_session
	ON conversation_delivery (session_id, sequence DESC);
CREATE TABLE IF NOT EXISTS conversation_reads (
	session_id TEXT PRIMARY KEY,
	through INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS conversation_return_state (
	session_id TEXT PRIMARY KEY,
	cursor INTEGER NOT NULL DEFAULT 0,
	last_ack INTEGER NOT NULL DEFAULT 0,
	device_id TEXT NOT NULL DEFAULT '',
	ticket TEXT NOT NULL DEFAULT '',
	valid_until INTEGER NOT NULL DEFAULT 0,
	offered_through INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS conversation_return_receipts (
	ticket TEXT PRIMARY KEY,
	session_id TEXT NOT NULL,
	device_id TEXT NOT NULL,
	acked_at INTEGER NOT NULL,
	helpful INTEGER,
	intrusive INTEGER
);
`

// ConversationDelivery stores the inbox and presentation receipts independently
// of the execution queue and the conversation transcript.
type ConversationDelivery struct {
	db *sql.DB
}

type ConversationTask struct {
	Sequence           int64  `json:"sequence"`
	TaskID             string `json:"task_id"`
	ExecutionSessionID string `json:"execution_session_id,omitempty"`
	OriginSessionID    string `json:"origin_session_id,omitempty"`
	DeliverySessionID  string `json:"delivery_session_id"`
	DeliveryScopeID    string `json:"-"`
	RunGeneration      int64  `json:"run_generation,omitempty"`
	Status             string `json:"status"`
	Title              string `json:"title"`
	Summary            string `json:"summary,omitempty"`
}

type ConversationInbox struct {
	Items       []ConversationTask `json:"items"`
	ReadThrough int64              `json:"read_through"`
}

func OpenConversationDelivery(path string) (*ConversationDelivery, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}
	// Journal and receipts are primary data, independent of the derived session
	// index. Immediate transactions serialize claims across server processes.
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_busy_timeout=3000&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(conversationDeliverySchema); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &ConversationDelivery{db: db}, nil
}

func (s *ConversationDelivery) Close() error {
	return s.db.Close()
}

// MainID allocates a random ID once per owner. Merely looking up the main ID
// (for permission checks or older clients) does not create a conversation.
func (s *ConversationDelivery) MainID(ctx context.Context, owner string, create bool) (string, error) {
	if owner == "" {
		return "", nil
	}
	if create {
		if _, err := s.db.ExecContext(ctx, `INSERT INTO main_conversations (owner, session_id)
			VALUES (?, ?) ON CONFLICT(owner) DO NOTHING`, owner, MainConversationPrefix+uuid.NewString()); err != nil {
			return "", err
		}
	}
	var id string
	err := s.db.QueryRowContext(ctx, "SELECT session_id FROM main_conversations WHERE owner = ?", owner).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return id, err
}

func (s *ConversationDelivery) MainOwner(ctx context.Context, id string) (string, error) {
	var owner string
	err := s.db.QueryRowContext(ctx, "SELECT owner FROM main_conversations WHERE session_id = ?", id).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return owner, err
}

// ProjectTask is safe to replay. A changed projection gets a new sequence, and
// an older observation cannot overwrite the current row. Task IDs are stable
// through Worker retries and the inbox retains one row for each task.
func (s *ConversationDelivery) ProjectTask(ctx context.Context, task ConversationTask, observedAt time.Time) error {
	if task.TaskID == "" || task.DeliverySessionID == "" || task.Status == "" {
		return fmt.Errorf("conversation task, status, and delivery session are required")
	}
	task.Sequence = 0
	raw, err := json.Marshal(task)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO conversation_delivery
		(session_id, task_id, status, delivery_scope_id, payload, observed_at) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(session_id, task_id) DO UPDATE SET
			sequence = CASE WHEN payload <> excluded.payload THEN excluded.sequence ELSE sequence END,
			status = excluded.status, delivery_scope_id = excluded.delivery_scope_id,
			payload = excluded.payload, observed_at = excluded.observed_at
		WHERE excluded.observed_at > observed_at OR
			(excluded.observed_at = observed_at AND payload <> excluded.payload)`,
		task.DeliverySessionID, task.TaskID, task.Status, task.DeliveryScopeID, string(raw), observedAt.UnixNano())
	return err
}

func (s *ConversationDelivery) Inbox(ctx context.Context, id string, limit int) (ConversationInbox, error) {
	out := ConversationInbox{Items: []ConversationTask{}}
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(
		(SELECT through FROM conversation_reads WHERE session_id = ?), 0)`, id).
		Scan(&out.ReadThrough); err != nil {
		return out, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sequence, delivery_scope_id, payload FROM conversation_delivery
		WHERE session_id = ? ORDER BY sequence DESC LIMIT ?`, id, limit)
	if err != nil {
		return out, err
	}
	out.Items, err = readConversationTasks(rows)
	return out, err
}

func readConversationTasks(rows *sql.Rows) ([]ConversationTask, error) {
	defer rows.Close()
	items := []ConversationTask{}
	for rows.Next() {
		var seq int64
		var scope string
		var raw []byte
		if err := rows.Scan(&seq, &scope, &raw); err != nil {
			return nil, err
		}
		var task ConversationTask
		if err := json.Unmarshal(raw, &task); err != nil {
			return nil, err
		}
		task.Sequence, task.DeliveryScopeID = seq, scope
		items = append(items, task)
	}
	return items, rows.Err()
}

func (s *ConversationDelivery) AckInbox(ctx context.Context, id string, through int64) (bool, error) {
	if through <= 0 {
		return false, nil
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO conversation_reads (session_id, through)
		SELECT ?, ? WHERE ? <= (SELECT COALESCE(MAX(sequence), 0) FROM conversation_delivery WHERE session_id = ?)
		ON CONFLICT(session_id) DO UPDATE SET through = MAX(through, excluded.through)`, id, through, through, id)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	return changed != 0, err
}

type ConversationReturn struct {
	Ticket string             `json:"ticket"`
	Items  []ConversationTask `json:"items"`
	Recap  string             `json:"recap,omitempty"`
}

const conversationReturnLease = 30 * time.Second
const minimumReturnInterval = 4 * time.Hour

func (s *ConversationDelivery) ClaimReturn(ctx context.Context, sessionID, deviceID string, now time.Time, interval time.Duration, recap string, recapAt time.Time, allowNeutral bool) (*ConversationReturn, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO conversation_return_state (session_id) VALUES (?)
		ON CONFLICT(session_id) DO NOTHING`, sessionID); err != nil {
		return nil, err
	}
	var cursor, lastAck, validUntil int64
	if err := tx.QueryRowContext(ctx, `SELECT cursor, last_ack, valid_until FROM conversation_return_state
		WHERE session_id = ?`, sessionID).Scan(&cursor, &lastAck, &validUntil); err != nil {
		return nil, err
	}
	if now.UnixNano() < validUntil || (lastAck != 0 && now.Sub(time.Unix(0, lastAck)) < max(interval, minimumReturnInterval)) {
		return nil, nil
	}
	if lastAck != 0 && !recapAt.After(time.Unix(0, lastAck)) {
		recap = ""
	}
	rows, err := tx.QueryContext(ctx, `SELECT sequence, delivery_scope_id, payload FROM conversation_delivery
		WHERE session_id = ? AND sequence > ?
			AND status IN ('running','completed','partial','waiting_approval','blocked')
		ORDER BY sequence DESC LIMIT 3`, sessionID, cursor)
	if err != nil {
		return nil, err
	}
	items, err := readConversationTasks(rows)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 && !allowNeutral {
		return nil, nil
	}
	var version int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(sequence), 0) FROM conversation_delivery WHERE session_id = ?", sessionID).Scan(&version); err != nil {
		return nil, err
	}
	ticket := uuid.NewString()
	if _, err := tx.ExecContext(ctx, `UPDATE conversation_return_state SET ticket = ?, device_id = ?, valid_until = ?,
		offered_through = ? WHERE session_id = ?`, ticket, deviceID, now.Add(conversationReturnLease).UnixNano(), version, sessionID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &ConversationReturn{Ticket: ticket, Items: items, Recap: recap}, nil
}

// SettleReturn commits the right to show a prompt before the client displays
// it. A lost response can retry the same ticket. Pending or abandoned claims
// never advance the cursor. A newer task projection invalidates a stale prompt.
func (s *ConversationDelivery) SettleReturn(ctx context.Context, sessionID, deviceID, ticket string, now time.Time, show bool) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var done bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM conversation_return_receipts
		WHERE session_id = ? AND device_id = ? AND ticket = ?)`, sessionID, deviceID, ticket).Scan(&done); err != nil {
		return false, err
	}
	if done {
		return show, nil
	}
	var version, current int64
	err = tx.QueryRowContext(ctx, `SELECT offered_through,
		(SELECT COALESCE(MAX(sequence), 0) FROM conversation_delivery WHERE session_id = ?)
		FROM conversation_return_state WHERE session_id = ? AND device_id = ? AND ticket = ? AND valid_until > ?`,
		sessionID, sessionID, deviceID, ticket, now.UnixNano()).Scan(&version, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	show = show && current == version
	if show {
		if _, err := tx.ExecContext(ctx, "INSERT INTO conversation_return_receipts (ticket, session_id, device_id, acked_at) VALUES (?, ?, ?, ?)",
			ticket, sessionID, deviceID, now.UnixNano()); err != nil {
			return false, err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE conversation_return_state SET cursor = MAX(cursor, ?), last_ack = ? WHERE session_id = ?",
			version, now.UnixNano(), sessionID); err != nil {
			return false, err
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE conversation_return_state SET ticket = '', device_id = '', valid_until = 0 WHERE session_id = ?", sessionID); err != nil {
		return false, err
	}
	return show, tx.Commit()
}

// ReturnTasks rereads the items covered by the current lease so the host can
// recheck each grant and task disposition immediately before acknowledgment.
func (s *ConversationDelivery) ReturnTasks(ctx context.Context, sessionID, deviceID, ticket string) ([]ConversationTask, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT d.sequence, d.delivery_scope_id, d.payload
		FROM conversation_return_state r JOIN conversation_delivery d ON d.session_id = r.session_id
		WHERE r.session_id = ? AND r.device_id = ? AND r.ticket = ?
			AND d.sequence > r.cursor AND d.sequence <= r.offered_through
			AND d.status IN ('running','completed','partial','waiting_approval','blocked')
		ORDER BY d.sequence DESC LIMIT 3`, sessionID, deviceID, ticket)
	if err != nil {
		return nil, err
	}
	return readConversationTasks(rows)
}

func (s *ConversationDelivery) ReturnFeedback(ctx context.Context, sessionID, ticket string, helpful, intrusive *bool) (bool, error) {
	result, err := s.db.ExecContext(ctx, `UPDATE conversation_return_receipts
		SET helpful = COALESCE(?, helpful), intrusive = COALESCE(?, intrusive)
		WHERE session_id = ? AND ticket = ?`, helpful, intrusive, sessionID, ticket)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	return changed != 0, err
}
