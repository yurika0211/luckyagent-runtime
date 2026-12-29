package session

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestConversationRecoveryAndReceipts(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "conversation.db")
	store, err := OpenConversationDelivery(path)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := store.MainID(ctx, "synthetic-a", true)
	if err != nil || owner == "" {
		t.Fatalf("main ID: %q %v", owner, err)
	}
	other, err := store.MainID(ctx, "synthetic-b", true)
	if err != nil || other == owner {
		t.Fatalf("other owner: %q %v", other, err)
	}
	now := time.Now()
	task := ConversationTask{
		TaskID: "task-1", DeliverySessionID: owner, ExecutionSessionID: "worker-1",
		Status: "completed", Title: "Synthetic check", Summary: "Observed fixture result",
	}
	project := func(task ConversationTask, when time.Time) {
		t.Helper()
		if err := store.ProjectTask(ctx, task, when); err != nil {
			t.Fatal(err)
		}
	}
	project(task, now)
	first, err := store.Inbox(ctx, owner, 20)
	if err != nil || len(first.Items) != 1 {
		t.Fatalf("inbox: %+v %v", first, err)
	}
	seq := first.Items[0].Sequence
	project(task, now.Add(time.Second))
	earlier := task
	earlier.Status, earlier.Summary = "running", ""
	project(earlier, now.Add(-time.Second))
	again, err := store.Inbox(ctx, owner, 20)
	if err != nil || len(again.Items) != 1 || again.Items[0].Sequence != seq || again.Items[0].Status != "completed" {
		t.Fatalf("dedupe: %+v %v", again, err)
	}
	if ok, err := store.AckInbox(ctx, other, seq); ok || err != nil {
		t.Fatalf("foreign inbox ACK: %t %v", ok, err)
	}
	for range 2 {
		if ok, err := store.AckInbox(ctx, owner, seq); !ok || err != nil {
			t.Fatalf("inbox ACK: %t %v", ok, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenConversationDelivery(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if id, err := store.MainID(ctx, "synthetic-a", false); err != nil || id != owner {
		t.Fatalf("recovered session: %q %v", id, err)
	}
	inbox, err := store.Inbox(ctx, owner, 20)
	if err != nil || inbox.ReadThrough != seq || len(inbox.Items) != 1 {
		t.Fatalf("recovered inbox: %+v %v", inbox, err)
	}

	second, err := OpenConversationDelivery(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	type result struct {
		offer  *ConversationReturn
		device string
		err    error
	}
	claims := make(chan result, 2)
	var wg sync.WaitGroup
	for device, db := range map[string]*ConversationDelivery{"phone-a": store, "phone-b": second} {
		wg.Go(func() {
			offer, err := db.ClaimReturn(ctx, owner, device, now, 0, "", time.Time{}, false)
			claims <- result{offer: offer, device: device, err: err}
		})
	}
	wg.Wait()
	close(claims)
	var winner result
	for claim := range claims {
		if claim.err != nil {
			t.Fatal(claim.err)
		}
		if claim.offer != nil {
			if winner.offer != nil {
				t.Fatal("two devices claimed the same return")
			}
			winner = claim
		}
	}
	if winner.offer == nil || len(winner.offer.Items) != 1 || winner.offer.Items[0].Sequence != seq {
		t.Fatalf("winner: %+v", winner)
	}
	if ok, err := store.SettleReturn(ctx, owner, "wrong-device", winner.offer.Ticket, now, true); ok || err != nil {
		t.Fatalf("foreign device ACK: %t %v", ok, err)
	}
	for range 2 {
		if ok, err := second.SettleReturn(ctx, owner, winner.device, winner.offer.Ticket, now, true); !ok || err != nil {
			t.Fatalf("return ACK: %t %v", ok, err)
		}
	}
	yes := true
	if ok, err := store.ReturnFeedback(ctx, owner, winner.offer.Ticket, &yes, &yes); !ok || err != nil {
		t.Fatalf("feedback: %t %v", ok, err)
	}
	if offer, err := store.ClaimReturn(ctx, owner, "phone-b", now.Add(48*time.Hour), 0, "", time.Time{}, false); offer != nil || err != nil {
		t.Fatalf("quiet return presented unchanged work: %+v %v", offer, err)
	}

	// A user starts writing after the claim. Abandoning it leaves the cursor
	// intact and another device can claim the update without waiting for expiry.
	task.TaskID, task.Status, task.Summary = "task-2", "waiting_approval", ""
	project(task, now.Add(49*time.Hour))
	next, err := store.ClaimReturn(ctx, owner, "phone-a", now.Add(49*time.Hour), 0, "", time.Time{}, false)
	if err != nil || next == nil {
		t.Fatalf("claim next: %+v %v", next, err)
	}
	_, err = store.SettleReturn(ctx, owner, "phone-a", next.Ticket, now.Add(49*time.Hour), false)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := second.ClaimReturn(ctx, owner, "phone-b", now.Add(49*time.Hour), 0, "", time.Time{}, false)
	if err != nil || replay == nil || replay.Items[0].Status != "waiting_approval" {
		t.Fatalf("replay: %+v %v", replay, err)
	}
	task.Status = "cancelled"
	project(task, now.Add(49*time.Hour+time.Second))
	if shown, err := second.SettleReturn(ctx, owner, "phone-b", replay.Ticket, now.Add(49*time.Hour+time.Second), true); shown || err != nil {
		t.Fatalf("stale offer shown after cancellation: %t %v", shown, err)
	}
	if offer, err := second.ClaimReturn(ctx, owner, "phone-b", now.Add(50*time.Hour), 0, "", time.Time{}, false); offer != nil || err != nil {
		t.Fatalf("cancellation generated a prompt: %+v %v", offer, err)
	}
}
