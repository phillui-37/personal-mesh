package assistant

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestDeliveryChain_ValidatesWebLastAndOwnerTelegramDM(t *testing.T) {
	if _, err := ValidateProactiveChannelOrder([]string{"web", "telegram"}); err == nil {
		t.Fatal("expected error when web is not final fallback channel")
	}
	if _, err := ValidateProactiveChannelOrder([]string{"telegram"}); err == nil {
		t.Fatal("expected error when web is omitted from channel_order")
	}
	order, err := ValidateProactiveChannelOrder([]string{"telegram", "web"})
	if err != nil || len(order) != 2 || order[0] != "telegram" || order[1] != "web" {
		t.Fatalf("unexpected validated order: %v err=%v", order, err)
	}

	ctx := context.Background()
	// Group chat ID (-10012345) must NEVER be selected even if explicitly configured; falls back to single allowlisted owner DM or web.
	target, err := ResolveOwnerProactiveTarget(ctx, nil, ProactiveTargetConfig{
		OwnerID:                "owner1",
		ChannelOrder:           []string{"telegram", "web"},
		TelegramEnabled:        true,
		TelegramAccountID:      "mybot",
		TelegramAllowedUserIDs: []int64{9001, 9002},
		ExplicitTelegramChatID: "-10012345",
	})
	if err != nil {
		t.Fatal(err)
	}
	if target.Channel != "web" {
		t.Fatalf("expected fallback to web when explicit chat_id is a group chat and multi-owner is ambiguous, got %+v", target)
	}

	// Explicit allowlisted positive DM chat_id selects Telegram 1st.
	target, err = ResolveOwnerProactiveTarget(ctx, nil, ProactiveTargetConfig{
		OwnerID:                "owner1",
		ChannelOrder:           []string{"telegram", "web"},
		TelegramEnabled:        true,
		TelegramAccountID:      "mybot",
		TelegramAllowedUserIDs: []int64{9001},
		ExplicitTelegramChatID: "9001",
	})
	if err != nil {
		t.Fatal(err)
	}
	if target.Channel != "telegram" || target.Address != "9001" || target.ConversationID != "telegram:mybot:9001" {
		t.Fatalf("expected telegram target 9001, got %+v", target)
	}

	// When Telegram is disabled, falls back to owner-scoped Web.
	target, err = ResolveOwnerProactiveTarget(ctx, nil, ProactiveTargetConfig{
		OwnerID:         "owner1",
		ChannelOrder:    []string{"telegram", "web"},
		TelegramEnabled: false,
	})
	if err != nil || target.Channel != "web" || target.ConversationID != "web:owner:owner1" {
		t.Fatalf("expected web fallback when TG disabled, got %+v err=%v", target, err)
	}
}

func TestSelfEvolveApproval_TelegramCommandAtomicRecoveryAndDigestCard(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "se-approve.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	seStore, err := NewSelfEvolveStore(db, ledger)
	if err != nil {
		t.Fatal(err)
	}
	seEngine := NewSelfEvolveEngine(seStore, nil, nil)
	now := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)

	// Insert 4 pending proposals so digest caps at 3 + remaining=1.
	propIDs := []string{"seprop-1111111111111111", "seprop-2222222222222222", "seprop-3333333333333333", "seprop-4444444444444444"}
	for i, id := range propIDs {
		layer := "world_memory"
		if i == 0 {
			layer = "persona_notes"
		}
		if _, err := db.ExecContext(ctx, `
			INSERT INTO self_evolve_proposals (id,owner_id,persona_id,target_layer,status,base_version,proposed_observations,world_scope,world_subject,world_statement,rationale,source_diary_ids,created_at)
			VALUES ($1,'owner1','default',$2,'pending',0,'prefers direct answers','core','tea','Owner likes oolong tea','daily consolidation','[]',$3)`,
			id, layer, now.Add(time.Duration(i)*time.Minute),
		); err != nil {
			t.Fatal(err)
		}
	}

	batch, rem, err := seStore.ListUnnotifiedPendingProposals(ctx, "owner1", 3)
	if err != nil || len(batch) != 3 || rem != 1 {
		t.Fatalf("expected 3 unnotified + 1 remaining, got len=%d rem=%d err=%v", len(batch), rem, err)
	}
	cardText, buttons, inc := BuildSelfEvolveDigestCard(batch, rem)
	if len(buttons) != 3 || len(inc) != 3 || !strings.Contains(cardText, "另有 1 項待批核") {
		t.Fatalf("unexpected digest card: len(buttons)=%d inc=%v text=%q", len(buttons), inc, cardText)
	}
	if buttons[0][0].Data != "/approve seprop-1111111111111111" || buttons[0][1].Data != "/reject seprop-1111111111111111" {
		t.Fatalf("unexpected button callback_data: %+v", buttons[0])
	}

	// Approve seprop-2222... (world_memory) via Lane 1 Telegram callback command.
	cleanedID := ""
	rec := DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, ReceptionistOptions{
		AuthorizedOwnerID:     "owner1",
		AllowedTelegramActors: []string{"9001"},
		SelfEvolve:            seEngine,
		SelfEvolveOwnerID:     "owner1",
		ApprovalMarkupCleaner: func(_ context.Context, refID string) { cleanedID = refID },
	})
	isDirect := true
	out, err := rec(ctx, StoredSignal{
		Seq: 1,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-cb-1", Actor: "9001", Provider: "telegram", AccountID: "bot",
			ConversationID: "telegram:bot:9001", EventKind: contracts.EventApproval, Lane: contracts.LaneInteractive,
			IsDirect: &isDirect, ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "9001"},
			Payload: []byte(`{"text":"/approve seprop-2222222222222222"}`),
		},
	})
	if err != nil {
		t.Fatalf("approve seprop failed: %v", err)
	}
	if out.Reply == nil || !strings.Contains(out.Reply.Text, "已批准") {
		t.Fatalf("expected approval confirmation reply, got %+v", out.Reply)
	}
	if out.afterCommit != nil {
		out.afterCommit()
	}
	if cleanedID != "seprop-2222222222222222" {
		t.Fatalf("expected ApprovalMarkupCleaner to run for seprop-2222222222222222, got %q", cleanedID)
	}

	// Rejecting the already-approved proposal fails cleanly (serialized single winner).
	if _, err := seStore.RejectProposal(ctx, "owner1", "seprop-2222222222222222"); err == nil {
		t.Fatal("expected RejectProposal on already-approved proposal to fail")
	}

	// Boot-fenced crash recovery: simulate proposal stuck in 'approving' from a dead instance with no ledger receipt -> reverts to 'pending'.
	if _, err := db.ExecContext(ctx, `UPDATE self_evolve_proposals SET status='approving', claim_instance_id='boot-dead-proc' WHERE id='seprop-3333333333333333'`); err != nil {
		t.Fatal(err)
	}
	recovered, err := seStore.RecoverInterruptedProposals(ctx)
	if err != nil || recovered != 1 {
		t.Fatalf("expected 1 recovered proposal, got %d err=%v", recovered, err)
	}
	var st string
	_ = db.QueryRowContext(ctx, `SELECT status FROM self_evolve_proposals WHERE id='seprop-3333333333333333'`).Scan(&st)
	if st != "pending" {
		t.Fatalf("expected uncommitted approving proposal to revert to pending, got %q", st)
	}
}

func TestApprovalBinding_StrictExpiryCancelsTaskAndWebReplyOwnerIsolation(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	past := now.Add(-5 * time.Minute)
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "gh", EventID: "e1", EmittedAt: now, Kind: "github.webhook"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitDecision(ctx, DecisionCommit{
		SignalSource: "gh", SignalEventID: "e1",
		Task: &contracts.Task{
			ID: "task-exp-1", Title: "Approve issue", Status: contracts.TaskWaitingApproval, Revision: 1,
			ApprovalBinding: &contracts.ApprovalBinding{
				Repo: "example/app", Action: "dispatch_github_issue", PayloadSHA256: "deadbeef",
				TaskRevision: 1, ExpiresAt: &past,
			},
			CreatedAt: past, UpdatedAt: past,
		},
		IsNewTask:   true,
		CommittedAt: past,
	}); err != nil {
		t.Fatal(err)
	}

	rec := DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, ReceptionistOptions{
		AuthorizedOwnerID:     "owner1",
		AllowedTelegramActors: []string{"9001"},
	})
	isDirect := true
	out, err := rec(ctx, StoredSignal{
		Seq: 2,
		Signal: contracts.Signal{
			Source: "telegram:bot", EventID: "tg-app-1", Actor: "9001", Provider: "telegram", AccountID: "bot",
			ConversationID: "telegram:bot:9001", EventKind: contracts.EventApproval, Lane: contracts.LaneInteractive,
			IsDirect: &isDirect, ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "9001"},
			Payload: []byte(`{"text":"/approve task-exp-1"}`),
		},
	})
	if err != nil {
		t.Fatalf("approve expired task returned error: %v", err)
	}
	if out.Task == nil || out.Task.Status != contracts.TaskCancelled || out.Offload != nil {
		t.Fatalf("expected expired approval to cancel task with zero offload, got task=%+v offload=%v", out.Task, out.Offload)
	}

	// WebReplyFeed enforces owner isolation fail-closed.
	feed := NewWebReplyFeed("")
	if err := feed.Append(WebReply{
		ActionID: "act-web-1", TaskID: "t1", OwnerID: "owner1", DeviceID: "", Kind: ProactiveKindApprovalAlert,
		Text: "Approval needed", Buttons: [][]ReplyButton{{{Label: "Approve", Data: "/approve t1"}}},
	}); err != nil {
		t.Fatal(err)
	}
	if got := feed.ListForOwner("owner2", "dev-a", 10); len(got) != 0 {
		t.Fatalf("expected owner2 to see 0 owner1 replies, got %d", len(got))
	}
	if got := feed.List("", 10); len(got) != 0 {
		t.Fatalf("expected unscoped List to hide owner-scoped replies, got %d", len(got))
	}
	if got := feed.ListForOwner("owner1", "dev-a", 10); len(got) != 1 || len(got[0].Buttons) != 1 {
		t.Fatalf("expected owner1 to see 1 reply with button, got %+v", got)
	}
}
