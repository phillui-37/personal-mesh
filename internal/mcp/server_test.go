package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/internal/mcp"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestMCPStdioFiveToolsEndToEnd(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	ledger := assistant.NewMemoryLedger()
	roomStore := assistant.NewA2ARoomStore(nil)

	// Seed private + public memories to verify hard isolation through MCP memory_search.
	for _, mut := range []contracts.MemoryMutationRequest{
		{
			ClientMutationID: "m1", OwnerID: "owner-1", DeviceID: "phone-1", Actor: "user", SourceType: "cockpit",
			Operation: contracts.MutationCreate, RecordType: contracts.ClaimRecordFact, ClaimStatus: contracts.ClaimSupported,
			Scope: "core", Subject: "bank_pin", VerificationState: contracts.VerifyUserVerified,
			DataClass: contracts.DataClassPersonal, AllowedPurposes: []string{"assistant_context", "a2a_room"},
			PermittedRoutes: []string{"pool/local-fast"}, ContentType: "text/plain", ContentBody: "Top secret private note",
		},
		{
			ClientMutationID: "m2", OwnerID: "owner-1", DeviceID: "phone-1", Actor: "user", SourceType: "cockpit",
			Operation: contracts.MutationCreate, RecordType: contracts.ClaimRecordFact, ClaimStatus: contracts.ClaimSupported,
			Scope: "project:hive", Subject: "ci_gate", VerificationState: contracts.VerifyUserVerified,
			DataClass: contracts.DataClassPublic, AllowedPurposes: []string{"assistant_context", "a2a_room"},
			PermittedRoutes: []string{"pool/cloud-public"}, ContentType: "text/plain", ContentBody: "Run go test -count=1 ./...",
		},
	} {
		if _, err := ledger.ApplyMutation(ctx, mut); err != nil {
			t.Fatalf("seed memory: %v", err)
		}
	}

	// Super Agent pre-creates the task-scoped room.
	if _, err := roomStore.CreateRoom(ctx, "owner-1", contracts.A2ACreateRoomRequest{
		RoomID:              "hive-demo",
		Title:               "Cross-Device PR Review",
		TaskContext:         "Implement and review MCP bridge",
		AllowedMemoryScopes: []string{"project:hive"},
		DefaultAskBudget:    4,
	}); err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}

	apiSrv := assistant.NewServerWithOptions(store, ledger, "op-token", map[string]assistant.DeviceIdentity{
		"worker-pc-tok":  {OwnerID: "owner-1", DeviceID: "win-pc", Role: "worker", CodeWorker: true},
		"reviewer-tok":   {OwnerID: "owner-1", DeviceID: "mac-pro", Role: "worker", CodeWorker: true},
	}, nil)
	apiSrv.SetA2ARoomStore(roomStore, "owner-1")
	ts := httptest.NewServer(apiSrv)
	defer ts.Close()

	pcClient, err := mcp.NewCoreClient(ts.URL, "worker-pc-tok", ts.Client())
	if err != nil {
		t.Fatalf("NewCoreClient pc: %v", err)
	}
	pcMCP, err := mcp.NewServer(pcClient, mcp.ServerConfig{AgentID: "codex-pc", DeviceID: "win-pc", Role: contracts.A2ARoleWorker})
	if err != nil {
		t.Fatalf("NewServer pc: %v", err)
	}

	macClient, err := mcp.NewCoreClient(ts.URL, "reviewer-tok", ts.Client())
	if err != nil {
		t.Fatalf("NewCoreClient mac: %v", err)
	}
	macMCP, err := mcp.NewServer(macClient, mcp.ServerConfig{AgentID: "judge-mac", DeviceID: "mac-pro", Role: contracts.A2ARoleReviewer})
	if err != nil {
		t.Fatalf("NewServer mac: %v", err)
	}

	// 1. Test stdio initialize + tools/list verifying exactly 5 tools.
	stdioIn := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
	}, "\n") + "\n"
	var stdioOut bytes.Buffer
	if err := pcMCP.ServeStdio(ctx, strings.NewReader(stdioIn), &stdioOut); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(stdioOut.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 responses (notification ignored), got %d: %s", len(lines), stdioOut.String())
	}
	var listResp struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	if len(listResp.Result.Tools) != 5 {
		t.Fatalf("expected exact 5 MCP tools, got %d: %+v", len(listResp.Result.Tools), listResp.Result.Tools)
	}

	callTool := func(srv *mcp.Server, tool string, args map[string]any) (string, bool) {
		t.Helper()
		payload, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      10,
			"method":  "tools/call",
			"params":  map[string]any{"name": tool, "arguments": args},
		})
		resp := srv.HandleRaw(ctx, payload)
		if resp == nil || resp.Error != nil {
			t.Fatalf("tool %s rpc error: %+v", tool, resp)
		}
		raw, _ := json.Marshal(resp.Result)
		var out struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		}
		if err := json.Unmarshal(raw, &out); err != nil || len(out.Content) == 0 {
			t.Fatalf("decode tool result for %s: %v (%s)", tool, err, string(raw))
		}
		return out.Content[0].Text, out.IsError
	}

	// 2. Both agents join via room_list_or_join.
	if txt, isErr := callTool(pcMCP, "room_list_or_join", map[string]any{"room_id": "hive-demo", "capabilities": []string{"go"}}); isErr {
		t.Fatalf("pc join failed: %s", txt)
	}
	if txt, isErr := callTool(macMCP, "room_list_or_join", map[string]any{"room_id": "hive-demo", "role": "reviewer", "capabilities": []string{"review"}}); isErr {
		t.Fatalf("mac join failed: %s", txt)
	}

	// 3. PC posts progress without mention -> judge-mac reads with wake_required=false.
	if txt, isErr := callTool(pcMCP, "room_post", map[string]any{"room_id": "hive-demo", "body": "Drafting MCP bridge..."}); isErr {
		t.Fatalf("pc post failed: %s", txt)
	}
	readTxt, isErr := callTool(macMCP, "room_read_since", map[string]any{"room_id": "hive-demo", "since_seq": 0})
	if isErr {
		t.Fatalf("mac read failed: %s", readTxt)
	}
	var read1 contracts.A2AReadResponse
	_ = json.Unmarshal([]byte(readTxt), &read1)
	if read1.WakeRequired {
		t.Fatalf("expected wake_required=false on unmentioned post, got %+v", read1)
	}

	// 4. PC asks judge-mac via room_ask -> judge-mac tries deadlock cycle -> isError=true!
	askTxt, isErr := callTool(pcMCP, "room_ask", map[string]any{
		"room_id": "hive-demo", "target_agent": "judge-mac", "body": "Please audit isolation.",
	})
	if isErr {
		t.Fatalf("pc ask failed: %s", askTxt)
	}
	var askRes contracts.A2APostResult
	_ = json.Unmarshal([]byte(askTxt), &askRes)

	if cycleTxt, cycleErr := callTool(macMCP, "room_ask", map[string]any{
		"room_id": "hive-demo", "target_agent": "codex-pc", "parent_ask_id": askRes.Message.AskID, "body": "Loop back?",
	}); !cycleErr || !strings.Contains(cycleTxt, "a2a_deadlock_cycle") {
		t.Fatalf("expected deadlock cycle rejection, got isErr=%v txt=%s", cycleErr, cycleTxt)
	}

	// 5. judge-mac reads since cursor -> wake_required=true!
	readTxt2, isErr := callTool(macMCP, "room_read_since", map[string]any{"room_id": "hive-demo", "since_seq": read1.NextSeq})
	if isErr {
		t.Fatalf("mac read 2 failed: %s", readTxt2)
	}
	var read2 contracts.A2AReadResponse
	_ = json.Unmarshal([]byte(readTxt2), &read2)
	if !read2.WakeRequired {
		t.Fatalf("expected wake_required=true after room_ask, got %+v", read2)
	}

	// 6. judge-mac answers via room_post -> closes ask.
	if ansTxt, isErr := callTool(macMCP, "room_post", map[string]any{
		"room_id": "hive-demo", "reply_to": askRes.Message.AskID, "body": "Isolation audit passed.",
	}); isErr {
		t.Fatalf("mac answer failed: %s", ansTxt)
	}

	// 7. memory_search blocks private core scope and returns only public project:hive claim.
	if badMem, isErr := callTool(pcMCP, "memory_search", map[string]any{"room_id": "hive-demo", "scope": "core"}); !isErr || !strings.Contains(badMem, "a2a_scope_forbidden") {
		t.Fatalf("expected a2a_scope_forbidden for core scope, got isErr=%v txt=%s", isErr, badMem)
	}
	memTxt, isErr := callTool(pcMCP, "memory_search", map[string]any{"room_id": "hive-demo", "query": "go test"})
	if isErr {
		t.Fatalf("memory_search failed: %s", memTxt)
	}
	var memRes contracts.A2AMemorySearchResponse
	_ = json.Unmarshal([]byte(memTxt), &memRes)
	if len(memRes.Items) != 1 || memRes.Items[0].Subject != "ci_gate" {
		t.Fatalf("expected only ci_gate public memory, got %+v", memRes)
	}
}
