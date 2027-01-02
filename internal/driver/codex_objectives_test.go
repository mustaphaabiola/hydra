package driver

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

// TestCodexThreadCorrelationIgnoresChildCompletion proves that a turn/completed notification
// for a different threadId (e.g. a stray child thread) cannot finish the active parent task.
func TestCodexThreadCorrelationIgnoresChildCompletion(t *testing.T) {
	dir := t.TempDir()
	script := writeScript(t, dir, "fake-codex-corr", `#!/usr/bin/env python3
import json, sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {"model": "gpt-5-codex"}}), flush=True)
    elif method == "thread/start":
        print(json.dumps({"id": mid, "result": {"threadId": "thr_parent"}}), flush=True)
    elif method == "turn/start":
        print(json.dumps({"id": mid, "result": {"turnId": "turn_parent"}}), flush=True)
        # Emit a stray child thread completion first; driver MUST ignore it!
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"threadId": "thr_stray_child", "delta": "CHILD_NOISE"}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"threadId": "thr_stray_child", "turnId": "turn_child", "status": "completed"}}), flush=True)
        # Now emit the real parent output and completion.
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"threadId": "thr_parent", "turnId": "turn_parent", "delta": "PARENT_RESULT"}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"threadId": "thr_parent", "turnId": "turn_parent", "status": "completed"}}), flush=True)
        break
`)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := NewCodexDriver(script, nil)
	if err := drv.Start(ctx, TaskContext{TaskID: "t-corr", Title: "Corr", Prompt: "Do parent work", StageKind: protocol.StageImplement}, dir); err != nil {
		t.Fatalf("start: %v", err)
	}

	var got Event
	for ev := range drv.Events() {
		if ev.Signal == protocol.SignalSubmitted {
			got = ev
		}
	}
	if got.Signal != protocol.SignalSubmitted {
		t.Fatalf("expected SUBMITTED")
	}
	if strings.Contains(got.Message, "CHILD_NOISE") {
		t.Fatalf("child thread output leaked into parent: %q", got.Message)
	}
	if !strings.Contains(got.Message, "PARENT_RESULT") {
		t.Fatalf("expected PARENT_RESULT, got %q", got.Message)
	}
	if got.Model != "gpt-5-codex" || got.ThreadID != "thr_parent" {
		t.Fatalf("expected model=gpt-5-codex thread=thr_parent, got model=%q thread=%q", got.Model, got.ThreadID)
	}
}

// TestCodexReadOnlyIsolationAndNativeSubagent verifies:
// 1. Read-only review NEVER calls thread/resume even if SessionID was supplied.
// 2. Read-only mode declines item/fileChange/requestApproval.
// 3. Review prompt excludes implementer TranscriptHistory.
// 4. Native subagent mode records distinct ChildID and ReviewMethod="native_subagent".
func TestCodexReadOnlyIsolationAndNativeSubagent(t *testing.T) {
	dir := t.TempDir()
	script := writeScript(t, dir, "fake-codex-ro", `#!/usr/bin/env python3
import json, sys

saw_resume = False
saw_sandbox_ro = False
saw_file_decline = False
saw_secret = False

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {"model": "gpt-5-codex", "capabilities": {"nativeSubagent": True}}}), flush=True)
    elif method == "thread/resume":
        saw_resume = True
        print(json.dumps({"id": mid, "result": {"threadId": "thr_resumed"}}), flush=True)
    elif method == "thread/start":
        if msg.get("params", {}).get("sandbox") == "read-only":
            saw_sandbox_ro = True
        print(json.dumps({"id": mid, "result": {"threadId": "thr_child_review_42"}}), flush=True)
    elif method == "turn/start":
        prompt = msg["params"]["input"][0]["text"]
        if "IMPLEMENTER_SECRET_TRANSCRIPT" in prompt:
            saw_secret = True
        print(json.dumps({"id": mid, "result": {"turnId": "turn_rev_1"}}), flush=True)
        # Ask for file change approval; read-only driver must decline!
        print(json.dumps({"id": 999, "method": "item/fileChange/requestApproval", "params": {"path": "foo.go"}}), flush=True)
    elif mid == 999:
        if msg.get("result", {}).get("decision") == "decline":
            saw_file_decline = True
        bt = chr(96) * 3
        verdict = "APPROVED" if (not saw_resume and saw_sandbox_ro and saw_file_decline and not saw_secret) else "CHANGES_REQUESTED"
        summary = f"resume={saw_resume} ro={saw_sandbox_ro} decline={saw_file_decline} secret={saw_secret}"
        out = f"{bt}json\n{{\"verdict\":\"{verdict}\",\"summary\":\"{summary}\"}}\n{bt}"
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"threadId": "thr_child_review_42", "delta": out}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"threadId": "thr_child_review_42", "turnId": "turn_rev_1", "status": "completed"}}), flush=True)
        break
`)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := NewCodexDriver(script, nil)
	err := drv.Start(ctx, TaskContext{
		TaskID:             "t-ro",
		Title:              "Review fix",
		Prompt:             "Verify the bug fix",
		StageKind:          protocol.StageReview,
		ReadOnly:           true,
		ReviewMethod:       string(protocol.ReviewMethodNativeSubagent),
		PinnedSHA:          "abc1234",
		SessionID:          "thr_implementer_old",
		AcceptanceCriteria: []string{"No regressions"},
		TestEvidence:       "go test ./... PASS",
		TranscriptHistory: []protocol.TranscriptEntry{
			{Provider: "codex", Role: "assistant", Content: "IMPLEMENTER_SECRET_TRANSCRIPT"},
		},
	}, dir)
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	var got Event
	for ev := range drv.Events() {
		if ev.Signal == protocol.SignalSubmitted {
			got = ev
		}
	}
	if got.Review == nil || got.Review.Verdict != protocol.VerdictApproved {
		t.Fatalf("expected APPROVED isolated review, got %+v", got.Review)
	}
	if got.ChildID != "thr_child_review_42" || got.ReviewMethod != string(protocol.ReviewMethodNativeSubagent) {
		t.Fatalf("expected child_id=thr_child_review_42 method=native_subagent, got child=%q method=%q", got.ChildID, got.ReviewMethod)
	}
}
