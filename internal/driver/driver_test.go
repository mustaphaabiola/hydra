package driver

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

func writeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	return p
}

func TestCodexDriverMidTurnSteer(t *testing.T) {
	dir := t.TempDir()
	// Fake `codex app-server --stdio` speaking JSON-RPC 2.0 over stdin/stdout.
	script := writeScript(t, dir, "fake-codex", `#!/usr/bin/env python3
import json, sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {"serverInfo": {"name": "fake-codex"}}}), flush=True)
    elif method == "thread/start":
        print(json.dumps({"id": mid, "result": {"threadId": "thr_123"}}), flush=True)
    elif method == "turn/start":
        print(json.dumps({"id": mid, "result": {"turnId": "turn_1"}}), flush=True)
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"delta": "working on feature..."}}), flush=True)
    elif method == "turn/steer":
        steer_text = msg["params"]["input"][0]["text"]
        print(json.dumps({"id": mid, "result": {"ok": True}}), flush=True)
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"delta": " applied steer: " + steer_text}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"status": "completed"}}), flush=True)
        break
`)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := NewCodexDriver(script, nil)
	if err := drv.Start(ctx, TaskContext{TaskID: "t1", Title: "Demo", Prompt: "Build it", StageKind: protocol.StageImplement}, dir); err != nil {
		t.Fatalf("codex start: %v", err)
	}

	// Send mid-turn steer via turn/steer (FR-10, NFR-02).
	if err := drv.Steer(ctx, "add unit tests"); err != nil {
		t.Fatalf("codex steer: %v", err)
	}

	var gotSubmitted Event
	for ev := range drv.Events() {
		if ev.Signal == protocol.SignalSubmitted {
			gotSubmitted = ev
		}
	}
	if gotSubmitted.Signal != protocol.SignalSubmitted {
		t.Fatalf("expected SUBMITTED event")
	}
	if gotSubmitted.SessionID != "thr_123" || !strings.Contains(gotSubmitted.Message, "add unit tests") {
		t.Fatalf("unexpected submitted event: %+v", gotSubmitted)
	}
}

func TestClaudeDriverReviewAndSteer(t *testing.T) {
	dir := t.TempDir()
	script := writeScript(t, dir, "fake-claude", `#!/usr/bin/env python3
import json, sys

print(json.dumps({"type": "system", "subtype": "init", "session_id": "cl_sess_9"}), flush=True)
for line in sys.stdin:
    msg = json.loads(line)
    content = msg["message"]["content"]
    if "extra check" in content:
        bt = chr(96) * 3
        res = f'Review done.\n{bt}json\n{{"verdict":"APPROVED","summary":"Looks clean and tested"}}\n{bt}'
        print(json.dumps({"type": "result", "subtype": "success", "session_id": "cl_sess_9", "result": res}), flush=True)
        break
    else:
        print(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "inspecting diff..."}]}}), flush=True)
`)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := NewClaudeDriver(script, nil)
	if err := drv.Start(ctx, TaskContext{TaskID: "t2", Title: "Review PR", Prompt: "Review it", StageKind: protocol.StageReview, Branch: "agent/c1/t2", BaseBranch: "main"}, dir); err != nil {
		t.Fatalf("claude start: %v", err)
	}
	if err := drv.Steer(ctx, "please do extra check on auth"); err != nil {
		t.Fatalf("claude steer: %v", err)
	}

	var got Event
	for ev := range drv.Events() {
		if ev.Signal == protocol.SignalSubmitted {
			got = ev
		}
	}
	if got.Review == nil || got.Review.Verdict != protocol.VerdictApproved || got.SessionID != "cl_sess_9" {
		t.Fatalf("expected APPROVED review with session cl_sess_9, got %+v", got)
	}
}

func TestSignalDetection(t *testing.T) {
	isCD, until := DetectCooldown("HTTP 429 Too Many Requests; Retry-After: 120")
	if !isCD || until == nil {
		t.Fatalf("expected cooldown detection")
	}
	if time.Until(*until) < 100*time.Second {
		t.Fatalf("expected retry_after ~120s, got %v", time.Until(*until))
	}

	// UUIDs containing "429" or normal text mentioning "cooldown" / test output must NOT trigger false cooldowns.
	for _, benign := range []string{
		`{"type":"system","subtype":"init","session_id":"a429b123-0000-4000-8000-000000000000"}`,
		`List all workers and their online/busy/cooldown/paused/offline status`,
		`method Foo is overloaded for int and string`,
		`--- FAIL: TestRateLimitMiddleware (0.01s)`,
	} {
		if cd, _ := DetectCooldown(benign); cd {
			t.Fatalf("false-positive cooldown on benign text: %s", benign)
		}
	}

	rev := ParseReviewResult("Found issue:\n```json\n{\"verdict\":\"CHANGES_REQUESTED\",\"summary\":\"Fix nil check\",\"comments\":[{\"file\":\"main.go\",\"line\":42,\"comment\":\"guard nil\"}]}\n```")
	if rev.Verdict != protocol.VerdictChangesRequested || len(rev.Comments) != 1 || rev.Comments[0].Line != 42 {
		t.Fatalf("unexpected review parse: %+v", rev)
	}
}

func TestDetectAndResolveCLIs(t *testing.T) {
	fakeLookPath := func(installed map[string]bool) func(string) (string, error) {
		return func(name string) (string, error) {
			if installed[name] {
				return "/usr/local/bin/" + name, nil
			}
			return "", os.ErrNotExist
		}
	}

	both := fakeLookPath(map[string]bool{"claude": true, "agy": true})
	got := DetectCLIs(both)
	if strings.Join(got, ",") != "claude,agy" {
		t.Fatalf("expected claude,agy; got %v", got)
	}

	if got := ResolveCLIs("auto", both); strings.Join(got, ",") != "claude,agy" {
		t.Fatalf("ResolveCLIs(auto) = %v, want [claude agy]", got)
	}
	if got := ResolveCLIs("", both); strings.Join(got, ",") != "claude,agy" {
		t.Fatalf("ResolveCLIs('') = %v, want [claude agy]", got)
	}
	if got := ResolveCLIs("codex", both); strings.Join(got, ",") != "codex" {
		t.Fatalf("ResolveCLIs(codex) = %v, want [codex]", got)
	}
	if got := ResolveCLIs("codex, claude, codex", both); strings.Join(got, ",") != "codex,claude" {
		t.Fatalf("ResolveCLIs(csv) = %v, want [codex claude]", got)
	}
	if got := ResolveCLIs("auto,generic", both); strings.Join(got, ",") != "claude,agy,generic" {
		t.Fatalf("ResolveCLIs(auto,generic) = %v, want [claude agy generic]", got)
	}

	none := fakeLookPath(map[string]bool{})
	if got := ResolveCLIs("auto", none); len(got) != 0 {
		t.Fatalf("expected empty slice when no CLIs installed, got %v", got)
	}
}

func TestAgyDriverStreamJSONProtocol(t *testing.T) {
	dir := t.TempDir()
	// Fake `agy --input-format stream-json --output-format stream-json` strictly enforcing
	// the official Google Antigravity CLI stream-json input/output schema.
	script := writeScript(t, dir, "fake-agy", `#!/usr/bin/env python3
import json, sys

conv_id = "9ec58bfd-4d67-4f5e-83a5-9d907e9c6b1f"
print(json.dumps({"event": "init", "conversation_id": conv_id, "init": {"cwd": ".", "tools": ["run_command"], "permission_mode": "request-review"}}), flush=True)

turn = 0
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    # Official protocol requires "event": "user" (not "type")
    if msg.get("event") != "user" or "message" not in msg or "content" not in msg["message"]:
        print(json.dumps({"event": "result", "result": {"conversation_id": conv_id, "status": "ERROR", "response": "", "error": "missing event field"}}), flush=True)
        sys.exit(1)
    turn += 1
    content = msg["message"]["content"]
    if turn == 1:
        print(json.dumps({"event": "step_update", "step_update": {"conversation_id": conv_id, "step_index": 1, "state": "DONE", "step_type": "tool", "tool_name": "run_command"}}), flush=True)
        print(json.dumps({"event": "result", "result": {"conversation_id": conv_id, "status": "WAITING", "response": "Should I also update docs?", "num_turns": 1}}), flush=True)
    else:
        bt = chr(96) * 3
        resp = f'Reviewed with steer ({content}).\n{bt}json\n{{"verdict":"APPROVED","summary":"Clean diff"}}\n{bt}'
        print(json.dumps({"event": "step_update", "step_update": {"conversation_id": conv_id, "step_index": 3, "state": "DONE", "step_type": "agent_response", "text_delta": resp}}), flush=True)
        print(json.dumps({"event": "result", "result": {"conversation_id": conv_id, "status": "SUCCESS", "response": resp, "num_turns": 2}}), flush=True)
        break
`)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := NewAgyDriver(script, nil)
	if err := drv.Start(ctx, TaskContext{TaskID: "t-agy", Title: "Review PR", Prompt: "Review it", StageKind: protocol.StageReview, Branch: "agent/a1/t-agy", BaseBranch: "main"}, dir); err != nil {
		t.Fatalf("agy start: %v", err)
	}

	var gotNeedsInput, gotSubmitted Event
	for ev := range drv.Events() {
		switch ev.Signal {
		case protocol.SignalNeedsInput:
			gotNeedsInput = ev
			if err := drv.Steer(ctx, "yes, update docs too"); err != nil {
				t.Fatalf("agy steer: %v", err)
			}
		case protocol.SignalSubmitted:
			gotSubmitted = ev
		}
	}

	if gotNeedsInput.Signal != protocol.SignalNeedsInput {
		t.Fatalf("expected NEEDS_INPUT on WAITING status")
	}
	if gotSubmitted.Signal != protocol.SignalSubmitted {
		t.Fatalf("expected SUBMITTED event")
	}
	if gotSubmitted.SessionID != "9ec58bfd-4d67-4f5e-83a5-9d907e9c6b1f" {
		t.Fatalf("unexpected conversation_id: %q", gotSubmitted.SessionID)
	}
	if gotSubmitted.Review == nil || gotSubmitted.Review.Verdict != protocol.VerdictApproved {
		t.Fatalf("expected APPROVED review, got %+v", gotSubmitted.Review)
	}
	if !strings.Contains(gotSubmitted.Message, "yes, update docs too") {
		t.Fatalf("expected steer text in result message, got %q", gotSubmitted.Message)
	}
}

func TestClaudeDriverCrashAndQuotaExitCleanly(t *testing.T) {
	dir := t.TempDir()

	// Case 1: Claude exits non-zero with out-of-quota stderr and no stdout result event.
	quotaScript := writeScript(t, dir, "fake-claude-quota", `#!/usr/bin/env python3
import sys
print("Error: credit balance is too low / out of quota", file=sys.stderr, flush=True)
sys.exit(1)
`)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	drv := NewClaudeDriver(quotaScript, nil)
	if err := drv.Start(ctx, TaskContext{TaskID: "pantheon", Title: "Ping", Prompt: "Hi", StageKind: protocol.StageImplement}, dir); err != nil {
		t.Fatalf("start: %v", err)
	}
	var gotCooldown bool
	for ev := range drv.Events() {
		if ev.Signal == protocol.SignalCooldown {
			gotCooldown = true
		}
	}
	if !gotCooldown {
		t.Fatalf("expected clean COOLDOWN event on quota stderr exit")
	}

	// Case 2: Claude crashes with a generic auth error on stderr and no stdout result event.
	crashScript := writeScript(t, dir, "fake-claude-crash", `#!/usr/bin/env python3
import sys
print("Error: not logged in; please run claude login", file=sys.stderr, flush=True)
sys.exit(1)
`)
	drv2 := NewClaudeDriver(crashScript, nil)
	if err := drv2.Start(ctx, TaskContext{TaskID: "apollo", Title: "Ping", Prompt: "Hi", StageKind: protocol.StageImplement}, dir); err != nil {
		t.Fatalf("start: %v", err)
	}
	var gotErr Event
	for ev := range drv2.Events() {
		if ev.Err != nil {
			gotErr = ev
		}
	}
	if gotErr.Err == nil || !strings.Contains(gotErr.Message, "not logged in") {
		t.Fatalf("expected clean error event with stderr message, got %+v", gotErr)
	}
}

func TestCodexDriverNestedTurnFailureAndTokenUsage(t *testing.T) {
	dir := t.TempDir()
	// 1. Nested turn.status="failed" with turn.error object must emit Err, NEVER SignalSubmitted.
	failScript := writeScript(t, dir, "fake-codex-fail", `#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {}}), flush=True)
    elif method == "thread/start":
        print(json.dumps({"id": mid, "result": {"threadId": "thr_fail"}}), flush=True)
    elif method == "turn/start":
        print(json.dumps({"id": mid, "result": {"turnId": "turn_1"}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"turn": {"id": "turn_1", "status": "failed", "error": {"message": "sandbox execution error"}}}}), flush=True)
        break
`)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	drv := NewCodexDriver(failScript, nil)
	if err := drv.Start(ctx, TaskContext{TaskID: "t-fail", Title: "Fail", Prompt: "Run", StageKind: protocol.StageImplement}, dir); err != nil {
		t.Fatalf("start: %v", err)
	}
	var sawSubmitted bool
	var sawErr error
	for ev := range drv.Events() {
		if ev.Signal == protocol.SignalSubmitted {
			sawSubmitted = true
		}
		if ev.Err != nil {
			sawErr = ev.Err
		}
	}
	if sawSubmitted || sawErr == nil || !strings.Contains(sawErr.Error(), "sandbox execution error") {
		t.Fatalf("codex failed turn misreported: sawSubmitted=%v sawErr=%v", sawSubmitted, sawErr)
	}

	// 2. thread/tokenUsage/updated accumulates tokens & reports CostUSD on turn/completed.
	usageScript := writeScript(t, dir, "fake-codex-usage", `#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {}}), flush=True)
    elif method == "thread/start":
        print(json.dumps({"id": mid, "result": {"threadId": "thr_u"}}), flush=True)
    elif method == "turn/start":
        print(json.dumps({"id": mid, "result": {"turnId": "turn_u"}}), flush=True)
        print(json.dumps({"method": "thread/tokenUsage/updated", "params": {"tokenUsage": {"total": {"inputTokens": 50000, "outputTokens": 10000}}}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"turn": {"id": "turn_u", "status": "completed"}}}), flush=True)
        break
`)
	drv2 := NewCodexDriver(usageScript, nil)
	if err := drv2.Start(ctx, TaskContext{TaskID: "t-u", Title: "Usage", Prompt: "Run", StageKind: protocol.StageImplement}, dir); err != nil {
		t.Fatalf("start usage: %v", err)
	}
	var sub Event
	for ev := range drv2.Events() {
		if ev.Signal == protocol.SignalSubmitted {
			sub = ev
		}
	}
	if sub.InputTokens != 50000 || sub.OutputTokens != 10000 || sub.CostUSD <= 0 {
		t.Fatalf("expected codex token usage & cost reported, got %+v", sub)
	}
}

func TestParseReviewResultRejectsKeywordFallback(t *testing.T) {
	for _, raw := range []string{
		"This change is NOT APPROVED",
		"APPROVED without structured json",
		"LGTM!",
	} {
		rev := ParseReviewResult(raw)
		if rev.Verdict != protocol.VerdictChangesRequested {
			t.Fatalf("expected CHANGES_REQUESTED (fail-closed) for %q, got %s", raw, rev.Verdict)
		}
	}
	ok := ParseReviewResult("```json\n{\"verdict\":\"APPROVED\",\"summary\":\"verified\"}\n```")
	if ok.Verdict != protocol.VerdictApproved {
		t.Fatalf("expected APPROVED for valid JSON verdict, got %+v", ok)
	}
}

func TestCodexDriverApprovalPolicyAndServerRequests(t *testing.T) {
	dir := t.TempDir()
	script := writeScript(t, dir, "fake-codex-approval", `#!/usr/bin/env python3
import json, sys

def read_msg():
    for line in sys.stdin:
        line = line.strip()
        if line:
            return json.loads(line)
    return None

while True:
    msg = read_msg()
    if msg is None:
        break
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {}}), flush=True)
    elif method == "thread/start":
        if msg.get("params", {}).get("approvalPolicy") != "never":
            print(json.dumps({"id": mid, "error": {"code": -1, "message": "missing approvalPolicy=never"}}), flush=True)
            sys.exit(1)
        print(json.dumps({"id": mid, "result": {"threadId": "thr_app"}}), flush=True)
    elif method == "turn/start":
        print(json.dumps({"id": mid, "result": {"turnId": "turn_app"}}), flush=True)

        # 1. v2 command approval (integer server request ID)
        print(json.dumps({"id": 901, "method": "item/commandExecution/requestApproval", "params": {"command": "hostname"}}), flush=True)
        r1 = read_msg()
        assert r1["id"] == 901 and r1["result"]["decision"] == "accept", f"bad r1: {r1}"

        # 2. v2 fileChange approval (string server request ID)
        print(json.dumps({"id": "req-fc-1", "method": "item/fileChange/requestApproval", "params": {}}), flush=True)
        r2 = read_msg()
        assert r2["id"] == "req-fc-1" and r2["result"]["decision"] == "accept", f"bad r2: {r2}"

        # 3. legacy v1 execCommandApproval
        print(json.dumps({"id": 902, "method": "execCommandApproval", "params": {}}), flush=True)
        r3 = read_msg()
        assert r3["id"] == 902 and r3["result"]["decision"] == "approved", f"bad r3: {r3}"

        # 4. v2 permissions request approval
        print(json.dumps({"id": 904, "method": "item/permissions/requestApproval", "params": {"permissions": {"network": True}}}), flush=True)
        r_perm = read_msg()
        assert r_perm["id"] == 904 and r_perm["result"]["permissions"] == {"network": True} and r_perm["result"]["scope"] == "turn", f"bad r_perm: {r_perm}"

        # 5. unknown server request must receive a JSON-RPC error instead of deadlocking
        print(json.dumps({"id": 903, "method": "custom/unsupported", "params": {}}), flush=True)
        r4 = read_msg()
        assert r4["id"] == 903 and r4["error"]["code"] == -32601, f"bad r4: {r4}"

        print(json.dumps({"method": "item/agentMessage/delta", "params": {"itemId": "m1", "delta": "approved ok"}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"turn": {"id": "turn_app", "status": "completed"}}}), flush=True)
        break
`)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	drv := NewCodexDriver(script, nil)
	if err := drv.Start(ctx, TaskContext{TaskID: "t-app", Title: "Approve", Prompt: "Run cmd", StageKind: protocol.StageImplement}, dir); err != nil {
		t.Fatalf("start: %v", err)
	}
	var got Event
	for ev := range drv.Events() {
		if ev.Signal == protocol.SignalSubmitted {
			got = ev
		}
		if ev.Err != nil {
			t.Fatalf("unexpected error event: %v", ev.Err)
		}
	}
	if got.Signal != protocol.SignalSubmitted || got.Message != "approved ok" {
		t.Fatalf("expected submitted 'approved ok', got %+v", got)
	}
}

func TestCodexDriverDeduplicatesItemCompletedAndIgnoresNonAgentItems(t *testing.T) {
	dir := t.TempDir()
	script := writeScript(t, dir, "fake-codex-dedup", `#!/usr/bin/env python3
import json, sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"id": mid, "result": {}}), flush=True)
    elif method == "thread/start":
        print(json.dumps({"id": mid, "result": {"threadId": "thr_dedup"}}), flush=True)
    elif method == "turn/start":
        print(json.dumps({"id": mid, "result": {"turnId": "turn_dedup"}}), flush=True)
        # Stream deltas for msg_1, then send item/completed with the full text.
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"itemId": "msg_1", "delta": "hello "}}), flush=True)
        print(json.dumps({"method": "item/agentMessage/delta", "params": {"itemId": "msg_1", "delta": "from m1-codex."}}), flush=True)
        print(json.dumps({"method": "item/completed", "params": {"item": {"id": "msg_1", "type": "agentMessage", "text": "hello from m1-codex."}}}), flush=True)
        # Non-agentMessage item with a text field must be ignored.
        print(json.dumps({"method": "item/completed", "params": {"item": {"id": "plan_1", "type": "plan", "text": "secret plan"}}}), flush=True)
        # Unstreamed agentMessage item must still be captured.
        print(json.dumps({"method": "item/completed", "params": {"item": {"id": "msg_2", "type": "agentMessage", "text": " done."}}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"turn": {"id": "turn_dedup", "status": "completed"}}}), flush=True)
        break
`)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	drv := NewCodexDriver(script, nil)
	if err := drv.Start(ctx, TaskContext{TaskID: "t-dedup", Title: "Dedup", Prompt: "Hi", StageKind: protocol.StageImplement}, dir); err != nil {
		t.Fatalf("start: %v", err)
	}
	var got Event
	for ev := range drv.Events() {
		if ev.Signal == protocol.SignalSubmitted {
			got = ev
		}
	}
	if got.Message != "hello from m1-codex. done." {
		t.Fatalf("unexpected message: %q, want %q", got.Message, "hello from m1-codex. done.")
	}
}
