package driver

import (
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	return p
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
