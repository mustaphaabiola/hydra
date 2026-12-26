package main

import (
	"strings"
	"testing"
)

func TestResolveWorkerIDAndTags(t *testing.T) {
	if got := resolveWorkerID("", "Alice.local", "claude", false); got != "alice-claude" {
		t.Fatalf("single default id = %q, want alice-claude", got)
	}
	if got := resolveWorkerID("custom", "alice.local", "claude", false); got != "custom" {
		t.Fatalf("single custom id = %q, want custom", got)
	}
	if got := resolveWorkerID("custom", "alice.local", "claude", true); got != "custom-claude" {
		t.Fatalf("multi custom id = %q, want custom-claude", got)
	}

	if got := strings.Join(resolveWorkerTags(nil, "Alice.local", "agy", false), ","); got != "agy,alice" {
		t.Fatalf("default tags = %q, want agy,alice", got)
	}
	if got := strings.Join(resolveWorkerTags([]string{"gpu"}, "bob.tailnet.ts.net", "claude", false), ","); got != "gpu,bob" {
		t.Fatalf("single custom tags = %q, want gpu,bob", got)
	}
	if got := strings.Join(resolveWorkerTags([]string{"gpu"}, "bob.local", "claude", true), ","); got != "gpu,claude,bob" {
		t.Fatalf("multi custom tags = %q, want gpu,claude,bob", got)
	}
	if got := strings.Join(resolveWorkerTags([]string{"claude", "reviewer", "bob"}, "bob", "claude", true), ","); got != "claude,reviewer,bob" {
		t.Fatalf("multi deduped tags = %q, want claude,reviewer,bob", got)
	}
}

func TestParseCSVTagsAndEnvBool(t *testing.T) {
	tags := parseCSVTags(" codex, reviewer , codex , , frontend ")
	if strings.Join(tags, ",") != "codex,reviewer,frontend" {
		t.Fatalf("parseCSVTags = %v, want [codex reviewer frontend]", tags)
	}

	t.Setenv("HYDRA_TEST_BOOL", "true")
	if !envBool("HYDRA_TEST_BOOL", false) {
		t.Fatalf("expected true")
	}
	t.Setenv("HYDRA_TEST_BOOL", "0")
	if envBool("HYDRA_TEST_BOOL", true) {
		t.Fatalf("expected false")
	}
	t.Setenv("HYDRA_TEST_BOOL", "")
	if !envBool("HYDRA_TEST_BOOL", true) {
		t.Fatalf("expected fallback true")
	}
}
