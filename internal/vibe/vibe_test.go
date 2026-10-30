package vibe

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

func TestSyncAndMinifiedAgentsMD(t *testing.T) {
	root := t.TempDir()
	now := time.Now().UTC()
	snap := Snapshot{
		GeneratedAt: now,
		Config: protocol.RuntimeConfig{
			Repo:          "mustaphaabiola/hydra",
			BaseBranch:    "main",
			FallbackOrder: []string{"claude", "agy", "codex"},
			MaxSpendUSD:   25,
			SpentUSD:      3.5,
		},
		Workers: []protocol.Worker{
			{ID: "prime-agy", Status: protocol.WorkerStatusOnline, Tags: []string{"agy", "prime"}, Model: "gemini-4-neon-high", Profile: "implementer"},
		},
		Reservations: []protocol.FileReservation{
			{Path: "internal/hub/server.go", WorkerID: "prime-agy", TaskID: "pantheon", ExpiresAt: now.Add(time.Hour)},
		},
		Knowledge: []protocol.KnowledgeEntry{
			{Key: "auth-note", Value: "Always use Bearer token", Author: "prime-agy", UpdatedAt: now},
		},
		Messages: []protocol.PeerMessage{
			{ID: 1, From: "prime-agy", To: "*", Topic: "presence", Body: "hi im here", CreatedAt: now},
		},
	}

	vibeDir, err := Sync(root, snap)
	if err != nil {
		t.Fatalf("vibe.Sync: %v", err)
	}
	for _, sub := range Subdirs {
		if _, err := os.Stat(filepath.Join(vibeDir, sub)); err != nil {
			t.Fatalf("expected subdir %s: %v", sub, err)
		}
	}

	agentsBytes, err := os.ReadFile(filepath.Join(vibeDir, "AGENTS.md"))
	if err != nil {
		t.Fatalf("read AGENTS.md: %v", err)
	}
	md := string(agentsBytes)
	for _, want := range []string{"DO NOT COMMIT", "mustaphaabiola/hydra", "claude>agy>codex", "prime-agy", "internal/hub/server.go", "auth-note", "hi im here"} {
		if !strings.Contains(md, want) {
			t.Fatalf("AGENTS.md missing %q:\n%s", want, md)
		}
	}

	if err := WriteTranscript(root, "pantheon", []protocol.TranscriptEntry{
		{ID: 1, TaskID: "pantheon", Provider: "claude", Role: "user", Content: "build api", CreatedAt: now},
	}); err != nil {
		t.Fatalf("WriteTranscript: %v", err)
	}
	if _, err := os.Stat(filepath.Join(vibeDir, "transcripts", "pantheon.json")); err != nil {
		t.Fatalf("expected transcript file: %v", err)
	}
}
