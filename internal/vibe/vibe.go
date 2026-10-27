package vibe

import (
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Subdirs are the standard private `.vibe/` subdirectories synced across systems (never committed to Git).
var Subdirs = []string{
	"ownership",
	"messages",
	"transcripts",
	"knowledge",
	"tests",
	"logs",
}

// Snapshot is the Hub's authoritative `.vibe` state synced privately across machines.
type Snapshot struct {
	GeneratedAt  time.Time                  `json:"generated_at"`
	HubURL       string                     `json:"hub_url,omitempty"`
	Config       protocol.RuntimeConfig     `json:"config"`
	Workers      []protocol.Worker          `json:"workers"`
	Tasks        []protocol.Task            `json:"tasks"`
	Reservations []protocol.FileReservation `json:"reservations"`
	Collisions   []protocol.FileCollision   `json:"collisions,omitempty"`
	Messages     []protocol.PeerMessage     `json:"messages"`
	Knowledge    []protocol.KnowledgeEntry  `json:"knowledge"`
	WorkerEvents []protocol.WorkerEvent     `json:"worker_events,omitempty"`
	Inbox        []protocol.InboxItem       `json:"inbox,omitempty"`
}

// EnsureLayout creates `.vibe/` and its standard subdirs under rootDir.
func EnsureLayout(rootDir string) (string, error) {
	vibeDir := filepath.Join(rootDir, ".vibe")
	for _, sub := range Subdirs {
		if err := os.MkdirAll(filepath.Join(vibeDir, sub), 0o700); err != nil {
			return "", err
		}
	}
	return vibeDir, nil
}

func sanitizeFilename(s string) string {
	s = strings.TrimSpace(s)
	var out strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			out.WriteRune(r)
		} else {
			out.WriteByte('_')
		}
	}
	return strings.Trim(out.String(), ".")
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
