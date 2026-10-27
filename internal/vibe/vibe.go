package vibe

import (
	"fmt"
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

// RenderMinifiedAgentsMD produces a compact, token-efficient AGENTS.md for `.vibe/AGENTS.md`.
func RenderMinifiedAgentsMD(snap Snapshot) string {
	var sb strings.Builder
	sb.WriteString("# .vibe/AGENTS.md (Hydra Shared Context — DO NOT COMMIT)\n")
	if snap.Config.Repo != "" {
		fmt.Fprintf(&sb, "repo:%s base:%s", snap.Config.Repo, nonEmpty(snap.Config.BaseBranch, "main"))
		if len(snap.Config.FallbackOrder) > 0 {
			fmt.Fprintf(&sb, " fallback:%s", strings.Join(snap.Config.FallbackOrder, ">"))
		}
		if snap.Config.MaxSpendUSD > 0 {
			fmt.Fprintf(&sb, " budget:$%.2f/$%.2f", snap.Config.SpentUSD, snap.Config.MaxSpendUSD)
		}
		sb.WriteString("\n")
	}

	sb.WriteString("## Rules\n")
	sb.WriteString("- Never commit `.vibe/`. Reserve files via `reserve_files` before editing shared paths; release on done.\n")
	sb.WriteString("- Check `.vibe/ownership/reservations.json`, `.vibe/knowledge/`, and `.vibe/messages/feed.json`; ACK consumed peer messages via `ack_message`.\n")
	sb.WriteString("- Verify exact HEAD SHA before merge; report real test results.\n")

	if len(snap.Workers) > 0 {
		sb.WriteString("## Fleet\n")
		for _, w := range snap.Workers {
			model := ""
			if w.Model != "" {
				model = " model=" + w.Model
			}
			prof := ""
			if w.Profile != "" {
				prof = " profile=" + w.Profile
			}
			fmt.Fprintf(&sb, "- %s [%s] tags=%s%s%s\n", w.ID, w.Status, strings.Join(w.Tags, ","), model, prof)
		}
	}

	if len(snap.Reservations) > 0 {
		sb.WriteString("## FileLocks\n")
		for _, r := range snap.Reservations {
			fmt.Fprintf(&sb, "- %s -> %s (%s)\n", r.Path, r.TaskID, r.WorkerID)
		}
	}

	if len(snap.Collisions) > 0 {
		sb.WriteString("## ActiveFileCollisions\n")
		for _, c := range snap.Collisions {
			fmt.Fprintf(&sb, "- [%s] %s: %s\n", c.Kind, c.Path, c.Detail)
		}
	}

	if len(snap.Knowledge) > 0 {
		var adrs, facts []protocol.KnowledgeEntry
		for _, k := range snap.Knowledge {
			if strings.EqualFold(k.Status, "SUPERSEDED") {
				continue
			}
			if strings.EqualFold(k.Category, "decision") || strings.EqualFold(k.Category, "architecture") {
				adrs = append(adrs, k)
			} else {
				facts = append(facts, k)
			}
		}
		if len(adrs) > 0 {
			sb.WriteString("## ArchitecturalDecisions\n")
			for _, k := range adrs {
				val := strings.ReplaceAll(strings.TrimSpace(k.Value), "\n", " ")
				if len(val) > 160 {
					val = val[:160] + "..."
				}
				fmt.Fprintf(&sb, "- [%s] %s: %s\n", nonEmpty(k.Status, "ACCEPTED"), k.Key, val)
			}
		}
		if len(facts) > 0 {
			sb.WriteString("## Knowledge\n")
			for _, k := range facts {
				val := strings.ReplaceAll(strings.TrimSpace(k.Value), "\n", " ")
				if len(val) > 140 {
					val = val[:140] + "..."
				}
				fmt.Fprintf(&sb, "- %s: %s\n", k.Key, val)
			}
		}
	}

	if len(snap.Messages) > 0 {
		sb.WriteString("## RecentPeerMsgs\n")
		limit := len(snap.Messages)
		if limit > 8 {
			limit = 8
		}
		for _, m := range snap.Messages[:limit] {
			ack := "unread"
			if m.ConsumedAt != nil {
				ack = "ack:" + m.ConsumedBy
			}
			fmt.Fprintf(&sb, "- #%d %s->%s [%s] (%s): %s\n", m.ID, m.From, m.To, nonEmpty(m.Topic, "msg"), ack, strings.ReplaceAll(m.Body, "\n", " "))
		}
	}

	return sb.String()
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
