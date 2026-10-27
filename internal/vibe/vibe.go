package vibe

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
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

// Sync writes a Hub Snapshot into `<rootDir>/.vibe/`, including the minified AGENTS.md,
// file ownership manifests, peer messages, and persistent shared knowledge files.
func Sync(rootDir string, snap Snapshot) (string, error) {
	vibeDir, err := EnsureLayout(rootDir)
	if err != nil {
		return "", err
	}

	// 1. Minified AGENTS.md for instant agent context across systems.
	agentsMD := RenderMinifiedAgentsMD(snap)
	if err := os.WriteFile(filepath.Join(vibeDir, "AGENTS.md"), []byte(agentsMD), 0o600); err != nil {
		return vibeDir, err
	}

	// 2. Ownership / file reservations.
	if b, err := json.MarshalIndent(snap.Reservations, "", "  "); err == nil {
		_ = os.WriteFile(filepath.Join(vibeDir, "ownership", "reservations.json"), append(b, '\n'), 0o600)
	}

	// 3. Peer message feed.
	if b, err := json.MarshalIndent(snap.Messages, "", "  "); err == nil {
		_ = os.WriteFile(filepath.Join(vibeDir, "messages", "feed.json"), append(b, '\n'), 0o600)
	}

	// 3b. Recent worker lifecycle & diagnostic events.
	if b, err := json.MarshalIndent(snap.WorkerEvents, "", "  "); err == nil {
		_ = os.WriteFile(filepath.Join(vibeDir, "logs", "worker-events.json"), append(b, '\n'), 0o600)
	}

	// 4. Persistent shared knowledge notes & structured DECISIONS.md.
	var decisionsMD strings.Builder
	decisionsMD.WriteString("# Architectural Decisions (ADRs)\n\n")
	hasDecisions := false
	for _, k := range snap.Knowledge {
		safe := sanitizeFilename(k.Key)
		if safe == "" {
			continue
		}
		body := fmt.Sprintf("# %s\n<!-- category:%s status:%s author:%s updated:%s -->\n",
			k.Key, nonEmpty(k.Category, "fact"), nonEmpty(k.Status, "ACCEPTED"), k.Author, k.UpdatedAt.UTC().Format(time.RFC3339))
		if len(k.Tags) > 0 {
			body += fmt.Sprintf("Tags: %s\n", strings.Join(k.Tags, ", "))
		}
		if k.Supersedes != "" {
			body += fmt.Sprintf("Supersedes: %s\n", k.Supersedes)
		}
		body += "\n" + k.Value + "\n"
		if k.Rationale != "" {
			body += "\n## Rationale\n" + k.Rationale + "\n"
		}
		_ = os.WriteFile(filepath.Join(vibeDir, "knowledge", safe+".md"), []byte(body), 0o600)
		if strings.EqualFold(k.Category, "decision") || strings.EqualFold(k.Category, "architecture") {
			hasDecisions = true
			fmt.Fprintf(&decisionsMD, "## %s [%s]\n%s\n", k.Key, nonEmpty(k.Status, "ACCEPTED"), k.Value)
			if k.Rationale != "" {
				fmt.Fprintf(&decisionsMD, "- Rationale: %s\n", k.Rationale)
			}
			decisionsMD.WriteString("\n")
		}
	}
	if hasDecisions {
		_ = os.WriteFile(filepath.Join(vibeDir, "knowledge", "DECISIONS.md"), []byte(decisionsMD.String()), 0o600)
	}

	return vibeDir, nil
}

// WriteTranscript persists a task's cross-provider transcript under `.vibe/transcripts/<task-id>.json`.
func WriteTranscript(rootDir, taskID string, entries []protocol.TranscriptEntry) error {
	vibeDir, err := EnsureLayout(rootDir)
	if err != nil {
		return err
	}
	b, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(vibeDir, "transcripts", sanitizeFilename(taskID)+".json"), append(b, '\n'), 0o600)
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
