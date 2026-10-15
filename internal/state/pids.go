package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// ProcessRecord tracks a backgrounded hydra hub or worker daemon on this machine.
type ProcessRecord struct {
	Role      string    `json:"role"` // "hub" or "worker"
	PID       int       `json:"pid"`
	StartedAt time.Time `json:"started_at"`
	LogPath   string    `json:"log_path,omitempty"`
}

func PIDFilePath() string {
	return filepath.Join(DefaultStateDir(), "pids.json")
}

// ProcessAlive checks whether pid currently exists on this host.
func ProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || err == syscall.EPERM
}

func LoadProcesses() ([]ProcessRecord, error) {
	b, err := os.ReadFile(PIDFilePath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var recs []ProcessRecord
	if err := json.Unmarshal(b, &recs); err != nil {
		return nil, err
	}
	return recs, nil
}

func SaveProcesses(recs []ProcessRecord) error {
	p := PIDFilePath()
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	if recs == nil {
		recs = []ProcessRecord{}
	}
	b, err := json.MarshalIndent(recs, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(p, append(b, '\n'), 0o600)
}

// RecordProcess appends rec to pids.json while pruning stale/dead PIDs.
func RecordProcess(rec ProcessRecord) error {
	existing, _ := LoadProcesses()
	var live []ProcessRecord
	for _, r := range existing {
		if r.PID != rec.PID && ProcessAlive(r.PID) {
			live = append(live, r)
		}
	}
	if rec.StartedAt.IsZero() {
		rec.StartedAt = time.Now().UTC()
	}
	live = append(live, rec)
	return SaveProcesses(live)
}

// RemoveProcess removes pid from pids.json on clean shutdown.
func RemoveProcess(pid int) {
	existing, err := LoadProcesses()
	if err != nil {
		return
	}
	var kept []ProcessRecord
	for _, r := range existing {
		if r.PID != pid && ProcessAlive(r.PID) {
			kept = append(kept, r)
		}
	}
	_ = SaveProcesses(kept)
}

// StopProcesses terminates background hydra processes matching roleFilter ("" for all, "hub", or "worker").
func StopProcesses(roleFilter string) ([]ProcessRecord, error) {
	existing, err := LoadProcesses()
	if err != nil {
		return nil, err
	}

	// Also check hub.json PID as a fallback in case hub was started before pids.json existed.
	if roleFilter == "" || roleFilter == "hub" {
		if info, err := LoadHubInfo(); err == nil && info.PID > 0 && ProcessAlive(info.PID) {
			found := false
			for _, r := range existing {
				if r.PID == info.PID {
					found = true
					break
				}
			}
			if !found {
				existing = append(existing, ProcessRecord{Role: "hub", PID: info.PID})
			}
		}
	}

	var stopped []ProcessRecord
	var kept []ProcessRecord
	for _, r := range existing {
		if !ProcessAlive(r.PID) {
			continue
		}
		if roleFilter != "" && r.Role != roleFilter {
			kept = append(kept, r)
			continue
		}
		_ = syscall.Kill(r.PID, syscall.SIGTERM)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) && ProcessAlive(r.PID) {
			time.Sleep(100 * time.Millisecond)
		}
		if ProcessAlive(r.PID) {
			_ = syscall.Kill(r.PID, syscall.SIGKILL)
		}
		stopped = append(stopped, r)
	}

	_ = SaveProcesses(kept)
	return stopped, nil
}
