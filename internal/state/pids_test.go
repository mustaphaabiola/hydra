package state

import (
	"os/exec"
	"testing"
	"time"
)

func TestRecordAndStopProcesses(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sleep: %v", err)
	}
	pid := cmd.Process.Pid
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()

	if err := RecordProcess(ProcessRecord{Role: "worker", PID: pid, StartedAt: time.Now().UTC()}); err != nil {
		t.Fatalf("RecordProcess: %v", err)
	}
	recs, err := LoadProcesses()
	if err != nil || len(recs) != 1 || recs[0].PID != pid {
		t.Fatalf("LoadProcesses = %+v, err=%v", recs, err)
	}

	// Filtering for "hub" should NOT stop our "worker" process.
	stopped, err := StopProcesses("hub")
	if err != nil || len(stopped) != 0 {
		t.Fatalf("StopProcesses(hub) = %+v, err=%v", stopped, err)
	}
	if !ProcessAlive(pid) {
		t.Fatalf("worker pid %d should still be alive", pid)
	}

	// Reap child in background so ProcessAlive detects exit once SIGTERM kills it.
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	stopped, err = StopProcesses("")
	if err != nil || len(stopped) != 1 || stopped[0].PID != pid {
		t.Fatalf("StopProcesses('') = %+v, err=%v", stopped, err)
	}
	<-done

	recs, _ = LoadProcesses()
	if len(recs) != 0 {
		t.Fatalf("expected empty pids.json after stop, got %+v", recs)
	}
}
