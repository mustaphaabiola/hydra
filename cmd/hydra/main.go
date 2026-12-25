package main

import (
	"fmt"
	"github.com/mustaphaabiola/hydra/internal/buildinfo"
	"github.com/mustaphaabiola/hydra/internal/logging"
	"github.com/mustaphaabiola/hydra/internal/state"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

var version = buildinfo.Version + "+" + buildinfo.Commit()

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]

	switch sub {
	case "end", "stop":
		runEnd(args)
	case "join":
		runJoin(args)
	case "logs":
		runLogs(args)
	case "version", "--version", "-v":
		fmt.Printf("hydra %s\n", version)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Hydra — Zero-Config Distributed Multi-Agent Orchestrator

Usage:
  hydra hub    [flags]   Start the Control Plane + local worker(s) in the background (--foreground to stay attached)
  hydra worker [flags]   Start Remote Worker Listener(s) in the background (--foreground to stay attached)
  hydra end    [hub|worker] Stop background hydra hub and/or worker processes on this machine
  hydra join   <code>    Pair this machine to a remote Hub (saves ~/.local/state/hydra/hub.json)
  hydra mcp    [flags]   Start the thin MCP stdio server (auto-reads hub.json)
  hydra logs   [name]    Print logs (default: hub; or pass worker-<id>)
  hydra version          Print version and build commit`)
}

func daemonize(subcmd string, origArgs []string) {
	exe, err := os.Executable()
	if err != nil {
		log.Fatalf("locate hydra executable: %v", err)
	}
	childArgs := append([]string{subcmd, "--foreground"}, origArgs...)
	cmd := exec.Command(exe, childArgs...)
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		log.Fatalf("start background hydra %s: %v", subcmd, err)
	}
	pid := cmd.Process.Pid
	_ = state.RecordProcess(state.ProcessRecord{
		Role:      subcmd,
		PID:       pid,
		StartedAt: time.Now().UTC(),
		LogPath:   filepath.Join(logging.DefaultLogDir(), subcmd+".log"),
	})

	if subcmd == "hub" {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if info, err := state.LoadHubInfo(); err == nil && info.PID == pid {
				joinCode := state.EncodeJoinCode(*info)
				fmt.Fprintf(os.Stderr, "hydra hub v%s running in background (pid %d)\n", version, pid)
				fmt.Fprintf(os.Stderr, "ready at %s (dashboard: %s/)\n", info.HubURL, info.HubURL)
				fmt.Fprintf(os.Stderr, "pair remote worker: hydra join %s\n", joinCode)
				fmt.Fprintf(os.Stderr, "logs: hydra logs | stop: hydra end\n")
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		fmt.Fprintf(os.Stderr, "hydra hub v%s started in background (pid %d; logs: hydra logs; stop: hydra end)\n", version, pid)
		return
	}

	time.Sleep(300 * time.Millisecond)
	fmt.Fprintf(os.Stderr, "hydra worker v%s running in background (pid %d; logs: hydra logs; stop: hydra end)\n", version, pid)
}

func runEnd(args []string) {
	filter := ""
	if len(args) > 0 {
		switch strings.ToLower(strings.TrimSpace(args[0])) {
		case "hub", "worker":
			filter = strings.ToLower(strings.TrimSpace(args[0]))
		case "all", "":
			filter = ""
		default:
			fmt.Fprintln(os.Stderr, "Usage: hydra end [hub|worker]")
			os.Exit(2)
		}
	}
	stopped, err := state.StopProcesses(filter)
	if err != nil {
		log.Fatalf("stop hydra processes: %v", err)
	}
	if len(stopped) == 0 {
		fmt.Println("No running hydra processes found.")
		return
	}
	for _, r := range stopped {
		fmt.Printf("Stopped hydra %s (pid %d)\n", r.Role, r.PID)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}

func parseCSVTags(csv string) []string {
	var tags []string
	seen := make(map[string]bool)
	for _, t := range strings.Split(csv, ",") {
		if t = strings.TrimSpace(t); t != "" && !seen[t] {
			seen[t] = true
			tags = append(tags, t)
		}
	}
	return tags
}

func shortHostname(host string) string {
	h := strings.TrimSpace(host)
	if i := strings.IndexByte(h, '.'); i > 0 {
		h = h[:i]
	}
	return strings.ToLower(h)
}

func runJoin(args []string) {
	if len(args) < 1 || strings.TrimSpace(args[0]) == "" {
		fmt.Fprintln(os.Stderr, "Usage: hydra join <join-code>")
		os.Exit(2)
	}
	info, err := state.DecodeJoinCode(args[0])
	if err != nil {
		log.Fatalf("%v", err)
	}
	if err := state.SaveHubInfo(*info); err != nil {
		log.Fatalf("save hub.json: %v", err)
	}
	fmt.Printf("Paired with Hub %s (saved to %s).\nNow just run: hydra worker\n", info.HubURL, state.HubInfoPath())
}

func runLogs(args []string) {
	name := "hub.log"
	if len(args) > 0 && args[0] != "" {
		name = args[0]
		if !strings.HasSuffix(name, ".log") {
			name += ".log"
		}
	}
	p := filepath.Join(logging.DefaultLogDir(), name)
	if err := logging.Tail(p, os.Stdout); err != nil {
		log.Fatalf("read log %s: %v", p, err)
	}
}
