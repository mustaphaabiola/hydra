package main

import (
	"fmt"
	"github.com/mustaphaabiola/hydra/internal/buildinfo"
	"os"
	"strings"
)

var version = buildinfo.Version + "+" + buildinfo.Commit()

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]

	switch sub {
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
