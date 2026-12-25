package main

import (
	"context"
	"flag"
	"fmt"
	"github.com/mustaphaabiola/hydra/internal/buildinfo"
	"github.com/mustaphaabiola/hydra/internal/driver"
	"github.com/mustaphaabiola/hydra/internal/envfile"
	"github.com/mustaphaabiola/hydra/internal/logging"
	"github.com/mustaphaabiola/hydra/internal/state"
	"github.com/mustaphaabiola/hydra/internal/worker"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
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
	case "worker":
		runWorker(args)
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

func resolveWorkerID(baseID, host, cli string, multi bool) string {
	if baseID == "" {
		sh := shortHostname(host)
		if sh == "" {
			return cli
		}
		return fmt.Sprintf("%s-%s", sh, cli)
	}
	if multi {
		return fmt.Sprintf("%s-%s", baseID, cli)
	}
	return baseID
}

func resolveWorkerTags(baseTags []string, host, cli string, multi bool) []string {
	var tags []string
	seen := make(map[string]bool)
	add := func(t string) {
		t = strings.TrimSpace(t)
		k := strings.ToLower(t)
		if t == "" || seen[k] {
			return
		}
		seen[k] = true
		tags = append(tags, t)
	}
	if len(baseTags) == 0 {
		add(cli)
	} else {
		for _, t := range baseTags {
			add(t)
		}
		if multi {
			add(cli)
		}
	}
	add(shortHostname(host))
	return tags
}

type workerRunOpts struct {
	CLIs              []string
	BaseWorkerID      string
	HubURL            string
	AuthToken         string
	Binary            string
	BaseTags          []string
	RepoURL           string
	WorkDir           string
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
	LogFile           string
	LoadedEnv         []string
}

type spawnedWorker struct {
	WorkerID string
	CLI      string
	LogPath  string
	CloseLog func()
	Config   worker.Config
	Logger   *log.Logger
}

func runWorkerSupervised(ctx context.Context, w *spawnedWorker) {
	const (
		minBackoff = 2 * time.Second
		maxBackoff = 30 * time.Second
	)
	backoff := minBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		started := time.Now()
		err := func() (runErr error) {
			defer func() {
				if r := recover(); r != nil {
					runErr = fmt.Errorf("panic: %v", r)
				}
			}()
			return worker.NewListener(w.Config).Run(ctx)
		}()
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > 30*time.Second {
			backoff = minBackoff
		}
		w.Logger.Printf("worker %s exited (%v); auto-restarting in %s", w.WorkerID, err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func prepareWorkers(opts workerRunOpts) ([]*spawnedWorker, error) {
	host, _ := os.Hostname()
	multi := len(opts.CLIs) > 1

	var sharedLogger *log.Logger
	var sharedLogPath string
	var sharedClose func()
	if opts.LogFile != "" {
		var err error
		sharedLogger, sharedLogPath, sharedClose, err = logging.Open(opts.LogFile, "worker.log")
		if err != nil {
			return nil, fmt.Errorf("open log: %w", err)
		}
	}

	out := make([]*spawnedWorker, 0, len(opts.CLIs))
	for i, cli := range opts.CLIs {
		wid := resolveWorkerID(opts.BaseWorkerID, host, cli, multi)
		tags := resolveWorkerTags(opts.BaseTags, host, cli, multi)

		var lgr *log.Logger
		var logPath string
		var closeFn func()
		if sharedLogger != nil {
			lgr = sharedLogger
			logPath = sharedLogPath
			if i == 0 {
				closeFn = sharedClose
			} else {
				closeFn = func() {}
			}
		} else {
			var err error
			lgr, logPath, closeFn, err = logging.Open("", fmt.Sprintf("worker-%s.log", wid))
			if err != nil {
				for _, sw := range out {
					sw.CloseLog()
				}
				return nil, fmt.Errorf("open log for %s: %w", wid, err)
			}
		}

		if len(opts.LoadedEnv) > 0 {
			lgr.Printf("loaded env from %s", strings.Join(opts.LoadedEnv, ", "))
		}

		bin := ""
		if !multi {
			bin = opts.Binary
		}
		cfg := worker.Config{
			WorkerID:          wid,
			Hostname:          host,
			HubURL:            opts.HubURL,
			AuthToken:         opts.AuthToken,
			CLI:               cli,
			Binary:            bin,
			Tags:              tags,
			RepoURL:           opts.RepoURL,
			WorkDir:           envfile.ExpandHome(opts.WorkDir),
			HeartbeatInterval: opts.HeartbeatInterval,
			PollInterval:      opts.PollInterval,
			Logger:            lgr,
		}
		out = append(out, &spawnedWorker{
			WorkerID: wid,
			CLI:      cli,
			LogPath:  logPath,
			CloseLog: closeFn,
			Config:   cfg,
			Logger:   lgr,
		})
	}
	return out, nil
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

func runWorker(args []string) {
	loaded := envfile.LoadDefault(envfile.ExtractEnvFlag(args))

	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	_ = fs.String("env", "", "Optional path to .env file")
	joinCode := fs.String("join", "", "Optional join code from `hydra hub` (auto-saves hub.json)")
	workerID := fs.String("worker-id", envOr("HYDRA_WORKER_ID", ""), "Unique worker ID (defaults to hostname-cli)")
	hubURL := fs.String("hub", envOr("HYDRA_HUB_URL", ""), "Hub HTTP URL (auto-read from hub.json if unset)")
	token := fs.String("token", envOr("HYDRA_TOKEN", ""), "Bearer auth token (auto-read from hub.json if unset)")
	cliKind := fs.String("cli", envOr("HYDRA_CLI", "auto"), "Agent CLI driver(s): auto (all detected on PATH), codex, claude, agy, generic, or comma-separated")
	binary := fs.String("binary", envOr("HYDRA_CLI_BINARY", ""), "Optional override path to CLI binary")
	tagsCSV := fs.String("tags", envOr("HYDRA_TAGS", ""), "Comma-separated capability tags")
	repoURL := fs.String("repo-url", envOr("HYDRA_REPO_URL", ""), "Optional static git remote URL (otherwise resolved per-task from Hub)")
	workDir := fs.String("workdir", envOr("HYDRA_WORKDIR", state.DefaultWorkDir()), "Local directory for task checkouts")
	hbSec := fs.Int("heartbeat-seconds", 15, "Heartbeat interval in seconds")
	pollSec := fs.Int("poll-seconds", 2, "Task claim poll interval in seconds")
	logFile := fs.String("log-file", envOr("HYDRA_LOG_FILE", ""), "Log file path (default ~/.local/state/hydra/worker-<id>.log; '-' for stderr)")
	foreground := fs.Bool("foreground", envBool("HYDRA_FOREGROUND", false), "Run in foreground instead of detaching to background")
	_ = fs.Parse(args)

	if !*foreground && *logFile != "-" {
		daemonize("worker", args)
		return
	}
	_ = state.RecordProcess(state.ProcessRecord{Role: "worker", PID: os.Getpid(), StartedAt: time.Now().UTC()})
	defer state.RemoveProcess(os.Getpid())

	if *joinCode != "" {
		info, err := state.DecodeJoinCode(*joinCode)
		if err != nil {
			log.Fatalf("%v", err)
		}
		_ = state.SaveHubInfo(*info)
		if *hubURL == "" {
			*hubURL = info.HubURL
		}
		if *token == "" {
			*token = info.Token
		}
	}

	// Auto-load Hub URL & token from ~/.local/state/hydra/hub.json if not explicitly provided.
	if *hubURL == "" || *token == "" {
		if info, err := state.LoadHubInfo(); err == nil {
			if *hubURL == "" {
				if info.LocalURL != "" && info.PID > 0 {
					*hubURL = info.LocalURL
				} else {
					*hubURL = info.HubURL
				}
			}
			if *token == "" {
				*token = info.Token
			}
		}
	}
	if *hubURL == "" {
		log.Fatalf("no Hub configured: start `hydra hub` locally, copy %s over SSH, or run `hydra join <code>`", state.HubInfoPath())
	}

	clis := driver.ResolveCLIs(*cliKind, nil)
	if len(clis) == 0 {
		log.Fatalf("no supported agent CLIs (%s) found on PATH; install one or pass --cli generic --binary <path>", strings.Join(driver.KnownCLIs, ", "))
	}

	workers, err := prepareWorkers(workerRunOpts{
		CLIs:              clis,
		BaseWorkerID:      *workerID,
		HubURL:            *hubURL,
		AuthToken:         *token,
		Binary:            *binary,
		BaseTags:          parseCSVTags(*tagsCSV),
		RepoURL:           *repoURL,
		WorkDir:           *workDir,
		HeartbeatInterval: time.Duration(*hbSec) * time.Second,
		PollInterval:      time.Duration(*pollSec) * time.Second,
		LogFile:           *logFile,
		LoadedEnv:         loaded,
	})
	if err != nil {
		log.Fatalf("%v", err)
	}
	for _, sw := range workers {
		defer sw.CloseLog()
		if sw.LogPath != "stderr" {
			fmt.Fprintf(os.Stderr, "hydra worker %s connected to %s (cli=%s logs: %s)\n", sw.WorkerID, *hubURL, sw.CLI, sw.LogPath)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	for _, sw := range workers {
		wg.Add(1)
		go func(w *spawnedWorker) {
			defer wg.Done()
			runWorkerSupervised(ctx, w)
		}(sw)
	}
	wg.Wait()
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
