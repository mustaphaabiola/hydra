package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mustaphaabiola/hydra/internal/buildinfo"
	"github.com/mustaphaabiola/hydra/internal/driver"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/vibe"
)

// Config configures a Remote Worker Listener daemon.
type Config struct {
	WorkerID          string
	Hostname          string
	HubURL            string
	AuthToken         string
	CLI                   string   // "codex", "claude", "agy", "generic"
	Binary                string   // optional override path to CLI binary
	ExtraArgs             []string // optional extra CLI flags
	Tags                  []string // capability tags advertised to Hub
	ProviderAccount       string   // optional provider account identity
	MaxSlots              int      // active execution slots (default 1)
	DisableNativeSubagent bool     // explicitly disable native subagent delegation
	RepoURL               string   // Git remote URL (HTTPS or SSH)
	WorkDir           string   // local directory for per-task checkouts
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
	StallTimeout      time.Duration // optional silence watchdog; 0 disables
	Logger            *log.Logger
	DriverFactory     func() driver.Driver // optional override for tests
}

type Listener struct {
	cfg        Config
	httpClient *http.Client
	git        *GitWorkspace
	log        *log.Logger

	activeMu     sync.Mutex
	activeTask   string
	activeWSPath string
	activeDrv    driver.Driver
	liveModel    string

	steerCh    chan protocol.SteerMessage
	peerCh     chan protocol.PeerMessage
	peerWakeCh chan int64
	cancelCh   chan string
	wakeCh     chan struct{}
}

func NewListener(cfg Config) *Listener {
	if cfg.Hostname == "" {
		cfg.Hostname, _ = os.Hostname()
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 15 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	if cfg.WorkDir == "" {
		cfg.WorkDir = "./hydra-workspaces"
	}
	if cfg.CLI == "" {
		cfg.CLI = "generic"
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	cfg.HubURL = strings.TrimRight(cfg.HubURL, "/")

	return &Listener{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 30 * time.Second},
		git:        &GitWorkspace{RepoURL: cfg.RepoURL, WorkDir: cfg.WorkDir},
		log:        logger,
		steerCh:    make(chan protocol.SteerMessage, 32),
		peerCh:     make(chan protocol.PeerMessage, 32),
		peerWakeCh: make(chan int64, 32),
		cancelCh:   make(chan string, 8),
		wakeCh:     make(chan struct{}, 4),
	}
}

// Run starts the worker listener: registers with Hub, opens outbound WS, sends heartbeats, and processes tasks.
func (l *Listener) Run(ctx context.Context) error {
	if err := l.register(ctx); err != nil {
		return fmt.Errorf("register worker %s: %w", l.cfg.WorkerID, err)
	}
	l.log.Printf("worker %s registered with hub %s (cli=%s tags=%v)", l.cfg.WorkerID, l.cfg.HubURL, l.cfg.CLI, l.cfg.Tags)

	// Start outbound WebSocket control channel (FR-23: zero inbound ports on worker).
	go l.runWebSocket(ctx)
	// Start periodic heartbeat & lease renewal loop (FR-06).
	go l.runHeartbeat(ctx)

	ticker := time.NewTicker(l.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msgID := <-l.peerWakeCh:
			l.handleIdlePeerMessage(ctx, msgID)
		case <-l.wakeCh:
			claim, err := l.claimTask(ctx)
			if err != nil {
				continue
			}
			if claim != nil && claim.Task != nil {
				l.executeTask(ctx, claim.Task, claim.PendingSteers, claim.Transcript, claim.Model)
			}
		case <-ticker.C:
			claim, err := l.claimTask(ctx)
			if err != nil {
				continue
			}
			if claim != nil && claim.Task != nil {
				l.executeTask(ctx, claim.Task, claim.PendingSteers, claim.Transcript, claim.Model)
			}
		}
	}
}

func (l *Listener) syncVibe(ctx context.Context, rootDir string, taskID string, transcript []protocol.TranscriptEntry) {
	var snap vibe.Snapshot
	if _, err := l.doJSON(ctx, http.MethodGet, "/api/v1/vibe/snapshot", nil, &snap); err == nil {
		_, _ = vibe.Sync(rootDir, snap)
	}
	if taskID != "" && len(transcript) > 0 {
		_ = vibe.WriteTranscript(rootDir, taskID, transcript)
	}
}

func (l *Listener) doJSON(ctx context.Context, method, path string, body any, out any) (int, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, l.cfg.HubURL+path, r)
	if err != nil {
		return 0, err
	}
	if l.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+l.cfg.AuthToken)
	}
	if l.cfg.WorkerID != "" {
		req.Header.Set("X-Hydra-Worker-ID", l.cfg.WorkerID)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := l.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("hub %s %s: status %d: %s", method, path, resp.StatusCode, string(b))
	}
	if out != nil && len(b) > 0 {
		if err := json.Unmarshal(b, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

func (l *Listener) register(ctx context.Context) error {
	tags := l.cfg.Tags
	if len(tags) == 0 {
		tags = []string{l.cfg.CLI}
	}
	maxSlots := l.cfg.MaxSlots
	if maxSlots <= 0 {
		maxSlots = 1
	}
	_, err := l.doJSON(ctx, http.MethodPost, "/api/v1/workers/register", protocol.RegisterWorkerRequest{
		WorkerID:        l.cfg.WorkerID,
		Hostname:        l.cfg.Hostname,
		SupportedCLIs:   []string{l.cfg.CLI},
		Tags:            tags,
		Version:         buildinfo.Version + "+" + buildinfo.Commit(),
		ProviderAccount: l.cfg.ProviderAccount,
		MaxSlots:        maxSlots,
		Capabilities:    driver.Capabilities(l.cfg.CLI, l.cfg.DisableNativeSubagent),
	}, nil)
	return err
}

func (l *Listener) claimTask(ctx context.Context) (*protocol.ClaimTaskResponse, error) {
	var resp protocol.ClaimTaskResponse
	_, err := l.doJSON(ctx, http.MethodPost, "/api/v1/tasks/claim", protocol.ClaimTaskRequest{
		WorkerID: l.cfg.WorkerID,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

func (l *Listener) sendSignal(ctx context.Context, req protocol.WorkerSignalRequest) error {
	req.WorkerID = l.cfg.WorkerID
	_, err := l.doJSON(ctx, http.MethodPost, "/api/v1/tasks/"+req.TaskID+"/signal", req, nil)
	return err
}

func (l *Listener) ackSteer(ctx context.Context, steerID int64) {
	_, _ = l.doJSON(ctx, http.MethodPost, "/api/v1/steers/ack", protocol.AckSteerRequest{
		WorkerID: l.cfg.WorkerID,
		SteerID:  steerID,
	}, nil)
}

func (l *Listener) ackPeerMessage(ctx context.Context, msgID int64) {
	_, _ = l.doJSON(ctx, http.MethodPost, fmt.Sprintf("/api/v1/vibe/messages/%d/ack", msgID), protocol.AckPeerMessageRequest{
		Consumer: l.cfg.WorkerID,
	}, nil)
}

func (l *Listener) runHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(l.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.activeMu.Lock()
			tid := l.activeTask
			l.activeMu.Unlock()

			var resp protocol.HeartbeatResponse
			if status, err := l.doJSON(ctx, http.MethodPost, "/api/v1/workers/heartbeat", protocol.HeartbeatRequest{
				WorkerID: l.cfg.WorkerID,
				TaskID:   tid,
			}, &resp); err != nil {
				if status == http.StatusNotFound {
					_ = l.register(ctx)
				}
				continue
			}
			if resp.CancelTask && tid != "" {
				select {
				case l.cancelCh <- tid:
				default:
				}
			}
			for _, sm := range resp.PendingSteers {
				select {
				case l.steerCh <- sm:
				default:
				}
			}
		}
	}
}

func (l *Listener) runWebSocket(ctx context.Context) {
	wsURL := strings.Replace(l.cfg.HubURL, "https://", "wss://", 1)
	wsURL = strings.Replace(wsURL, "http://", "ws://", 1)
	wsURL += "/ws?worker_id=" + url.QueryEscape(l.cfg.WorkerID)

	header := http.Header{}
	if l.cfg.AuthToken != "" {
		header.Set("Authorization", "Bearer "+l.cfg.AuthToken)
	}

	for {
		if ctx.Err() != nil {
			return
		}
		conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, header)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
				continue
			}
		}

		for {
			var env protocol.WSEnvelope
			if err := conn.ReadJSON(&env); err != nil {
				_ = conn.Close()
				break
			}
			switch env.Type {
			case protocol.WSTypeSteer:
				var sm protocol.SteerMessage
				if json.Unmarshal(env.Payload, &sm) == nil {
					select {
					case l.steerCh <- sm:
					default:
					}
				}
			case protocol.WSTypeCancel:
				var p struct {
					TaskID string `json:"task_id"`
				}
				if json.Unmarshal(env.Payload, &p) == nil {
					select {
					case l.cancelCh <- p.TaskID:
					default:
					}
				}
			case protocol.WSTypeWake:
				var p struct {
					Reason    string `json:"reason"`
					MessageID int64  `json:"message_id"`
				}
				if json.Unmarshal(env.Payload, &p) == nil && p.Reason == "peer_message" && p.MessageID > 0 {
					select {
					case l.peerWakeCh <- p.MessageID:
					default:
					}
					continue
				}
				select {
				case l.wakeCh <- struct{}{}:
				default:
				}
			case protocol.WSTypeConfigUpdate:
				var w protocol.Worker
				if json.Unmarshal(env.Payload, &w) == nil {
					l.activeMu.Lock()
					l.liveModel = w.Model
					l.activeMu.Unlock()
					l.log.Printf("worker %s updated live config (model=%q profile=%q)", l.cfg.WorkerID, w.Model, w.Profile)
				}
			case protocol.WSTypeVibeMessage:
				var pm protocol.PeerMessage
				if json.Unmarshal(env.Payload, &pm) == nil && pm.ID > 0 {
					l.activeMu.Lock()
					wsPath := l.activeWSPath
					activeTask := l.activeTask
					l.activeMu.Unlock()
					if wsPath != "" {
						go l.syncVibe(ctx, wsPath, "", nil)
					} else {
						go l.syncVibe(ctx, l.cfg.WorkDir, "", nil)
					}
					// Deliver direct peer messages (addressed to this worker) live into the active turn.
					if activeTask != "" && pm.To == l.cfg.WorkerID && pm.From != l.cfg.WorkerID {
						select {
						case l.peerCh <- pm:
						default:
						}
					}
				} else {
					go l.syncVibe(ctx, l.cfg.WorkDir, "", nil)
				}
			}
		}
	}
}

func (l *Listener) newDriver() driver.Driver {
	if l.cfg.DriverFactory != nil {
		return l.cfg.DriverFactory()
	}
	return driver.New(l.cfg.CLI, l.cfg.Binary, l.cfg.ExtraArgs)
}

func (l *Listener) executeTask(ctx context.Context, task *protocol.Task, initialSteers []protocol.SteerMessage, transcript []protocol.TranscriptEntry, claimedModel string) {
	stageKind := protocol.StageImplement
	if st := task.ActiveStage(); st != nil {
		stageKind = st.Kind
	}
	isReadOnly := task.ReadOnly ||
		stageKind == protocol.StageReview ||
		stageKind == protocol.StageAudit ||
		stageKind == protocol.StagePlan

	l.log.Printf("worker %s executing task %s (stage=%s attempt=%d read_only=%v)", l.cfg.WorkerID, task.ID, stageKind, task.Attempt, isReadOnly)

	var wsPath, branch string
	var err error
	if isReadOnly {
		wsPath, err = l.git.PrepareReadOnly(ctx, l.cfg.WorkerID, task)
		branch = "" // Never commit or push from read-only workspaces.
	} else {
		wsPath, branch, err = l.git.Prepare(ctx, l.cfg.WorkerID, task)
	}
	if err != nil {
		l.log.Printf("worker %s git prepare failed for %s: %v", l.cfg.WorkerID, task.ID, err)
		_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
			TaskID:   task.ID,
			Attempt:  task.Attempt,
			Signal:   protocol.SignalWorking,
			Provider: l.cfg.CLI,
			Failed:   true,
			Message:  "git prepare failed: " + err.Error(),
		})
		return
	}

	// Sync private .vibe/ shared context ONLY for non-read-only implementation tasks.
	// Reviewers and auditors must run in clean, isolated context without implementer transcripts or unrelated shared notes.
	if !isReadOnly {
		l.syncVibe(ctx, wsPath, task.ID, transcript)
	}

	// Collect any initial pending steers and ACK them once handed to the driver.
	steerTexts := make([]string, 0, len(initialSteers))
	for _, sm := range initialSteers {
		steerTexts = append(steerTexts, sm.Message)
	}

	model := claimedModel
	if model == "" {
		l.activeMu.Lock()
		model = l.liveModel
		l.activeMu.Unlock()
	}

	sessionID := task.SessionID
	txHistory := transcript
	if isReadOnly {
		sessionID = ""
		txHistory = nil
	}

	taskCtx := driver.TaskContext{
		TaskID:             task.ID,
		Title:              task.Title,
		Prompt:             task.Prompt,
		StageKind:          stageKind,
		Branch:             branch,
		BaseBranch:         task.BaseBranch,
		LastCommitSHA:      task.LastCommitSHA,
		PinnedSHA:          task.PinnedSHA,
		PRURL:              task.PRURL,
		SessionID:          sessionID,
		Model:              model,
		ReadOnly:           isReadOnly,
		ReviewMethod:       task.ReviewMethod,
		Attempt:            task.Attempt,
		AcceptanceCriteria: task.AcceptanceCriteria,
		TestEvidence:       task.TestEvidence,
		PendingSteers:      steerTexts,
		TranscriptHistory:  txHistory,
	}
	if stageKind == protocol.StageReview {
		taskCtx.Branch = task.Branch
		taskCtx.DiffSummary = l.git.DiffSummary(ctx, wsPath, task.BaseBranch)
	}

	drv := l.newDriver()
	l.activeMu.Lock()
	l.activeTask = task.ID
	l.activeWSPath = wsPath
	l.activeDrv = drv
	l.activeMu.Unlock()
	defer func() {
		l.activeMu.Lock()
		l.activeTask = ""
		l.activeWSPath = ""
		l.activeDrv = nil
		l.activeMu.Unlock()
	}()

	taskRunCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	if err := drv.Start(taskRunCtx, taskCtx, wsPath); err != nil {
		if isCD, until := driver.DetectCooldown(err.Error()); isCD {
			var sha, cpErrStr string
			var files []string
			if !isReadOnly && branch != "" {
				files = l.git.ChangedFiles(ctx, wsPath, task.BaseBranch)
				var cpErr error
				sha, cpErr = l.git.CommitAndPush(ctx, wsPath, branch, "hydra: checkpoint before cooldown")
				if cpErr != nil {
					cpErrStr = cpErr.Error()
					l.log.Printf("worker %s checkpoint push failed on start cooldown for %s: %v", l.cfg.WorkerID, task.ID, cpErr)
				}
			}
			_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
				TaskID:           task.ID,
				Attempt:          task.Attempt,
				Signal:           protocol.SignalCooldown,
				Branch:           branch,
				CommitSHA:        sha,
				ChangedFiles:     files,
				CheckpointReason: "cooldown",
				CheckpointError:  cpErrStr,
				Provider:         l.cfg.CLI,
				RetryAfter:       until,
				Message:          err.Error(),
			})
			return
		}
		_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
			TaskID:   task.ID,
			Attempt:  task.Attempt,
			Signal:   protocol.SignalWorking,
			Provider: l.cfg.CLI,
			Failed:   true,
			Message:  "driver start failed: " + err.Error(),
		})
		l.emitEvent(ctx, "driver_start_failed", task.ID, err.Error())
		return
	}

	_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
		TaskID:   task.ID,
		Attempt:  task.Attempt,
		Signal:   protocol.SignalWorking,
		Branch:   branch,
		Provider: l.cfg.CLI,
		Message:  l.cfg.CLI + " driver running",
	})

	// Listen for driver events, live mid-turn steers, direct peer messages, stall watchdog, and cancellations concurrently.
	// Steers & peer messages are held in-flight and only ACKed after the driver emits a subsequent progress/terminal event.
	events := drv.Events()
	ackedSteers := make(map[int64]bool)
	ackedPeers := make(map[int64]bool)
	inFlightSteers := make([]int64, 0, len(initialSteers))
	for _, sm := range initialSteers {
		inFlightSteers = append(inFlightSteers, sm.ID)
	}
	inFlightPeers := []int64{}

	confirmInFlight := func() {
		for _, id := range inFlightSteers {
			if !ackedSteers[id] {
				ackedSteers[id] = true
				l.ackSteer(ctx, id)
			}
		}
		inFlightSteers = inFlightSteers[:0]
		for _, id := range inFlightPeers {
			if !ackedPeers[id] {
				ackedPeers[id] = true
				l.ackPeerMessage(ctx, id)
			}
		}
		inFlightPeers = inFlightPeers[:0]
	}

	var stallTimer *time.Timer
	var stallCh <-chan time.Time
	resetStall := func() {
		if l.cfg.StallTimeout <= 0 {
			return
		}
		if stallTimer == nil {
			stallTimer = time.NewTimer(l.cfg.StallTimeout)
			stallCh = stallTimer.C
		} else {
			if !stallTimer.Stop() {
				select {
				case <-stallTimer.C:
				default:
				}
			}
			stallTimer.Reset(l.cfg.StallTimeout)
		}
	}
	resetStall()
	defer func() {
		if stallTimer != nil {
			stallTimer.Stop()
		}
	}()

	checkpointAndFiles := func(reason string) (string, []string, string) {
		if isReadOnly || branch == "" {
			return "", nil, ""
		}
		var sha, cpErrStr string
		files := l.git.ChangedFiles(ctx, wsPath, task.BaseBranch)
		var cpErr error
		sha, cpErr = l.git.CommitAndPush(ctx, wsPath, branch, "hydra: checkpoint ("+reason+")")
		if cpErr != nil {
			cpErrStr = cpErr.Error()
			l.log.Printf("worker %s checkpoint push failed (%s) for %s: %v", l.cfg.WorkerID, reason, task.ID, cpErr)
		}
		return sha, files, cpErrStr
	}

	for {
		select {
		case <-ctx.Done():
			_ = drv.Interrupt(context.Background())
			return

		case <-stallCh:
			l.log.Printf("worker %s stall watchdog triggered for task %s after %s without driver activity", l.cfg.WorkerID, task.ID, l.cfg.StallTimeout)
			l.emitEvent(ctx, "stall_watchdog", task.ID, fmt.Sprintf("%s driver stalled after %s", l.cfg.CLI, l.cfg.StallTimeout))
			_ = drv.Interrupt(context.Background())
			cancelRun()
			sha, files, cpErrStr := checkpointAndFiles("stall")
			_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
				TaskID:           task.ID,
				Attempt:          task.Attempt,
				Signal:           protocol.SignalWorking,
				Branch:           branch,
				CommitSHA:        sha,
				ChangedFiles:     files,
				CheckpointReason: "stall",
				CheckpointError:  cpErrStr,
				Provider:         l.cfg.CLI,
				Transient:        true,
				Failed:           true,
				Message:          fmt.Sprintf("%s driver stalled (no activity for %s); checkpointed and interrupted", l.cfg.CLI, l.cfg.StallTimeout),
			})
			return

		case cancelID := <-l.cancelCh:
			if cancelID == task.ID {
				l.log.Printf("worker %s interrupting cancelled task %s", l.cfg.WorkerID, task.ID)
				_ = drv.Interrupt(context.Background())
				cancelRun()
				return
			}

		case sm := <-l.steerCh:
			if sm.TaskID != task.ID || ackedSteers[sm.ID] {
				continue
			}
			resetStall()
			if err := drv.Steer(taskRunCtx, sm.Message); err != nil {
				l.log.Printf("worker %s steer delivery failed: %v", l.cfg.WorkerID, err)
			} else if ackDrv, ok := drv.(driver.SteerAckDriver); ok && ackDrv.SteerAcknowledgedSynchronously() {
				ackedSteers[sm.ID] = true
				l.ackSteer(ctx, sm.ID)
			} else {
				// Defer ACK until turn completion or explicit NEEDS_INPUT for drivers without RPC steer ACK.
				inFlightSteers = append(inFlightSteers, sm.ID)
			}

		case pm := <-l.peerCh:
			if ackedPeers[pm.ID] {
				continue
			}
			resetStall()
			topic := pm.Topic
			if topic == "" {
				topic = "direct"
			}
			formatted := fmt.Sprintf("[Direct peer message #%d from %s (topic=%s)]: %s", pm.ID, pm.From, topic, pm.Body)
			if err := drv.Steer(taskRunCtx, formatted); err != nil {
				l.log.Printf("worker %s peer message #%d delivery failed: %v", l.cfg.WorkerID, pm.ID, err)
			} else if ackDrv, ok := drv.(driver.SteerAckDriver); ok && ackDrv.SteerAcknowledgedSynchronously() {
				ackedPeers[pm.ID] = true
				l.ackPeerMessage(ctx, pm.ID)
			} else {
				// Defer ACK until turn completion or explicit NEEDS_INPUT for drivers without RPC steer ACK.
				inFlightPeers = append(inFlightPeers, pm.ID)
			}

		case ev, ok := <-events:
			resetStall()
			if !ok {
				// Driver exited without emitting a terminal signal; checkpoint dirty work and report failure/cooldown cleanly.
				msg := l.cfg.CLI + " driver exited unexpectedly without completing task"
				if waitErr := drv.Wait(); waitErr != nil {
					msg = fmt.Sprintf("%s driver crashed: %v", l.cfg.CLI, waitErr)
				}
				if isCD, until := driver.DetectCooldown(msg); isCD {
					sha, files, cpErrStr := checkpointAndFiles("cooldown")
					_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
						TaskID:           task.ID,
						Attempt:          task.Attempt,
						Signal:           protocol.SignalCooldown,
						Branch:           branch,
						CommitSHA:        sha,
						ChangedFiles:     files,
						CheckpointReason: "cooldown",
						CheckpointError:  cpErrStr,
						Provider:         l.cfg.CLI,
						RetryAfter:       until,
						Message:          msg,
					})
				} else {
					sha, files, cpErrStr := checkpointAndFiles("crash")
					_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
						TaskID:           task.ID,
						Attempt:          task.Attempt,
						Signal:           protocol.SignalWorking,
						Branch:           branch,
						CommitSHA:        sha,
						ChangedFiles:     files,
						CheckpointReason: "crash",
						CheckpointError:  cpErrStr,
						Provider:         l.cfg.CLI,
						Transient:        true,
						Failed:           true,
						Message:          msg,
					})
				}
				return
			}
			switch ev.Signal {
			case protocol.SignalWorking:
				if ev.Err != nil {
					sha, files, cpErrStr := checkpointAndFiles("crash")
					_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
						TaskID:           task.ID,
						Attempt:          task.Attempt,
						Signal:           protocol.SignalWorking,
						Branch:           branch,
						CommitSHA:        sha,
						ChangedFiles:     files,
						CheckpointReason: "crash",
						CheckpointError:  cpErrStr,
						Provider:         l.cfg.CLI,
						SessionID:        ev.SessionID,
						Transient:        true,
						Failed:           true,
						Message:          ev.Message,
					})
					return
				}
				_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
					TaskID:    task.ID,
					Attempt:   task.Attempt,
					Signal:    protocol.SignalWorking,
					Branch:    branch,
					Provider:  l.cfg.CLI,
					SessionID: ev.SessionID,
					ThreadID:  ev.ThreadID,
					ChildID:   ev.ChildID,
					Model:     ev.Model,
					Message:   ev.Message,
				})

			case protocol.SignalNeedsInput:
				confirmInFlight()
				_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
					TaskID:    task.ID,
					Attempt:   task.Attempt,
					Signal:    protocol.SignalNeedsInput,
					Branch:    branch,
					Provider:  l.cfg.CLI,
					SessionID: ev.SessionID,
					Message:   ev.Message,
				})

			case protocol.SignalCooldown:
				// NFR-03: Push any committed/uncommitted progress before reporting COOLDOWN so Worker B resumes seamlessly.
				sha, files, cpErrStr := checkpointAndFiles("cooldown")
				_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
					TaskID:           task.ID,
					Attempt:          task.Attempt,
					Signal:           protocol.SignalCooldown,
					Branch:           branch,
					CommitSHA:        sha,
					ChangedFiles:     files,
					CheckpointReason: "cooldown",
					CheckpointError:  cpErrStr,
					Provider:         l.cfg.CLI,
					SessionID:        ev.SessionID,
					RetryAfter:       ev.RetryAfter,
					Message:          ev.Message,
				})
				_ = drv.Interrupt(context.Background())
				return

			case protocol.SignalSubmitted:
				confirmInFlight()
				revMethod := ev.ReviewMethod
				if revMethod == "" {
					revMethod = task.ReviewMethod
				}
				if isReadOnly || branch == "" {
					_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
						TaskID:           task.ID,
						Attempt:          task.Attempt,
						Signal:           protocol.SignalSubmitted,
						Branch:           task.Branch,
						SessionID:        ev.SessionID,
						ThreadID:         ev.ThreadID,
						ChildID:          ev.ChildID,
						Model:            ev.Model,
						ReviewMethod:     revMethod,
						StructuredOutput: ev.StructuredOutput,
						CostUSD:          ev.CostUSD,
						InputTokens:      ev.InputTokens,
						OutputTokens:     ev.OutputTokens,
						Provider:         l.cfg.CLI,
						Message:          ev.Message,
						Review:           ev.Review,
					})
					return
				}
				var testsRun string
				if strings.TrimSpace(task.VerifyCommand) != "" {
					out, vErr := runVerifyCommand(ctx, wsPath, task.VerifyCommand)
					testsRun = fmt.Sprintf("$ %s\n%s", task.VerifyCommand, out)
					if vErr != nil {
						_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
							TaskID:   task.ID,
							Attempt:  task.Attempt,
							Signal:   protocol.SignalWorking,
							Branch:   branch,
							Provider: l.cfg.CLI,
							TestsRun: testsRun,
							Failed:   true,
							Message:  fmt.Sprintf("independent verification failed (%s): %v\n%s", task.VerifyCommand, vErr, out),
						})
						return
					}
				}
				files := l.git.ChangedFiles(ctx, wsPath, task.BaseBranch)
				sha, pushErr := l.git.CommitAndPush(ctx, wsPath, branch, "hydra: "+task.Title)
				if pushErr != nil {
					_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
						TaskID:          task.ID,
						Attempt:         task.Attempt,
						Signal:          protocol.SignalWorking,
						Provider:        l.cfg.CLI,
						CheckpointError: pushErr.Error(),
						Failed:          true,
						Message:         "git push failed: " + pushErr.Error(),
					})
					return
				}
				_ = l.sendSignal(ctx, protocol.WorkerSignalRequest{
					TaskID:           task.ID,
					Attempt:          task.Attempt,
					Signal:           protocol.SignalSubmitted,
					Branch:           branch,
					CommitSHA:        sha,
					ChangedFiles:     files,
					CheckpointReason: "submitted",
					TestsRun:         testsRun,
					SessionID:        ev.SessionID,
					ThreadID:         ev.ThreadID,
					ChildID:          ev.ChildID,
					Model:            ev.Model,
					CostUSD:          ev.CostUSD,
					InputTokens:      ev.InputTokens,
					OutputTokens:     ev.OutputTokens,
					Provider:         l.cfg.CLI,
					Message:          ev.Message,
				})
				return
			}
		}
	}
}

func runVerifyCommand(ctx context.Context, wsPath, command string) (string, error) {
	cmd := exec.CommandContext(ctx, "sh", "-c", command)
	cmd.Dir = wsPath
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	out := strings.TrimSpace(buf.String())
	if len(out) > 4096 {
		out = out[len(out)-4096:]
	}
	return out, err
}

// handleIdlePeerMessage wakes an idle worker to run its local CLI driver for a
// direct peer message sent with wake=true, acknowledges the message, and posts
// the reply back to the sender with wake=false to prevent ping-pong loops.
func (l *Listener) handleIdlePeerMessage(ctx context.Context, msgID int64) {
	var resp struct {
		Messages []protocol.PeerMessage `json:"messages"`
	}
	path := fmt.Sprintf("/api/v1/vibe/messages?to=%s&unconsumed=1", url.QueryEscape(l.cfg.WorkerID))
	if _, err := l.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		l.log.Printf("worker %s failed to fetch peer message #%d: %v", l.cfg.WorkerID, msgID, err)
		return
	}
	var pm *protocol.PeerMessage
	for i := range resp.Messages {
		m := &resp.Messages[i]
		if m.ID == msgID && m.To == l.cfg.WorkerID && m.From != l.cfg.WorkerID && m.ConsumedAt == nil {
			pm = m
			break
		}
	}
	if pm == nil {
		// Already consumed (e.g. delivered live during a task) or not addressed directly to this worker.
		return
	}

	_ = os.MkdirAll(l.cfg.WorkDir, 0o755)
	l.syncVibe(ctx, l.cfg.WorkDir, "", nil)

	l.activeMu.Lock()
	model := l.liveModel
	l.activeMu.Unlock()

	topic := pm.Topic
	if topic == "" {
		topic = "direct"
	}
	taskCtx := driver.TaskContext{
		TaskID: fmt.Sprintf("peer-%d", pm.ID),
		Title:  fmt.Sprintf("Peer message #%d from %s", pm.ID, pm.From),
		Prompt: fmt.Sprintf(
			"You received a direct peer message #%d from %s (topic=%s):\n\n%s\n\nReply concisely in plain text. Do not modify files or create git commits unless explicitly asked.",
			pm.ID, pm.From, topic, pm.Body,
		),
		StageKind: protocol.StageImplement,
		Model:     model,
	}

	l.log.Printf("worker %s handling direct peer message #%d from %s", l.cfg.WorkerID, pm.ID, pm.From)
	l.emitEvent(ctx, "peer_wake_received", taskCtx.TaskID, fmt.Sprintf("peer message #%d from %s", pm.ID, pm.From))
	drv := l.newDriver()
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	if err := drv.Start(runCtx, taskCtx, l.cfg.WorkDir); err != nil {
		l.log.Printf("worker %s failed to start driver for peer message #%d: %v", l.cfg.WorkerID, pm.ID, err)
		l.emitEvent(ctx, "peer_driver_error", taskCtx.TaskID, fmt.Sprintf("driver start failed for peer message #%d: %v", pm.ID, err))
		l.ackPeerMessage(ctx, pm.ID)
		l.postPeerReply(ctx, pm, fmt.Sprintf("error: failed to start %s driver: %v", l.cfg.CLI, err))
		return
	}

	var stallTimer *time.Timer
	var stallCh <-chan time.Time
	if l.cfg.StallTimeout > 0 {
		stallTimer = time.NewTimer(l.cfg.StallTimeout)
		stallCh = stallTimer.C
		defer stallTimer.Stop()
	}

	var reply string
	events := drv.Events()
loop:
	for {
		select {
		case <-ctx.Done():
			_ = drv.Interrupt(context.Background())
			return
		case <-stallCh:
			_ = drv.Interrupt(context.Background())
			cancelRun()
			reply = fmt.Sprintf("error: %s driver stalled handling peer message #%d", l.cfg.CLI, pm.ID)
			break loop
		case ev, ok := <-events:
			if !ok {
				if reply == "" {
					if waitErr := drv.Wait(); waitErr != nil {
						reply = fmt.Sprintf("error: %s driver exited: %v", l.cfg.CLI, waitErr)
					}
				}
				break loop
			}
			if ev.Err != nil {
				reply = fmt.Sprintf("error: %v", ev.Err)
				break loop
			}
			if ev.Signal == protocol.SignalSubmitted || ev.Signal == protocol.SignalNeedsInput || ev.Done {
				reply = strings.TrimSpace(ev.Message)
				_ = drv.Interrupt(context.Background())
				break loop
			}
		}
	}

	l.ackPeerMessage(ctx, pm.ID)
	if reply != "" {
		l.postPeerReply(ctx, pm, reply)
		if strings.HasPrefix(reply, "error:") {
			l.emitEvent(ctx, "peer_driver_error", taskCtx.TaskID, reply)
		} else {
			l.emitEvent(ctx, "peer_reply_sent", taskCtx.TaskID, fmt.Sprintf("replied to peer message #%d from %s", pm.ID, pm.From))
		}
	}
}

func (l *Listener) emitEvent(ctx context.Context, kind, taskID, message string) {
	if l.cfg.WorkerID == "" || kind == "" {
		return
	}
	go func() {
		evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_, _ = l.doJSON(evCtx, http.MethodPost, "/api/v1/workers/"+url.PathEscape(l.cfg.WorkerID)+"/events", protocol.RecordWorkerEventRequest{
			Kind:    kind,
			TaskID:  taskID,
			Message: message,
		}, nil)
	}()
}

func (l *Listener) postPeerReply(ctx context.Context, orig *protocol.PeerMessage, body string) {
	to := orig.From
	if to == "" {
		to = "*"
	}
	_, _ = l.doJSON(ctx, http.MethodPost, "/api/v1/vibe/messages", protocol.SendPeerMessageRequest{
		From:      l.cfg.WorkerID,
		To:        to,
		Topic:     orig.Topic,
		ReplyToID: orig.ID,
		Body:      body,
		Wake:      false,
	}, nil)
}
