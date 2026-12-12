package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/gorilla/websocket"
	"github.com/mustaphaabiola/hydra/internal/buildinfo"
	"github.com/mustaphaabiola/hydra/internal/driver"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/vibe"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// Config configures a Remote Worker Listener daemon.
type Config struct {
	WorkerID          string
	Hostname          string
	HubURL            string
	AuthToken         string
	CLI               string   // "codex", "claude", "agy", "generic"
	Binary            string   // optional override path to CLI binary
	ExtraArgs         []string // optional extra CLI flags
	Tags              []string // capability tags advertised to Hub
	RepoURL           string   // Git remote URL (HTTPS or SSH)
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
	_, err := l.doJSON(ctx, http.MethodPost, "/api/v1/workers/register", protocol.RegisterWorkerRequest{
		WorkerID:      l.cfg.WorkerID,
		Hostname:      l.cfg.Hostname,
		SupportedCLIs: []string{l.cfg.CLI},
		Tags:          tags,
		Version:       buildinfo.Version + "+" + buildinfo.Commit(),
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
