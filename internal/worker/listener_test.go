package worker

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mustaphaabiola/hydra/internal/protocol"
)

func initBareAndSeedRepo(t *testing.T) string {
	t.Helper()
	tmp := t.TempDir()
	bare := filepath.Join(tmp, "origin.git")
	seed := filepath.Join(tmp, "seed")
	ctx := context.Background()

	if _, err := runGit(ctx, tmp, "init", "--bare", "-b", "main", bare); err != nil {
		t.Fatalf("init bare: %v", err)
	}
	if _, err := runGit(ctx, tmp, "clone", bare, seed); err != nil {
		t.Fatalf("clone seed: %v", err)
	}
	_, _ = runGit(ctx, seed, "config", "user.name", "seed")
	_, _ = runGit(ctx, seed, "config", "user.email", "seed@test.local")
	if err := os.WriteFile(filepath.Join(seed, "README.md"), []byte("# Hydra Test Repo\n"), 0o644); err != nil {
		t.Fatalf("write readme: %v", err)
	}
	if _, err := runGit(ctx, seed, "add", "."); err != nil {
		t.Fatalf("add: %v", err)
	}
	if _, err := runGit(ctx, seed, "commit", "-m", "initial commit"); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := runGit(ctx, seed, "push", "-u", "origin", "main"); err != nil {
		t.Fatalf("push main: %v", err)
	}
	return bare
}

func TestGitWorkspaceBranchIsolationAndFailoverResume(t *testing.T) {
	bare := initBareAndSeedRepo(t)
	ctx := context.Background()

	// Worker A creates isolated branch agent/codex-a/task-1 and pushes partial work.
	gwA := &GitWorkspace{RepoURL: bare, WorkDir: filepath.Join(t.TempDir(), "ws-a")}
	task := &protocol.Task{ID: "task-1", Title: "Feature", BaseBranch: "main"}
	wsA, branchA, err := gwA.Prepare(ctx, "codex-a", task)
	if err != nil {
		t.Fatalf("prepare A: %v", err)
	}
	if branchA != "agent/codex-a/task-1" {
		t.Fatalf("unexpected branch: %s", branchA)
	}
	if err := os.WriteFile(filepath.Join(wsA, "part1.txt"), []byte("from worker A\n"), 0o644); err != nil {
		t.Fatalf("write part1: %v", err)
	}
	shaA, err := gwA.CommitAndPush(ctx, wsA, branchA, "worker A checkpoint")
	if err != nil || shaA == "" {
		t.Fatalf("push A: %v", err)
	}

	// Worker B resumes the SAME task branch after failover (FR-07, FR-12).
	task.Branch = branchA
	task.LastCommitSHA = shaA
	gwB := &GitWorkspace{RepoURL: bare, WorkDir: filepath.Join(t.TempDir(), "ws-b")}
	wsB, branchB, err := gwB.Prepare(ctx, "codex-b", task)
	if err != nil {
		t.Fatalf("prepare B: %v", err)
	}
	if branchB != branchA {
		t.Fatalf("expected failover to preserve branch %s, got %s", branchA, branchB)
	}
	data, err := os.ReadFile(filepath.Join(wsB, "part1.txt"))
	if err != nil || string(data) != "from worker A\n" {
		t.Fatalf("worker B did not see worker A's committed file: %q err=%v", string(data), err)
	}
}

func TestIdleWorkerHandlesPeerMessageWake(t *testing.T) {
	var (
		mu       sync.Mutex
		ackedIDs []int64
		replies  []protocol.SendPeerMessageRequest
		wsReady  = make(chan *websocket.Conn, 1)
	)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		case strings.HasSuffix(r.URL.Path, "/claim"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		case r.URL.Path == "/api/v1/vibe/snapshot":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		case r.URL.Path == "/api/v1/vibe/messages" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"messages": []protocol.PeerMessage{
					{ID: 42, From: "user", To: "prime-agy", Topic: "greeting", Body: `please say "im a lemonpot short and stout"`},
					{ID: 43, From: "m1-codex", To: "*", Topic: "presence", Body: "hi im here"},
				},
			})
		case r.URL.Path == "/api/v1/vibe/messages/42/ack" && r.Method == http.MethodPost:
			mu.Lock()
			ackedIDs = append(ackedIDs, 42)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case r.URL.Path == "/api/v1/vibe/messages" && r.Method == http.MethodPost:
			var req protocol.SendPeerMessageRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			replies = append(replies, req)
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"message":{"id":44}}`))
		case r.URL.Path == "/ws":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			select {
			case wsReady <- conn:
			default:
			}
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// Tiny generic CLI script that outputs the requested phrase.
	bin := filepath.Join(t.TempDir(), "fake-agy")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\necho 'im a lemonpot short and stout'\n"), 0o755); err != nil {
		t.Fatalf("write fake cli: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	l := NewListener(Config{
		WorkerID:          "prime-agy",
		Hostname:          "prime",
		HubURL:            srv.URL,
		AuthToken:         "tok",
		CLI:               "generic",
		Binary:            bin,
		WorkDir:           filepath.Join(t.TempDir(), "ws"),
		PollInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
		Logger:            log.New(io.Discard, "", 0),
	})

	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()

	var conn *websocket.Conn
	select {
	case conn = <-wsReady:
	case <-ctx.Done():
		t.Fatal("worker did not connect WS in time")
	}

	// Push wake for broadcast #43 (must be ignored) and direct #42 (must be answered).
	for _, id := range []int64{43, 42} {
		payload, _ := json.Marshal(map[string]any{"reason": "peer_message", "message_id": id})
		env := protocol.WSEnvelope{Type: protocol.WSTypeWake, Payload: payload}
		if err := conn.WriteJSON(env); err != nil {
			t.Fatalf("write ws wake: %v", err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(replies)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(ackedIDs) != 1 || ackedIDs[0] != 42 {
		t.Fatalf("expected only message 42 acked, got %v", ackedIDs)
	}
	if len(replies) != 1 {
		t.Fatalf("expected 1 reply, got %+v", replies)
	}
	got := replies[0]
	if got.From != "prime-agy" || got.To != "user" || got.ReplyToID != 42 || got.Wake || got.Body != "im a lemonpot short and stout" {
		t.Fatalf("unexpected reply: %+v", got)
	}
}
