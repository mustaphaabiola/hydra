package hub

import (
	"crypto/subtle"
	"encoding/json"
	"github.com/gorilla/websocket"
	"github.com/mustaphaabiola/hydra/internal/buildinfo"
	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

type Config struct {
	AuthToken     string
	WebhookSecret string
	DefaultRepo   string
	LeaseDuration time.Duration
	PollInterval  time.Duration
	Logger        *log.Logger
	GitHub        github.Client
}

type Server struct {
	cfg   Config
	store *store.Store
	gh    github.Client
	log   *log.Logger

	upgrader websocket.Upgrader

	wsMu    sync.RWMutex
	conns   map[string]*wsConn
	writeMu sync.Mutex

	sseMu   sync.RWMutex
	sseSubs map[chan string]struct{}
}

type wsConn struct {
	workerID string
	conn     *websocket.Conn
	mu       sync.Mutex
}

func (c *wsConn) send(env protocol.WSEnvelope) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return c.conn.WriteJSON(env)
}

func NewServer(st *store.Store, cfg Config) *Server {
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 60 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	return &Server{
		cfg:   cfg,
		store: st,
		gh:    cfg.GitHub,
		log:   logger,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
		conns:   make(map[string]*wsConn),
		sseSubs: make(map[chan string]struct{}),
	}
}

// Handler returns the HTTP handler for the Hub API and WebSocket endpoint.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	return mux
}

func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AuthToken == "" {
			next.ServeHTTP(w, r)
			return
		}
		auth := r.Header.Get("Authorization")
		token := strings.TrimPrefix(auth, "Bearer ")
		if auth == token {
			// Also allow query token for WS clients if needed.
			token = r.URL.Query().Get("token")
		}
		if subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.AuthToken)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func readJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	return json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(dst)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"version": buildinfo.Version,
		"commit":  buildinfo.Commit(),
		"time":    time.Now().UTC(),
	})
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}
