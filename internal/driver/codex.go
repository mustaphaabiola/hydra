package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
)

// CodexDriver wraps `codex app-server --stdio` over JSON-RPC stdio (FR-10).
// Uses thread/start, turn/start, turn/steer, turn/interrupt, and thread/resume.
type CodexDriver struct {
	binary    string
	extraArgs []string

	mu              sync.Mutex
	writeMu         sync.Mutex
	cmd             *exec.Cmd
	stdin           io.WriteCloser
	threadID        string
	turnID          string
	stageKind       protocol.StageKind
	workspace       string
	outputBuf       strings.Builder
	stderrBuf       strings.Builder
	streamedItemIDs map[string]bool
	sawDelta        bool
	inputTokens     int64
	outputTokens    int64

	reqID   atomic.Int64
	pending map[int64]chan rpcMessage
	pendMu  sync.Mutex

	events       chan Event
	eventsMu     sync.Mutex
	eventsClosed bool
	done         chan struct{}
	waitMu       sync.Mutex
	waitErr      error
}

type rpcMessage struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func NewCodexDriver(binary string, extraArgs []string) *CodexDriver {
	return &CodexDriver{
		binary:          binary,
		extraArgs:       extraArgs,
		streamedItemIDs: make(map[string]bool),
		pending:         make(map[int64]chan rpcMessage),
		events:          make(chan Event, 64),
		done:            make(chan struct{}),
	}
}

func (d *CodexDriver) Events() <-chan Event { return d.events }

func (d *CodexDriver) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := d.reqID.Add(1)
	ch := make(chan rpcMessage, 1)
	d.pendMu.Lock()
	d.pending[id] = ch
	d.pendMu.Unlock()
	defer func() {
		d.pendMu.Lock()
		delete(d.pending, id)
		d.pendMu.Unlock()
	}()

	pBytes, _ := json.Marshal(params)
	idBytes, _ := json.Marshal(id)
	msg := rpcMessage{ID: idBytes, Method: method, Params: pBytes}
	if err := d.writeJSON(msg); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.done:
		return nil, errors.New("codex app-server exited before response")
	case resp := <-ch:
		if resp.Error != nil {
			return nil, fmt.Errorf("rpc error %d: %s", resp.Error.Code, resp.Error.Message)
		}
		return resp.Result, nil
	}
}

func (d *CodexDriver) notify(method string, params any) error {
	pBytes, _ := json.Marshal(params)
	return d.writeJSON(rpcMessage{Method: method, Params: pBytes})
}

func (d *CodexDriver) writeJSON(v any) error {
	d.mu.Lock()
	stdin := d.stdin
	d.mu.Unlock()
	if stdin == nil {
		return errors.New("stdin closed")
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	_, err = stdin.Write(append(b, '\n'))
	return err
}

func (d *CodexDriver) emit(ev Event) {
	d.eventsMu.Lock()
	defer d.eventsMu.Unlock()
	if d.eventsClosed {
		return
	}
	select {
	case d.events <- ev:
	default:
	}
}

func (d *CodexDriver) closeEvents() {
	d.eventsMu.Lock()
	defer d.eventsMu.Unlock()
	if !d.eventsClosed {
		d.eventsClosed = true
		close(d.events)
	}
}

func extractID(raw json.RawMessage, directKey, nestedKey string) string {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ""
	}
	if v, ok := m[directKey].(string); ok && v != "" {
		return v
	}
	if nested, ok := m[nestedKey].(map[string]any); ok {
		if v, ok := nested["id"].(string); ok && v != "" {
			return v
		}
	}
	if v, ok := m["id"].(string); ok && v != "" {
		return v
	}
	return ""
}

func extractErrorMessage(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || s == `""` {
		return ""
	}
	var str string
	if json.Unmarshal(raw, &str) == nil {
		return strings.TrimSpace(str)
	}
	var obj struct {
		Message        string `json:"message"`
		AdditionalInfo string `json:"additionalDetails"`
		Code           any    `json:"codexErrorInfo"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		if obj.Message != "" {
			return strings.TrimSpace(obj.Message)
		}
		if obj.AdditionalInfo != "" {
			return strings.TrimSpace(obj.AdditionalInfo)
		}
	}
	return s
}
