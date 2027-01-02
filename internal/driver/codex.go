package driver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/mustaphaabiola/hydra/internal/protocol"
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
	childID         string
	model           string
	readOnly        bool
	reviewMethod    string
	nativeSubOK     bool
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

func (d *CodexDriver) spawn(ctx context.Context, workspacePath string) error {
	args := append([]string{"app-server", "--stdio"}, d.extraArgs...)
	cmd := exec.CommandContext(ctx, d.binary, args...)
	cmd.Dir = workspacePath

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start codex app-server: %w", err)
	}

	d.mu.Lock()
	d.cmd = cmd
	d.stdin = stdin
	d.workspace = workspacePath
	d.mu.Unlock()

	go d.readStderr(stderr)
	go d.readStdout(stdout)

	// Handshake: initialize -> initialized notification.
	initRes, err := d.call(ctx, "initialize", map[string]any{
		"clientInfo": map[string]any{"name": "hydra-worker", "version": "1.0.0"},
	})
	if err != nil {
		return fmt.Errorf("codex initialize: %w", err)
	}
	d.mu.Lock()
	d.nativeSubOK = true
	var initInfo struct {
		Model        string `json:"model"`
		Capabilities *struct {
			NativeSubagent *bool `json:"nativeSubagent"`
		} `json:"capabilities"`
	}
	if json.Unmarshal(initRes, &initInfo) == nil {
		if initInfo.Model != "" {
			d.model = initInfo.Model
		}
		if initInfo.Capabilities != nil && initInfo.Capabilities.NativeSubagent != nil {
			d.nativeSubOK = *initInfo.Capabilities.NativeSubagent
		}
	}
	d.mu.Unlock()
	_ = d.notify("initialized", map[string]any{})
	return nil
}

func (d *CodexDriver) Start(ctx context.Context, taskCtx TaskContext, workspacePath string) error {
	isReadOnly := taskCtx.ReadOnly ||
		taskCtx.StageKind == protocol.StageReview ||
		taskCtx.StageKind == protocol.StageAudit ||
		taskCtx.StageKind == protocol.StagePlan

	d.mu.Lock()
	d.stageKind = taskCtx.StageKind
	d.readOnly = isReadOnly
	d.reviewMethod = taskCtx.ReviewMethod
	if taskCtx.Model != "" {
		d.model = taskCtx.Model
	}
	d.mu.Unlock()

	if err := d.spawn(ctx, workspacePath); err != nil {
		return err
	}

	var threadID string
	var childID string
	effectiveMethod := taskCtx.ReviewMethod

	// Strictly isolate review/audit/plan: NEVER resume an implementer session/thread.
	if !isReadOnly && taskCtx.SessionID != "" {
		if res, err := d.call(ctx, "thread/resume", map[string]any{
			"threadId":       taskCtx.SessionID,
			"cwd":            workspacePath,
			"approvalPolicy": "never",
		}); err == nil {
			threadID = extractID(res, "threadId", "thread")
			d.captureModel(res)
		}
	}

	if threadID == "" {
		startParams := map[string]any{
			"cwd":            workspacePath,
			"approvalPolicy": "never",
		}
		if taskCtx.Model != "" {
			startParams["model"] = taskCtx.Model
		}
		if isReadOnly {
			startParams["sandbox"] = "read-only"
			startParams["ephemeral"] = true
		}
		d.mu.Lock()
		nativeOK := d.nativeSubOK
		d.mu.Unlock()
		if isReadOnly && effectiveMethod == string(protocol.ReviewMethodNativeSubagent) {
			if nativeOK {
				startParams["role"] = "subagent"
			} else {
				effectiveMethod = string(protocol.ReviewMethodFreshThread)
			}
		}
		res, err := d.call(ctx, "thread/start", startParams)
		if err != nil {
			return fmt.Errorf("codex thread/start: %w", err)
		}
		d.captureModel(res)
		threadID = extractID(res, "threadId", "thread")
		if threadID == "" {
			threadID = taskCtx.TaskID
		}
		if isReadOnly && effectiveMethod == string(protocol.ReviewMethodNativeSubagent) {
			// Verify separate execution: child thread ID must be distinct from any prior session ID.
			if taskCtx.SessionID != "" && threadID == taskCtx.SessionID {
				effectiveMethod = string(protocol.ReviewMethodFreshThread)
			} else {
				childID = threadID
			}
		}
	}

	d.mu.Lock()
	d.threadID = threadID
	d.childID = childID
	d.reviewMethod = effectiveMethod
	model := d.model
	d.mu.Unlock()

	prompt := BuildPrompt(taskCtx)
	res, err := d.call(ctx, "turn/start", map[string]any{
		"threadId": threadID,
		"input":    []map[string]any{{"type": "text", "text": prompt}},
	})
	if err != nil {
		if isCD, until := DetectCooldown(err.Error()); isCD {
			d.emit(Event{Signal: protocol.SignalCooldown, Message: err.Error(), RetryAfter: until, Done: true})
		}
		return fmt.Errorf("codex turn/start: %w", err)
	}
	if tid := extractID(res, "turnId", "turn"); tid != "" {
		d.mu.Lock()
		d.turnID = tid
		d.mu.Unlock()
	}

	d.emit(Event{
		Signal:       protocol.SignalWorking,
		SessionID:    threadID,
		ThreadID:     threadID,
		ChildID:      childID,
		Model:        model,
		ReviewMethod: effectiveMethod,
		Message:      "codex turn started",
	})
	return nil
}

func (d *CodexDriver) captureModel(raw json.RawMessage) {
	var m struct {
		Model  string `json:"model"`
		Thread *struct {
			Model string `json:"model"`
		} `json:"thread"`
	}
	if json.Unmarshal(raw, &m) == nil {
		found := m.Model
		if found == "" && m.Thread != nil {
			found = m.Thread.Model
		}
		if found != "" {
			d.mu.Lock()
			d.model = found
			d.mu.Unlock()
		}
	}
}

func (d *CodexDriver) Steer(ctx context.Context, message string) error {
	d.mu.Lock()
	threadID := d.threadID
	turnID := d.turnID
	d.mu.Unlock()
	if threadID == "" {
		return errors.New("codex driver not started")
	}

	params := map[string]any{
		"threadId": threadID,
		"input":    []map[string]any{{"type": "text", "text": message}},
	}
	if turnID != "" {
		params["expectedTurnId"] = turnID
	}
	_, err := d.call(ctx, "turn/steer", params)
	if err != nil {
		// Fallback: if turn already finished, start a follow-up turn on the same thread.
		res, err2 := d.call(ctx, "turn/start", map[string]any{
			"threadId": threadID,
			"input":    []map[string]any{{"type": "text", "text": message}},
		})
		if err2 != nil {
			return fmt.Errorf("codex steer (%v) and fallback turn/start (%v)", err, err2)
		}
		if tid := extractID(res, "turnId", "turn"); tid != "" {
			d.mu.Lock()
			d.turnID = tid
			d.mu.Unlock()
		}
	}
	return nil
}

// SteerAcknowledgedSynchronously reports that CodexDriver.Steer waits for the turn/steer or turn/start JSON-RPC response.
func (d *CodexDriver) SteerAcknowledgedSynchronously() bool { return true }

func (d *CodexDriver) Interrupt(ctx context.Context) error {
	d.mu.Lock()
	threadID := d.threadID
	turnID := d.turnID
	cmd := d.cmd
	d.mu.Unlock()

	if threadID != "" {
		params := map[string]any{"threadId": threadID}
		if turnID != "" {
			params["turnId"] = turnID
		}
		_, _ = d.call(ctx, "turn/interrupt", params)
	}
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	return nil
}

func (d *CodexDriver) Resume(ctx context.Context, sessionID string) error {
	d.mu.Lock()
	ws := d.workspace
	cmd := d.cmd
	d.mu.Unlock()
	if cmd == nil {
		if err := d.spawn(ctx, ws); err != nil {
			return err
		}
	}
	res, err := d.call(ctx, "thread/resume", map[string]any{
		"threadId":       sessionID,
		"cwd":            ws,
		"approvalPolicy": "never",
	})
	if err != nil {
		return err
	}
	if tid := extractID(res, "threadId", "thread"); tid != "" {
		sessionID = tid
	}
	d.mu.Lock()
	d.threadID = sessionID
	d.mu.Unlock()
	return nil
}

func (d *CodexDriver) Wait() error {
	<-d.done
	d.waitMu.Lock()
	defer d.waitMu.Unlock()
	return d.waitErr
}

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
	case resp := <-ch:
		if resp.Error != nil {
			return nil, fmt.Errorf("rpc error %d: %s", resp.Error.Code, resp.Error.Message)
		}
		return resp.Result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.done:
		select {
		case resp := <-ch:
			if resp.Error != nil {
				return nil, fmt.Errorf("rpc error %d: %s", resp.Error.Code, resp.Error.Message)
			}
			return resp.Result, nil
		default:
			return nil, errors.New("codex app-server exited before response")
		}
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

func (d *CodexDriver) readStderr(r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		d.mu.Lock()
		if d.stderrBuf.Len() < 4096 {
			if d.stderrBuf.Len() > 0 {
				d.stderrBuf.WriteByte('\n')
			}
			d.stderrBuf.WriteString(line)
		}
		d.mu.Unlock()
		if isCD, until := DetectCooldown(line); isCD {
			d.emit(Event{Signal: protocol.SignalCooldown, Message: line, RetryAfter: until})
		}
	}
}

func (d *CodexDriver) readStdout(r io.Reader) {
	defer func() {
		d.mu.Lock()
		cmd := d.cmd
		d.mu.Unlock()
		if cmd != nil {
			err := cmd.Wait()
			if err != nil {
				d.mu.Lock()
				stderrTail := strings.TrimSpace(d.stderrBuf.String())
				d.mu.Unlock()
				if stderrTail != "" {
					err = fmt.Errorf("%w: %s", err, stderrTail)
				}
			}
			d.waitMu.Lock()
			d.waitErr = err
			d.waitMu.Unlock()
		}
		d.closeEvents()
		close(d.done)
	}()

	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var msg rpcMessage
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			continue
		}
		hasID := len(msg.ID) > 0 && string(msg.ID) != "null"
		if hasID && msg.Method == "" {
			var id int64
			if err := json.Unmarshal(msg.ID, &id); err == nil {
				d.pendMu.Lock()
				ch := d.pending[id]
				d.pendMu.Unlock()
				if ch != nil {
					ch <- msg
				}
			}
			continue
		}
		if hasID && msg.Method != "" {
			d.handleServerRequest(msg)
			continue
		}
		d.handleNotification(msg)
	}
}

// handleServerRequest replies to server-initiated JSON-RPC requests (such as
// command/file approval prompts) so headless workers never deadlock waiting on stdin.
func (d *CodexDriver) handleServerRequest(msg rpcMessage) {
	d.mu.Lock()
	readOnly := d.readOnly
	d.mu.Unlock()

	switch msg.Method {
	case "item/fileChange/requestApproval":
		decision := "accept"
		if readOnly {
			decision = "decline"
		}
		res, _ := json.Marshal(map[string]any{"decision": decision})
		_ = d.writeJSON(rpcMessage{ID: msg.ID, Result: res})
	case "item/commandExecution/requestApproval":
		res, _ := json.Marshal(map[string]any{"decision": "accept"})
		_ = d.writeJSON(rpcMessage{ID: msg.ID, Result: res})
	case "applyPatchApproval":
		decision := "approved"
		if readOnly {
			decision = "denied"
		}
		res, _ := json.Marshal(map[string]any{"decision": decision})
		_ = d.writeJSON(rpcMessage{ID: msg.ID, Result: res})
	case "execCommandApproval":
		res, _ := json.Marshal(map[string]any{"decision": "approved"})
		_ = d.writeJSON(rpcMessage{ID: msg.ID, Result: res})
	case "item/permissions/requestApproval":
		var p struct {
			Permissions json.RawMessage `json:"permissions"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		perms := p.Permissions
		if len(perms) == 0 || string(perms) == "null" {
			perms = json.RawMessage(`{}`)
		}
		res, _ := json.Marshal(map[string]any{"permissions": perms, "scope": "turn"})
		_ = d.writeJSON(rpcMessage{ID: msg.ID, Result: res})
	default:
		d.emit(Event{Signal: protocol.SignalWorking, SessionID: d.threadID, Message: "unhandled server request: " + msg.Method})
		_ = d.writeJSON(rpcMessage{
			ID: msg.ID,
			Error: &rpcError{
				Code:    -32601,
				Message: "unsupported server request: " + msg.Method,
			},
		})
	}
}

func (d *CodexDriver) handleNotification(msg rpcMessage) {
	// Correlate Codex notifications by threadId and turnId so a child thread completion
	// or unrelated turn can never finish or corrupt the active parent task.
	evThreadID := extractNotificationThreadID(msg.Params)
	evTurnID := extractNotificationTurnID(msg.Params)

	d.mu.Lock()
	curThreadID := d.threadID
	curTurnID := d.turnID
	d.mu.Unlock()

	if evThreadID != "" && curThreadID != "" && evThreadID != curThreadID {
		return
	}
	if msg.Method != "turn/started" && evTurnID != "" && curTurnID != "" && evTurnID != curTurnID {
		return
	}

	switch msg.Method {
	case "turn/started":
		if tid := extractID(msg.Params, "turnId", "turn"); tid != "" {
			d.mu.Lock()
			d.turnID = tid
			d.mu.Unlock()
		}
		d.emit(Event{Signal: protocol.SignalWorking, SessionID: d.threadID, Message: "turn started"})

	case "item/agentMessage/delta", "item/delta":
		var p struct {
			ItemID string `json:"itemId"`
			Delta  string `json:"delta"`
			Text   string `json:"text"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		chunk := p.Delta + p.Text
		if chunk != "" {
			d.mu.Lock()
			d.outputBuf.WriteString(chunk)
			d.sawDelta = true
			if p.ItemID != "" {
				d.streamedItemIDs[p.ItemID] = true
			}
			d.mu.Unlock()
		}
		d.emit(Event{Signal: protocol.SignalWorking, SessionID: d.threadID, Message: msg.Method})

	case "item/completed":
		var p struct {
			Text string `json:"text"`
			Item struct {
				ID   string `json:"id"`
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"item"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		// Only capture assistant messages (or legacy payloads without item.type),
		// and skip items whose text was already streamed via delta notifications.
		if p.Item.Type == "" || p.Item.Type == "agentMessage" {
			chunk := p.Text + p.Item.Text
			if chunk != "" {
				d.mu.Lock()
				alreadyStreamed := false
				if p.Item.ID != "" {
					alreadyStreamed = d.streamedItemIDs[p.Item.ID]
					d.streamedItemIDs[p.Item.ID] = true
				} else {
					alreadyStreamed = d.sawDelta
				}
				if !alreadyStreamed {
					d.outputBuf.WriteString(chunk)
				}
				d.mu.Unlock()
			}
		}
		d.emit(Event{Signal: protocol.SignalWorking, SessionID: d.threadID, Message: msg.Method})

	case "thread/tokenUsage/updated":
		var p struct {
			TokenUsage struct {
				Total struct {
					InputTokens  int64 `json:"inputTokens"`
					OutputTokens int64 `json:"outputTokens"`
				} `json:"total"`
				InputTokens  int64 `json:"input_tokens"`
				OutputTokens int64 `json:"output_tokens"`
			} `json:"tokenUsage"`
		}
		if json.Unmarshal(msg.Params, &p) == nil {
			inTok := p.TokenUsage.Total.InputTokens
			if inTok == 0 {
				inTok = p.TokenUsage.InputTokens
			}
			outTok := p.TokenUsage.Total.OutputTokens
			if outTok == 0 {
				outTok = p.TokenUsage.OutputTokens
			}
			if inTok > 0 || outTok > 0 {
				d.mu.Lock()
				if inTok > d.inputTokens {
					d.inputTokens = inTok
				}
				if outTok > d.outputTokens {
					d.outputTokens = outTok
				}
				d.mu.Unlock()
			}
		}

	case "turn/completed":
		d.mu.Lock()
		summary := strings.TrimSpace(d.outputBuf.String())
		d.turnID = ""
		stdin := d.stdin
		accIn := d.inputTokens
		accOut := d.outputTokens
		threadID := d.threadID
		childID := d.childID
		model := d.model
		revMethod := d.reviewMethod
		stageKind := d.stageKind
		d.mu.Unlock()

		// Official Codex app-server nests status & error under params.turn; also accept flat fields.
		var p struct {
			Status string          `json:"status"`
			Error  json.RawMessage `json:"error"`
			Turn   *struct {
				Status string          `json:"status"`
				Error  json.RawMessage `json:"error"`
			} `json:"turn"`
			Usage *struct {
				InputTokens  int64 `json:"input_tokens"`
				OutputTokens int64 `json:"output_tokens"`
				PromptTokens int64 `json:"prompt_tokens"`
				CompTokens   int64 `json:"completion_tokens"`
			} `json:"usage"`
		}
		_ = json.Unmarshal(msg.Params, &p)

		status := strings.ToLower(strings.TrimSpace(p.Status))
		rawErr := p.Error
		if p.Turn != nil {
			if s := strings.ToLower(strings.TrimSpace(p.Turn.Status)); s != "" {
				status = s
			}
			if len(p.Turn.Error) > 0 && string(p.Turn.Error) != "null" {
				rawErr = p.Turn.Error
			}
		}

		errMsg := extractErrorMessage(rawErr)
		if errMsg != "" || status == "failed" || status == "interrupted" || status == "error" || status == "cancelled" {
			if errMsg == "" {
				errMsg = "codex turn ended with status: " + status
			}
			if isCD, until := DetectCooldown(errMsg); isCD {
				d.emit(Event{Signal: protocol.SignalCooldown, SessionID: d.threadID, Message: errMsg, RetryAfter: until, Done: true})
			} else {
				d.emit(Event{Signal: protocol.SignalWorking, SessionID: d.threadID, Message: errMsg, Err: errors.New(errMsg), Done: true})
			}
			if stdin != nil {
				_ = stdin.Close()
			}
			return
		}
		if DetectNeedsInput(summary) {
			d.emit(Event{Signal: protocol.SignalNeedsInput, SessionID: d.threadID, Message: summary})
			return
		}

		inTok, outTok := accIn, accOut
		if p.Usage != nil {
			if p.Usage.InputTokens > 0 {
				inTok = p.Usage.InputTokens
			} else if p.Usage.PromptTokens > 0 {
				inTok = p.Usage.PromptTokens
			}
			if p.Usage.OutputTokens > 0 {
				outTok = p.Usage.OutputTokens
			} else if p.Usage.CompTokens > 0 {
				outTok = p.Usage.CompTokens
			}
		}
		costUSD := EstimateTokenCostUSD("codex", inTok, outTok)
		ev := Event{
			Signal:       protocol.SignalSubmitted,
			SessionID:    threadID,
			ThreadID:     threadID,
			ChildID:      childID,
			Model:        model,
			ReviewMethod: revMethod,
			CostUSD:      costUSD,
			InputTokens:  inTok,
			OutputTokens: outTok,
			Message:      summary,
			Done:         true,
		}
		if stageKind == protocol.StageReview {
			ev.Review = ParseReviewResult(summary)
		} else if stageKind == protocol.StageAudit || stageKind == protocol.StagePlan {
			ev.StructuredOutput = ExtractStructuredJSON(summary)
		}
		d.emit(ev)
		if stdin != nil {
			_ = stdin.Close()
		}
	}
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

func extractNotificationThreadID(raw json.RawMessage) string {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ""
	}
	if v, ok := m["threadId"].(string); ok && v != "" {
		return v
	}
	if nested, ok := m["thread"].(map[string]any); ok {
		if v, ok := nested["id"].(string); ok && v != "" {
			return v
		}
	}
	if nested, ok := m["turn"].(map[string]any); ok {
		if v, ok := nested["threadId"].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

func extractNotificationTurnID(raw json.RawMessage) string {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ""
	}
	if v, ok := m["turnId"].(string); ok && v != "" {
		return v
	}
	if nested, ok := m["turn"].(map[string]any); ok {
		if v, ok := nested["id"].(string); ok && v != "" {
			return v
		}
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
