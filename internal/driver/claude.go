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

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

// ClaudeDriver wraps `claude -p --input-format stream-json --output-format stream-json` (FR-10).
// Supports mid-turn steering by writing NDJSON user messages to open stdin, and recovery via `--resume`.
type ClaudeDriver struct {
	binary    string
	extraArgs []string

	mu         sync.Mutex
	cmd        *exec.Cmd
	stdin      io.WriteCloser
	sessionID  string
	stageKind  protocol.StageKind
	workspace  string
	outputBuf  strings.Builder
	stderrBuf  strings.Builder
	stderrDone chan struct{}

	events  chan Event
	done    chan struct{}
	waitMu  sync.Mutex
	waitErr error
}

func NewClaudeDriver(binary string, extraArgs []string) *ClaudeDriver {
	return &ClaudeDriver{
		binary:    binary,
		extraArgs: extraArgs,
		events:    make(chan Event, 64),
		done:      make(chan struct{}),
	}
}

func (d *ClaudeDriver) Events() <-chan Event { return d.events }

func (d *ClaudeDriver) Start(ctx context.Context, taskCtx TaskContext, workspacePath string) error {
	d.stageKind = taskCtx.StageKind
	d.workspace = workspacePath

	args := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose"}
	if taskCtx.Model != "" {
		args = append(args, "--model", taskCtx.Model)
	}
	if taskCtx.SessionID != "" {
		args = append(args, "--resume", taskCtx.SessionID)
	}
	args = append(args, d.extraArgs...)

	if err := d.spawn(ctx, workspacePath, args); err != nil {
		return err
	}
	return d.sendUserMessage(BuildPrompt(taskCtx))
}

func (d *ClaudeDriver) spawn(ctx context.Context, workspacePath string, args []string) error {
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
		return fmt.Errorf("start claude: %w", err)
	}

	d.mu.Lock()
	d.cmd = cmd
	d.stdin = stdin
	d.stderrDone = make(chan struct{})
	d.mu.Unlock()

	go d.readStderr(stderr)
	go d.readStdout(stdout)
	return nil
}

func (d *ClaudeDriver) sendUserMessage(text string) error {
	d.mu.Lock()
	stdin := d.stdin
	d.mu.Unlock()
	if stdin == nil {
		return errors.New("claude stdin not open")
	}
	payload := map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": text,
		},
	}
	b, _ := json.Marshal(payload)
	_, err := stdin.Write(append(b, '\n'))
	return err
}

func (d *ClaudeDriver) Steer(_ context.Context, message string) error {
	return d.sendUserMessage(message)
}

func (d *ClaudeDriver) Interrupt(_ context.Context) error {
	d.mu.Lock()
	cmd := d.cmd
	stdin := d.stdin
	d.mu.Unlock()
	if stdin != nil {
		_ = stdin.Close()
	}
	if cmd != nil && cmd.Process != nil {
		return cmd.Process.Kill()
	}
	return nil
}

func (d *ClaudeDriver) Resume(ctx context.Context, sessionID string) error {
	d.mu.Lock()
	ws := d.workspace
	d.mu.Unlock()
	args := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--resume", sessionID}
	args = append(args, d.extraArgs...)
	return d.spawn(ctx, ws, args)
}

func (d *ClaudeDriver) Wait() error {
	<-d.done
	d.waitMu.Lock()
	defer d.waitMu.Unlock()
	return d.waitErr
}

func (d *ClaudeDriver) readStderr(r io.Reader) {
	defer func() {
		d.mu.Lock()
		ch := d.stderrDone
		d.mu.Unlock()
		if ch != nil {
			close(ch)
		}
	}()
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		d.mu.Lock()
		if d.stderrBuf.Len() < 8192 {
			d.stderrBuf.WriteString(line + "\n")
		}
		d.mu.Unlock()
		if isCD, until := DetectCooldown(line); isCD {
			d.emit(Event{Signal: protocol.SignalCooldown, Message: line, RetryAfter: until})
		}
	}
}

func (d *ClaudeDriver) readStdout(r io.Reader) {
	emittedTerminal := false
	defer func() {
		d.mu.Lock()
		cmd := d.cmd
		stderrDone := d.stderrDone
		d.mu.Unlock()
		var waitErr error
		if cmd != nil {
			waitErr = cmd.Wait()
			d.waitMu.Lock()
			d.waitErr = waitErr
			d.waitMu.Unlock()
		}
		if stderrDone != nil {
			<-stderrDone
		}
		if !emittedTerminal {
			d.mu.Lock()
			errText := strings.TrimSpace(d.stderrBuf.String())
			if errText == "" {
				errText = strings.TrimSpace(d.outputBuf.String())
			}
			sid := d.sessionID
			d.mu.Unlock()
			if errText == "" && waitErr != nil {
				errText = waitErr.Error()
			}
			if errText == "" {
				errText = "claude exited unexpectedly without a result"
			}
			if isCD, until := DetectCooldown(errText); isCD {
				d.emit(Event{Signal: protocol.SignalCooldown, SessionID: sid, Message: errText, RetryAfter: until, Done: true})
			} else {
				d.emit(Event{Signal: protocol.SignalWorking, SessionID: sid, Message: errText, Err: errors.New(errText), Done: true})
			}
		}
		close(d.events)
		close(d.done)
	}()

	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}

		var ev struct {
			Type         string  `json:"type"`
			Subtype      string  `json:"subtype"`
			SessionID    string  `json:"session_id"`
			Result       string  `json:"result"`
			IsError      bool    `json:"is_error"`
			TotalCostUSD float64 `json:"total_cost_usd"`
			Usage        *struct {
				InputTokens  int64 `json:"input_tokens"`
				OutputTokens int64 `json:"output_tokens"`
			} `json:"usage"`
			Message struct {
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			d.mu.Lock()
			d.outputBuf.WriteString(line + "\n")
			d.mu.Unlock()
			continue
		}
		if ev.SessionID != "" {
			d.mu.Lock()
			d.sessionID = ev.SessionID
			d.mu.Unlock()
		}

		switch ev.Type {
		case "system":
			d.emit(Event{Signal: protocol.SignalWorking, SessionID: d.sessionID, Message: "claude session initialized"})
		case "assistant", "stream_event":
			for _, block := range ev.Message.Content {
				if block.Text != "" {
					d.mu.Lock()
					d.outputBuf.WriteString(block.Text)
					d.mu.Unlock()
				}
			}
			d.emit(Event{Signal: protocol.SignalWorking, SessionID: d.sessionID, Message: "claude working"})
		case "result":
			d.mu.Lock()
			summary := strings.TrimSpace(ev.Result)
			if summary == "" {
				summary = strings.TrimSpace(d.outputBuf.String())
			}
			stdin := d.stdin
			d.mu.Unlock()

			if ev.IsError {
				emittedTerminal = true
				if isCD, until := DetectCooldown(summary); isCD {
					d.emit(Event{Signal: protocol.SignalCooldown, SessionID: d.sessionID, Message: summary, RetryAfter: until, Done: true})
				} else {
					d.emit(Event{Signal: protocol.SignalWorking, SessionID: d.sessionID, Message: summary, Err: errors.New(summary), Done: true})
				}
				if stdin != nil {
					_ = stdin.Close()
				}
				return
			}
			if DetectNeedsInput(summary) {
				d.emit(Event{Signal: protocol.SignalNeedsInput, SessionID: d.sessionID, Message: summary})
				continue
			}
			emittedTerminal = true
			var inTok, outTok int64
			if ev.Usage != nil {
				inTok = ev.Usage.InputTokens
				outTok = ev.Usage.OutputTokens
			}
			out := Event{
				Signal:       protocol.SignalSubmitted,
				SessionID:    d.sessionID,
				CostUSD:      ev.TotalCostUSD,
				InputTokens:  inTok,
				OutputTokens: outTok,
				Message:      summary,
				Done:         true,
			}
			if d.stageKind == protocol.StageReview {
				out.Review = ParseReviewResult(summary)
			}
			d.emit(out)
			if stdin != nil {
				_ = stdin.Close()
			}
			return
		}
	}
}

func (d *ClaudeDriver) emit(ev Event) {
	select {
	case d.events <- ev:
	default:
	}
}
