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

// AgyDriver wraps `agy --input-format stream-json --output-format stream-json` (FR-10).
// Feeds prompts and queued steers on stdin; recovers via `--conversation <id>`.
type AgyDriver struct {
	binary    string
	extraArgs []string

	mu             sync.Mutex
	cmd            *exec.Cmd
	stdin          io.WriteCloser
	conversationID string
	stageKind      protocol.StageKind
	workspace      string
	outputBuf      strings.Builder
	stderrBuf      strings.Builder
	stderrDone     chan struct{}

	events  chan Event
	done    chan struct{}
	waitMu  sync.Mutex
	waitErr error
}

func NewAgyDriver(binary string, extraArgs []string) *AgyDriver {
	return &AgyDriver{
		binary:    binary,
		extraArgs: extraArgs,
		events:    make(chan Event, 64),
		done:      make(chan struct{}),
	}
}

func (d *AgyDriver) Events() <-chan Event { return d.events }

func (d *AgyDriver) Start(ctx context.Context, taskCtx TaskContext, workspacePath string) error {
	d.stageKind = taskCtx.StageKind
	d.workspace = workspacePath

	args := []string{"--input-format", "stream-json", "--output-format", "stream-json"}
	if taskCtx.Model != "" {
		args = append(args, "--model", taskCtx.Model)
	}
	if taskCtx.SessionID != "" {
		args = append(args, "--conversation", taskCtx.SessionID)
	}
	args = append(args, d.extraArgs...)

	if err := d.spawn(ctx, workspacePath, args); err != nil {
		return err
	}
	return d.sendUserMessage(BuildPrompt(taskCtx))
}

func (d *AgyDriver) spawn(ctx context.Context, workspacePath string, args []string) error {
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
		return fmt.Errorf("start agy: %w", err)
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

func (d *AgyDriver) sendUserMessage(text string) error {
	d.mu.Lock()
	stdin := d.stdin
	d.mu.Unlock()
	if stdin == nil {
		return errors.New("agy stdin not open")
	}
	payload := map[string]any{
		"event": "user",
		"message": map[string]any{
			"content": text,
		},
	}
	b, _ := json.Marshal(payload)
	_, err := stdin.Write(append(b, '\n'))
	return err
}

func (d *AgyDriver) Steer(_ context.Context, message string) error {
	return d.sendUserMessage(message)
}

func (d *AgyDriver) Interrupt(_ context.Context) error {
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

func (d *AgyDriver) Resume(ctx context.Context, sessionID string) error {
	d.mu.Lock()
	ws := d.workspace
	d.mu.Unlock()
	args := []string{"--input-format", "stream-json", "--output-format", "stream-json", "--conversation", sessionID}
	args = append(args, d.extraArgs...)
	return d.spawn(ctx, ws, args)
}

func (d *AgyDriver) Wait() error {
	<-d.done
	d.waitMu.Lock()
	defer d.waitMu.Unlock()
	return d.waitErr
}

func (d *AgyDriver) readStderr(r io.Reader) {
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

func (d *AgyDriver) readStdout(r io.Reader) {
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
			cid := d.conversationID
			d.mu.Unlock()
			if errText == "" && waitErr != nil {
				errText = waitErr.Error()
			}
			if errText == "" {
				errText = "agy exited unexpectedly without a result"
			}
			if isCD, until := DetectCooldown(errText); isCD {
				d.emit(Event{Signal: protocol.SignalCooldown, SessionID: cid, Message: errText, RetryAfter: until, Done: true})
			} else {
				d.emit(Event{Signal: protocol.SignalWorking, SessionID: cid, Message: errText, Err: errors.New(errText), Done: true})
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
			Event          string `json:"event"`
			ConversationID string `json:"conversation_id"`
			StepUpdate     *struct {
				ConversationID string `json:"conversation_id"`
				StepIndex      int    `json:"step_index"`
				State          string `json:"state"`
				StepType       string `json:"step_type"`
				ToolName       string `json:"tool_name"`
				TextDelta      string `json:"text_delta"`
			} `json:"step_update"`
			Result *struct {
				ConversationID string  `json:"conversation_id"`
				Status         string  `json:"status"`
				Response       string  `json:"response"`
				Error          string  `json:"error"`
				NumTurns       int     `json:"num_turns"`
				TotalCostUSD   float64 `json:"total_cost_usd"`
				Usage          *struct {
					InputTokens  int `json:"input_tokens"`
					OutputTokens int `json:"output_tokens"`
				} `json:"usage"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			d.mu.Lock()
			d.outputBuf.WriteString(line + "\n")
			d.mu.Unlock()
			continue
		}

		convID := ev.ConversationID
		if convID == "" && ev.StepUpdate != nil {
			convID = ev.StepUpdate.ConversationID
		}
		if convID == "" && ev.Result != nil {
			convID = ev.Result.ConversationID
		}
		if convID != "" {
			d.mu.Lock()
			d.conversationID = convID
			d.mu.Unlock()
		} else {
			d.mu.Lock()
			convID = d.conversationID
			d.mu.Unlock()
		}

		switch ev.Event {
		case "init":
			d.emit(Event{Signal: protocol.SignalWorking, SessionID: convID, Message: "agy session started"})

		case "step_update":
			msg := "agy working"
			if ev.StepUpdate != nil {
				if ev.StepUpdate.TextDelta != "" {
					d.mu.Lock()
					d.outputBuf.WriteString(ev.StepUpdate.TextDelta)
					d.mu.Unlock()
				}
				if ev.StepUpdate.StepType == "tool" && ev.StepUpdate.ToolName != "" {
					msg = "agy running tool " + ev.StepUpdate.ToolName
				}
			}
			d.emit(Event{Signal: protocol.SignalWorking, SessionID: convID, Message: msg})

		case "result":
			if ev.Result == nil {
				continue
			}
			d.mu.Lock()
			summary := strings.TrimSpace(ev.Result.Response)
			if summary == "" {
				summary = strings.TrimSpace(d.outputBuf.String())
			}
			d.outputBuf.Reset()
			stdin := d.stdin
			d.mu.Unlock()

			errMsg := strings.TrimSpace(ev.Result.Error)
			if isCD, until := DetectCooldown(errMsg); isCD {
				emittedTerminal = true
				d.emit(Event{Signal: protocol.SignalCooldown, SessionID: convID, Message: errMsg, RetryAfter: until, Done: true})
				if stdin != nil {
					_ = stdin.Close()
				}
				return
			}

			status := strings.ToUpper(strings.TrimSpace(ev.Result.Status))
			switch status {
			case "ERROR", "CANCELED", "INTERRUPTED", "INVALID":
				emittedTerminal = true
				msg := errMsg
				if msg == "" {
					msg = summary
				}
				if msg == "" {
					msg = "agy ended with status " + status
				}
				d.emit(Event{Signal: protocol.SignalWorking, SessionID: convID, Message: msg, Err: errors.New(msg), Done: true})
				if stdin != nil {
					_ = stdin.Close()
				}
				return

			case "WAITING":
				d.emit(Event{Signal: protocol.SignalNeedsInput, SessionID: convID, Message: summary})
				continue
			}

			if errMsg != "" {
				emittedTerminal = true
				d.emit(Event{Signal: protocol.SignalWorking, SessionID: convID, Message: errMsg, Err: errors.New(errMsg), Done: true})
				if stdin != nil {
					_ = stdin.Close()
				}
				return
			}
			if DetectNeedsInput(summary) {
				d.emit(Event{Signal: protocol.SignalNeedsInput, SessionID: convID, Message: summary})
				continue
			}
			emittedTerminal = true
			costUSD := ev.Result.TotalCostUSD
			var inTok, outTok int64
			if ev.Result.Usage != nil {
				inTok = int64(ev.Result.Usage.InputTokens)
				outTok = int64(ev.Result.Usage.OutputTokens)
				if costUSD <= 0 {
					costUSD = EstimateTokenCostUSD("agy", inTok, outTok)
				}
			}
			out := Event{
				Signal:       protocol.SignalSubmitted,
				SessionID:    convID,
				CostUSD:      costUSD,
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

func (d *AgyDriver) emit(ev Event) {
	select {
	case d.events <- ev:
	default:
	}
}
