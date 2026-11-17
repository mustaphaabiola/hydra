package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"

	"github.com/mustaphaabiola/hydra/internal/protocol"
)

// GenericDriver runs any one-shot CLI subprocess for turn-level orchestration (FR-10).
type GenericDriver struct {
	binary    string
	extraArgs []string

	mu      sync.Mutex
	cmd     *exec.Cmd
	events  chan Event
	done    chan struct{}
	waitErr error
}

func NewGenericDriver(binary string, extraArgs []string) *GenericDriver {
	return &GenericDriver{
		binary:    binary,
		extraArgs: extraArgs,
		events:    make(chan Event, 16),
		done:      make(chan struct{}),
	}
}

func (d *GenericDriver) Events() <-chan Event { return d.events }

func (d *GenericDriver) Start(ctx context.Context, taskCtx TaskContext, workspacePath string) error {
	if d.binary == "" {
		return errors.New("generic driver requires a command binary")
	}
	prompt := BuildPrompt(taskCtx)
	cmd := exec.CommandContext(ctx, d.binary, d.extraArgs...)
	cmd.Dir = workspacePath
	cmd.Stdin = strings.NewReader(prompt)
	cmd.Env = append(os.Environ(),
		"HYDRA_TASK_ID="+taskCtx.TaskID,
		"HYDRA_TASK_TITLE="+taskCtx.Title,
		"HYDRA_STAGE="+string(taskCtx.StageKind),
		"HYDRA_BRANCH="+taskCtx.Branch,
		"HYDRA_BASE_BRANCH="+taskCtx.BaseBranch,
		"HYDRA_PROMPT="+prompt,
	)

	var outBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &outBuf

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start generic cli %q: %w", d.binary, err)
	}
	d.mu.Lock()
	d.cmd = cmd
	d.mu.Unlock()

	d.events <- Event{Signal: protocol.SignalWorking, Message: "generic CLI running"}

	go func() {
		defer close(d.events)
		defer close(d.done)

		err := cmd.Wait()
		d.mu.Lock()
		d.waitErr = err
		d.mu.Unlock()

		output := strings.TrimSpace(outBuf.String())
		if isCD, until := DetectCooldown(output); isCD {
			d.events <- Event{Signal: protocol.SignalCooldown, Message: output, RetryAfter: until, Done: true}
			return
		}
		if err != nil {
			d.events <- Event{Signal: protocol.SignalWorking, Message: output, Err: err, Done: true}
			return
		}
		if DetectNeedsInput(output) {
			d.events <- Event{Signal: protocol.SignalNeedsInput, Message: output, Done: true}
			return
		}
		ev := Event{Signal: protocol.SignalSubmitted, Message: output, Done: true}
		if taskCtx.StageKind == protocol.StageReview {
			ev.Review = ParseReviewResult(output)
		}
		d.events <- ev
	}()
	return nil
}

func (d *GenericDriver) Steer(_ context.Context, _ string) error {
	return errors.New("generic one-shot CLI driver does not support mid-turn steering")
}

func (d *GenericDriver) Interrupt(_ context.Context) error {
	d.mu.Lock()
	cmd := d.cmd
	d.mu.Unlock()
	if cmd != nil && cmd.Process != nil {
		return cmd.Process.Kill()
	}
	return nil
}

func (d *GenericDriver) Resume(_ context.Context, _ string) error {
	return errors.New("generic one-shot CLI driver does not support session resume")
}

func (d *GenericDriver) Wait() error {
	<-d.done
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.waitErr
}
