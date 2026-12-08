package clientcomm

import (
	"bytes"
	"context"
	"github.com/pkg/errors"
	"k8s.io/klog/v2"
	"os/exec"
	"time"
)

type CommandRunner struct {
	Command string        `json:"command"`
	Args    []string      `json:"args"`
	Timeout time.Duration `json:"timeout"`
}

func (r *CommandRunner) Exec(ctx context.Context) (string, string, error) {

	cmd := exec.Command(r.Command, r.Args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := r.runCtx(ctx, cmd)
	if err != nil {
		klog.Errorf("exec command %s failed: %v", r.Command, err)
		return stdout.String(), stderr.String(), err
	}

	return stdout.String(), "", nil
}

func (r *CommandRunner) runCtx(ctx context.Context, cmd *exec.Cmd) error {

	startTime := time.Now()
	timeCtx, _ := context.WithTimeout(context.Background(), r.Timeout)
	maxExitTimeout := r.Timeout

	if err := cmd.Start(); err != nil {
		klog.Errorf("Failed to start command: %s", err)
		return err
	}

	done := make(chan error)
	go func() {
		done <- cmd.Wait()
		close(done)
	}()

	select {
	case <-timeCtx.Done():
		if err := cmd.Process.Kill(); err != nil {
			klog.Errorf("Failed to kill command: %s", err)
			return err
		}
		return errors.Errorf("wait process to exit timeout after %s", maxExitTimeout)
	case <-ctx.Done():
		d := time.Since(startTime)
		if err := cmd.Process.Kill(); err != nil {
			klog.Errorf("Failed to kill command: %s", err)
			return err
		}
		select {
		case <-done:
		case <-time.After(maxExitTimeout):
			klog.Warningf("Wait for command to exit timeout: %s", maxExitTimeout)
			return errors.Errorf("wait process to exit timeout after %s", maxExitTimeout)
		}
		klog.Warningf("Process %s was killed after %v", cmd.Path, d.Round(100*time.Millisecond))
		return ctx.Err()
	case err := <-done:
		return err
	}
}
