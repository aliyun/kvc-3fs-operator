package clientcomm

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/assert"
	"k8s.io/klog/v2"
	"strings"
	"testing"
	"time"
)

func TestCommandLogsOmitArgumentsAndOutput(t *testing.T) {
	defer klog.CaptureState().Restore()
	var logs strings.Builder
	klog.LogToStderr(false)
	klog.SetOutput(&logs)

	const output = `printf %s "$2"; printf %s "$3" >&2; `
	for _, tc := range []struct {
		name    string
		command string
		cancel  bool
	}{
		{"success", "exit 0", false},
		{"failure", "exit 1", false},
		{"canceled", "exec sleep 30", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs.Reset()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			cmd := CommandRunner{
				Command: "sh",
				Args:    []string{"-c", output + tc.command, "test", "dummy-argument", "dummy-stdout", "dummy-stderr"},
				Timeout: 5 * time.Second,
			}
			stdout, stderr, err := cmd.Exec(ctx)
			if tc.name == "success" {
				assert.NoError(t, err)
				assert.Equal(t, "dummy-stdout", stdout)
				assert.Empty(t, stderr)
			} else {
				assert.Error(t, err)
				if !tc.cancel {
					assert.Equal(t, "dummy-stdout", stdout)
					assert.Equal(t, "dummy-stderr", stderr)
				}
			}
			klog.Flush()
			if err != nil {
				assert.Contains(t, logs.String(), "exec command sh failed")
			}
			assert.NotContains(t, logs.String(), "dummy-")
		})
	}
}

func TestCommandRunner_Exec(t *testing.T) {
	command := CommandRunner{
		Command: "ls",
		Args: []string{
			"/Users/wanna/GolandProjects/vcns-fs-control-plane/docker",
		},
		Timeout: 0,
	}
	stdout, stderr, err := command.Exec(context.Background())
	assert.Nil(t, err)
	fmt.Println(stdout, stderr)
}
