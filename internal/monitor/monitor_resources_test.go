package monitor

import (
	"slices"
	"testing"

	"github.com/aliyun/kvc-3fs-operator/internal/clickhouse"
	corev1 "k8s.io/api/core/v1"
)

func TestRenderFiltersWithoutModifyingInput(t *testing.T) {
	values := []string{"eth0", `test"\port`, "", "\x7f"}
	original := slices.Clone(values)
	want := `["eth0", "test\"\\port", "", "\u007f"]`
	for i := 0; i < 2; i++ {
		config := NewMonitorConfig("", "", nil, true, 0, corev1.ResourceRequirements{},
			nil, &clickhouse.ClickhouseConfig{}, values, values).WithContainers()
		env := config.DeployConfig.Deployment.Spec.Template.Spec.Containers[0].Env
		for _, name := range []string{"FILTER_LIST", "DEVICE_FILTER"} {
			if !slices.Contains(env, corev1.EnvVar{Name: name, Value: want}) {
				t.Fatalf("render %d: missing %s=%s", i, name, want)
			}
		}
	}
	if !slices.Equal(original, values) {
		t.Fatalf("input changed from %q to %q", original, values)
	}
}
