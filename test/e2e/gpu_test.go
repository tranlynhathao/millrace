//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
)

// A tool that needs a GPU gets a worker only where there is one, says what it
// waits for where there is none, and gives the GPU back when it is done. The
// GPU is one the node merely announces (make kind-gpu): nothing computes on it.
func TestGPU(t *testing.T) {
	if os.Getenv("E2E_KUBE") == "" {
		t.Skip("E2E_KUBE is not set")
	}
	ctx := within(t, 8*time.Minute)
	kubectl := func(args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(ctx, "kubectl", append([]string{"--context", "kind-millrace"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("kubectl %v: %v: %s", args, err, out)
		}
		return string(out)
	}
	announce := func(gpus string) {
		kubectl("patch", "node", "millrace-control-plane", "--subresource=status", "--type=json", "-p",
			`[{"op":"add","path":"/status/capacity/nvidia.com~1gpu","value":"`+gpus+`"}]`)
	}
	var job client.Job
	waiting := func() string {
		t.Helper()
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, api.Server+"/v1/jobs/"+job.ID, nil)
		request.Header.Set("Authorization", "Bearer "+api.Key)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var got struct {
			WaitingFor string `json:"waiting_for"`
		}
		if err := json.NewDecoder(response.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		return got.WaitingFor
	}
	pods := func(jsonpath string) string {
		return kubectl("get", "pods", "-l", "app.kubernetes.io/component=gpu-trial", "-o", "jsonpath="+jsonpath)
	}
	until := func(what string, done func() bool) {
		t.Helper()
		for !done() {
			select {
			case <-ctx.Done():
				// The test's time is up, so this look has its own.
				out, _ := exec.Command("kubectl", "--context", "kind-millrace", "get", "pods", "-o", "wide").CombinedOutput()
				t.Fatalf("still not: %s; pods:\n%s", what, out)
			case <-time.After(2 * time.Second):
			}
		}
	}
	// A worker that is up keeps the GPU it was given, and would take the job.
	until("no worker is up while there is no work", func() bool { return pods("{.items[*].metadata.name}") == "" })
	announce("0")
	t.Cleanup(func() {
		_ = exec.CommandContext(context.Background(), "kubectl", "--context", "kind-millrace", "patch", "node",
			"millrace-control-plane", "--subresource=status", "--type=json", "-p",
			`[{"op":"add","path":"/status/capacity/nvidia.com~1gpu","value":"1"}]`).Run()
	})

	// The scheduler goes by what the node has allocatable, which follows the
	// capacity only at the kubelet's next report.
	until("the node offers no GPU", func() bool {
		return kubectl("get", "node", "millrace-control-plane", "-o", `jsonpath={.status.allocatable.nvidia\.com/gpu}`) == "0"
	})

	var err error
	job, err = api.Submit(ctx, uuid.NewString(), client.Request{Tool: "gpu-trial"})
	if err != nil {
		t.Fatal(err)
	}
	until("a worker waits for a GPU", func() bool { return pods("{.items[*].status.phase}") == "Pending" })
	until("the job says what it waits for", func() bool {
		said := waiting()
		return strings.Contains(said, "1 GPU with 8Gi") && strings.Contains(said, "none of the project's jobs")
	})
	t.Log("waiting for", waiting())
	spec := pods("{.items[0].spec.containers[0].resources.limits}{.items[0].spec.tolerations}{.items[0].spec.affinity}")
	for _, want := range []string{`"nvidia.com/gpu":"1"`, `"key":"nvidia.com/gpu"`, "nvidia.com/gpu.memory", "8191"} {
		if !strings.Contains(spec, want) {
			t.Errorf("the pod does not ask for %s: %s", want, spec)
		}
	}

	announce("1")
	if done := wait(ctx, t, job.ID); done.State != "succeeded" {
		t.Fatalf("job ended %s: %s", done.State, done.Error)
	}
	until("the GPU is given back", func() bool { return pods("{.items[*].metadata.name}") == "" })
}
