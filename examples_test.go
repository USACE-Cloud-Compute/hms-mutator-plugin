package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

type exampleCase struct {
	name    string
	failure string
}

func TestBasinExample(t *testing.T) {
	runExample(t, exampleBinary(t), "select_random_basin", map[string]string{
		"selected.basin":   "examples/inputs/basins/0.basin",
		"selected.control": "testdata/golden/selected.control",
	}, []exampleCase{
		{"filtered", ""},
		{"missing-input", "read seeds"},
		{"malformed", "initialize plugin manager"},
		{"invalid-count", "select_random_basin: process basin and control files"},
	})
}

func TestSimulationExample(t *testing.T) {
	binary := exampleBinary(t)
	for _, method := range []string{"best_estimate", "bootstrap", "jackknife"} {
		t.Run(method, func(t *testing.T) {
			id := "full_simulation_sst"
			if method != "best_estimate" {
				id += "-" + method
			}
			var failures []exampleCase
			if method == "best_estimate" {
				failures = []exampleCase{
					{"missing-blocks", "full_simulation_sst"},
					{"malformed-seeds", "full_simulation_sst"},
					{"invalid-method", "full_simulation_sst"},
					{"missing-attribute", "full_simulation_sst"},
				}
			}
			runExample(t, binary, id, map[string]string{method + ".csv": "testdata/golden/" + method + ".csv"}, failures)
		})
	}
}

func exampleBinary(t *testing.T) string {
	t.Helper()
	if os.Getenv("HMS_TEST_IMAGE") != "" {
		return ""
	}
	binary := filepath.Join(t.TempDir(), "hms-mutator")
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	build := exec.Command("go", "build", "-mod=readonly", "-o", binary, ".")
	if logs, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, logs)
	}
	return binary
}

func runExample(t *testing.T, binary, id string, expected map[string]string, extra []exampleCase) {
	t.Helper()
	image := os.Getenv("HMS_TEST_IMAGE")
	cases := append([]exampleCase{{"first", ""}, {"repeat", ""}}, extra...)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			// Keep the basin test on the image's default UID. Simulation CSVs
			// are mode 0600, so Linux bind mounts need the test runner's UID.
			matchOwner := image != "" && runtime.GOOS == "linux" && id != "select_random_basin"
			if image != "" && !matchOwner {
				if err := os.Chmod(root, 0755); err != nil {
					t.Fatal(err)
				}
			}
			output := filepath.Join(root, "output")
			if err := os.Mkdir(output, 0755); err != nil {
				t.Fatal(err)
			}
			if image != "" && !matchOwner {
				if err := os.Chmod(output, 0777); err != nil {
					t.Fatal(err)
				}
			}
			for _, dir := range []string{"inputs", id} {
				if err := os.CopyFS(filepath.Join(root, dir), os.DirFS(filepath.Join("examples", dir))); err != nil {
					t.Fatal(err)
				}
			}
			payload := filepath.Join(root, id, "payload")
			data := readExample(t, payload)
			if image == "" {
				data = bytes.ReplaceAll(data, []byte("/model"), []byte(filepath.ToSlash(root)))
			}
			switch tc.name {
			case "missing-input":
				if err := os.Remove(filepath.Join(root, "inputs", "event.json")); err != nil {
					t.Fatal(err)
				}
			case "missing-blocks":
				if err := os.Remove(filepath.Join(root, "inputs", "simulation", "blocks.json")); err != nil {
					t.Fatal(err)
				}
			case "malformed-seeds":
				if err := os.WriteFile(filepath.Join(root, "inputs", "simulation", "seeds.json"), []byte("["), 0644); err != nil {
					t.Fatal(err)
				}
			case "missing-attribute":
				data = bytes.Replace(data, []byte(`"calibration_event_names"`), []byte(`"omitted"`), 1)
			case "invalid-method":
				data = bytes.Replace(data, []byte(`"sampling_method": "best_estimate"`), []byte(`"sampling_method": "unknown"`), 1)
			case "invalid-count":
				data = bytes.Replace(data, []byte(`"maxBasinId": 1`), []byte(`"maxBasinId": 0`), 1)
			case "malformed":
				data = []byte("{")
			}
			if err := os.WriteFile(payload, data, 0644); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			level := "INFO"
			if tc.name == "filtered" {
				level = "ERROR"
			}
			var cmd *exec.Cmd
			if image != "" {
				args := []string{"run", "--rm", "--network=none", "--env-file", "examples/.env-mnt",
					"-e", "CC_LOGGING_LEVEL=" + level, "-e", "CC_PAYLOAD_ID=" + id, "-e", "TZ=UTC"}
				if matchOwner {
					args = append(args, "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()))
				}
				args = append(args, "-v", root+":/model:ro", "-v", output+":/model/output", image)
				cmd = exec.CommandContext(ctx, "docker", args...)
			} else {
				cmd = exec.CommandContext(ctx, binary)
				cmd.Env = append(os.Environ(), "CC_STORE_TYPE=FS", "CC_FSB_ROOT_PATH="+root, "CC_PAYLOAD_ID="+id, "TZ=UTC", "CC_EVENT_IDENTIFIER=1", "CC_LOGGING_LEVEL="+level)
			}
			logs, err := cmd.CombinedOutput()
			if tc.failure != "" {
				if files, readErr := os.ReadDir(output); readErr != nil || len(files) != 0 {
					t.Fatalf("expected empty output, got %v (%v)", files, readErr)
				}
				if err == nil || !bytes.Contains(logs, []byte(`"operation":"`+tc.failure+`"`)) || bytes.Contains(logs, []byte("complete 100 percent")) {
					t.Fatalf("expected %s failure, got %v\n%s", tc.failure, err, logs)
				}
				return
			}
			if err != nil || bytes.Contains(logs, []byte("complete 100 percent")) != (level == "INFO") {
				t.Fatalf("run failed: %v\n%s", err, logs)
			}
			for name, want := range expected {
				got := readExample(t, filepath.Join(root, "output", name))
				if !bytes.Equal(got, readExample(t, want)) {
					t.Errorf("%s differs from %s: %q", name, want, got)
				}
			}
		})
	}
}

func readExample(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
