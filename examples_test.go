package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestBasinExample(t *testing.T) {
	image := os.Getenv("HMS_TEST_IMAGE")
	var binary string
	if image == "" {
		binary = filepath.Join(t.TempDir(), "hms-mutator")
		build := exec.Command("go", "build", "-mod=readonly", "-o", binary, ".")
		if logs, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build: %v\n%s", err, logs)
		}
	}
	for _, tc := range []struct{ name, failure string }{
		{"first", ""},
		{"repeat", ""},
		{"filtered", ""},
		{"missing-input", "read seeds"},
		{"malformed", "initialize plugin manager"},
		{"invalid-count", "select_random_basin: process basin and control files"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			// The image runs as UID 65532. Expose only this isolated output directory
			// for writes and keep the fixture inputs read-only to the container user.
			if image != "" {
				if err := os.Chmod(root, 0755); err != nil {
					t.Fatal(err)
				}
				output := filepath.Join(root, "output")
				if err := os.Mkdir(output, 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(output, 0777); err != nil {
					t.Fatal(err)
				}
			}
			for _, dir := range []string{"inputs", "select_random_basin"} {
				if err := os.CopyFS(filepath.Join(root, dir), os.DirFS(filepath.Join("examples", dir))); err != nil {
					t.Fatal(err)
				}
			}
			payload := filepath.Join(root, "select_random_basin", "payload")
			data := readExample(t, payload)
			if image == "" {
				data = bytes.ReplaceAll(data, []byte("/model"), []byte(filepath.ToSlash(root)))
			}
			switch tc.name {
			case "missing-input":
				if err := os.Remove(filepath.Join(root, "inputs", "event.json")); err != nil {
					t.Fatal(err)
				}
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
				cmd = exec.CommandContext(ctx, "docker", "run", "--rm", "--network=none", "--env-file", "examples/.env-mnt", "-e", "CC_LOGGING_LEVEL="+level, "-v", root+":/model", image)
			} else {
				cmd = exec.CommandContext(ctx, binary)
				cmd.Env = append(os.Environ(), "CC_STORE_TYPE=FS", "CC_FSB_ROOT_PATH="+root, "CC_PAYLOAD_ID=select_random_basin", "CC_EVENT_IDENTIFIER=1", "CC_LOGGING_LEVEL="+level)
			}
			logs, err := cmd.CombinedOutput()
			if tc.failure != "" {
				if err == nil || !bytes.Contains(logs, []byte(`"operation":"`+tc.failure+`"`)) || bytes.Contains(logs, []byte("complete 100 percent")) {
					t.Fatalf("expected %s failure, got %v\n%s", tc.failure, err, logs)
				}
				return
			}
			if err != nil || bytes.Contains(logs, []byte("complete 100 percent")) != (level == "INFO") {
				t.Fatalf("run failed: %v\n%s", err, logs)
			}
			for name, want := range map[string]string{"selected.basin": "examples/inputs/basins/0.basin", "selected.control": "testdata/golden/selected.control"} {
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
