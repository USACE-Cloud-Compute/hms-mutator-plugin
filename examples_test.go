package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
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

func TestSpatialExamples(t *testing.T) {
	binary := exampleBinary(t)
	const golden = "testdata/golden/spatial/"
	for _, tc := range []struct {
		id      string
		outputs map[string]string
	}{
		{"single_stochastic_transposition", map[string]string{
			"selected.basin":   "examples/inputs/basins/0.basin",
			"selected.control": "testdata/golden/selected.control",
			"Storm.dss":        "examples/inputs/spatial/source.dss",
			"selected.grid":    golden + "selected.grid",
			"selected.met":     golden + "selected.met",
		}},
		{"stratified_locations", map[string]string{"centers.csv": golden + "centers.csv"}},
		{"valid_stratified_locations", map[string]string{"valid/ST1_demo.csv": golden + "valid.csv"}},
		{"normal_density_locations", map[string]string{"density/all_normal_scramble.csv": golden + "density.csv"}},
		{"storm_typed_normal_density_locations", map[string]string{"density/ST1.csv": golden + "density.csv"}},
	} {
		t.Run(tc.id, func(t *testing.T) {
			var extra []exampleCase
			if tc.id == "stratified_locations" {
				extra = []exampleCase{
					{"missing-region", "TranspositionRegion"},
					{"unknown-driver", "could not initialize stratified locations for this payload"},
					{"point-region", "could not initialize stratified locations for this payload"},
					{"empty-watershed", "could not initialize stratified locations for this payload"},
					{"invalid-grid", "parse HMS grid"},
				}
			}
			if os.Getenv("HMS_TEST_GPKG") == "1" {
				extra = append(extra, exampleCase{"geopackage", ""})
				if tc.id == "stratified_locations" || tc.id == "single_stochastic_transposition" {
					extra = append(extra, exampleCase{"region-gpkg", ""}, exampleCase{"watershed-gpkg", ""})
				}
			}
			runExample(t, binary, tc.id, tc.outputs, extra)
		})
	}
}

// Convert only the inputs under test and omit their driver attributes to exercise
// the SDK defaults, including payloads that mix a GeoPackage with GeoJSON.
func convertSpatialInputs(t *testing.T, root string, data []byte, scenario string) []byte {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatal(err)
	}
	actions := payload["actions"].([]any)
	attrs := actions[len(actions)-1].(map[string]any)["attributes"].(map[string]any)

	for _, input := range []struct{ name, key string }{
		{"region", "transposition_domain_driver"}, {"watershed", "watershed_domain_driver"},
	} {
		if scenario != "geopackage" && scenario != input.name+"-gpkg" {
			continue
		}
		base := filepath.Join(root, "inputs", "spatial", input.name)
		if logs, err := exec.Command("ogr2ogr", "-f", "GPKG", base+".gpkg", base+".geojson", "-unsetFid").CombinedOutput(); err != nil {
			t.Fatalf("convert polygon: %v %s", err, logs)
		}
		delete(attrs, input.key)
		for _, raw := range payload["inputs"].([]any) {
			paths := raw.(map[string]any)["paths"].(map[string]any)
			if paths["default"] == "inputs/spatial/"+input.name+".geojson" {
				paths["default"] = "inputs/spatial/" + input.name + ".gpkg"
			}
		}
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// Density points use trigonometry and inverse CDFs. Preserve row order and
// reject non-finite values even when both results would otherwise compare equal.
func checkDensity(t *testing.T, got, want []byte) {
	t.Helper()
	parse := func(data []byte) [][]string {
		rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
		if err != nil || len(rows) < 2 || len(rows[0]) != 2 || rows[0][0] != "x" || rows[0][1] != "y" {
			t.Fatalf("invalid coordinate CSV: %q", data)
		}
		return rows[1:]
	}
	actual, expected := parse(got), parse(want)
	if len(actual) != len(expected) {
		t.Fatalf("got %d points, want %d", len(actual), len(expected))
	}
	for i, row := range expected {
		for j, value := range row {
			x, e := strconv.ParseFloat(actual[i][j], 64)
			y, w := strconv.ParseFloat(value, 64)
			if e != nil || w != nil || !(math.Abs(x-y) <= 1e-8) {
				t.Errorf("point %d column %d: got %q, want %s", i, j, actual[i][j], value)
			}
		}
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
			case "missing-region":
				if err := os.Remove(filepath.Join(root, "inputs", "spatial", "region.geojson")); err != nil {
					t.Fatal(err)
				}
			case "point-region":
				point := []byte(`{"type":"Feature","geometry":{"type":"Point","coordinates":[0,0]},"properties":{}}`)
				if err := os.WriteFile(filepath.Join(root, "inputs", "spatial", "region.geojson"), point, 0644); err != nil {
					t.Fatal(err)
				}
			case "empty-watershed":
				if err := os.WriteFile(filepath.Join(root, "inputs", "spatial", "watershed.geojson"), []byte(`{"type":"FeatureCollection","features":[]}`), 0644); err != nil {
					t.Fatal(err)
				}
			case "invalid-grid":
				if err := os.WriteFile(filepath.Join(root, "inputs", "spatial", "sample.grid"), []byte("End:"), 0644); err != nil {
					t.Fatal(err)
				}
			case "unknown-driver":
				data = bytes.Replace(data, []byte(`"watershed_domain_driver": "GeoJSON"`), []byte(`"watershed_domain_driver": "unknown"`), 1)
			case "geopackage", "region-gpkg", "watershed-gpkg":
				data = convertSpatialInputs(t, root, data, tc.name)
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
			if id == "valid_stratified_locations" {
				summary := readExample(t, filepath.Join(output, "valid", "AllStormsAllLocations.csv"))
				if !bytes.Contains(summary, []byte("ST1_demo,")) {
					t.Error("missing storm in placement summary")
				}
			}
			for name, want := range expected {
				got := readExample(t, filepath.Join(root, "output", name))
				if want == "testdata/golden/spatial/density.csv" {
					checkDensity(t, got, readExample(t, want))
					continue
				}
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
