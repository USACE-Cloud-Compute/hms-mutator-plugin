package transposition

import (
	"bytes"
	"os"
	"testing"
	"time"

	"github.com/usace-cloud-compute/hms-mutator/hms"
	"github.com/usace-cloud-compute/hms-mutator/utils"
)

func TestSimulationCompute(t *testing.T) {
	read := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	const inputs = "../examples/inputs/spatial/"
	grid, err := hms.ReadGrid(read(inputs + "sample.grid"))
	if err != nil {
		t.Fatal(err)
	}
	met, err := hms.ReadMet(read(inputs + "sample.met"))
	if err != nil {
		t.Fatal(err)
	}
	drivers := utils.PolygonDrivers{Transposition: "GeoJSON", Watershed: "GeoJSON"}
	sim, err := InitTranspositionSimulationWithDrivers(read(inputs+"region.geojson"), read(inputs+"watershed.geojson"), met, grid, drivers)
	if err != nil {
		t.Fatal(err)
	}
	defer sim.Close()
	m, event, _, err := sim.Compute(42, 1, true, len(grid.Events))
	if err != nil {
		t.Fatal(err)
	}
	if event.Name != "ST1_demo" {
		t.Fatalf("unexpected event %q", event.Name)
	}
	start := time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := m.UpdatePrecipTimeShift(false, start.Add(time.Hour), start, 0); err != nil {
		t.Fatal(err)
	}
	got, err := m.WriteBytes()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, read("../testdata/golden/spatial/selected.met")) {
		t.Fatalf("unexpected transposed model %q", got)
	}
}
