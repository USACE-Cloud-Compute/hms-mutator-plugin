package hms

import (
	"bytes"
	"os"
	"testing"
	"time"
)

func modelFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestReadManipulateWriteMetModel(t *testing.T) {
	m, err := ReadMet(modelFile(t, "../examples/inputs/spatial/sample.met"))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.UpdateStormCenter("-476.149763", "97.720819"); err != nil {
		t.Fatal(err)
	}
	if err := m.UpdateStormName("ST1_demo"); err != nil {
		t.Fatal(err)
	}
	grid := time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := m.UpdatePrecipTimeShift(false, grid.Add(time.Hour), grid, 0); err != nil {
		t.Fatal(err)
	}
	got, err := m.WriteBytes()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, modelFile(t, "../testdata/golden/spatial/selected.met")) {
		t.Fatalf("unexpected met file %q", got)
	}
}

func TestReadSelectUpdateWriteGrid(t *testing.T) {
	g, err := ReadGrid(modelFile(t, "../examples/inputs/spatial/sample.grid"))
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Events) != 1 {
		t.Fatalf("got %d events, want 1", len(g.Events))
	}
	event, temp, err := g.SelectEvent(1)
	if err != nil {
		t.Fatal(err)
	}
	if event.Name != "ST1_demo" {
		t.Fatalf("unexpected event %q", event.Name)
	}
	if err := event.UpdateDSSFile("Storm"); err != nil {
		t.Fatal(err)
	}
	if got := g.ToBytes(event, temp); !bytes.Equal(got, modelFile(t, "../testdata/golden/spatial/selected.grid")) {
		t.Fatalf("unexpected grid %q", got)
	}
}

func TestGridBootstrap(t *testing.T) {
	g := GridFile{Events: []PrecipGridEvent{{Name: "first"}, {Name: "second"}}}
	// Seed 1 draws index 1 twice, exercising sampling with replacement.
	if err := g.Bootstrap(1, 2); err != nil {
		t.Fatal(err)
	}
	if len(g.Events) != 2 || g.Events[0].Name != "second" || g.Events[1].Name != "second" {
		t.Fatalf("unexpected bootstrap %+v", g.Events)
	}
}
