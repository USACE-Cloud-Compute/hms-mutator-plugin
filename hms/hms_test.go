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

func TestReadCsvRemainsNoOp(t *testing.T) {
	got, err := ReadCsv([]byte("name, count\r\nexample, 7\r\n"))
	if err != nil || got.Query != nil {
		t.Fatalf("unexpected realization lookup %+v, %v", got, err)
	}
}

func TestReadMca(t *testing.T) {
	for _, line := range []string{"", "     Number Of Realizations: 7\r\n"} {
		m, err := ReadMca([]byte(line + "     Seed Value: 42\r\nEnd:"))
		if err != nil {
			t.Fatal(err)
		}
		if !m.HasRealizations {
			t.Fatal("missing realization count")
		}
		if err := m.UpdateSeed(9007199254740993); err != nil {
			t.Fatal(err)
		}
		const want = "     Number Of Realizations: 1\r\n     Seed Value: 9007199254740993\r\nEnd:\r\n"
		if got := string(m.ToBytes()); got != want {
			t.Errorf("initial count line %q produced %q", line, got)
		}
	}
	if _, err := ReadMca([]byte("End:")); err == nil {
		t.Error("accepted missing seed")
	}
}

func TestControlOffset(t *testing.T) {
	c, err := ReadControl([]byte("Control: Dec_2013\r\n     Start Date: 19 December 2013\r\n     Start Time: 23:59\r\nEnd:\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Name != "Dec_2013" || c.StartDate != "19 December 2013" || c.StartTime != "23:59" {
		t.Fatalf("unexpected control %+v", c)
	}
	for grid, want := range map[string]int{"20DEC2013:2359": 1440, "18DEC2013:2359": -1440, "19DEC2013:2359": 0} {
		if got := c.ComputeOffset(grid); got != want {
			t.Errorf("%s offset = %d, want %d", grid, got, want)
		}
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
