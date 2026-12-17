package actions

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/usace-cloud-compute/cc-go-sdk"
)

func TestSimulationCSV(t *testing.T) {
	root := t.TempDir()
	manager := cc.IOManager{Stores: []cc.DataStore{{Name: "store", StoreType: cc.FSB, Parameters: cc.PayloadAttributes{"root": root}}}}
	ds := cc.DataSource{StoreName: "store", Paths: map[string]string{"default": "storms.csv"}}
	rows := FullSimulationResult{{EventNumber: 1, StormPath: "storm", X: 1.5, Y: 2, StormType: "ST1", StormDate: "20200102", BasinPath: "basin"}}
	if err := writeResultsToCSV(manager, ds, rows); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(root, "storms.csv"))
	if err != nil {
		t.Fatal(err)
	}
	const want = "event_number,storm_path,x,y,storm_type,storm_date,basin_path\n1,storm,1.5,2,ST1,20200102,basin"
	if string(got) != want {
		t.Fatalf("unexpected CSV %q", got)
	}
}
