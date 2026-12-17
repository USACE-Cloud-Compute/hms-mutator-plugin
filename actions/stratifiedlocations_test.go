package actions

import (
	"bytes"
	"os"
	"testing"

	"github.com/usace-cloud-compute/cc-go-sdk"
	"github.com/usace-cloud-compute/hms-mutator/hms"
)

func TestStratifiedLocations(t *testing.T) {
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
	action := cc.Action{IOManager: cc.IOManager{Attributes: cc.PayloadAttributes{
		"spacing": 1000.0, "acceptance_threshold": 0.0,
		"transposition_domain_driver": "GeoJSON", "watershed_domain_driver": "GeoJSON",
	}}}
	sc, err := InitStratifiedCompute(action, grid, read(inputs+"region.geojson"), read(inputs+"watershed.geojson"))
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	result, err := sc.Compute()
	if err != nil {
		t.Fatal(err)
	}
	if got := result.CandiateLocations.ToBytes(); !bytes.Equal(got, read("../testdata/golden/spatial/centers.csv")) {
		t.Fatalf("unexpected centers %q", got)
	}
}
