package actions

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/usace-cloud-compute/cc-go-sdk"
	"github.com/usace-cloud-compute/hms-mutator/utils"
)

func TestSimulationBootstrapSeedBoundaries(t *testing.T) {
	// One storm per year makes the selected catalog entry observable.
	var storms []string
	for year := 2010; year <= 2017; year++ {
		storms = append(storms, fmt.Sprintf("%d0601_72hr_ST1_01.dss", year))
	}
	seeds := []utils.SeedSet{{EventSeed: 9007199254740993}, {EventSeed: 47}, {EventSeed: 19},
		{EventSeed: 101}, {EventSeed: 83}, {EventSeed: 29}}
	blocks := []utils.Block{
		{RealizationIndex: 1, BlockEventStart: 1, BlockEventEnd: 2, BlockEventCount: 2},
		{RealizationIndex: 1, BlockEventStart: 3, BlockEventEnd: 5, BlockEventCount: 3},
		{RealizationIndex: 2, BlockEventStart: 6, BlockEventEnd: 6, BlockEventCount: 1},
		{RealizationIndex: 3, BlockEventStart: 7, BlockEventEnd: 6},
		{RealizationIndex: 4, BlockEventStart: 7, BlockEventEnd: 8, BlockEventCount: 2},
	}
	start := time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)
	fishnets := utils.FishNetMap{"ST1": {Coordinates: []utils.Coordinate{{X: 1}}}}
	seasons := utils.StormTypeSeasonalityDistributionMap{"ST1": utils.NewDescreteEmpiricalDistribution([]int{60}, []float64{1})}
	for level, years := range map[string][]int{
		"event":       {2014, 2013, 2016, 2012, 2016, 2013},
		"block":       {2014, 2014, 2016, 2016, 2013, 2013},
		"realization": {2014, 2014, 2010, 2010, 2015, 2013},
	} {
		t.Run(level, func(t *testing.T) {
			sampler, err := utils.InitBootstrapSampler(storms, level, start)
			if err != nil {
				t.Fatal(err)
			}
			got, err := compute(storms, []string{"dry"}, "basins", "Demo", fishnets, "type", seasons, start, start.AddDate(8, 0, -1), seeds, blocks, sampler)
			if err != nil || len(got) != len(years) {
				t.Fatalf("got %d events, want %d, error %v", len(got), len(years), err)
			}
			for i, year := range years {
				if got[i].EventNumber != int64(i+1) || got[i].StormPath != storms[year-2010] {
					t.Errorf("event %d: got %d %s, want storm from %d", i+1, got[i].EventNumber, got[i].StormPath, year)
				}
			}
		})
	}
}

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
