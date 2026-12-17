package actions

import (
	"fmt"
	"os"
	"strings"

	"github.com/usace-cloud-compute/cc-go-sdk"
)

// FullSimulationResult is the set of per-event outcomes produced by
// FullSimulationSST.Compute — one record per simulated event, in event order.
type FullSimulationResult []EventResult

// EventResult is one row of the full-simulation output recordset: the storm
// chosen for a single event, where it was placed, when it begins, and which
// antecedent basin model applies.
type EventResult struct {
	EventNumber int64   // 1-based event index within the realization
	StormPath   string  // storm catalog name (file name without extension)
	X           float64 // sampled fishnet x coordinate
	Y           float64 // sampled fishnet y coordinate
	StormType   string  // storm type parsed from the storm name
	StormDate   string  // sampled storm start date, YYYYMMDD
	BasinPath   string  // antecedent basin model path
}

// writeResultsToCSV serializes results to CSV with the header
// event_number,storm_path,x,y,storm_type,storm_date,basin_path and delivers
// them through the output data source: written to a local file for an "FS"
// store (<root>/<default path>), or uploaded via the IO manager's Put for
// object stores (e.g. S3).
func writeResultsToCSV(iomanager cc.IOManager, ds cc.DataSource, results FullSimulationResult) error {

	var sb strings.Builder

	//Write the CSV header
	sb.WriteString("event_number,storm_path,x,y,storm_type,storm_date,basin_path")

	for _, r := range results {
		sb.WriteString("\n")
		sb.WriteString(fmt.Sprintf("%v,%v,%v,%v,%v,%v,%v", r.EventNumber, r.StormPath, r.X, r.Y, r.StormType, r.StormDate, r.BasinPath))
	}

	store, err := iomanager.GetStore(ds.StoreName)
	if err != nil {
		return err
	}
	writer := strings.NewReader(sb.String())
	if store.StoreType == "FS" {
		root := store.Parameters.GetStringOrFail("root")
		path := ds.Paths["default"]
		fullpath := fmt.Sprintf("%v/%v", root, path)
		return os.WriteFile(fullpath, []byte(sb.String()), 0600)
	}

	_, err = iomanager.Put(cc.PutOpInput{
		SrcReader:         writer,
		DataSourceOpInput: cc.DataSourceOpInput{DataSourceName: ds.Name, PathKey: "default"},
	})
	return err
}
