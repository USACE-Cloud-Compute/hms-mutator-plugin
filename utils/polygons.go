package utils

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/dewberry/gdal"
)

// PolygonSources owns the two GDAL handles and their private working directory.
type PolygonSources struct {
	TranspositionPolygon gdal.DataSource
	StudyAreaPolygon     gdal.DataSource
	dir                  string
}

// OpenPolygons loads the two vector inputs without transforming coordinates.
func OpenPolygons(region, watershed []byte, drivers PolygonDrivers) (*PolygonSources, error) {
	dir, err := os.MkdirTemp("", "hms-polygons-")
	if err != nil {
		return nil, err
	}
	p := &PolygonSources{dir: dir}
	p.TranspositionPolygon, err = p.open("TranspositionRegion", drivers.Transposition, region)
	if err == nil {
		p.StudyAreaPolygon, err = p.open("WatershedBoundary", drivers.Watershed, watershed)
	}
	if err != nil {
		p.Close()
		return nil, err
	}
	return p, nil
}

func (p *PolygonSources) open(name, driverName string, data []byte) (gdal.DataSource, error) {
	driver := gdal.OGRDriverByName(driverName)
	if driver == (gdal.OGRDriver{}) {
		return gdal.DataSource{}, fmt.Errorf("unavailable OGR driver for %s", name)
	}
	// Some drivers require a conventional filename extension even when explicitly selected.
	info, err := gdal.GetDriverByName(driver.Name())
	if err != nil {
		return gdal.DataSource{}, fmt.Errorf("cannot get driver metadata for %s", name)
	}
	path := filepath.Join(p.dir, name)
	if ext := info.MetadataItem("DMD_EXTENSION", ""); ext != "" {
		path += "." + ext
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		return gdal.DataSource{}, err
	}
	ds, ok := driver.Open(path, 0)
	if !ok {
		return gdal.DataSource{}, fmt.Errorf("cannot open %s with %s", name, driver.Name())
	}
	if ds.LayerCount() > 0 {
		layer := ds.LayerByIndex(0)
		feature := layer.NextFeature()
		if feature != nil {
			geometry := feature.Geometry()
			valid := !geometry.IsNull() && !geometry.IsEmpty() && geometry.Dimension() == 2
			feature.Destroy()
			layer.ResetReading()
			if valid {
				return ds, nil
			}
		}
	}
	ds.Destroy()
	return gdal.DataSource{}, fmt.Errorf("%s requires a nonempty area in its first layer", name)
}

// Close releases the GDAL handles before removing the working directory.
func (p *PolygonSources) Close() {
	if p.TranspositionPolygon != (gdal.DataSource{}) {
		p.TranspositionPolygon.Destroy()
	}
	if p.StudyAreaPolygon != (gdal.DataSource{}) {
		p.StudyAreaPolygon.Destroy()
	}
	if p.dir != "" {
		os.RemoveAll(p.dir)
	}
	*p = PolygonSources{}
}
