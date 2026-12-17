package utils

import (
	"bytes"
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
	regionIsGeoJSON      bool
}

// OpenPolygons loads the two vector inputs without transforming coordinates.
func OpenPolygons(region, watershed []byte) (*PolygonSources, error) {
	dir, err := os.MkdirTemp("", "hms-polygons-")
	if err != nil {
		return nil, err
	}
	p := &PolygonSources{dir: dir, regionIsGeoJSON: isGeoJSON(region)}
	p.TranspositionPolygon, err = p.open("TranspositionRegion", region)
	if err == nil {
		p.StudyAreaPolygon, err = p.open("WatershedBoundary", watershed)
	}
	if err != nil {
		p.Close()
		return nil, err
	}
	return p, nil
}

// RegionIsGeoJSON distinguishes the portable example path from legacy GeoPackage jobs.
func (p *PolygonSources) RegionIsGeoJSON() bool { return p.regionIsGeoJSON }

func isGeoJSON(data []byte) bool { return bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) }

func (p *PolygonSources) open(name string, data []byte) (gdal.DataSource, error) {
	suffix := ".gpkg"
	if isGeoJSON(data) {
		suffix = ".geojson"
	}
	path := filepath.Join(p.dir, name+suffix)
	if err := os.WriteFile(path, data, 0600); err != nil {
		return gdal.DataSource{}, err
	}
	ds := gdal.OpenDataSource(path, 0)
	if ds == (gdal.DataSource{}) {
		return ds, fmt.Errorf("cannot open %s", name)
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
