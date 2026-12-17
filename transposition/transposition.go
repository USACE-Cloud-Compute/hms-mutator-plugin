package transposition

import (
	"errors"
	"fmt"
	"math/rand"

	"github.com/HydrologicEngineeringCenter/go-statistics/statistics"
	"github.com/dewberry/gdal"

	"github.com/usace-cloud-compute/hms-mutator/hms"
	"github.com/usace-cloud-compute/hms-mutator/utils"
)

type Model struct {
	yDist statistics.UniformDistribution
	xDist statistics.ContinuousDistribution

	*utils.PolygonSources
}
type ModelResult struct {
	X float64
	Y float64
}

func InitModel(transpositionRegion []byte, watershedBoundary []byte) (Model, error) {
	return initModel(transpositionRegion, watershedBoundary, utils.PolygonDriversFromAttributes(nil))
}

func initModel(transpositionRegion, watershedBoundary []byte, drivers utils.PolygonDrivers) (Model, error) {
	sources, err := utils.OpenPolygons(transpositionRegion, watershedBoundary, drivers)
	if err != nil {
		return Model{}, err
	}
	envelope, err := sources.TranspositionPolygon.LayerByIndex(0).Extent(true)
	if err != nil {
		sources.Close()
		return Model{}, err
	}
	return Model{
		xDist:          statistics.UniformDistribution{Min: envelope.MinX(), Max: envelope.MaxX()},
		yDist:          statistics.UniformDistribution{Min: envelope.MinY(), Max: envelope.MaxY()},
		PolygonSources: sources,
	}, nil
}
func (t Model) Transpose(seed int64, pge hms.PrecipGridEvent) (float64, float64, error) {
	r := rand.New(rand.NewSource(seed))
	layer := t.TranspositionPolygon.LayerByIndex(0)
	layer.ResetReading()
	transpositionRegion := layer.NextFeature()
	if transpositionRegion == nil {
		return 0, 0, errors.New("missing transposition region")
	}
	defer transpositionRegion.Destroy()
	wlayer := t.StudyAreaPolygon.LayerByIndex(0)
	wlayer.ResetReading()
	wf := wlayer.NextFeature()
	if wf == nil {
		return 0, 0, errors.New("missing watershed boundary")
	}
	defer wf.Destroy()
	if wf.Geometry().Type() != 3 {
		return 0, 0, errors.New("watershed boundary geometry not a simple polygon")
	}
	ref := layer.SpatialReference()

	for {
		xrand := rand.New(rand.NewSource(r.Int63()))
		yrand := rand.New(rand.NewSource(r.Int63()))
		xval := t.xDist.InvCDF(xrand.Float64())
		yval := t.yDist.InvCDF(yrand.Float64())
		newCenter, err := gdal.CreateFromWKT(fmt.Sprintf("Point (%v %v)\n", xval, yval), ref)
		if err != nil {
			return xval, yval, err
		}
		inside := transpositionRegion.Geometry().Contains(newCenter)
		newCenter.Destroy()
		if !inside {
			continue
		}

		// Each ring is borrowed from the clone. Release only the owning polygon.
		shifted := wf.Geometry().Clone()
		for g := 0; g < shifted.GeometryCount(); g++ {
			ring := shifted.Geometry(g)
			for i := 0; i < ring.PointCount(); i++ {
				x, y, z := ring.Point(i)
				ring.SetPoint(i, x-(xval-pge.CenterX), y-(yval-pge.CenterY), z)
			}
		}
		contained := transpositionRegion.Geometry().Contains(shifted)
		shifted.Destroy()
		if contained {
			return xval, yval, nil
		}
	}
}
