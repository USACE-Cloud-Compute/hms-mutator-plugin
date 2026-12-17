package utils

import (
	"testing"

	"github.com/usace-cloud-compute/cc-go-sdk"
)

func TestSpatialDrivers(t *testing.T) {
	for _, tc := range []struct {
		name  string
		attrs cc.PayloadAttributes
		want  PolygonDrivers
	}{
		{"defaults", nil, PolygonDrivers{"GPKG", "GPKG"}},
		{"region only", cc.PayloadAttributes{"transposition_domain_driver": "GeoJSON"}, PolygonDrivers{"GeoJSON", "GPKG"}},
		{"watershed only", cc.PayloadAttributes{"watershed_domain_driver": "FlatGeobuf"}, PolygonDrivers{"GPKG", "FlatGeobuf"}},
		{"both", cc.PayloadAttributes{"transposition_domain_driver": "FlatGeobuf", "watershed_domain_driver": "GeoJSON"}, PolygonDrivers{"FlatGeobuf", "GeoJSON"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := PolygonDriversFromAttributes(tc.attrs); got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}
