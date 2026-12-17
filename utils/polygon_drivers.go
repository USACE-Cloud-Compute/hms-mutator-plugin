package utils

import "github.com/usace-cloud-compute/cc-go-sdk"

// PolygonDrivers identifies the OGR driver for each vector input.
type PolygonDrivers struct {
	Transposition string
	Watershed     string
}

// PolygonDriversFromAttributes preserves GeoPackage defaults independently for both inputs.
func PolygonDriversFromAttributes(attrs cc.PayloadAttributes) PolygonDrivers {
	return PolygonDrivers{
		Transposition: attrs.GetStringOrDefault("transposition_domain_driver", "GPKG"),
		Watershed:     attrs.GetStringOrDefault("watershed_domain_driver", "GPKG"),
	}
}
