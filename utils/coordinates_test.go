package utils

import (
	"bytes"
	"os"
	"testing"
)

func TestDensityRepeatability(t *testing.T) {
	first := CreateDensityList(Coordinate{}, .05, 50000, 50, 1234)
	second := CreateDensityList(Coordinate{}, .05, 50000, 50, 1234)
	if len(first.Coordinates) != 50 || !bytes.Equal(first.ToBytes(), second.ToBytes()) {
		t.Fatal("expected 50 repeatable points")
	}
}

func TestClipDensityList(t *testing.T) {
	region, err := os.ReadFile("../examples/inputs/spatial/region.geojson")
	if err != nil {
		t.Fatal(err)
	}
	sources, err := OpenPolygons(region, region, PolygonDrivers{Transposition: "GeoJSON", Watershed: "GeoJSON"})
	if err != nil {
		t.Fatal(err)
	}
	defer sources.Close()
	layer := sources.TranspositionPolygon.LayerByIndex(0)
	layer.ResetReading()
	polygon := layer.NextFeature()
	if polygon == nil {
		t.Fatal("missing region")
	}
	defer polygon.Destroy()
	list := CoordinateList{Coordinates: []Coordinate{{X: 2100}, {X: 100, Y: 50}, {Y: -2100}}}
	got := ClipDensityList(list, *polygon)
	if string(got.ToBytes()) != "x,y\r\n100,50\r\n" {
		t.Fatalf("unexpected clipped points %q", got.ToBytes())
	}
}
