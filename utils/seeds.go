package utils

import (
	"encoding/json"
	"fmt"
	"io"
	"slices"

	"github.com/usace-cloud-compute/cc-go-sdk"
)

const seedSetName = "hms-mutator"

// EventConfiguration is a simple structure to support consistency in cc plugins regarding the usage of seeds for natural variability and knowledge uncertainty and realization numbers for indexing
type EventConfiguration struct {
	Seeds map[string]SeedSet `json:"seeds"`
}
type SeedSet struct {
	EventSeed       int64 `json:"event_seed"`
	BlockSeed       int64 `json:"block_seed"`
	RealizationSeed int64 `json:"realization_seed"`
}

// SeedArrayStore supplies plugin column names and event-by-plugin seed arrays.
type SeedArrayStore interface {
	cc.MetadataStore
	cc.MultiDimensionalArrayStore
}

// GetSeeds selects the reader from the configured store's capabilities.
func GetSeeds(a cc.Action) ([]SeedSet, error) {
	name := a.Attributes.GetStringOrFail("seed_datasource_key")
	source, err := a.GetInputDataSource(name)
	if err != nil {
		return nil, err
	}
	store, err := a.GetStore(source.StoreName)
	if err != nil {
		return nil, err
	}
	if arrays, ok := store.Session.(SeedArrayStore); ok {
		dataset := source.DataPaths["default"]
		if dataset == "" {
			dataset = "seeds"
		}
		return ReadSeedsFromArrayStore(arrays, dataset, seedSetName)
	}
	r, err := a.GetReader(cc.DataSourceOpInput{DataSourceName: name, PathKey: "default"})
	if err != nil {
		return nil, err
	}
	reader := NewJsonSeedReader(r)
	defer reader.Close()
	return reader.Read()
}

// ReadSeedsFromArrayStore reads the plugin column in the event order written by Seed Generator.
func ReadSeedsFromArrayStore(store SeedArrayStore, dataset, plugin string) ([]SeedSet, error) {
	var names []string
	if err := store.GetMetadata("seed_columns", &names); err != nil {
		return nil, fmt.Errorf("read seed_columns: %w", err)
	}
	column := slices.Index(names, plugin)
	if column < 0 {
		return nil, fmt.Errorf("missing %s in seed_columns", plugin)
	}
	attrs := []string{"realization_seed", "block_seed", "event_seed"}
	result, err := store.GetArray(cc.GetArrayInput{DataPath: dataset, Attrs: attrs})
	if err != nil {
		return nil, fmt.Errorf("read seed array: %w", err)
	}
	// GetColumn indexes the backing slices directly. Check the layout before calling it.
	if result == nil || len(result.Range) != 4 || len(result.Data) != len(attrs) {
		return nil, fmt.Errorf("expected a two-dimensional seed array with three attributes")
	}
	rows := result.Range[1] - result.Range[0] + 1
	cols := result.Range[3] - result.Range[2] + 1
	if rows < 0 || cols != int64(len(names)) {
		return nil, fmt.Errorf("seed array dimensions disagree with seed_columns")
	}
	var columns [3][]int64
	for i, name := range attrs {
		index := i
		if len(result.Attrs) > 0 {
			index = slices.Index(result.Attrs, name)
		}
		if index < 0 || index >= len(result.Data) {
			return nil, fmt.Errorf("missing seed attribute %s", name)
		}
		values, ok := result.Data[index].([]int64)
		if !ok || int64(len(values))%cols != 0 || int64(len(values))/cols != rows {
			return nil, fmt.Errorf("invalid seed data for %s", name)
		}
		result.GetColumn(column, index, &columns[i])
	}
	seeds := make([]SeedSet, rows)
	for i := range seeds {
		seeds[i] = SeedSet{RealizationSeed: columns[0][i], BlockSeed: columns[1][i], EventSeed: columns[2][i]}
	}
	return seeds, nil
}

type JsonSeedReader struct {
	reader io.ReadCloser
}

func NewJsonSeedReader(reader io.ReadCloser) *JsonSeedReader {
	return &JsonSeedReader{
		reader: reader,
	}
}

func (jsr *JsonSeedReader) Read() ([]SeedSet, error) {
	var eventConfigs []EventConfiguration
	err := json.NewDecoder(jsr.reader).Decode(&eventConfigs)
	if err != nil {
		return nil, err
	}
	seedSet := make([]SeedSet, len(eventConfigs))
	for i, eventConfig := range eventConfigs {
		hmsMutatorSet, ok := eventConfig.Seeds[seedSetName]
		if !ok {
			return nil, fmt.Errorf("missing %s seeds at index %d", seedSetName, i)
		}
		seedSet[i] = hmsMutatorSet
	}
	return seedSet, nil
}

func (jsr *JsonSeedReader) Close() {
	jsr.reader.Close()
}
