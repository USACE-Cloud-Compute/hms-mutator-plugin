package utils

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/usace-cloud-compute/cc-go-sdk"
)

// Load an actual filesystem store and use a non-default data source name.
func simulationInput(t *testing.T, key, data string) cc.Action {
	t.Helper()
	root := t.TempDir()
	t.Setenv("CC_STORE_TYPE", "FS")
	t.Setenv("CC_FSB_ROOT_PATH", root)
	t.Setenv("CC_PAYLOAD_ID", "example")
	if err := os.Mkdir(filepath.Join(root, "example"), 0755); err != nil {
		t.Fatal(err)
	}
	payload := cc.Payload{IOManager: cc.IOManager{
		Stores: []cc.DataStore{{Name: "local", StoreType: cc.FSB, Parameters: cc.PayloadAttributes{"root": root}}},
		Inputs: []cc.DataSource{{Name: "input", StoreName: "local", Paths: map[string]string{"default": "input.json"}}}},
		Actions: []cc.Action{{Name: "full_simulation_sst", Type: "full_simulation_sst", IOManager: cc.IOManager{Attributes: cc.PayloadAttributes{key: "input"}}}}}
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, "example", "payload"), b, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, "input.json"), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	pm, err := cc.InitPluginManager()
	if err != nil {
		t.Fatal(err)
	}
	return pm.Actions[0]
}

func TestSimulationSeeds(t *testing.T) {
	a := simulationInput(t, "seed_datasource_key", `[{"seeds":{"hms-mutator":{"event_seed":9007199254740993,"block_seed":2,"realization_seed":3}}}]`)
	got, err := GetSeeds(a)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != (SeedSet{EventSeed: 9007199254740993, BlockSeed: 2, RealizationSeed: 3}) {
		t.Fatalf("unexpected seeds %v", got)
	}
}

func TestSimulationMissingSeeds(t *testing.T) {
	if _, err := GetSeeds(simulationInput(t, "seed_datasource_key", `[{"seeds":{}}]`)); err == nil {
		t.Fatal("expected missing seed set error")
	}
}

// The embedded interface leaves unused write methods unimplemented.
type memorySeedStore struct {
	cc.MultiDimensionalArrayStore
	names   []string
	result  *cc.ArrayResult
	request cc.GetArrayInput
}

func (m *memorySeedStore) GetMetadata(key string, dest any) error {
	if key != "seed_columns" {
		panic("unexpected metadata key")
	}
	*dest.(*[]string) = m.names
	return nil
}

func (m *memorySeedStore) GetArray(input cc.GetArrayInput) (*cc.ArrayResult, error) {
	m.request = input
	return m.result, nil
}

func TestSimulationArraySeeds(t *testing.T) {
	store := &memorySeedStore{names: []string{"other", "hms-mutator"}, result: &cc.ArrayResult{
		Range: []int64{1, 2, 1, 2},
		Attrs: []string{"event_seed", "realization_seed", "block_seed"},
		Data:  []any{[]int64{0, 9007199254740993, 0, -5}, []int64{0, 7, 0, 8}, []int64{0, 11, 0, 12}},
	}}
	a := cc.Action{IOManager: cc.IOManager{
		Attributes: cc.PayloadAttributes{"seed_datasource_key": "input"},
		Stores:     []cc.DataStore{{Name: "alternative", Session: store}},
		Inputs:     []cc.DataSource{{Name: "input", StoreName: "alternative"}},
	}}
	got, err := GetSeeds(a)
	if err != nil {
		t.Fatal(err)
	}
	want := []SeedSet{{EventSeed: 9007199254740993, RealizationSeed: 7, BlockSeed: 11}, {EventSeed: -5, RealizationSeed: 8, BlockSeed: 12}}
	if !slices.Equal(got, want) {
		t.Fatalf("unexpected seeds %v", got)
	}
	if store.request.DataPath != "seeds" || !slices.Equal(store.request.Attrs, []string{"realization_seed", "block_seed", "event_seed"}) {
		t.Fatalf("unexpected request %+v", store.request)
	}
	a.Inputs[0].DataPaths = map[string]string{"default": "scenario"}
	store.result.Attrs = nil
	store.result.Data = []any{store.result.Data[1], store.result.Data[2], store.result.Data[0]}
	if got, err := GetSeeds(a); err != nil || !slices.Equal(got, want) || store.request.DataPath != "scenario" {
		t.Fatalf("custom dataset: %v, %v", got, err)
	}
	store.result.Data[1] = []int64{1}
	if _, err := GetSeeds(a); err == nil {
		t.Fatal("expected truncated column error")
	}
	store.names = []string{"other"}
	if _, err := GetSeeds(a); err == nil {
		t.Fatal("expected missing plugin error")
	}
}
