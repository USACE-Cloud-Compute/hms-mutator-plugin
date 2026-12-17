package utils

import "testing"

func TestSimulationBlocks(t *testing.T) {
	a := simulationInput(t, "blocks_datasource_key", `[{"realization_index":1,"block_index":2,"block_event_count":3,"block_event_start":4,"block_event_end":6}]`)
	got, err := GetBlocks(a)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != (Block{RealizationIndex: 1, BlockIndex: 2, BlockEventCount: 3, BlockEventStart: 4, BlockEventEnd: 6}) {
		t.Fatalf("unexpected blocks %v", got)
	}
}
