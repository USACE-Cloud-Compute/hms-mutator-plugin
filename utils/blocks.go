package utils

import (
	"encoding/json"
	"io"

	"github.com/usace-cloud-compute/cc-go-sdk"
)

type Block struct {
	RealizationIndex int32 `json:"realization_index"`
	BlockIndex       int32 `json:"block_index"`
	BlockEventCount  int32 `json:"block_event_count"`
	BlockEventStart  int64 `json:"block_event_start"` //inclusive - will be one greater than previous event end
	BlockEventEnd    int64 `json:"block_event_end"`   //inclusive - will be one less than event start if event count is 0.
}

// GetBlocks reads the configured JSON array in event order.
func GetBlocks(a cc.Action) ([]Block, error) {
	name := a.Attributes.GetStringOrFail("blocks_datasource_key")
	r, err := a.GetReader(cc.DataSourceOpInput{DataSourceName: name, PathKey: "default"})
	if err != nil {
		return nil, err
	}
	reader := NewJsonBlockReader(r)
	defer reader.Close()
	return reader.Read()
}

type JsonBlockReader struct {
	reader io.ReadCloser
}

func NewJsonBlockReader(reader io.ReadCloser) *JsonBlockReader {
	return &JsonBlockReader{
		reader: reader,
	}
}

func (jr *JsonBlockReader) Read() ([]Block, error) {
	var blocks []Block
	err := json.NewDecoder(jr.reader).Decode(&blocks)
	return blocks, err
}

func (jr *JsonBlockReader) Close() {
	jr.reader.Close()
}
