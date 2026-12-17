package hms

import (
	"bytes"
	"os"
	"testing"
)

func TestBasinControlRollover(t *testing.T) {
	input, err := os.ReadFile("../examples/inputs/basins/0.control")
	if err != nil {
		t.Fatal(err)
	}
	control, err := ReadControl(input)
	if err != nil {
		t.Fatal(err)
	}
	start, err := control.AddHoursToStart(3)
	if err != nil {
		t.Fatal(err)
	}
	if got := start.Format("2006-01-02 15:04"); got != "2021-01-01 01:00" {
		t.Fatalf("unexpected start %s", got)
	}
	expected, err := os.ReadFile("../testdata/golden/selected.control")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(control.ToBytes(), expected) {
		t.Errorf("unexpected serialized control %q", control.ToBytes())
	}
}
