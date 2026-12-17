package utils

import "testing"

func TestStormTypeDistribution(t *testing.T) {
	d := DescreteEmpiricalDistributionFromBytes([]byte("day,cumulative\r\n10,0.25\r\n20,0.75\r\n30,1\r\n"))
	for p, want := range map[float64]int{-1: 10, 0: 10, .25: 10, .5: 20, .75: 20, 1: 30, 1.1: 30} {
		if got := d.Sample(p); got != want {
			t.Errorf("Sample(%g) = %d, want %d", p, got, want)
		}
	}
}
