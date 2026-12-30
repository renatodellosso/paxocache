package benchmark

import (
	"strconv"
	"testing"
)

func createKeyList(keyCount int) []string {
	res := []string{}

	for i := range keyCount {
		res = append(res, strconv.Itoa(i))
	}

	return res
}

// Makes the benchmark report throughput and stops the timer
func addThroughput(b *testing.B) {
	// Not strictly necessary, but ensures time spent calculating 
	// metrics doesn't impact those metrics
	b.StopTimer()
	b.ReportMetric(float64(b.N) / b.Elapsed().Seconds(), "ops/s")
}