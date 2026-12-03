package outboxsdk

import (
	"testing"
)

func TestPartitionBucketAndRange(t *testing.T) {
	const size int64 = 1_000_000
	cases := []struct {
		id     int64
		bucket int64
		start  int64
		end    int64
	}{
		{1, 0, 1, 1_000_001},
		{1_000_000, 0, 1, 1_000_001},
		{1_000_001, 1, 1_000_001, 2_000_001},
		{2_500_000, 2, 2_000_001, 3_000_001},
	}
	for _, tc := range cases {
		b := PartitionBucket(tc.id, size)
		if b != tc.bucket {
			t.Fatalf("id %d bucket: got %d want %d", tc.id, b, tc.bucket)
		}
		s, e := PartitionRange(b, size)
		if s != tc.start || e != tc.end {
			t.Fatalf("bucket %d range: got [%d,%d) want [%d,%d)", b, s, e, tc.start, tc.end)
		}
	}
}

func TestThresholdFiresAt(t *testing.T) {
	for _, id := range []int64{749_999, 750_001, 1_000_000} {
		if ThresholdFiresAt(id) {
			t.Fatalf("id %d should not fire", id)
		}
	}
	for _, id := range []int64{750_000, 850_000, 950_000, 1_750_000} {
		if !ThresholdFiresAt(id) {
			t.Fatalf("id %d should fire", id)
		}
	}
}

func TestOffsetAdvanceSafe(t *testing.T) {
	if got := OffsetAdvanceSafe(10, 15, false); got != 10 {
		t.Fatalf("handler fail: got %d", got)
	}
	if got := OffsetAdvanceSafe(10, 15, true); got != 15 {
		t.Fatalf("handler ok: got %d", got)
	}
	if got := OffsetAdvanceSafe(20, 15, true); got != 20 {
		t.Fatalf("empty batch: got %d", got)
	}
}

func TestOffsetMonotonicAdvance(t *testing.T) {
	var last int64
	batches := [][]int64{{1, 2, 3}, {4, 5}, {6}}
	for _, batch := range batches {
		max := batch[len(batch)-1]
		next := OffsetAdvanceSafe(last, max, true)
		if next <= last {
			t.Fatalf("not advancing: last=%d next=%d", last, next)
		}
		for _, id := range batch {
			if id <= last {
				t.Fatalf("would skip id %d after %d", id, last)
			}
		}
		last = next
	}
}
