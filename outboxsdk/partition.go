package outboxsdk

func PartitionBucket(id, partitionSize int64) int64 {
	if partitionSize <= 0 {
		return 0
	}
	if id <= 0 {
		return 0
	}
	return (id - 1) / partitionSize
}

func PartitionRange(bucket, partitionSize int64) (start, end int64) {
	start = bucket*partitionSize + 1
	end = start + partitionSize
	return start, end
}

func ThresholdFiresAt(id int64) bool {
	mod := id % 1_000_000
	return mod == 750_000 || mod == 850_000 || mod == 950_000
}

func CursorLess(a, b Cursor) bool {
	if a.TxID != b.TxID {
		return a.TxID < b.TxID
	}
	return a.ID < b.ID
}

func EventBefore(a, b Event) bool {
	return CursorLess(Cursor{TxID: a.TxID, ID: a.ID}, Cursor{TxID: b.TxID, ID: b.ID})
}

func CursorAdvanceSafe(last Cursor, batchMax Cursor, handlerOK bool) Cursor {
	if !handlerOK {
		return last
	}
	if CursorLess(batchMax, last) || batchMax == last {
		return last
	}
	return batchMax
}

func OffsetAdvanceSafe(lastSeen, batchMax int64, handlerOK bool) int64 {
	if !handlerOK {
		return lastSeen
	}
	if batchMax <= lastSeen {
		return lastSeen
	}
	return batchMax
}
