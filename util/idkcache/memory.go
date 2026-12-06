package idkcache

import "runtime/metrics"

// Used matches the Go memory limit definition (Sys minus HeapReleased).
type Memory struct {
	Used, Heap, Limit int64
	GCPercent         uint64
}

func RuntimeMemory() Memory {
	s := [...]metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/gomemlimit:bytes"}, {Name: "/gc/gogc:percent"}}
	metrics.Read(s[:])
	return Memory{int64(s[0].Value.Uint64() - s[1].Value.Uint64()), int64(s[2].Value.Uint64()), int64(s[3].Value.Uint64()), s[4].Value.Uint64()}
}
