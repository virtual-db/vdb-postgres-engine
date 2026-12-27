package engine

import (
	"os"
	runtimedebug "runtime/debug"
	"runtime/metrics"
	"time"
)

// Only the changed rows may take memory for good, and those are in PostgreSQL.
// What a large statement used is garbage once it ends, but Go would hold on to
// it for minutes, or for good if nothing else runs. releaseMemory gives it back
// as soon as the engine has nothing to do.
func releaseMemory(stop <-chan struct{}) {
	if os.Getenv("GOGC") == "" {
		// Pages of rows are garbage as soon as they are sent. Collecting them at
		// every doubling of a small heap costs more than the room it saves.
		runtimedebug.SetGCPercent(400)
	}
	const often, worthwhile = 2 * time.Second, 32 << 20
	t := time.NewTicker(often)
	defer t.Stop()
	used := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
	var last, freed int64
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		now := requests.n.Load() + reads.n.Load()
		if now == last && now != freed {
			freed = now
			metrics.Read(used)
			if used[0].Value.Uint64()-used[1].Value.Uint64() > worthwhile {
				runtimedebug.FreeOSMemory()
			}
		}
		last = now
	}
}
