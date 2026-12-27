package engine

import (
	"os"
	"strconv"
	"strings"
	"sync"
)

// vdb-core refuses a write that would cross a limit and raises
// vdb.limit.reached. What it needs to know for that comes from here.

// tableSizes is the room each table's rows take in VDB's PostgreSQL.
type tableSizes struct {
	mu  sync.Mutex
	of  map[tableKey]uint64
	all uint64
}

var sizes = tableSizes{of: map[tableKey]uint64{}}

func (z *tableSizes) set(t tableKey, n uint64) {
	z.mu.Lock()
	defer z.mu.Unlock()
	z.all += n - z.of[t]
	z.of[t] = n
	if n == 0 {
		delete(z.of, t)
	}
}

func (z *tableSizes) sum() uint64 {
	z.mu.Lock()
	defer z.mu.Unlock()
	return z.all
}

// MemoryProbe adds up the memory of this program and of the PostgreSQL
// processes that serve sessions. What those share counts once.
func (d *Driver) MemoryProbe() (uint64, error) {
	own, shared, err := memoryOf("self")
	if err != nil {
		return 0, err
	}
	sum := own + shared
	shared = 0
	sessions.Range(func(_, v any) bool {
		// A process that has just ended counts for nothing.
		if own, all, err := memoryOf(itoa(v.(*sess).pid)); err == nil {
			sum += own
			shared = max(shared, all)
		}
		return true
	})
	return sum + shared, nil
}

// memoryOf reads a process's own memory and what it has of shared memory.
func memoryOf(pid string) (own, shared uint64, err error) {
	b, err := os.ReadFile("/proc/" + pid + "/status")
	if err != nil {
		return 0, 0, err
	}
	for l := range strings.Lines(string(b)) {
		f := strings.Fields(l)
		if len(f) < 2 {
			continue
		}
		n, _ := strconv.ParseUint(f[1], 10, 64)
		switch f[0] {
		case "RssAnon:":
			own = n << 10
		case "RssShmem:":
			shared = n << 10
		}
	}
	return own, shared, nil
}
