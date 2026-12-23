package serve_test

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"time"
)

// The exhaustive model keeps every visited state in memory. A search whose
// bounds were set too high once took 26 GB and the kernel killed the whole
// terminal session with it. This guard ends the test binary long before
// that: it exits when the Go heap passes SYNHA_MODEL_MAX_HEAP_GB (default 3).
func init() {
	limit := uint64(3)
	if v, err := strconv.ParseUint(os.Getenv("SYNHA_MODEL_MAX_HEAP_GB"), 10, 64); err == nil && v > 0 {
		limit = v
	}
	limit <<= 30
	go func() {
		var m runtime.MemStats
		for {
			time.Sleep(250 * time.Millisecond)
			runtime.ReadMemStats(&m)
			if m.HeapInuse > limit {
				fmt.Fprintf(os.Stderr, "\nFAIL: the test binary's heap reached %d MB, over the limit of %d MB "+
					"(SYNHA_MODEL_MAX_HEAP_GB). Lower the model's bounds or raise the limit on purpose.\n",
					m.HeapInuse>>20, limit>>20)
				os.Exit(3)
			}
		}
	}()
}
