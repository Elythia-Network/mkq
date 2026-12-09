package mkq

import (
	"os"
	"sync"

	"github.com/elythia-network/mkq/internal/keys"
)

// MKQ_TEST_SHARED_WAITER=1 runs every test with the Workers of a queue
// sharing one SharedWaiter (#153), so the tests of the marker wait (#150,
// #159, #169, #171) also cover the shared path.
func init() {
	if os.Getenv("MKQ_TEST_SHARED_WAITER") != "1" {
		return
	}
	var mu sync.Mutex
	type key struct {
		c    *Client
		base string
	}
	waiters := map[key]*SharedWaiter{}
	testSharedWaiterFor = func(c *Client, b keys.Builder) *SharedWaiter {
		mu.Lock()
		defer mu.Unlock()
		k := key{c, b.Base()}
		if sw, ok := waiters[k]; ok {
			return sw
		}
		sw := newSharedWaiter(c, b)
		waiters[k] = sw
		return sw
	}
}
