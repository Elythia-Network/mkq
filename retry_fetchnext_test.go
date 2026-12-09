package mkq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingHook records the name of every command a client sends.
type recordingHook struct {
	mu    sync.Mutex
	names []string
}

func (h *recordingHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *recordingHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		h.names = append(h.names, cmd.Name())
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (h *recordingHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.mu.Lock()
		for _, c := range cmds {
			h.names = append(h.names, c.Name())
		}
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

func (h *recordingHook) mark() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.names)
}

func (h *recordingHook) since(i int) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.names[i:]...)
}

// TestWorker_RetryAndDelayFetchTheNextJob pins #149: sending a failed job
// to delayed for a retry, or delaying it on a DelayedError, takes the next
// job in the same moveToDelayed call (fetchNext), as BullMQ's moveToFailed
// does for a retry. The worker then puts the delay marker back itself,
// since the script skips it when it hands out a job. Before, the worker
// read atm back with HGET and then spent a moveToActive on the next job:
// three round trips for a failure and two for a delay.
func TestWorker_RetryAndDelayFetchTheNextJob(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []AddOption
		err  error
		atm  string
	}{
		{"retry with backoff", []AddOption{WithAttempts(3), WithBackoff(BackoffStrategy{Type: "fixed", Delay: time.Minute})}, errors.New("boom"), "1"},
		{"delayed error", nil, &DelayedError{Delay: time.Minute}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
			c := internalTestClient(t, prefix)
			ctx := context.Background()

			type payload struct {
				N int `json:"n"`
			}
			q := Define[payload](c, "deliver")
			first, err := q.Add(ctx, payload{N: 1}, tc.opts...)
			require.NoError(t, err)
			_, err = q.Add(ctx, payload{N: 2})
			require.NoError(t, err)

			hook := &recordingHook{}
			c.rdb.AddHook(hook)

			var failedAt int
			secondStarted := make(chan []string, 1)
			worker, err := Process(q, func(_ context.Context, j *Job[payload]) (any, error) {
				if j.Data.N == 1 {
					failedAt = hook.mark()
					return nil, tc.err
				}
				secondStarted <- hook.since(failedAt)
				return nil, nil
			}, WithConcurrency(1), WithStalledInterval(0))
			require.NoError(t, err)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_ = worker.Stop(ctx)
			})

			select {
			case cmds := <-secondStarted:
				// moveToDelayed で次のジョブが手元に来ていて、あとは遅延の
				// marker を置くだけ。
				assert.Equal(t, []string{"evalsha", "zadd"}, cmds)
			case <-time.After(15 * time.Second):
				t.Fatal("the second job never started")
			}

			base := prefix + ":deliver:"
			_, err = c.rdb.ZScore(ctx, base+"delayed", first.ID).Result()
			require.NoError(t, err, "the first job must be back in delayed")
			atm, err := c.rdb.HGet(ctx, base+first.ID, "atm").Result()
			if errors.Is(err, redis.Nil) {
				atm, err = "", nil
			}
			require.NoError(t, err)
			assert.Equal(t, tc.atm, atm, "a retry bumps atm, a delay does not")
		})
	}
}

// TestWorker_RetryAfterFetchNextStillRunsOnTime pins the delay marker that
// runMoveToDelayed puts back. moveToDelayed skips it when fetchNext hands
// out the next job; without it nobody waits for the retried job's due
// time, and once the queue goes quiet the retry waits for the idle wait
// (30 seconds by default) instead of its one-second backoff.
func TestWorker_RetryAfterFetchNextStillRunsOnTime(t *testing.T) {
	t.Parallel()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	ctx := context.Background()

	type payload struct {
		N int `json:"n"`
	}
	q := Define[payload](c, "deliver")
	_, err := q.Add(ctx, payload{N: 1}, WithAttempts(2), WithBackoff(BackoffStrategy{Type: "fixed", Delay: time.Second}))
	require.NoError(t, err)
	_, err = q.Add(ctx, payload{N: 2})
	require.NoError(t, err)

	var attempts sync.Map
	retried := make(chan time.Time, 1)
	var failedAt time.Time
	worker, err := Process(q, func(_ context.Context, j *Job[payload]) (any, error) {
		if j.Data.N != 1 {
			return nil, nil
		}
		if _, again := attempts.LoadOrStore(j.ID, true); again {
			retried <- time.Now()
			return nil, nil
		}
		failedAt = time.Now()
		return nil, errors.New("boom")
	}, WithConcurrency(1), WithStalledInterval(0))
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = worker.Stop(ctx)
	})

	select {
	case at := <-retried:
		// 1 秒の backoff を通り (下限)、アイドルの待ちまでは遅れない (上限)。
		assert.GreaterOrEqual(t, at.Sub(failedAt), 900*time.Millisecond)
		assert.Less(t, at.Sub(failedAt), 5*time.Second)
	case <-time.After(15 * time.Second):
		t.Fatal("the retry did not run near its one-second backoff")
	}
}
