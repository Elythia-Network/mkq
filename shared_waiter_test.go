package mkq

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blockingHook counts the BZPOPMIN calls a client sends and the most that
// were in flight at once, which is the number of connections they held.
type blockingHook struct {
	calls    atomic.Int64
	inFlight atomic.Int64
	maxSeen  atomic.Int64
}

func (h *blockingHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *blockingHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() != "bzpopmin" {
			return next(ctx, cmd)
		}
		h.calls.Add(1)
		n := h.inFlight.Add(1)
		for {
			m := h.maxSeen.Load()
			if n <= m || h.maxSeen.CompareAndSwap(m, n) {
				break
			}
		}
		defer h.inFlight.Add(-1)
		return next(ctx, cmd)
	}
}

func (h *blockingHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

type swPayload struct {
	N int `json:"n"`
}

// startShared starts n single-slot Workers on one queue, the way Elythia
// runs a queue it resizes at run time, sharing one SharedWaiter unless
// share is false.
func startShared(t *testing.T, c *Client, q *Queue[swPayload], n int, share bool, h Handler[swPayload]) []*Worker {
	t.Helper()
	var sw *SharedWaiter
	if share {
		sw = NewSharedWaiter(q)
	}
	workers := make([]*Worker, n)
	for i := range workers {
		opts := []WorkerOption{WithConcurrency(1), WithStalledInterval(0), WithIdlePollInterval(time.Second)}
		if share {
			opts = append(opts, WithSharedWaiter(sw))
		}
		w, err := Process(q, h, opts...)
		require.NoError(t, err)
		workers[i] = w
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, w := range workers {
			_ = w.Stop(ctx)
		}
	})
	return workers
}

// TestSharedWaiter_OneBlockingWaitPerQueue pins #153: idle single-slot
// Workers that share a SharedWaiter hold one connection in BZPOPMIN for
// the queue, however many there are. Without sharing each holds its own.
func TestSharedWaiter_OneBlockingWaitPerQueue(t *testing.T) {
	for _, tc := range []struct {
		name  string
		share bool
		want  int64
	}{
		{"shared", true, 1},
		{"not shared", false, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
			c := internalTestClient(t, prefix)
			if testSharedWaiterFor != nil && !tc.share {
				t.Skip("MKQ_TEST_SHARED_WAITER shares every Worker")
			}
			hook := &blockingHook{}
			c.rdb.AddHook(hook)
			q := Define[swPayload](c, "deliver")
			startShared(t, c, q, 4, tc.share, func(context.Context, *Job[swPayload]) (any, error) { return nil, nil })

			time.Sleep(3 * time.Second)
			assert.Equal(t, tc.want, hook.maxSeen.Load(), "BZPOPMIN connections held at once")
			if tc.share {
				// 待機の間隔は 1 秒から倍に伸びるので、3 秒で数回。共有しない
				// 4 本なら 4 倍になる。待ちに入る時刻がずれると期限ごとに撃ち
				// 分けるので、少し余裕を取る。
				assert.LessOrEqual(t, hook.calls.Load(), int64(6))
			}
		})
	}
}

// Sharing does not slow down picking up work: a job wakes one idle
// Worker at once, and a burst is spread over the Workers as the dequeue
// scripts put the marker back.
func TestSharedWaiter_WakesWorkersForNewJobs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[swPayload](c, "deliver")

	var mu sync.Mutex
	inFlight, maxInFlight := 0, 0
	done := make(chan int, 16)
	startShared(t, c, q, 4, true, func(_ context.Context, j *Job[swPayload]) (any, error) {
		mu.Lock()
		inFlight++
		maxInFlight = max(maxInFlight, inFlight)
		mu.Unlock()
		time.Sleep(300 * time.Millisecond)
		mu.Lock()
		inFlight--
		mu.Unlock()
		done <- j.Data.N
		return nil, nil
	})
	time.Sleep(1500 * time.Millisecond) // 全員がアイドルの待ちに入る

	start := time.Now()
	_, err := q.Add(ctx, swPayload{N: 0})
	require.NoError(t, err)
	select {
	case <-done:
		assert.Less(t, time.Since(start), 900*time.Millisecond, "a new job wakes a Worker at once")
	case <-time.After(5 * time.Second):
		t.Fatal("the job was not picked up")
	}

	time.Sleep(1500 * time.Millisecond)
	start = time.Now()
	for i := 1; i <= 8; i++ {
		_, err := q.Add(ctx, swPayload{N: i})
		require.NoError(t, err)
	}
	for range 8 {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the burst was not picked up")
		}
	}
	// 4 本で 300ms のジョブ 8 件なら約 0.6 秒。1 本ずつなら 2.4 秒。
	assert.Less(t, time.Since(start), 1800*time.Millisecond)
	mu.Lock()
	assert.Greater(t, maxInFlight, 1, "the burst ran on more than one Worker")
	mu.Unlock()
}

// A delayed job still runs near its due time: the Worker handed the delay
// marker waits for it (#150).
func TestSharedWaiter_DelayedJobRunsOnTime(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[swPayload](c, "deliver")
	ran := make(chan time.Time, 1)
	startShared(t, c, q, 3, true, func(context.Context, *Job[swPayload]) (any, error) {
		ran <- time.Now()
		return nil, nil
	})
	time.Sleep(time.Second)

	added := time.Now()
	_, err := q.Add(ctx, swPayload{}, WithDelay(2*time.Second))
	require.NoError(t, err)
	select {
	case at := <-ran:
		assert.GreaterOrEqual(t, at.Sub(added), 1900*time.Millisecond)
		assert.Less(t, at.Sub(added), 2900*time.Millisecond, "within a second of the due time")
	case <-time.After(15 * time.Second):
		t.Fatal("the delayed job did not run")
	}
}

// The waiter runs while a Worker uses it: stopping some Workers leaves the
// rest working, and after the last one stops it no longer waits on Redis.
func TestSharedWaiter_StopsWithTheLastWorker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	hook := &blockingHook{}
	c.rdb.AddHook(hook)
	q := Define[swPayload](c, "deliver")
	ran := make(chan struct{}, 4)
	workers := startShared(t, c, q, 2, true, func(context.Context, *Job[swPayload]) (any, error) {
		ran <- struct{}{}
		return nil, nil
	})
	sw := workers[0].cfg.sharedWaiter

	stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	require.NoError(t, workers[0].Stop(stopCtx))
	_, err := q.Add(ctx, swPayload{})
	require.NoError(t, err)
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("the remaining Worker did not pick the job up")
	}

	require.NoError(t, workers[1].Stop(stopCtx))
	sw.mu.Lock()
	assert.Nil(t, sw.gen)
	assert.Zero(t, sw.users)
	sw.mu.Unlock()
	after := hook.calls.Load()
	time.Sleep(1500 * time.Millisecond)
	assert.Equal(t, after, hook.calls.Load(), "no BZPOPMIN after the last Worker stopped")
	assert.Zero(t, hook.inFlight.Load())
}

// A marker handed to a dispatcher that stopped waiting at that moment is
// put back, so the work it signals is not left unnoticed.
func TestSharedWaiter_PutsBackAMarkerNobodyTook(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[swPayload](c, "deliver")
	sw := NewSharedWaiter(q)

	for _, ts := range []int64{0, 4102444800000} {
		mw := &markerWait{ch: make(chan markerResult, 1)}
		sw.mu.Lock()
		sw.waiting = append(sw.waiting, mw)
		sw.mu.Unlock()
		require.True(t, sw.deliver(markerResult{ts: ts, marker: true}))
		sw.leave(mw)

		member := "0"
		if ts > 0 {
			member = "1"
		}
		score, err := c.rdb.ZScore(ctx, q.keys.Marker(), member).Result()
		require.NoError(t, err, "marker %q is back", member)
		assert.EqualValues(t, ts, score)
	}

	// 渡される前に待つのをやめたなら、何も戻さない。
	require.NoError(t, c.rdb.Del(ctx, q.keys.Marker()).Err())
	mw := &markerWait{ch: make(chan markerResult, 1)}
	sw.mu.Lock()
	sw.waiting = append(sw.waiting, mw)
	sw.mu.Unlock()
	sw.leave(mw)
	n, err := c.rdb.Exists(ctx, q.keys.Marker()).Result()
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.False(t, sw.deliver(markerResult{marker: true}), "nobody is waiting")
}

func TestSharedWaiter_RejectsAnotherQueue(t *testing.T) {
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	sw := NewSharedWaiter(Define[swPayload](c, "one"))
	h := func(context.Context, *Job[swPayload]) (any, error) { return nil, nil }
	_, err := Process(Define[swPayload](c, "two"), h, WithSharedWaiter(sw))
	require.Error(t, err)
	other := internalTestClient(t, prefix)
	_, err = Process(Define[swPayload](other, "one"), h, WithSharedWaiter(sw))
	require.Error(t, err, "a SharedWaiter of another Client")
}

// Only the dispatcher that took the delay marker wakes for the deadline
// (#150), when many idle Workers share the waiter: the others keep
// waiting through it.
func TestSharedWaiter_OnlyTheDelayOwnerWakesForTheDeadline(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[swPayload](c, "deliver")
	ran := make(chan time.Time, 1)
	sw := NewSharedWaiter(q)
	for range 8 {
		w, err := Process(q, func(context.Context, *Job[swPayload]) (any, error) {
			ran <- time.Now()
			return nil, nil
		}, WithConcurrency(1), WithStalledInterval(0), WithIdlePollInterval(time.Minute), WithSharedWaiter(sw))
		require.NoError(t, err)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = w.Stop(ctx)
		})
	}
	time.Sleep(time.Second)

	const delay = 4 * time.Second
	due := time.Now().Add(delay)
	_, err := q.Add(ctx, swPayload{}, WithDelay(delay))
	require.NoError(t, err)
	time.Sleep(delay - time.Second)
	before := sw.wakes.Load()
	select {
	case at := <-ran:
		assert.Less(t, at.Sub(due), time.Second, "picked up %v after the due time", at.Sub(due))
	case <-time.After(10 * time.Second):
		t.Fatal("the delayed job did not run")
	}
	time.Sleep(time.Second)
	// 期限に起きるのは担当 1 本と、promote で置かれた "0" で起きる 1 本まで。
	// 待ち手 8 本を期限ごとに起こしていれば 8 を超える。
	assert.LessOrEqual(t, sw.wakes.Load()-before, int64(3))
}

func TestSharedWaiter_NilQueueSharesNothing(t *testing.T) {
	assert.Nil(t, NewSharedWaiter[swPayload](nil))
}

// A dispatcher whose wait has under a second left is woken at once rather
// than after a one-second BZPOPMIN, the shortest Redis can block. That
// happens to a delay owner (#150) when a marker shortly before its due
// time went to another dispatcher; awaitMarker itself never asks for less
// than a second, so the test asks the waiter directly.
func TestSharedWaiter_WakesAShortWaitAtOnce(t *testing.T) {
	t.Parallel()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	sw := NewSharedWaiter(Define[swPayload](c, "deliver"))
	sw.acquire()
	t.Cleanup(sw.release)

	start := time.Now()
	_, err := sw.wait(make(chan struct{}), 500*time.Millisecond, true)
	require.NoError(t, err)
	// 起こされた dispatcher は、期限まで 1 秒を切っていれば自分で正確に眠る。
	// 1 秒の BZPOPMIN を待ったなら 1 秒かかる。
	assert.Less(t, time.Since(start), 700*time.Millisecond)

	// 期限どおりでなくてよい待ち (アイドル) は、先に起こさない。起こすと、
	// ジョブが流れている間に空の取り出しが増える。
	start = time.Now()
	_, err = sw.wait(make(chan struct{}), 500*time.Millisecond, false)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, time.Since(start), 900*time.Millisecond)
}

// go-redis sends the BZPOPMIN timeout in whole seconds. A dispatcher
// waiting two seconds is not woken by the one-second BZPOPMIN that its
// 1.99-second remainder turns into.
func TestSharedWaiter_DoesNotWakeEarly(t *testing.T) {
	t.Parallel()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[swPayload](c, "deliver")
	sw := NewSharedWaiter(q)
	w, err := Process(q, func(context.Context, *Job[swPayload]) (any, error) { return nil, nil },
		WithConcurrency(1), WithStalledInterval(0), WithIdlePollInterval(2*time.Second), WithSharedWaiter(sw))
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = w.Stop(ctx)
	})
	time.Sleep(1500 * time.Millisecond)
	assert.Zero(t, sw.wakes.Load(), "woken before its two seconds")
	time.Sleep(time.Second)
	assert.EqualValues(t, 1, sw.wakes.Load())
}

// Each run of the loop has its own wake key, so a loop that is stopping
// cannot take or delete the signals of the next one.
func TestSharedWaiter_GenerationsUseTheirOwnWakeKey(t *testing.T) {
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	sw := NewSharedWaiter(Define[swPayload](c, "deliver"))
	sw.acquire()
	sw.mu.Lock()
	first := sw.gen.wakeKey
	sw.mu.Unlock()
	sw.release()
	sw.acquire()
	sw.mu.Lock()
	second := sw.gen.wakeKey
	sw.mu.Unlock()
	sw.release()
	assert.NotEqual(t, first, second)
}

// A delay that is not a whole number of seconds still runs on time through
// a Worker: the owner's wait is precise, so it is woken when under a second
// is left and sleeps the rest itself, instead of waiting out a one-second
// BZPOPMIN.
func TestSharedWaiter_FractionalDelayRunsOnTime(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[swPayload](c, "deliver")
	ran := make(chan time.Time, 1)
	startShared(t, c, q, 2, true, func(context.Context, *Job[swPayload]) (any, error) {
		ran <- time.Now()
		return nil, nil
	})
	time.Sleep(time.Second)

	const delay = 2500 * time.Millisecond
	due := time.Now().Add(delay)
	_, err := q.Add(ctx, swPayload{}, WithDelay(delay))
	require.NoError(t, err)
	select {
	case at := <-ran:
		assert.Less(t, at.Sub(due), 300*time.Millisecond, "picked up %v after the due time", at.Sub(due))
	case <-time.After(10 * time.Second):
		t.Fatal("the delayed job did not run")
	}
}
