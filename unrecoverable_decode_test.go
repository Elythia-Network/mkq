package mkq_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elythia-network/mkq"
)

// retryHooks records the calls to the backoff hooks a Worker consults
// before retrying a failed attempt. Both ask for a long delay, so a
// retried job parks in the delayed set where the test can see it.
type retryHooks struct {
	override atomic.Int32
	strategy atomic.Int32

	mu   sync.Mutex
	errs []error
}

func (h *retryHooks) options() []mkq.WorkerOption {
	return []mkq.WorkerOption{
		mkq.WithRetryDelayOverride(func(bc mkq.BackoffContext) (time.Duration, bool) {
			h.override.Add(1)
			h.mu.Lock()
			h.errs = append(h.errs, bc.Err)
			h.mu.Unlock()
			return 0, false
		}),
		mkq.WithBackoffStrategyFunc(func(mkq.BackoffContext) time.Duration {
			h.strategy.Add(1)
			return time.Hour
		}),
	}
}

func (h *retryHooks) seenErrs() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]error(nil), h.errs...)
}

// inZSet reports whether jobID is a member of the queue's ZSET named set.
func inZSet(ctx context.Context, rdb redis.UniversalClient, prefix, queue, set, jobID string) bool {
	_, err := rdb.ZScore(ctx, prefix+":"+queue+":"+set, jobID).Result()
	return err == nil
}

func TestUnrecoverableDecodeErrors_FailsAtOnce(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, rawData{raw: verbatimData},
		mkq.WithAttempts(3), mkq.WithBackoff(mkq.CustomBackoff()))
	require.NoError(t, err)
	setJobData(t, ctx, prefix, "deliver", job.ID, refusedData)

	var called atomic.Bool
	hooks := &retryHooks{}
	w, err := mkq.Process(queue, func(context.Context, *mkq.Job[rawData]) (any, error) {
		called.Store(true)
		return nil, nil
	}, append(hooks.options(),
		mkq.WithIdlePollInterval(20*time.Millisecond),
		mkq.WithUnrecoverableDecodeErrors())...)
	require.NoError(t, err)
	defer stopWorker(t, w)

	rdb := rawClient(t)
	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		return inZSet(ctx, rdb, prefix, "deliver", "failed", job.ID)
	})

	jobKey := prefix + ":deliver:" + job.ID
	fields, err := rdb.HMGet(ctx, jobKey, "atm", "failedReason").Result()
	require.NoError(t, err)
	assert.Equal(t, "1", fields[0], "the job must fail on its first attempt, with attempts left")
	assert.Equal(t, "mkq: rebuild job "+job.ID+": unmarshal data: "+errUnmarshalRaw.Error(), fields[1],
		"the failedReason must stay as without the option")
	assert.False(t, inZSet(ctx, rdb, prefix, "deliver", "delayed", job.ID))
	assert.False(t, called.Load(), "the handler must not run on a job that failed to decode")
	assert.Zero(t, hooks.override.Load(), "the retry delay override must not be consulted")
	assert.Zero(t, hooks.strategy.Load(), "the backoff strategy must not be consulted")
}

// A handler's own error that matches ErrJobDecode (here, the decode
// failure of another job it read) is not this job's decode failure: the
// option must leave it to the ordinary retry path.
func TestUnrecoverableDecodeErrors_HandlerErrorIsRetried(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 壊れたジョブは遅延させて、Worker が直接は取り出さないようにする。
	broken, err := queue.Add(ctx, rawData{raw: verbatimData}, mkq.WithDelay(time.Hour))
	require.NoError(t, err)
	setJobData(t, ctx, prefix, "deliver", broken.ID, refusedData)

	job, err := queue.Add(ctx, rawData{raw: verbatimData},
		mkq.WithAttempts(3), mkq.WithBackoff(mkq.CustomBackoff()))
	require.NoError(t, err)

	var calls atomic.Int32
	hooks := &retryHooks{}
	w, err := mkq.Process(queue, func(ctx context.Context, _ *mkq.Job[rawData]) (any, error) {
		calls.Add(1)
		_, _, err := queue.Get(ctx, broken.ID)
		return nil, fmt.Errorf("read related job: %w", err)
	}, append(hooks.options(),
		mkq.WithIdlePollInterval(20*time.Millisecond),
		mkq.WithUnrecoverableDecodeErrors())...)
	require.NoError(t, err)
	defer stopWorker(t, w)

	rdb := rawClient(t)
	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		return inZSet(ctx, rdb, prefix, "deliver", "delayed", job.ID)
	})

	atm, err := rdb.HGet(ctx, prefix+":deliver:"+job.ID, "atm").Result()
	require.NoError(t, err)
	assert.Equal(t, "1", atm)
	assert.False(t, inZSet(ctx, rdb, prefix, "deliver", "failed", job.ID),
		"a handler error matching ErrJobDecode must not fail the job at once")
	assert.Equal(t, int32(1), calls.Load())
	assert.Equal(t, int32(1), hooks.strategy.Load())
	errs := hooks.seenErrs()
	require.Len(t, errs, 1)
	assert.ErrorIs(t, errs[0], mkq.ErrJobDecode, "the handler's error must reach the hooks as returned")
}

// With the option set, a job that decodes and a handler's ordinary error
// behave as without it.
func TestUnrecoverableDecodeErrors_OtherJobsUnchanged(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const failing = `{"fail": true}`
	errHandler := errors.New("handler: downstream refused")
	okJob, err := queue.Add(ctx, rawData{raw: verbatimData}, mkq.WithAttempts(3))
	require.NoError(t, err)
	failJob, err := queue.Add(ctx, rawData{raw: failing},
		mkq.WithAttempts(3), mkq.WithBackoff(mkq.CustomBackoff()))
	require.NoError(t, err)

	var (
		mu   sync.Mutex
		seen []string
	)
	hooks := &retryHooks{}
	w, err := mkq.Process(queue, func(_ context.Context, job *mkq.Job[rawData]) (any, error) {
		mu.Lock()
		seen = append(seen, job.Data.raw)
		mu.Unlock()
		if job.Data.raw == failing {
			return nil, errHandler
		}
		return "ok", nil
	}, append(hooks.options(),
		mkq.WithIdlePollInterval(20*time.Millisecond),
		mkq.WithUnrecoverableDecodeErrors())...)
	require.NoError(t, err)
	defer stopWorker(t, w)

	rdb := rawClient(t)
	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		return inZSet(ctx, rdb, prefix, "deliver", "completed", okJob.ID) &&
			inZSet(ctx, rdb, prefix, "deliver", "delayed", failJob.ID)
	})

	rv, err := rdb.HGet(ctx, prefix+":deliver:"+okJob.ID, "returnvalue").Result()
	require.NoError(t, err)
	assert.Equal(t, `"ok"`, rv)
	fields, err := rdb.HMGet(ctx, prefix+":deliver:"+failJob.ID, "atm", "failedReason").Result()
	require.NoError(t, err)
	assert.Equal(t, "1", fields[0])
	assert.Equal(t, errHandler.Error(), fields[1])
	assert.False(t, inZSet(ctx, rdb, prefix, "deliver", "failed", failJob.ID))
	assert.Equal(t, int32(1), hooks.strategy.Load())
	errs := hooks.seenErrs()
	require.Len(t, errs, 1)
	assert.ErrorIs(t, errs[0], errHandler)
	assert.NotErrorIs(t, errs[0], mkq.ErrJobDecode)

	mu.Lock()
	defer mu.Unlock()
	assert.ElementsMatch(t, []string{verbatimData, failing}, seen)
}

// delayData's unmarshaler asks for the job to be put back, as one that
// fetches the body from other storage might while that storage is down.
type delayData struct{}

func (*delayData) UnmarshalJobData([]byte) error {
	return fmt.Errorf("body store unavailable: %w", mkq.Delay(time.Hour))
}

// A DelayedError from the unmarshaler wins over the option, as it wins
// over ErrUnrecoverable: the job is put back without using an attempt.
//
// オプションを外してもこのテストは通る (finalise で DelayedError の分岐が
// shouldRetry より前にあるため)。固定しているのは、decodeFailed の判定を
// DelayedError の分岐より前へ移さないこと。
func TestUnrecoverableDecodeErrors_DelayedErrorWins(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[delayData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, delayData{}, mkq.WithAttempts(3))
	require.NoError(t, err)

	var called atomic.Bool
	w, err := mkq.Process(queue, func(context.Context, *mkq.Job[delayData]) (any, error) {
		called.Store(true)
		return nil, nil
	},
		mkq.WithIdlePollInterval(20*time.Millisecond),
		mkq.WithUnrecoverableDecodeErrors())
	require.NoError(t, err)
	defer stopWorker(t, w)

	rdb := rawClient(t)
	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		return inZSet(ctx, rdb, prefix, "deliver", "delayed", job.ID)
	})

	fields, err := rdb.HMGet(ctx, prefix+":deliver:"+job.ID, "atm", "failedReason").Result()
	require.NoError(t, err)
	assert.Contains(t, []any{nil, "0"}, fields[0], "a delay must not use an attempt")
	assert.Nil(t, fields[1], "a delay is not a failure")
	assert.False(t, inZSet(ctx, rdb, prefix, "deliver", "failed", job.ID))
	assert.False(t, called.Load())
}

// panicData's unmarshaler panics, as a buggy decoder might.
type panicData struct{}

func (*panicData) UnmarshalJobData([]byte) error {
	panic("panicData: decoder bug")
}

// A panic while decoding is handled like a panic in the handler: the
// option does not cover it, so the attempt is retried.
func TestUnrecoverableDecodeErrors_PanicIsRetried(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[panicData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, panicData{},
		mkq.WithAttempts(3), mkq.WithBackoff(mkq.CustomBackoff()))
	require.NoError(t, err)

	var called atomic.Bool
	hooks := &retryHooks{}
	w, err := mkq.Process(queue, func(context.Context, *mkq.Job[panicData]) (any, error) {
		called.Store(true)
		return nil, nil
	}, append(hooks.options(),
		mkq.WithIdlePollInterval(20*time.Millisecond),
		mkq.WithUnrecoverableDecodeErrors())...)
	require.NoError(t, err)
	defer stopWorker(t, w)

	rdb := rawClient(t)
	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		return inZSet(ctx, rdb, prefix, "deliver", "delayed", job.ID) ||
			inZSet(ctx, rdb, prefix, "deliver", "failed", job.ID)
	})

	assert.True(t, inZSet(ctx, rdb, prefix, "deliver", "delayed", job.ID),
		"a panic while decoding must be retried, not failed at once")
	fields, err := rdb.HMGet(ctx, prefix+":deliver:"+job.ID, "atm", "failedReason").Result()
	require.NoError(t, err)
	assert.Equal(t, "1", fields[0])
	reason, _ := fields[1].(string)
	assert.True(t, strings.HasPrefix(reason, "panic: "), "failedReason = %q", reason)
	assert.Equal(t, int32(1), hooks.strategy.Load())
	assert.False(t, called.Load())
}

// unrecoverableData's unmarshaler wraps ErrUnrecoverable.
type unrecoverableData struct{}

func (*unrecoverableData) UnmarshalJobData([]byte) error {
	return fmt.Errorf("unknown payload version: %w", mkq.ErrUnrecoverable)
}

// Without the option, an unmarshaler error wrapping ErrUnrecoverable still
// fails the job at once, as the same error from the handler would.
func TestUnrecoverableDecodeErrors_UnmarshalerUnrecoverableWithoutOption(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[unrecoverableData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, unrecoverableData{},
		mkq.WithAttempts(3), mkq.WithBackoff(mkq.CustomBackoff()))
	require.NoError(t, err)

	hooks := &retryHooks{}
	var called atomic.Bool
	w, err := mkq.Process(queue, func(context.Context, *mkq.Job[unrecoverableData]) (any, error) {
		called.Store(true)
		return nil, nil
	}, append(hooks.options(), mkq.WithIdlePollInterval(20*time.Millisecond))...)
	require.NoError(t, err)
	defer stopWorker(t, w)

	rdb := rawClient(t)
	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		return inZSet(ctx, rdb, prefix, "deliver", "delayed", job.ID) ||
			inZSet(ctx, rdb, prefix, "deliver", "failed", job.ID)
	})

	assert.True(t, inZSet(ctx, rdb, prefix, "deliver", "failed", job.ID))
	atm, err := rdb.HGet(ctx, prefix+":deliver:"+job.ID, "atm").Result()
	require.NoError(t, err)
	assert.Equal(t, "1", atm)
	assert.Zero(t, hooks.strategy.Load())
	assert.Zero(t, hooks.override.Load())
	assert.False(t, called.Load(), "the handler must not run on a job that failed to decode")
}
