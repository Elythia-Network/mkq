package mkq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type bulkPayload struct {
	Inbox string `json:"inbox"`
}

// bulkEntries covers each add script (standard, delayed, prioritized) and
// the per-job options that end up in the job HASH.
func bulkEntries() []BulkJob[bulkPayload] {
	return []BulkJob[bulkPayload]{
		{Payload: bulkPayload{Inbox: "a"}},
		{Payload: bulkPayload{Inbox: "b"}, Opts: []AddOption{WithJobName("named"), WithAttempts(3),
			WithBackoff(BackoffStrategy{Type: "exponential", Delay: time.Second})}},
		{Payload: bulkPayload{Inbox: "c"}, Opts: []AddOption{WithDelay(time.Hour)}},
		{Payload: bulkPayload{Inbox: "d"}, Opts: []AddOption{WithPriority(5)}},
		{Payload: bulkPayload{Inbox: "e"}, Opts: []AddOption{WithLifo(true), WithKeepCompleted(10)}},
	}
}

// queueShape reads what a queue holds in Redis, leaving out the fields
// that depend on the time the job was added.
func queueShape(t *testing.T, c *Client, name string, ids []string) map[string]any {
	t.Helper()
	ctx := context.Background()
	b := c.keyPrefix + ":" + name + ":"
	shape := map[string]any{}
	wait, err := c.rdb.LRange(ctx, b+"wait", 0, -1).Result()
	require.NoError(t, err)
	shape["wait"] = wait
	delayed, err := c.rdb.ZRange(ctx, b+"delayed", 0, -1).Result()
	require.NoError(t, err)
	shape["delayed"] = delayed
	prioritized, err := c.rdb.ZRangeWithScores(ctx, b+"prioritized", 0, -1).Result()
	require.NoError(t, err)
	shape["prioritized"] = prioritized
	for _, id := range ids {
		h, err := c.rdb.HGetAll(ctx, b+id).Result()
		require.NoError(t, err)
		require.NotEmpty(t, h, "job %s", id)
		delete(h, "timestamp")
		// opts は Go の map から書くので、キーの並びは呼ぶたびに変わる
		// (Add でも同じ)。JSON として比べる。
		var opts map[string]any
		require.NoError(t, json.Unmarshal([]byte(h["opts"]), &opts))
		delete(h, "opts")
		shape["opts:"+id] = opts
		// 名前を指定しないジョブの name はキュー名になる。
		if h["name"] == name {
			h["name"] = "<queue>"
		}
		shape["job:"+id] = h
	}
	return shape
}

// TestQueue_AddBulkWritesWhatAddWrites pins #151: AddBulk writes the same
// jobs as calling Add for each entry in order.
func TestQueue_AddBulkWritesWhatAddWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)

	one := Define[bulkPayload](c, "one")
	var oneIDs []string
	for _, e := range bulkEntries() {
		j, err := one.Add(ctx, e.Payload, e.Opts...)
		require.NoError(t, err)
		oneIDs = append(oneIDs, j.ID)
	}

	bulk := Define[bulkPayload](c, "bulk")
	jobs, err := bulk.AddBulk(ctx, bulkEntries())
	require.NoError(t, err)
	require.Len(t, jobs, len(bulkEntries()))
	var bulkIDs []string
	for i, j := range jobs {
		require.NotNil(t, j)
		assert.Equal(t, bulkEntries()[i].Payload, j.Data)
		bulkIDs = append(bulkIDs, j.ID)
	}
	assert.Equal(t, oneIDs, bulkIDs)
	assert.Equal(t, "named", jobs[1].Name)
	assert.Equal(t, "bulk", jobs[0].Name)

	assert.Equal(t, queueShape(t, c, "one", oneIDs), queueShape(t, c, "bulk", bulkIDs))
}

// TestQueue_AddBulkIsOneRoundTrip pins the point of #151: the jobs go out
// in one pipeline instead of one round trip each.
func TestQueue_AddBulkIsOneRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	entries := make([]BulkJob[bulkPayload], 50)
	for i := range entries {
		entries[i] = BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: fmt.Sprint(i)}}
		// 重複除去のキーも、包んだスクリプトの中で読むので往復は増えない。
		if i%2 == 0 {
			entries[i].Opts = []AddOption{WithDeduplication(fmt.Sprint("k", i), time.Minute)}
		}
	}
	hook := &roundTripHook{}
	c.rdb.AddHook(hook)
	jobs, err := q.AddBulk(ctx, entries)
	require.NoError(t, err)
	assert.Len(t, jobs, 50)
	assert.EqualValues(t, 0, hook.single.Load(), "no command outside the pipeline")
	assert.EqualValues(t, 1, hook.pipelines.Load(), "one pipeline")

	n, err := c.rdb.LLen(ctx, q.keys.Wait()).Result()
	require.NoError(t, err)
	assert.EqualValues(t, 50, n)
}

// An invalid entry stops the whole call before anything is sent.
func TestQueue_AddBulkValidatesEveryEntryFirst(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	jobs, err := q.AddBulk(ctx, []BulkJob[bulkPayload]{
		{Payload: bulkPayload{Inbox: "ok"}},
		{Payload: bulkPayload{Inbox: "bad"}, Opts: []AddOption{WithDelay(time.Second), WithPriority(1)}},
	})
	require.ErrorIs(t, err, ErrPriorityWithDelay)
	assert.Contains(t, err.Error(), "entry 1")
	assert.Nil(t, jobs)

	n, err := c.rdb.Exists(ctx, q.keys.ID(), q.keys.Wait()).Result()
	require.NoError(t, err)
	assert.Zero(t, n, "nothing was added")

	jobs, err = q.AddBulk(ctx, nil)
	assert.NoError(t, err)
	assert.Nil(t, jobs)
}

// A deduplication hit is reported per entry, as Add reports it, and the
// other entries are added.
func TestQueue_AddBulkReportsDuplicatesPerEntry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	existing, err := q.Add(ctx, bulkPayload{Inbox: "first"}, WithDeduplication("k", time.Minute))
	require.NoError(t, err)

	jobs, err := q.AddBulk(ctx, []BulkJob[bulkPayload]{
		{Payload: bulkPayload{Inbox: "new"}},
		{Payload: bulkPayload{Inbox: "dup"}, Opts: []AddOption{WithDeduplication("k", time.Minute)}},
		{Payload: bulkPayload{Inbox: "other"}, Opts: []AddOption{WithDeduplication("other", time.Minute)}},
	})
	var be *BulkAddError
	require.ErrorAs(t, err, &be)
	require.Len(t, be.Errs, 3)
	assert.NoError(t, be.Errs[0])
	assert.ErrorIs(t, be.Errs[1], ErrDuplicateJob)
	assert.NoError(t, be.Errs[2])
	assert.ErrorIs(t, err, ErrDuplicateJob)
	require.Len(t, jobs, 3)
	assert.Equal(t, existing.ID, jobs[1].ID, "the existing job is returned for the hit")
	assert.NotEqual(t, existing.ID, jobs[2].ID)
	assert.True(t, errors.Is(err, ErrDuplicateJob))

	n, err := c.rdb.LLen(ctx, q.keys.Wait()).Result()
	require.NoError(t, err)
	assert.EqualValues(t, 3, n, "first, new and other")
}

// roundTripHook counts single commands and pipelines separately.
type roundTripHook struct {
	single    atomic.Int64
	pipelines atomic.Int64
}

func (h *roundTripHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *roundTripHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.single.Add(1)
		return next(ctx, cmd)
	}
}

func (h *roundTripHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.pipelines.Add(1)
		return next(ctx, cmds)
	}
}

// An entry that repeats a deduplication key used earlier in the same call
// is a hit: the script returns the job the earlier entry created, which
// the later entry sees because the entries run in order.
func TestQueue_AddBulkDuplicateKeyWithinTheCall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	jobs, err := q.AddBulk(ctx, []BulkJob[bulkPayload]{
		{Payload: bulkPayload{Inbox: "first"}, Opts: []AddOption{WithDeduplication("k", time.Minute)}},
		{Payload: bulkPayload{Inbox: "again"}, Opts: []AddOption{WithDeduplication("k", time.Minute)}},
	})
	var be *BulkAddError
	require.ErrorAs(t, err, &be)
	assert.True(t, be.OnlyDuplicates())
	assert.NoError(t, be.Errs[0])
	assert.ErrorIs(t, be.Errs[1], ErrDuplicateJob)
	assert.Equal(t, jobs[0].ID, jobs[1].ID)
	assert.Contains(t, be.Error(), "1 of 2 jobs were not added")
}

// A call larger than one pipeline is split, and the jobs keep their order.
func TestQueue_AddBulkSplitsLargeCalls(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	n := addBulkChunk + 1
	entries := make([]BulkJob[bulkPayload], n)
	for i := range entries {
		entries[i] = BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: fmt.Sprint(i)}}
	}
	hook := &roundTripHook{}
	c.rdb.AddHook(hook)
	jobs, err := q.AddBulk(ctx, entries)
	require.NoError(t, err)
	assert.EqualValues(t, 2, hook.pipelines.Load())
	for i, j := range jobs {
		assert.Equal(t, fmt.Sprint(i+1), j.ID)
	}
}

func TestBulkAddError_OnlyDuplicates(t *testing.T) {
	boom := errors.New("boom")
	assert.True(t, (&BulkAddError{Errs: []error{nil, ErrDuplicateJob}}).OnlyDuplicates())
	mixed := &BulkAddError{Errs: []error{ErrDuplicateJob, boom, nil}}
	assert.False(t, mixed.OnlyDuplicates())
	assert.ErrorIs(t, mixed, boom)
	assert.Equal(t, "mkq: 2 of 3 jobs were not added (first: "+ErrDuplicateJob.Error()+")", mixed.Error())
}

// A real failure is not reported as duplicates only, and the entries have
// no Job: here the context is already cancelled, so nothing is sent.
func TestQueue_AddBulkReportsFailures(t *testing.T) {
	t.Parallel()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	jobs, err := q.AddBulk(ctx, []BulkJob[bulkPayload]{
		{Payload: bulkPayload{Inbox: "a"}},
		{Payload: bulkPayload{Inbox: "b"}},
	})
	var be *BulkAddError
	require.ErrorAs(t, err, &be)
	assert.False(t, be.OnlyDuplicates())
	assert.ErrorIs(t, err, context.Canceled)
	require.Len(t, jobs, 2)
	assert.Nil(t, jobs[0])
	assert.Nil(t, jobs[1])
}
