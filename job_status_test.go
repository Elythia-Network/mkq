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

// statusFixture puts one job in each status the lookup can report and
// returns the job ID for each status case.
func statusFixture(t *testing.T, ctx context.Context, c *Client, q *Queue[bulkPayload]) map[string]string {
	t.Helper()
	ids := map[string]string{}
	add := func(name string, opts ...AddOption) string {
		t.Helper()
		// ID をキューの名前 (completed など) と同じにすると、ジョブの HASH の
		// キーがキューのキーと重なるので、接頭辞を付ける。
		j, err := q.Add(ctx, bulkPayload{Inbox: name}, append([]AddOption{WithJobID("job-" + name)}, opts...)...)
		require.NoError(t, err)
		ids[name] = j.ID
		return j.ID
	}

	// active / completed / failed は Worker に運ばせる。active は handler の
	// 中で止めておき、テストの最後に放す。
	release := make(chan struct{})
	started := make(chan string, 4)
	w, err := Process(q, func(_ context.Context, j *Job[bulkPayload]) (any, error) {
		switch j.Data.Inbox {
		case "active":
			started <- j.ID
			<-release
			return nil, nil
		case "failed":
			return nil, errors.New("boom")
		default:
			return "ok", nil
		}
	}, WithIdlePollInterval(10*time.Millisecond), WithConcurrency(4))
	require.NoError(t, err)
	var once sync.Once
	t.Cleanup(func() {
		once.Do(func() { close(release) })
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = w.Stop(sctx)
	})

	completed := add("completed")
	failed := add("failed")
	add("active")
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("the active job never started")
	}
	for _, z := range []struct{ key, id string }{{q.keys.Completed(), completed}, {q.keys.Failed(), failed}} {
		require.Eventually(t, func() bool {
			return c.rdb.ZScore(ctx, z.key, z.id).Err() == nil
		}, 5*time.Second, 10*time.Millisecond, "job %s never finished", z.id)
	}
	// Worker が残りを取らないよう、キューを止める。BullMQ 6 の pause は
	// ジョブを wait に残すので、以降に足すジョブは waiting のまま。
	// active のジョブは handler の中で止まったまま active に残る。
	require.NoError(t, q.Pause(ctx))

	add("delayed", WithDelay(time.Hour))
	add("prioritized", WithPriority(5))
	add("waiting-children-hash")

	// 待機中のジョブ (キューは止まっているが、wait にいる)。
	add("waiting")

	// BullMQ 5 の pause が残した paused リストにいるジョブ。
	legacy := add("legacy-paused")
	require.NoError(t, c.rdb.LRem(ctx, q.keys.Wait(), 0, legacy).Err())
	require.NoError(t, c.rdb.RPush(ctx, q.keys.Paused(), legacy).Err())

	// flow の親 (mkq は作らないので、BullMQ が置く形を手で作る)。
	wc := ids["waiting-children-hash"]
	require.NoError(t, c.rdb.LRem(ctx, q.keys.Wait(), 0, wc).Err())
	require.NoError(t, c.rdb.ZAdd(ctx, q.keys.WaitingChildren(), redis.Z{Score: 0, Member: wc}).Err())
	ids["waiting-children"] = wc
	delete(ids, "waiting-children-hash")

	// HASH はあるが、どのキューにもいない。
	inNoList := add("unknown")
	require.NoError(t, c.rdb.LRem(ctx, q.keys.Wait(), 0, inNoList).Err())

	// HASH が無い: 作られていない / 消された / ID だけが wait に残った。
	ids["missing"] = "never-added"
	removed := add("removed")
	require.NoError(t, q.RemoveJob(ctx, removed))
	ids["missing-removed"] = removed
	delete(ids, "removed")
	require.NoError(t, c.rdb.LPush(ctx, q.keys.Wait(), "left-in-wait").Err())
	ids["missing-left-in-wait"] = "left-in-wait"

	// HASH だけが消え、ID が delayed に残った (部分的なデータの喪失)。
	lost := add("dangling", WithDelay(time.Hour))
	require.NoError(t, c.rdb.Del(ctx, q.keys.Job(lost)).Err())

	// ID がキューの HASH 以外のキーと重なる。どれも実在するキーで、
	// EXISTS では unknown になっていた。
	for name, key := range map[string]string{
		"missing-wait-key": "wait",
		"missing-id-key":   "id",
		"missing-lock-key": ids["active"] + ":lock",
	} {
		n, err := c.rdb.Exists(ctx, q.keys.Job(key)).Result()
		require.NoError(t, err)
		require.EqualValues(t, 1, n, "%s must exist for the case to mean anything", q.keys.Job(key))
		ids[name] = key
	}

	return ids
}

var wantStatus = map[string]JobStatus{
	"waiting":              JobStatusWaiting,
	"legacy-paused":        JobStatusWaiting,
	"active":               JobStatusActive,
	"delayed":              JobStatusDelayed,
	"prioritized":          JobStatusPrioritized,
	"completed":            JobStatusCompleted,
	"failed":               JobStatusFailed,
	"waiting-children":     JobStatusWaitingChildren,
	"unknown":              JobStatusUnknown,
	"missing":              JobStatusMissing,
	"missing-removed":      JobStatusMissing,
	"missing-left-in-wait": JobStatusMissing,
	"missing-wait-key":     JobStatusMissing,
	"missing-id-key":       JobStatusMissing,
	"missing-lock-key":     JobStatusMissing,
	"dangling":             JobStatusDangling,
}

// GetJobStatus and GetJobStatuses report the list or set each job is in.
func TestQueue_GetJobStatusEachStatus(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")
	ids := statusFixture(t, ctx, c, q)
	require.Len(t, ids, len(wantStatus), "the fixture covers every case")

	var names, order []string
	for name := range wantStatus {
		names = append(names, name)
	}
	for _, name := range names {
		got, err := q.GetJobStatus(ctx, ids[name])
		require.NoError(t, err, name)
		assert.Equal(t, wantStatus[name], got, name)
		order = append(order, ids[name])
	}

	// 入力と同じ順・同じ長さ。同じ ID を 2 回渡せば 2 回答える。
	order = append(order, ids["completed"], ids["missing"], ids["waiting"])
	names = append(names, "completed", "missing", "waiting")
	got, err := q.GetJobStatuses(ctx, order)
	require.NoError(t, err)
	require.Len(t, got, len(order))
	for i, name := range names {
		assert.Equal(t, wantStatus[name], got[i], "entry %d (%s)", i, name)
	}
}

// A paused queue keeps its jobs in wait, so they stay waiting.
func TestQueue_GetJobStatusWhilePaused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	j, err := q.Add(ctx, bulkPayload{})
	require.NoError(t, err)
	require.NoError(t, q.Pause(ctx))
	got, err := q.GetJobStatus(ctx, j.ID)
	require.NoError(t, err)
	assert.Equal(t, JobStatusWaiting, got)
}

// More IDs than one pipeline holds are split into pipelines of
// getJobStatusChunk, and every status lands at its ID's index.
func TestQueue_GetJobStatusesSplitsLargeCalls(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	n := 2*getJobStatusChunk + getJobStatusChunk/2
	ids := make([]string, n)
	want := make([]JobStatus, n)
	var entries []BulkJob[bulkPayload]
	for i := range ids {
		ids[i] = fmt.Sprintf("j%d", i)
		switch i % 3 {
		case 0:
			entries = append(entries, BulkJob[bulkPayload]{Opts: []AddOption{WithJobID(ids[i])}})
			want[i] = JobStatusWaiting
		case 1:
			entries = append(entries, BulkJob[bulkPayload]{Opts: []AddOption{WithJobID(ids[i]), WithDelay(time.Hour)}})
			want[i] = JobStatusDelayed
		default:
			want[i] = JobStatusMissing
		}
	}
	_, err := q.AddBulk(ctx, entries)
	require.NoError(t, err)

	hook := &pipelineSizeHook{}
	c.rdb.AddHook(hook)
	got, err := q.GetJobStatuses(ctx, ids)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, []int{getJobStatusChunk, getJobStatusChunk, getJobStatusChunk / 2}, hook.sizes())
	hook.mu.Lock()
	assert.Equal(t, []bool{true, true, true}, hook.noRetry,
		"go-redis must not resend a pipeline of heavy lookups on a read timeout")
	hook.mu.Unlock()
	assert.EqualValues(t, 0, hook.single, "no command outside the pipelines")
}

func TestQueue_GetJobStatusesEmpty(t *testing.T) {
	t.Parallel()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	hook := &pipelineSizeHook{}
	c.rdb.AddHook(hook)
	for _, in := range [][]string{nil, {}} {
		got, err := q.GetJobStatuses(context.Background(), in)
		require.NoError(t, err)
		assert.Empty(t, got)
	}
	assert.Empty(t, hook.sizes(), "nothing is sent")
}

// An empty ID is rejected before anything is sent.
func TestQueue_GetJobStatusRejectsEmptyID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	hook := &pipelineSizeHook{}
	c.rdb.AddHook(hook)
	_, err := q.GetJobStatus(ctx, "")
	require.Error(t, err)
	got, err := q.GetJobStatuses(ctx, []string{"1", ""})
	require.ErrorContains(t, err, "entry 1")
	assert.Nil(t, got)
	assert.Empty(t, hook.sizes(), "nothing is sent")
	assert.EqualValues(t, 0, hook.single, "nothing is sent")
}

func TestQueue_GetJobStatusCancelledContext(t *testing.T) {
	t.Parallel()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := q.GetJobStatus(ctx, "1")
	assert.ErrorIs(t, err, context.Canceled)
	got, err := q.GetJobStatuses(ctx, []string{"1", "2"})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, got)
}

func TestParseJobStatus(t *testing.T) {
	t.Parallel()
	for _, s := range []JobStatus{
		JobStatusWaiting, JobStatusActive, JobStatusDelayed, JobStatusPrioritized,
		JobStatusCompleted, JobStatusFailed, JobStatusWaitingChildren,
		JobStatusMissing, JobStatusDangling, JobStatusUnknown,
	} {
		got, err := parseJobStatus(string(s))
		require.NoError(t, err)
		assert.Equal(t, s, got)
		got, err = parseJobStatus([]byte(s))
		require.NoError(t, err)
		assert.Equal(t, s, got)
	}
	for _, bad := range []any{"paused", "", int64(1), nil} {
		_, err := parseJobStatus(bad)
		assert.Error(t, err, "%v", bad)
	}
}

// pipelineSizeHook records the size of each pipeline that runs a script,
// and counts single commands.
type pipelineSizeHook struct {
	mu      sync.Mutex
	got     []int
	noRetry []bool // whether go-redis is told not to resend the pipeline
	single  int64
}

func (h *pipelineSizeHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *pipelineSizeHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		h.single++
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (h *pipelineSizeHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		// 新しい接続の初期化 (HELLO など) も pipeline として通るので数えない。
		for _, c := range cmds {
			if c.Name() == "evalsha" {
				h.mu.Lock()
				h.got = append(h.got, len(cmds))
				h.noRetry = append(h.noRetry, cmds[0].NoRetry())
				h.mu.Unlock()
				break
			}
		}
		return next(ctx, cmds)
	}
}

func (h *pipelineSizeHook) sizes() []int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]int(nil), h.got...)
}
