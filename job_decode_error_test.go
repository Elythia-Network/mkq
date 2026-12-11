package mkq_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elythia-network/mkq"
)

// typeMismatchData is valid JSON that encoding/json cannot decode into
// testPayload (inbox is a string there).
const typeMismatchData = `{"inbox": 5}`

func TestJobDecodeError_MatchesSentinelAndUnwraps(t *testing.T) {
	t.Parallel()
	errApp := errors.New("app: bad payload")
	var err error = &mkq.JobDecodeError{JobID: "42", Err: errApp}
	err = fmt.Errorf("outer: %w", err)

	assert.ErrorIs(t, err, mkq.ErrJobDecode)
	assert.ErrorIs(t, err, errApp, "the decoder's error must stay reachable")
	assert.NotErrorIs(t, err, mkq.ErrJobNotFound)
	var de *mkq.JobDecodeError
	require.ErrorAs(t, err, &de)
	assert.Equal(t, "42", de.JobID)
	assert.Equal(t, "outer: unmarshal data: app: bad payload", err.Error(),
		"the text must stay as in v1.7.0")

	assert.NotErrorIs(t, errApp, mkq.ErrJobDecode, "the mark must not leak onto the wrapped error")
}

// setJobData overwrites the BullMQ `data` field of jobID behind mkq's back,
// as a producer in another language or an older payload schema would.
func setJobData(t *testing.T, ctx context.Context, prefix, queue, jobID, data string) {
	t.Helper()
	require.NoError(t, rawClient(t).HSet(ctx, prefix+":"+queue+":"+jobID, "data", data).Err())
}

func TestJobDecodeError_GetJSONTypeMismatch(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[testPayload](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, testPayload{Inbox: "x"})
	require.NoError(t, err)
	setJobData(t, ctx, prefix, "deliver", job.ID, typeMismatchData)

	_, _, err = queue.Get(ctx, job.ID)
	require.ErrorIs(t, err, mkq.ErrJobDecode)
	var de *mkq.JobDecodeError
	require.ErrorAs(t, err, &de)
	assert.Equal(t, job.ID, de.JobID)
	var te *json.UnmarshalTypeError
	require.ErrorAs(t, err, &te, "the encoding/json error must stay reachable")
	assert.Equal(t, "unmarshal data: "+te.Error(), err.Error(), "the text must stay as in v1.7.0")
}

func TestJobDecodeError_GetCustomUnmarshaler(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, rawData{raw: verbatimData})
	require.NoError(t, err)
	setJobData(t, ctx, prefix, "deliver", job.ID, refusedData)

	_, _, err = queue.Get(ctx, job.ID)
	require.ErrorIs(t, err, mkq.ErrJobDecode)
	assert.ErrorIs(t, err, errUnmarshalRaw, "the unmarshaler's sentinel must stay reachable")
}

// Failures that a retry may cure must not carry the mark.
func TestJobDecodeError_GetOtherFailuresAreUnmarked(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[testPayload](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, _, err := queue.Get(ctx, "missing")
	require.ErrorIs(t, err, mkq.ErrJobNotFound)
	assert.NotErrorIs(t, err, mkq.ErrJobDecode)

	// HASH でない値を置いて、Redis 側のエラー応答 (WRONGTYPE) を起こす。
	require.NoError(t, rawClient(t).Set(ctx, prefix+":deliver:wrongtype", "x", 0).Err())
	_, _, err = queue.Get(ctx, "wrongtype")
	require.Error(t, err)
	assert.NotErrorIs(t, err, mkq.ErrJobDecode)
	assert.NotErrorIs(t, err, mkq.ErrJobNotFound)

	canceled, cancelNow := context.WithCancel(ctx)
	cancelNow()
	_, _, err = queue.Get(canceled, "missing")
	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, mkq.ErrJobDecode)
}

// A job that fails to decode is listed in its place with Err set; the
// other jobs are listed as usual (#193).
func TestJobDecodeError_ListJobsKeepsOtherJobs(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	first, err := queue.Add(ctx, rawData{raw: verbatimData})
	require.NoError(t, err)
	bad, err := queue.Add(ctx, rawData{raw: verbatimData}, mkq.WithJobName("broken"))
	require.NoError(t, err)
	last, err := queue.Add(ctx, rawData{raw: verbatimData})
	require.NoError(t, err)
	setJobData(t, ctx, prefix, "deliver", bad.ID, refusedData)

	for _, tc := range []struct {
		name      string
		ascending bool
		want      []string
	}{
		{name: "ascending", ascending: true, want: []string{first.ID, bad.ID, last.ID}},
		{name: "descending", ascending: false, want: []string{last.ID, bad.ID, first.ID}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listed, err := queue.ListJobs(ctx, mkq.JobBucketWait, 0, -1, tc.ascending)
			require.NoError(t, err, "a job that fails to decode must not fail the whole call")

			ids := make([]string, 0, len(listed))
			for _, lj := range listed {
				require.NotNil(t, lj.Job)
				ids = append(ids, lj.Job.ID)
			}
			require.Equal(t, tc.want, ids, "every job must be listed, in order")

			for _, lj := range listed {
				require.NotNil(t, lj.State, "job %s", lj.Job.ID)
				if lj.Job.ID == bad.ID {
					continue
				}
				assert.NoError(t, lj.Err, "job %s decoded fine", lj.Job.ID)
				assert.Equal(t, verbatimData, lj.Job.Data.raw)
			}

			broken := listed[1]
			assert.Equal(t, bad.ID, broken.Job.ID)
			assert.Equal(t, "broken", broken.Job.Name, "fields other than data must be filled")
			assert.Equal(t, bad.Timestamp.UnixMilli(), broken.Job.Timestamp.UnixMilli(),
				"the timestamp must be filled")
			assert.Equal(t, rawData{}, broken.Job.Data)

			require.ErrorIs(t, broken.Err, mkq.ErrJobDecode)
			assert.ErrorIs(t, broken.Err, errUnmarshalRaw, "the unmarshaler's sentinel must stay reachable")
			var de *mkq.JobDecodeError
			require.ErrorAs(t, broken.Err, &de)
			assert.Equal(t, bad.ID, de.JobID)
			assert.Equal(t, "mkq: buildJob "+bad.ID+": unmarshal data: "+errUnmarshalRaw.Error(), broken.Err.Error(),
				"the text must stay as ListJobs returned it in v1.7.0")
			// 壊れた Job も queue に繋がっていて、Log などの操作で調べたり
			// 印を付けたりできる。
			require.NoError(t, broken.Job.Log(ctx, "inspected "+tc.name),
				"a job that failed to decode must still be attached to the queue")
		})
	}
}

// encoding/json fills what it can before reporting a type mismatch; the
// listed job must not carry that half-decoded value.
func TestJobDecodeError_ListJobsJSONTypeMismatch(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[testPayload](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	good, err := queue.Add(ctx, testPayload{Inbox: "x", Body: "y"})
	require.NoError(t, err)
	bad, err := queue.Add(ctx, testPayload{Inbox: "x"})
	require.NoError(t, err)
	// body は先に読まれて埋まり、その後の inbox で型違いになる。
	setJobData(t, ctx, prefix, "deliver", bad.ID, `{"body": "partial", "inbox": 5}`)

	listed, err := queue.ListJobs(ctx, mkq.JobBucketWait, 0, -1, true)
	require.NoError(t, err)
	require.Len(t, listed, 2)

	assert.Equal(t, good.ID, listed[0].Job.ID)
	assert.NoError(t, listed[0].Err)
	assert.Equal(t, testPayload{Inbox: "x", Body: "y"}, listed[0].Job.Data)

	broken := listed[1]
	assert.Equal(t, bad.ID, broken.Job.ID)
	assert.NotNil(t, broken.State)
	assert.Equal(t, testPayload{}, broken.Job.Data, "a half-decoded payload must not be listed")
	require.ErrorIs(t, broken.Err, mkq.ErrJobDecode)
	var te *json.UnmarshalTypeError
	require.ErrorAs(t, broken.Err, &te, "the encoding/json error must stay reachable")
	var de *mkq.JobDecodeError
	require.ErrorAs(t, broken.Err, &de)
	assert.Equal(t, bad.ID, de.JobID)
}

// The state of a job that fails to decode is filled as for any other job.
func TestJobDecodeError_ListJobsFillsState(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[testPayload](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bad, err := queue.Add(ctx, testPayload{Inbox: "x"})
	require.NoError(t, err)
	setJobData(t, ctx, prefix, "deliver", bad.ID, typeMismatchData)
	// failed へ動いた後の状態を、Redis に直接書いて作る。
	rdb := rawClient(t)
	jobKey := prefix + ":deliver:" + bad.ID
	require.NoError(t, rdb.HSet(ctx, jobKey, "failedReason", "boom", "finishedOn", "1700000000000", "atm", "3").Err())
	require.NoError(t, rdb.LRem(ctx, prefix+":deliver:wait", 0, bad.ID).Err())
	require.NoError(t, rdb.ZAdd(ctx, prefix+":deliver:failed", redis.Z{Score: 1700000000000, Member: bad.ID}).Err())

	listed, err := queue.ListJobs(ctx, mkq.JobBucketFailed, 0, -1, true)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.ErrorIs(t, listed[0].Err, mkq.ErrJobDecode)
	assert.Equal(t, 3, listed[0].Job.AttemptsMade, "the counters must be filled")
	require.NotNil(t, listed[0].State)
	assert.Equal(t, "boom", listed[0].State.FailedReason)
	assert.Equal(t, int64(1700000000000), listed[0].State.FinishedOn.UnixMilli())
}

// A Redis error still fails the whole call; only decode failures are
// reported per job.
func TestJobDecodeError_ListJobsRedisErrorFailsCall(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[testPayload](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := queue.Add(ctx, testPayload{Inbox: "x"})
	require.NoError(t, err)
	// HASH でない値を指す id を wait に混ぜ、HGETALL を WRONGTYPE で落とす。
	// このエラーは fetchJobs の pipeline の Exec の段で返る (固定しているのは
	// この段)。Exec の検査を外しても、コマンドごとの cmd.Result() の検査が
	// 同じエラーを拾って返すので、このテストが落ちるのは両方を外したときだけ。
	rdb := rawClient(t)
	require.NoError(t, rdb.Set(ctx, prefix+":deliver:wrongtype", "x", 0).Err())
	require.NoError(t, rdb.LPush(ctx, prefix+":deliver:wait", "wrongtype").Err())

	listed, err := queue.ListJobs(ctx, mkq.JobBucketWait, 0, -1, true)
	require.Error(t, err)
	assert.Nil(t, listed)
	assert.NotErrorIs(t, err, mkq.ErrJobDecode)
}

// Without WithUnrecoverableDecodeErrors the worker treats a decode failure
// as an ordinary failed attempt; the error it hands to the retry hooks
// carries the mark.
func TestJobDecodeError_Worker(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, rawData{raw: verbatimData}, mkq.WithAttempts(2))
	require.NoError(t, err)
	setJobData(t, ctx, prefix, "deliver", job.ID, refusedData)

	var (
		mu      sync.Mutex
		seenErr error
		called  bool
	)
	w, err := mkq.Process(queue, func(context.Context, *mkq.Job[rawData]) (any, error) {
		mu.Lock()
		called = true
		mu.Unlock()
		return nil, nil
	},
		mkq.WithIdlePollInterval(20*time.Millisecond),
		mkq.WithRetryDelayOverride(func(bc mkq.BackoffContext) (time.Duration, bool) {
			mu.Lock()
			if seenErr == nil {
				seenErr = bc.Err
			}
			mu.Unlock()
			return time.Hour, true
		}))
	require.NoError(t, err)
	defer stopWorker(t, w)

	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return seenErr != nil
	})

	// オプションなしでは、普通の失敗として再試行に回る (#194 でも既定は変えない)。
	// failedReason は delayed へ移すときに書かれるので、それを待ってから読む。
	rdb := rawClient(t)
	jobKey := prefix + ":deliver:" + job.ID
	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		_, err := rdb.ZScore(ctx, prefix+":deliver:delayed", job.ID).Result()
		return err == nil
	})
	reason, err := rdb.HGet(ctx, jobKey, "failedReason").Result()
	require.NoError(t, err)
	assert.Equal(t, "mkq: rebuild job "+job.ID+": unmarshal data: "+errUnmarshalRaw.Error(), reason,
		"the failedReason stored in Redis must stay as in v1.7.0")

	mu.Lock()
	defer mu.Unlock()
	assert.False(t, called, "the handler must not run on a job that failed to decode")
	assert.ErrorIs(t, seenErr, mkq.ErrJobDecode)
	assert.ErrorIs(t, seenErr, errUnmarshalRaw)
	var de *mkq.JobDecodeError
	require.ErrorAs(t, seenErr, &de)
	assert.Equal(t, job.ID, de.JobID)
	// この文字列がそのまま failedReason として Redis に残る。
	assert.Equal(t, "mkq: rebuild job "+job.ID+": unmarshal data: "+errUnmarshalRaw.Error(), seenErr.Error(),
		"the failedReason text must stay as in v1.7.0")
}
