package mkq_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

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

func TestJobDecodeError_ListJobs(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := queue.Add(ctx, rawData{raw: verbatimData})
	require.NoError(t, err)
	bad, err := queue.Add(ctx, rawData{raw: verbatimData})
	require.NoError(t, err)
	setJobData(t, ctx, prefix, "deliver", bad.ID, refusedData)

	_, err = queue.ListJobs(ctx, mkq.JobBucketWait, 0, -1, true)
	require.ErrorIs(t, err, mkq.ErrJobDecode)
	assert.ErrorIs(t, err, errUnmarshalRaw)
	var de *mkq.JobDecodeError
	require.ErrorAs(t, err, &de)
	assert.Equal(t, bad.ID, de.JobID, "the error must name the job that failed to decode")
	assert.Equal(t, "mkq: buildJob "+bad.ID+": unmarshal data: "+errUnmarshalRaw.Error(), err.Error(),
		"the text must stay as in v1.7.0")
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
