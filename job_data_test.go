package mkq_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elythia-network/mkq"
)

// rawData writes and reads the BullMQ data field verbatim through the
// JobDataMarshaler / JobDataUnmarshaler pair. It has no exported fields, so
// json.Marshal would write {} and json.Unmarshal would leave raw empty:
// every assertion on raw tells the interface path from the encoding/json one.
type rawData struct {
	raw string
}

var (
	errMarshalRaw   = errors.New("rawData: refused to marshal")
	errUnmarshalRaw = errors.New("rawData: refused to unmarshal")
)

const (
	// 空白を含めておく。json.Marshal / json.Unmarshal を通ると詰められるので、
	// そのまま届いたかどうかがバイト列で分かる。
	verbatimData = `{"inbox": "https://remote.example/inbox",  "n": 1}`
	refusedData  = `"refuse"`
)

func (d rawData) MarshalJobData() ([]byte, error) {
	if d.raw == refusedData {
		return nil, errMarshalRaw
	}
	return []byte(d.raw), nil
}

func (d *rawData) UnmarshalJobData(b []byte) error {
	if string(b) == refusedData {
		return errUnmarshalRaw
	}
	d.raw = string(b)
	return nil
}

// ptrData implements JobDataMarshaler with a pointer receiver only.
type ptrData struct {
	raw string
}

func (d *ptrData) MarshalJobData() ([]byte, error) { return []byte(d.raw), nil }

func TestJobData_AddStoresMarshalerOutputVerbatim(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, rawData{raw: verbatimData})
	require.NoError(t, err)

	got, err := rawClient(t).HGet(ctx, prefix+":deliver:"+job.ID, "data").Result()
	require.NoError(t, err)
	assert.Equal(t, verbatimData, got, "data must be the MarshalJobData output, not json.Marshal's")
}

func TestJobData_PointerReceiverMarshaler(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[ptrData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, ptrData{raw: verbatimData})
	require.NoError(t, err)

	got, err := rawClient(t).HGet(ctx, prefix+":deliver:"+job.ID, "data").Result()
	require.NoError(t, err)
	assert.Equal(t, verbatimData, got)
}

func TestJobData_MarshalErrorAbortsAdd(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := queue.Add(ctx, rawData{raw: refusedData})
	require.ErrorIs(t, err, errMarshalRaw)

	n, err := rawClient(t).LLen(ctx, prefix+":deliver:wait").Result()
	require.NoError(t, err)
	assert.Zero(t, n, "a failed MarshalJobData must not reach Redis")
}

func TestJobData_GetAndListPassRawData(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, rawData{raw: verbatimData})
	require.NoError(t, err)

	got, _, err := queue.Get(ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, verbatimData, got.Data.raw)

	listed, err := queue.ListJobs(ctx, mkq.JobBucketWait, 0, -1, true)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Equal(t, verbatimData, listed[0].Job.Data.raw)
}

func TestJobData_UnmarshalErrorFailsGet(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, rawData{raw: verbatimData})
	require.NoError(t, err)
	require.NoError(t, rawClient(t).HSet(ctx, prefix+":deliver:"+job.ID, "data", refusedData).Err())

	_, _, err = queue.Get(ctx, job.ID)
	require.ErrorIs(t, err, errUnmarshalRaw)
}

// TestJobData_WorkerUpdateAndSchedule covers the remaining writers
// (UpdateJobData, UpsertScheduleEvery) and the worker dispatch reader.
func TestJobData_WorkerUpdateAndSchedule(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "deliver")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, rawData{raw: `{"first": 1}`})
	require.NoError(t, err)
	require.NoError(t, queue.UpdateJobData(ctx, job.ID, rawData{raw: verbatimData}))
	got, err := rawClient(t).HGet(ctx, prefix+":deliver:"+job.ID, "data").Result()
	require.NoError(t, err)
	require.Equal(t, verbatimData, got, "UpdateJobData must store the MarshalJobData output")

	const scheduled = `{"scheduled":  true}`
	require.NoError(t, queue.UpsertScheduleEvery(ctx, "ticker", 200*time.Millisecond, rawData{raw: scheduled}))

	var (
		mu   sync.Mutex
		seen = map[string]bool{}
	)
	w, err := mkq.Process(queue, func(_ context.Context, j *mkq.Job[rawData]) (any, error) {
		mu.Lock()
		seen[j.Data.raw] = true
		mu.Unlock()
		return nil, nil
	}, mkq.WithIdlePollInterval(20*time.Millisecond))
	require.NoError(t, err)
	defer stopWorker(t, w)

	waitFor(t, ctx, 20*time.Millisecond, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return seen[verbatimData] && seen[scheduled]
	})
}

// TestJobData_PointerPayloadType covers Define[*P]: the methods of *P are
// detected for a pointer T too, and a nil pointer is written and read back as
// JSON null without calling them (as encoding/json does).
func TestJobData_PointerPayloadType(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[*rawData](c, "deliver")
	rdb := rawClient(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, &rawData{raw: verbatimData})
	require.NoError(t, err)
	stored, err := rdb.HGet(ctx, prefix+":deliver:"+job.ID, "data").Result()
	require.NoError(t, err)
	assert.Equal(t, verbatimData, stored, "MarshalJobData of *P must be used for a pointer T")
	got, _, err := queue.Get(ctx, job.ID)
	require.NoError(t, err)
	require.NotNil(t, got.Data, "the element is allocated before UnmarshalJobData")
	assert.Equal(t, verbatimData, got.Data.raw)

	nilJob, err := queue.Add(ctx, nil)
	require.NoError(t, err)
	stored, err = rdb.HGet(ctx, prefix+":deliver:"+nilJob.ID, "data").Result()
	require.NoError(t, err)
	assert.Equal(t, "null", stored)
	gotNil, _, err := queue.Get(ctx, nilJob.ID)
	require.NoError(t, err)
	assert.Nil(t, gotNil.Data, "null leaves a pointer T nil")

	// ポインタの receiver だけを持つ型でも同じ。
	ptrQueue := mkq.Define[*ptrData](c, "ptr")
	ptrJob, err := ptrQueue.Add(ctx, &ptrData{raw: verbatimData})
	require.NoError(t, err)
	stored, err = rdb.HGet(ctx, prefix+":ptr:"+ptrJob.ID, "data").Result()
	require.NoError(t, err)
	assert.Equal(t, verbatimData, stored)
}

// TestJobData_ScheduleTemplatesStoreMarshalerOutput pins both schedule
// writers: the scheduler HASH keeps the MarshalJobData output as its data.
func TestJobData_ScheduleTemplatesStoreMarshalerOutput(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[rawData](c, "tick")
	rdb := rawClient(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, queue.UpsertSchedulePattern(ctx, "pattern", "0 0 1 1 *", rawData{raw: verbatimData}))
	require.NoError(t, queue.UpsertScheduleEvery(ctx, "every", time.Hour, rawData{raw: verbatimData}))
	for _, id := range []string{"pattern", "every"} {
		got, err := rdb.HGet(ctx, prefix+":tick:repeat:"+id, "data").Result()
		require.NoError(t, err, id)
		assert.Equal(t, verbatimData, got, "%s: the template data must be the MarshalJobData output", id)
	}
}

// TestJobData_PointerNullIsJSONWhitespaceOnly pins that only JSON whitespace
// around null leaves a pointer T nil: other Unicode spaces are not JSON
// whitespace, so the data goes to UnmarshalJobData like any other value.
func TestJobData_PointerNullIsJSONWhitespaceOnly(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	queue := mkq.Define[*rawData](c, "deliver")
	rdb := rawClient(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for data, wantNil := range map[string]bool{
		" \t\r\nnull \n": true,
		"\u00a0null":     false,
	} {
		job, err := queue.Add(ctx, &rawData{raw: verbatimData})
		require.NoError(t, err)
		require.NoError(t, rdb.HSet(ctx, prefix+":deliver:"+job.ID, "data", data).Err())
		got, _, err := queue.Get(ctx, job.ID)
		require.NoError(t, err)
		if wantNil {
			assert.Nil(t, got.Data, "%q", data)
		} else if assert.NotNil(t, got.Data, "%q", data) {
			assert.Equal(t, data, got.Data.raw)
		}
	}
}
