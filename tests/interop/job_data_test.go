//go:build interop

package interop_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elythia-network/mkq"
)

// rawInteropPayload writes and reads the BullMQ data field verbatim through
// mkq.JobDataMarshaler / mkq.JobDataUnmarshaler.
type rawInteropPayload struct {
	raw []byte
}

func (p rawInteropPayload) MarshalJobData() ([]byte, error) { return p.raw, nil }

func (p *rawInteropPayload) UnmarshalJobData(b []byte) error {
	p.raw = b
	return nil
}

// TestInterop_JobDataMarshalerBullMQProcess: data written by MarshalJobData
// is read by a BullMQ TS worker (JSON.parse) like json.Marshal output.
func TestInterop_JobDataMarshalerBullMQProcess(t *testing.T) {
	prefix := uniquePrefix(t)
	const queueName = "deliver"

	c := newClient(t, prefix)
	queue := mkq.Define[rawInteropPayload](c, queueName)
	startNodeWorker(t, prefix, queueName)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	job, err := queue.Add(ctx, rawInteropPayload{raw: []byte(`{"inbox":"https://x","body":"from-marshaler"}`)})
	require.NoError(t, err)

	rdb := rawClient(t)
	base := prefix + ":" + queueName + ":"
	waitFor(t, ctx, 50*time.Millisecond, func() bool {
		v, _ := rdb.ZScore(ctx, base+"completed", job.ID).Result()
		return v > 0
	})
	rv, err := rdb.HGet(ctx, base+job.ID, "returnvalue").Result()
	require.NoError(t, err)
	var ret struct {
		By   string         `json:"by"`
		Echo interopPayload `json:"echo"`
	}
	require.NoError(t, json.Unmarshal([]byte(rv), &ret))
	assert.Equal(t, "bullmq-ts", ret.By)
	assert.Equal(t, "https://x", ret.Echo.Inbox)
	assert.Equal(t, "from-marshaler", ret.Echo.Body)
}

// TestInterop_BullMQAddJobDataUnmarshaler: UnmarshalJobData receives the data
// field exactly as BullMQ TS wrote it (JSON.stringify).
func TestInterop_BullMQAddJobDataUnmarshaler(t *testing.T) {
	prefix := uniquePrefix(t)
	const queueName = "deliver"

	c := newClient(t, prefix)
	queue := mkq.Define[rawInteropPayload](c, queueName)

	var captured atomic.Value
	worker, err := mkq.Process(queue, func(_ context.Context, j *mkq.Job[rawInteropPayload]) (any, error) {
		captured.Store(string(j.Data.raw))
		return nil, nil
	}, mkq.WithIdlePollInterval(20*time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(func() { _ = worker.Stop(context.Background()) })

	const data = `{"inbox":"https://y","body":"from-bullmq"}`
	jobID := runNodeEnqueuer(t, prefix, queueName, data)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rdb := rawClient(t)
	base := prefix + ":" + queueName + ":"
	waitFor(t, ctx, 50*time.Millisecond, func() bool {
		v, _ := rdb.ZScore(ctx, base+"completed", jobID).Result()
		return v > 0
	})
	stored, err := rdb.HGet(ctx, base+jobID, "data").Result()
	require.NoError(t, err)
	assert.Equal(t, stored, captured.Load(), "UnmarshalJobData must see the data field as BullMQ stored it")
}
