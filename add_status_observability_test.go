package mkq_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/elythia-network/mkq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The add span carries the status, and jobs_added_total counts as it did
// before the status APIs: an existing id is counted, a deduplication hit
// is not (#192 changes the former).
func TestObservability_AddStatus(t *testing.T) {
	prefix := uniquePrefix(t)
	c, _, metrics, tracer := newClientWithObservers(t, prefix)
	queue := mkq.Define[testPayload](c, "addstatus")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, want := range []mkq.AddStatus{mkq.AddStatusCreated, mkq.AddStatusExisting} {
		_, status, err := queue.AddWithStatus(ctx, testPayload{}, mkq.WithJobID("fixed"))
		require.NoError(t, err)
		require.Equal(t, want, status)
	}
	for _, want := range []mkq.AddStatus{mkq.AddStatusCreated, mkq.AddStatusDeduplicated} {
		_, status, err := queue.AddWithStatus(ctx, testPayload{}, mkq.WithDeduplication("k", time.Minute))
		require.NoError(t, err)
		require.Equal(t, want, status)
	}

	assert.EqualValues(t, 3, metrics.counter(mkq.MetricJobsAddedTotal,
		slog.String(mkq.AttrQueue, "addstatus"),
		slog.String(mkq.AttrJobName, "addstatus"),
	))
	spans := tracer.snapshot()
	require.Len(t, spans, 4)
	for i, want := range []string{"created", "existing", "created", "deduplicated"} {
		v, ok := spans[i].attr(mkq.AttrAddStatus)
		assert.True(t, ok)
		assert.Equal(t, want, v, "span %d", i)
		assert.NoError(t, spans[i].err, "span %d", i)
	}
	hit, _ := spans[3].attr("mkq.dedup.hit")
	assert.Equal(t, "true", hit)
}

// The add_bulk span is an error for a failed entry or an invalid call,
// not for deduplication hits only.
func TestObservability_AddBulkSpanError(t *testing.T) {
	prefix := uniquePrefix(t)
	c, _, _, tracer := newClientWithObservers(t, prefix)
	queue := mkq.Define[testPayload](c, "addbulkspan")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dup := []mkq.BulkJob[testPayload]{
		{Opts: []mkq.AddOption{mkq.WithDeduplication("k", time.Minute)}},
		{Opts: []mkq.AddOption{mkq.WithDeduplication("k", time.Minute)}},
	}
	_, err := queue.AddBulk(ctx, dup)
	require.ErrorIs(t, err, mkq.ErrDuplicateJob)

	cancelled, stop := context.WithCancel(ctx)
	stop()
	_, err = queue.AddBulkWithStatus(cancelled, []mkq.BulkJob[testPayload]{{}, {Opts: dup[0].Opts}})
	require.NoError(t, err)

	_, err = queue.AddBulk(ctx, []mkq.BulkJob[testPayload]{{Opts: []mkq.AddOption{mkq.WithJobName("")}}})
	require.Error(t, err)

	spans := tracer.snapshot()
	require.Len(t, spans, 3)
	for _, sp := range spans {
		assert.Equal(t, mkq.SpanQueueAddBulk, sp.name)
	}
	assert.NoError(t, spans[0].err, "deduplication hits only")
	var be *mkq.BulkAddError
	require.ErrorAs(t, spans[1].err, &be, "a failed entry")
	assert.False(t, be.OnlyDuplicates())
	assert.ErrorIs(t, spans[1].err, context.Canceled)
	assert.Error(t, spans[2].err, "an invalid entry")
}
