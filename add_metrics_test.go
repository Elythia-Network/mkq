package mkq_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elythia-network/mkq"
)

// addOneVia adds one job through one of the four add APIs and returns
// the status (empty for Add and AddBulk, which do not report it) and the
// error the API returned for that job.
type addOneVia func(ctx context.Context, q *mkq.Queue[testPayload], opts ...mkq.AddOption) (mkq.AddStatus, error)

var addAPIs = map[string]addOneVia{
	"Add": func(ctx context.Context, q *mkq.Queue[testPayload], opts ...mkq.AddOption) (mkq.AddStatus, error) {
		_, err := q.Add(ctx, testPayload{Body: "x"}, opts...)
		return "", err
	},
	"AddWithStatus": func(ctx context.Context, q *mkq.Queue[testPayload], opts ...mkq.AddOption) (mkq.AddStatus, error) {
		_, status, err := q.AddWithStatus(ctx, testPayload{Body: "x"}, opts...)
		return status, err
	},
	"AddBulk": func(ctx context.Context, q *mkq.Queue[testPayload], opts ...mkq.AddOption) (mkq.AddStatus, error) {
		_, err := q.AddBulk(ctx, []mkq.BulkJob[testPayload]{{Payload: testPayload{Body: "x"}, Opts: opts}})
		return "", err
	},
	"AddBulkWithStatus": func(ctx context.Context, q *mkq.Queue[testPayload], opts ...mkq.AddOption) (mkq.AddStatus, error) {
		res, err := q.AddBulkWithStatus(ctx, []mkq.BulkJob[testPayload]{{Payload: testPayload{Body: "x"}, Opts: opts}})
		if err != nil {
			return "", err
		}
		return res[0].Status, res[0].Err
	},
}

func jobsAdded(m *fakeMetrics, queue string) float64 {
	return m.counter(mkq.MetricJobsAddedTotal,
		slog.String(mkq.AttrQueue, queue),
		slog.String(mkq.AttrJobName, queue),
	)
}

// mkq_jobs_added_total counts only the jobs an add created, on every add
// API: not an existing WithJobID id, not a deduplication hit, but a job
// that replaces a stale deduplication key without a TTL (#192).
func TestMetrics_JobsAddedCountsCreatedOnly(t *testing.T) {
	for name, add := range addAPIs {
		t.Run(name, func(t *testing.T) {
			prefix := uniquePrefix(t)
			c, _, metrics, _ := newClientWithObservers(t, prefix)
			queue := mkq.Define[testPayload](c, "added")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			legacy := name == "Add" || name == "AddBulk"

			status, err := add(ctx, queue, mkq.WithJobID("fixed"))
			require.NoError(t, err)
			if !legacy {
				require.Equal(t, mkq.AddStatusCreated, status)
			}
			assert.EqualValues(t, 1, jobsAdded(metrics, "added"), "a new job")

			status, err = add(ctx, queue, mkq.WithJobID("fixed"))
			require.NoError(t, err, "an existing id is not an error")
			if !legacy {
				require.Equal(t, mkq.AddStatusExisting, status)
			}
			assert.EqualValues(t, 1, jobsAdded(metrics, "added"), "an existing id adds nothing")

			_, err = add(ctx, queue, mkq.WithDeduplication("k", time.Minute))
			require.NoError(t, err)
			assert.EqualValues(t, 2, jobsAdded(metrics, "added"), "a new job with a deduplication key")

			status, err = add(ctx, queue, mkq.WithDeduplication("k", time.Minute))
			if legacy {
				require.ErrorIs(t, err, mkq.ErrDuplicateJob)
			} else {
				require.NoError(t, err)
				require.Equal(t, mkq.AddStatusDeduplicated, status)
			}
			assert.EqualValues(t, 2, jobsAdded(metrics, "added"), "a deduplication hit adds nothing")

			// TTL の無い重複除去のキーが、消えた Job の ID を指したまま残っている
			// 状態を作る。同じ ID を WithJobID で指定すると、BullMQ はキーを
			// 捨てて Job を積み直す。
			raw := redis.NewClient(&redis.Options{Addr: testRedisAddr()})
			defer func() { _ = raw.Close() }()
			require.NoError(t, raw.Set(ctx, prefix+":added:de:stale", "same", 0).Err())

			status, err = add(ctx, queue, mkq.WithJobID("same"), mkq.WithDeduplication("stale", 0))
			if legacy {
				require.ErrorIs(t, err, mkq.ErrDuplicateJob, "Add keeps its error for a replaced stale key")
			} else {
				require.NoError(t, err)
				require.Equal(t, mkq.AddStatusCreated, status)
			}
			stored, _, err := queue.Get(ctx, "same")
			require.NoError(t, err)
			require.NotNil(t, stored)
			assert.EqualValues(t, 3, jobsAdded(metrics, "added"), "the job that replaced a stale key was added")
		})
	}
}

// Within one AddBulk call, an id repeated after the entry that created it
// is existing and is not counted again.
func TestMetrics_JobsAddedBulkRepeatedID(t *testing.T) {
	prefix := uniquePrefix(t)
	c, _, metrics, _ := newClientWithObservers(t, prefix)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entries := []mkq.BulkJob[testPayload]{
		{Opts: []mkq.AddOption{mkq.WithJobID("dup")}},
		{Opts: []mkq.AddOption{mkq.WithJobID("dup")}},
		{Opts: []mkq.AddOption{mkq.WithJobID("dup")}},
	}

	legacy := mkq.Define[testPayload](c, "bulkrepeat")
	jobs, err := legacy.AddBulk(ctx, entries)
	require.NoError(t, err)
	require.Len(t, jobs, 3)
	assert.EqualValues(t, 1, jobsAdded(metrics, "bulkrepeat"))

	withStatus := mkq.Define[testPayload](c, "bulkrepeatstatus")
	res, err := withStatus.AddBulkWithStatus(ctx, entries)
	require.NoError(t, err)
	require.Len(t, res, 3)
	assert.Equal(t, []mkq.AddStatus{mkq.AddStatusCreated, mkq.AddStatusExisting, mkq.AddStatusExisting},
		[]mkq.AddStatus{res[0].Status, res[1].Status, res[2].Status})
	assert.EqualValues(t, 1, jobsAdded(metrics, "bulkrepeatstatus"))
}
