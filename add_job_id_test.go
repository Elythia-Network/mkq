package mkq_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elythia-network/mkq"
)

// An id WithJobID refuses fails every add path before anything reaches
// Redis.
func TestQueue_AddRefusesInvalidJobID(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	q := mkq.Define[testPayload](c, "deliver")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rdb := rawClient(t)
	// Define はキューの meta などを書くので、追加の前後で比べる。
	before, err := rdb.Keys(ctx, prefix+":*").Result()
	require.NoError(t, err)

	for i, id := range []string{"42", "evil:meta", "0:a:b", "meta", "dn:user:42", "repeat:k:1700000000000", "mkq:wake:x"} {
		_, err := q.Add(ctx, testPayload{}, mkq.WithJobID(id))
		require.ErrorIs(t, err, mkq.ErrInvalidJobID, "Add %q", id)

		_, status, err := q.AddWithStatus(ctx, testPayload{}, mkq.WithJobID(id))
		require.ErrorIs(t, err, mkq.ErrInvalidJobID, "AddWithStatus %q", id)
		assert.Equal(t, mkq.AddStatusFailed, status, "AddWithStatus %q", id)

		// 検査は全 entry を送る前に行うので、前の正しい entry も積まれない。
		entries := []mkq.BulkJob[testPayload]{{Opts: []mkq.AddOption{mkq.WithJobID(fmt.Sprintf("ok%d", i))}}, {Opts: []mkq.AddOption{mkq.WithJobID(id)}}}
		_, err = q.AddBulk(ctx, entries)
		require.ErrorIs(t, err, mkq.ErrInvalidJobID, "AddBulk %q", id)
		_, err = q.AddBulkWithStatus(ctx, entries)
		require.ErrorIs(t, err, mkq.ErrInvalidJobID, "AddBulkWithStatus %q", id)
	}

	after, err := rdb.Keys(ctx, prefix+":*").Result()
	require.NoError(t, err)
	assert.ElementsMatch(t, before, after, "a refused id must not write anything")
}

// The three-segment form and an id that only looks like an integer
// still add a job.
func TestQueue_AddAcceptsThreeSegmentJobID(t *testing.T) {
	t.Parallel()
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	q := mkq.Define[testPayload](c, "deliver")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, id := range []string{"a:b:c", "042"} {
		job, err := q.Add(ctx, testPayload{}, mkq.WithJobID(id))
		require.NoError(t, err, "Add %q", id)
		assert.Equal(t, id, job.ID)
		got, _, err := q.Get(ctx, id)
		require.NoError(t, err, "Get %q", id)
		assert.Equal(t, id, got.ID)
	}
}
