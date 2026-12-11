package lua

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bullmqGetStateV2 is BullMQ's src/commands/getStateV2-8.lua, copied
// verbatim (MIT, see THIRD_PARTY_NOTICES.md) at the commit pinned in
// scripts/UPSTREAM.md; the lua sync verify workflow checks that it is the
// same version as the submodule. The file itself stays byte-for-byte
// BullMQ's, so this note lives here. mkq does not run it; the tests run it
// next to getJobStatus-9 to check that both answer the same.
const bullmqGetStateV2 = "testdata/bullmq/getStateV2-8.lua"

// statusKeys are the eight keys of getStateV2-8.lua, in its KEYS order.
var statusKeys = []struct {
	name string
	list bool
}{
	{"completed", false},
	{"failed", false},
	{"delayed", false},
	{"active", true},
	{"wait", true},
	{"paused", true},
	{"waiting-children", false},
	{"prioritized", false},
}

// searchedWithoutHash reports whether getJobStatus-9 looks for the ID in
// statusKeys[i] when the job HASH is missing: every set and the active
// list, but not the wait and paused lists.
func searchedWithoutHash(i int) bool {
	return statusKeys[i].name != "wait" && statusKeys[i].name != "paused"
}

// The copy under testdata is still BullMQ's script. CI's test job does not
// check the submodule out; the "lua sync verify" workflow compares the two
// files there instead.
func TestGetJobStatus_BullMQCopyIsCurrent(t *testing.T) {
	upstream, err := os.ReadFile(filepath.Join("..", "..", "third_party", "bullmq", "src", "commands", "getStateV2-8.lua"))
	if os.IsNotExist(err) {
		t.Skip("third_party/bullmq is not checked out; the lua sync verify workflow compares the copy")
	}
	require.NoError(t, err)
	copied, err := os.ReadFile(bullmqGetStateV2)
	require.NoError(t, err)
	assert.Equal(t, string(upstream), string(copied))
}

// getJobStatus-9 answers what BullMQ's getStateV2-8 answers whenever the
// job HASH exists, for every combination of keys the ID can be in, so it
// also checks the keys in BullMQ's order.
//
// Without the HASH, or with a key of another type in its place, it answers
// "dangling" when the ID is in a set or the active list, and "missing"
// otherwise, even when the ID is in the wait or paused list.
func TestGetJobStatus_MatchesBullMQGetState(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	s, err := NewScripter(ctx, rdb, nil)
	require.NoError(t, err)
	src, err := os.ReadFile(bullmqGetStateV2)
	require.NoError(t, err)
	bullmq := redis.NewScript(string(src))

	prefix := "mkqtest-getjobstatus-" + t.Name() + ":q:"
	keys := make([]string, len(statusKeys))
	for i, k := range statusKeys {
		keys[i] = prefix + k.name
	}
	const id = "7"
	jobKey := prefix + id
	cleanup := func() {
		require.NoError(t, rdb.Del(ctx, append([]string{jobKey}, keys...)...).Err())
	}
	t.Cleanup(cleanup)

	seen := map[string]bool{}
	for mask := range 1 << len(statusKeys) {
		cleanup()
		for i, k := range statusKeys {
			if mask&(1<<i) == 0 {
				continue
			}
			// 前後に別の ID を置き、LPOS が先頭だけを見ていないことも確かめる。
			if k.list {
				require.NoError(t, rdb.RPush(ctx, keys[i], "other-1", id, "other-2").Err())
			} else {
				require.NoError(t, rdb.ZAdd(ctx, keys[i], redis.Z{Score: 1, Member: "other-1"}, redis.Z{Score: 2, Member: id}).Err())
			}
		}

		wantNoHash := "missing"
		for i := range statusKeys {
			if mask&(1<<i) != 0 && searchedWithoutHash(i) {
				wantNoHash = "dangling"
			}
		}
		got, err := s.Run(ctx, GetJobStatus, append(append([]string{}, keys...), jobKey), id)
		require.NoError(t, err)
		assert.Equal(t, wantNoHash, got, "mask %08b without the HASH", mask)
		require.NoError(t, rdb.Set(ctx, jobKey, "not a hash", 0).Err())
		got, err = s.Run(ctx, GetJobStatus, append(append([]string{}, keys...), jobKey), id)
		require.NoError(t, err)
		assert.Equal(t, wantNoHash, got, "mask %08b with a string in place of the HASH", mask)
		require.NoError(t, rdb.Del(ctx, jobKey).Err())

		require.NoError(t, rdb.HSet(ctx, jobKey, "data", "{}").Err())
		want, err := bullmq.Run(ctx, rdb, keys, id).Result()
		require.NoError(t, err)
		got, err = s.Run(ctx, GetJobStatus, append(append([]string{}, keys...), jobKey), id)
		require.NoError(t, err)
		assert.Equal(t, want, got, "mask %08b", mask)
		seen[want.(string)] = true
	}
	assert.Equal(t, map[string]bool{
		"completed": true, "failed": true, "delayed": true, "prioritized": true,
		"active": true, "waiting": true, "waiting-children": true, "unknown": true,
	}, seen, "every BullMQ status came up")
}
