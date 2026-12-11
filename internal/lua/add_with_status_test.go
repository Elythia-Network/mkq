package lua

import (
	"context"
	"fmt"
	"io/fs"
	"testing"
	"testing/fstest"
	"time"

	"github.com/elythia-network/mkq/internal/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The template reports existing only when the body returned the WithJobID
// id it checked. BullMQ's add scripts always do, so this runs the real
// template around a stand-in body that returns another id.
func TestAddWithStatusTemplate_ExistingNeedsTheCheckedID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rdb := testRedis(t)

	tmpl, err := fs.ReadFile(scriptsFS, "scripts/mkq/addWithStatus.lua")
	require.NoError(t, err)
	fsys := fstest.MapFS{
		"scripts/mkq/addWithStatus.lua": &fstest.MapFile{Data: tmpl},
		"scripts/otherID.lua":           &fstest.MapFile{Data: []byte(`return "other"`)},
		"scripts/sameID.lua":            &fstest.MapFile{Data: []byte(`return "Y"`)},
	}

	prefix := fmt.Sprintf("mkqtest-lua-%s-%d:q:", t.Name(), time.Now().UnixNano())
	t.Cleanup(func() { _ = rdb.Del(context.Background(), prefix+"Y").Err() })
	require.NoError(t, rdb.HSet(ctx, prefix+"Y", "data", "{}").Err())
	args, err := proto.EncodeAddArgs(proto.AddArgs{Prefix: prefix, CustomID: "Y", Name: "n", Timestamp: 1})
	require.NoError(t, err)

	for body, want := range map[ScriptName]string{"otherID": "created", "sameID": "existing"} {
		src, err := preprocessWrapped(fsys, wrappedScript{template: "mkq/addWithStatus", body: body})
		require.NoError(t, err)
		res, err := rdb.Eval(ctx, src, []string{prefix + "x"}, args, "{}", nil).Result()
		require.NoError(t, err)
		arr, ok := res.([]any)
		require.True(t, ok, "%T", res)
		assert.Equal(t, want, arr[0], "body %s", body)
	}
}
