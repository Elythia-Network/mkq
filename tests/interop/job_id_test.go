//go:build interop

package interop_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elythia-network/mkq"
)

// bullmqAddJobID adds a job with id as a custom jobId through BullMQ's
// Queue.add and reports what happened: "accepts", "refuses" (BullMQ's
// own check of the id) or "fails" (Redis rejected the add script).
func bullmqAddJobID(t *testing.T, prefix, queueName, id string) string {
	t.Helper()
	opts, err := json.Marshal(map[string]any{"jobId": id})
	require.NoError(t, err)
	cmd := exec.Command("node", "enqueuer.js")
	cmd.Dir = nodeDir(t)
	cmd.Env = append(os.Environ(),
		"INTEROP_REDIS="+redisAddr(),
		"INTEROP_PREFIX="+prefix,
		"INTEROP_QUEUE="+queueName,
		"INTEROP_OPTS="+string(opts),
	)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		require.NoError(t, err, "enqueuer.js: %s", out)
		return "accepts"
	}
	// 失敗の理由を、別の理由の失敗と取り違えないよう、文言で見分ける。
	switch {
	case bullmqRefusal.Match(out):
		return "refuses"
	case bytes.Contains(out, []byte("ReplyError")):
		return "fails"
	}
	t.Fatalf("enqueuer.js failed for %q: %s", id, out)
	return ""
}

var bullmqRefusal = regexp.MustCompile(`Custom Id cannot (be integers|contain :)|JobId cannot be '0' or start with '0:'`)

// Each row of testdata/job_ids.json says what mkq and BullMQ do with
// an id; both columns are checked against the real thing.
func TestInterop_JobIDRulesMatchBullMQ(t *testing.T) {
	prefix := uniquePrefix(t)
	c := newClient(t, prefix)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "job_ids.json"))
	require.NoError(t, err)
	var cases []struct {
		ID     string `json:"id"`
		Mkq    bool   `json:"mkq"`
		BullMQ string `json:"bullmq"`
	}
	require.NoError(t, json.Unmarshal(raw, &cases))
	require.NotEmpty(t, cases)

	for i, tc := range cases {
		// ID ごとに別のキューにし、前の ID で作ったジョブが後の結果に効かないようにする。
		assert.Equal(t, tc.BullMQ, bullmqAddJobID(t, prefix, fmt.Sprintf("bq%d", i), tc.ID), "BullMQ on %q", tc.ID)
		_, err := mkq.Define[interopPayload](c, fmt.Sprintf("mk%d", i)).Add(ctx, interopPayload{}, mkq.WithJobID(tc.ID))
		if tc.Mkq {
			assert.NoError(t, err, "mkq on %q", tc.ID)
		} else {
			assert.ErrorIs(t, err, mkq.ErrInvalidJobID, "mkq on %q", tc.ID)
		}
	}
}
