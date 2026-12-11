package mkq

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elythia-network/mkq/internal/lua"
	"github.com/elythia-network/mkq/internal/proto"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func statusTestRedisAddr() string {
	if addr := os.Getenv("MKQ_TEST_REDIS_ADDR"); addr != "" {
		return addr
	}
	return "127.0.0.1:6379"
}

// scriptOpts are options that send a job through each BullMQ add script.
var scriptOpts = map[string][]AddOption{
	"standard":    nil,
	"delayed":     {WithDelay(time.Hour)},
	"prioritized": {WithPriority(3)},
}

// Each add script reports a new job as created and a second add with the
// same WithJobID id as existing, without touching the stored job.
func TestQueue_AddWithStatusTellsExistingFromCreated(t *testing.T) {
	t.Parallel()
	for name, opts := range scriptOpts {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
			c := internalTestClient(t, prefix)
			q := Define[bulkPayload](c, "deliver")

			first, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "stored"}, append(opts, WithJobID("delivery-1-2"))...)
			require.NoError(t, err)
			assert.Equal(t, AddStatusCreated, status)
			assert.Equal(t, "delivery-1-2", first.ID)

			again, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "other"}, append(opts, WithJobID("delivery-1-2"))...)
			require.NoError(t, err)
			assert.Equal(t, AddStatusExisting, status)
			require.NotNil(t, again)
			assert.Equal(t, "delivery-1-2", again.ID)
			assert.Equal(t, bulkPayload{Inbox: "other"}, again.Data, "Job.Data is the caller's payload")

			stored, _, err := q.Get(ctx, "delivery-1-2")
			require.NoError(t, err)
			assert.Equal(t, bulkPayload{Inbox: "stored"}, stored.Data, "the stored job is kept")

			// Add keeps its contract: an existing id is not an error.
			legacy, err := q.Add(ctx, bulkPayload{Inbox: "third"}, append(opts, WithJobID("delivery-1-2"))...)
			require.NoError(t, err)
			assert.Equal(t, "delivery-1-2", legacy.ID)
		})
	}
}

// A deduplication hit is deduplicated, with the existing job's id and no
// error; Add still reports it as ErrDuplicateJob.
func TestQueue_AddWithStatusReportsDeduplication(t *testing.T) {
	t.Parallel()
	for name, opts := range scriptOpts {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
			c := internalTestClient(t, prefix)
			q := Define[bulkPayload](c, "deliver")

			first, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"}, append(opts, WithDeduplication("k", time.Minute))...)
			require.NoError(t, err)
			assert.Equal(t, AddStatusCreated, status)

			hit, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "b"}, append(opts, WithDeduplication("k", time.Minute))...)
			require.NoError(t, err)
			assert.Equal(t, AddStatusDeduplicated, status)
			assert.Equal(t, first.ID, hit.ID)

			legacy, err := q.Add(ctx, bulkPayload{Inbox: "c"}, append(opts, WithDeduplication("k", time.Minute))...)
			require.ErrorIs(t, err, ErrDuplicateJob)
			assert.Equal(t, first.ID, legacy.ID)

			other, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "d"}, append(opts, WithDeduplication("other", time.Minute))...)
			require.NoError(t, err)
			assert.Equal(t, AddStatusCreated, status)
			assert.NotEqual(t, first.ID, other.ID)
		})
	}
}

// The deduplication key can outlive its job. With a TTL, BullMQ still
// returns the vanished job's id and adds nothing: deduplicated. Without a
// TTL, BullMQ drops the stale key and adds the job: created, also when
// WithJobID names the id the stale key held.
func TestQueue_AddWithStatusStaleDeduplicationKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	require.NoError(t, c.rdb.Set(ctx, q.keys.Dedup("ttl"), "gone", time.Minute).Err())
	job, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"}, WithDeduplication("ttl", time.Minute))
	require.NoError(t, err)
	assert.Equal(t, AddStatusDeduplicated, status)
	assert.Equal(t, "gone", job.ID)

	require.NoError(t, c.rdb.Set(ctx, q.keys.Dedup("stale"), "same", 0).Err())
	job, status, err = q.AddWithStatus(ctx, bulkPayload{Inbox: "b"}, WithJobID("same"), WithDeduplication("stale", 0))
	require.NoError(t, err)
	assert.Equal(t, AddStatusCreated, status)
	assert.Equal(t, "same", job.ID)
	stored, _, err := q.Get(ctx, "same")
	require.NoError(t, err)
	assert.Equal(t, bulkPayload{Inbox: "b"}, stored.Data)
}

// The status scripts write what BullMQ's add scripts write.
func TestQueue_AddWithStatusWritesWhatBullMQWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)

	entries := append(bulkEntries(),
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "id"}, Opts: []AddOption{WithJobID("fixed")}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "id again"}, Opts: []AddOption{WithJobID("fixed")}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "dd"}, Opts: []AddOption{WithJobID("fixed-d"), WithDelay(time.Hour)}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "dd again"}, Opts: []AddOption{WithJobID("fixed-d"), WithDelay(time.Hour)}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "pp"}, Opts: []AddOption{WithJobID("fixed-p"), WithPriority(2)}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "pp again"}, Opts: []AddOption{WithJobID("fixed-p"), WithPriority(2)}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "k"}, Opts: []AddOption{WithDeduplication("k", time.Minute)}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "k again"}, Opts: []AddOption{WithDeduplication("k", time.Minute)}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "n"}, Opts: []AddOption{WithDeduplication("n", 0), WithDelay(time.Hour)}},
		BulkJob[bulkPayload]{Payload: bulkPayload{Inbox: "n again"}, Opts: []AddOption{WithDeduplication("n", 0), WithDelay(time.Hour)}},
	)

	raw := Define[bulkPayload](c, "raw")
	var rawIDs []string
	for _, e := range entries {
		pa, err := raw.prepareAdd(e.Payload, e.Opts)
		require.NoError(t, err)
		require.NotEqual(t, pa.script, pa.call.Name)
		res, err := c.scripts.Run(ctx, pa.script, pa.call.Keys, pa.call.Args...)
		require.NoError(t, err)
		rawIDs = append(rawIDs, res.(string))
	}

	wrapped := Define[bulkPayload](c, "wrapped")
	var wrappedIDs []string
	for _, e := range entries {
		j, _, err := wrapped.AddWithStatus(ctx, e.Payload, e.Opts...)
		require.NoError(t, err)
		wrappedIDs = append(wrappedIDs, j.ID)
	}
	require.Equal(t, rawIDs, wrappedIDs)

	assert.Equal(t, queueWire(t, c, "raw", rawIDs), queueWire(t, c, "wrapped", wrappedIDs))
}

// queueWire is queueShape plus the keys queueShape leaves out: the id
// counter, the deduplication keys and the events stream.
func queueWire(t *testing.T, c *Client, name string, ids []string) map[string]any {
	t.Helper()
	ctx := context.Background()
	b := c.keyPrefix + ":" + name + ":"
	shape := queueShape(t, c, name, uniqueIDs(ids))
	id, err := c.rdb.Get(ctx, b+"id").Result()
	require.NoError(t, err)
	shape["id"] = id
	for _, k := range []string{"k", "n"} {
		v, err := c.rdb.Get(ctx, b+"de:"+k).Result()
		require.NoError(t, err)
		shape["de:"+k] = v
		// TTL は書いた時刻から減っていくので、有無と大まかな値で比べる。
		ttl, err := c.rdb.PTTL(ctx, b+"de:"+k).Result()
		require.NoError(t, err)
		switch {
		case ttl < 0:
			shape["de:"+k+":ttl"] = ttl.String()
		case ttl > 0 && ttl <= time.Minute:
			shape["de:"+k+":ttl"] = "within 1m"
		default:
			shape["de:"+k+":ttl"] = ttl.String()
		}
	}
	meta, err := c.rdb.HGetAll(ctx, b+"meta").Result()
	require.NoError(t, err)
	require.NotEmpty(t, meta)
	shape["meta"] = meta
	marker, err := c.rdb.ZRangeWithScores(ctx, b+"marker", 0, -1).Result()
	require.NoError(t, err)
	var markers []string
	for _, m := range marker {
		// 遅延の marker の score は次に起きる時刻なので、0 かどうかだけ見る。
		markers = append(markers, fmt.Sprintf("%v:%v", m.Member, m.Score == 0))
	}
	require.NotEmpty(t, markers)
	shape["marker"] = markers
	events, err := c.rdb.XRange(ctx, b+"events", "-", "+").Result()
	require.NoError(t, err)
	var fields []map[string]any
	for _, e := range events {
		// delayed の delay は追加した時刻から決まり、name は名前を指定しない
		// ジョブならキュー名になる (queueShape と同じ扱い)。
		delete(e.Values, "delay")
		if e.Values["name"] == name {
			e.Values["name"] = "<queue>"
		}
		fields = append(fields, e.Values)
	}
	require.NotEmpty(t, fields)
	shape["events"] = fields
	return shape
}

func uniqueIDs(ids []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// AddBulkWithStatus reports each entry, including an id or a
// deduplication key repeated within the call, on every add script.
func TestQueue_AddBulkWithStatusReportsEachEntry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	_, err := q.Add(ctx, bulkPayload{Inbox: "before"}, WithJobID("before"))
	require.NoError(t, err)

	entries := []BulkJob[bulkPayload]{
		{Payload: bulkPayload{Inbox: "new"}},
		{Payload: bulkPayload{Inbox: "before again"}, Opts: []AddOption{WithJobID("before")}},
		{Payload: bulkPayload{Inbox: "x"}, Opts: []AddOption{WithJobID("x")}},
		{Payload: bulkPayload{Inbox: "x again"}, Opts: []AddOption{WithJobID("x")}},
		{Payload: bulkPayload{Inbox: "d"}, Opts: []AddOption{WithJobID("d"), WithDelay(time.Hour)}},
		{Payload: bulkPayload{Inbox: "d again"}, Opts: []AddOption{WithJobID("d"), WithDelay(time.Hour)}},
		{Payload: bulkPayload{Inbox: "p"}, Opts: []AddOption{WithJobID("p"), WithPriority(1)}},
		{Payload: bulkPayload{Inbox: "p again"}, Opts: []AddOption{WithJobID("p"), WithPriority(1)}},
		{Payload: bulkPayload{Inbox: "k"}, Opts: []AddOption{WithDeduplication("k", time.Minute)}},
		{Payload: bulkPayload{Inbox: "k again"}, Opts: []AddOption{WithDeduplication("k", time.Minute)}},
	}
	want := []AddStatus{
		AddStatusCreated, AddStatusExisting,
		AddStatusCreated, AddStatusExisting,
		AddStatusCreated, AddStatusExisting,
		AddStatusCreated, AddStatusExisting,
		AddStatusCreated, AddStatusDeduplicated,
	}
	results, err := q.AddBulkWithStatus(ctx, entries)
	require.NoError(t, err)
	require.Len(t, results, len(entries))
	for i, r := range results {
		assert.Equal(t, want[i], r.Status, "entry %d", i)
		assert.NoError(t, r.Err, "entry %d", i)
		require.NotNil(t, r.Job, "entry %d", i)
		assert.Equal(t, entries[i].Payload, r.Job.Data, "entry %d", i)
	}
	assert.Equal(t, "before", results[1].Job.ID)
	assert.Equal(t, results[8].Job.ID, results[9].Job.ID)

	// AddBulk keeps its contract: an existing id is added, a deduplication
	// hit is ErrDuplicateJob.
	jobs, err := q.AddBulk(ctx, entries[1:4])
	require.NoError(t, err)
	assert.Equal(t, []string{"before", "x", "x"}, []string{jobs[0].ID, jobs[1].ID, jobs[2].ID})
	jobs, err = q.AddBulk(ctx, entries[8:9])
	var be *BulkAddError
	require.ErrorAs(t, err, &be)
	assert.True(t, be.OnlyDuplicates())
	assert.Equal(t, results[8].Job.ID, jobs[0].ID)

	results, err = q.AddBulkWithStatus(ctx, nil)
	assert.NoError(t, err)
	assert.Nil(t, results)
}

// An invalid entry fails the call before anything is sent.
func TestQueue_AddBulkWithStatusValidatesFirst(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	results, err := q.AddBulkWithStatus(ctx, []BulkJob[bulkPayload]{
		{Payload: bulkPayload{Inbox: "ok"}},
		{Payload: bulkPayload{Inbox: "bad"}, Opts: []AddOption{WithJobName("")}},
	})
	require.Error(t, err)
	assert.Nil(t, results)
	n, err := c.rdb.Exists(ctx, q.keys.ID()).Result()
	require.NoError(t, err)
	assert.Zero(t, n)

	_, status, err := q.AddWithStatus(ctx, bulkPayload{}, WithJobName(""))
	require.Error(t, err)
	assert.Equal(t, AddStatusFailed, status)
}

// An error raised while the script runs leaves its earlier writes:
// unknown, not failed. With the marker key of the wrong type, the
// standard script stores the job and pushes it to wait before its ZADD
// on the marker fails.
func TestQueue_AddWithStatusErrorInScriptIsUnknown(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")
	require.NoError(t, c.rdb.Set(ctx, q.keys.Marker(), "x", 0).Err())

	job, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"})
	assert.Nil(t, job)
	assert.Equal(t, AddStatusUnknown, status)
	assert.ErrorIs(t, err, ErrAddOutcomeUnknown)
	var rerr redis.Error
	require.ErrorAs(t, err, &rerr)
	assert.Contains(t, rerr.Error(), "WRONGTYPE")

	results, err := q.AddBulkWithStatus(ctx, []BulkJob[bulkPayload]{{Payload: bulkPayload{Inbox: "b"}}})
	require.NoError(t, err)
	assert.Equal(t, AddStatusUnknown, results[0].Status)
	assert.ErrorIs(t, results[0].Err, ErrAddOutcomeUnknown)
	assert.Nil(t, results[0].Job)

	wait, err := c.rdb.LRange(ctx, q.keys.Wait(), 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, []string{"2", "1"}, wait, "both jobs were queued despite the error")
	stored, _, err := q.Get(ctx, "1")
	require.NoError(t, err)
	assert.Equal(t, bulkPayload{Inbox: "a"}, stored.Data)
}

// An error reply given before the script runs (here NOPERM: the user may
// not call EVALSHA) is failed, and nothing was written.
func TestQueue_AddWithStatusRefusedIsFailed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	check := internalTestClient(t, prefix)

	user := fmt.Sprintf("mkqtest-noeval-%d", time.Now().UnixNano())
	if err := check.rdb.Do(ctx, "ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-evalsha", "-eval").Err(); err != nil {
		// ACL を使えない環境 (Redis 6 未満、権限が無いなど)。CI の redis:7 では走る。
		t.Skipf("ACL SETUSER is not available: %v", err)
	}
	t.Cleanup(func() { _ = check.rdb.Do(context.Background(), "ACL", "DELUSER", user).Err() })

	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c, err := NewClient(cctx, Config{
		Redis:     redis.UniversalOptions{Addrs: []string{statusTestRedisAddr()}, Username: user, Password: "pw"},
		KeyPrefix: prefix,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	q := Define[bulkPayload](c, "deliver")

	job, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"})
	assert.Nil(t, job)
	assert.Equal(t, AddStatusFailed, status)
	var rerr redis.Error
	require.ErrorAs(t, err, &rerr)
	assert.Contains(t, rerr.Error(), "NOPERM")
	assert.NotErrorIs(t, err, ErrAddOutcomeUnknown)

	results, err := q.AddBulkWithStatus(ctx, []BulkJob[bulkPayload]{{Payload: bulkPayload{Inbox: "b"}}})
	require.NoError(t, err)
	assert.Equal(t, AddStatusFailed, results[0].Status)
	assert.ErrorAs(t, results[0].Err, &rerr)
	assert.Nil(t, results[0].Job)

	n, err := check.rdb.Exists(ctx, q.keys.ID(), q.keys.Wait()).Result()
	require.NoError(t, err)
	assert.Zero(t, n, "nothing was written")
}

// replyServer answers every command with the error reply it is given, so
// that go-redis parses the reply into the error type it would get from
// Redis (proto.parseTypedRedisError).
func replyServer(t *testing.T, reply string) *redis.Client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					// RESP の配列 (*N、続いて $len と中身が N 組) を 1 つ読み捨てる。
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					n, _ := strconv.Atoi(strings.TrimSpace(line[1:]))
					for range 2 * n {
						if _, err := r.ReadString('\n'); err != nil {
							return
						}
					}
					if _, err := conn.Write([]byte("-" + reply + "\r\n")); err != nil {
						return
					}
				}
			}()
		}
	}()
	// HELLO や CLIENT SETINFO を送らせず、最初のコマンドを EVALSHA にする。
	// MaxRetries: -1 で、LOADING などを go-redis に送り直させない。
	rdb := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), Protocol: 2, DisableIdentity: true, MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// Only error replies known to come before a script runs are failed;
// every other error reply is unknown, with or without Redis's in-script
// marker. The in-script replies are as captured from redis:7.4 and
// redis:6.2 (EVAL of the same scripts); the others are the replies those
// servers, cluster nodes or proxies give, parsed by go-redis.
func TestAddFailureStatusFromErrorReplies(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		reply string
		want  AddStatus
	}{
		// 走る前の拒否 (Failed)。
		{"NOSCRIPT No matching script. Please use EVAL.", AddStatusFailed},
		{"NOPERM User u has no permissions to run the 'evalsha' command", AddStatusFailed},
		{"NOPERM this user has no permissions to run the 'evalsha' command or its subcommand", AddStatusFailed},
		{"BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.", AddStatusFailed},
		{"LOADING Redis is loading the dataset in memory", AddStatusFailed},
		{"MOVED 3999 127.0.0.1:6381", AddStatusFailed},
		{"ASK 3999 127.0.0.1:6381", AddStatusFailed},
		{"TRYAGAIN Multiple keys request during rehashing of slot", AddStatusFailed},
		{"CLUSTERDOWN The cluster is down", AddStatusFailed},
		{"MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.", AddStatusFailed},
		{"CROSSSLOT Keys in request don't hash to the same slot", AddStatusFailed},
		{"NOAUTH Authentication required.", AddStatusFailed},
		{"WRONGPASS invalid username-password pair or user is disabled.", AddStatusFailed},
		{"ERR max number of clients reached", AddStatusFailed},
		{"ERR DB index is out of range", AddStatusFailed},
		// スクリプトの中で起きたエラー (印あり、Unknown)。Redis 7.4 と 6.2 の実際の応答。
		{"WRONGTYPE Operation against a key holding the wrong kind of value script: cd96d716ab60cd099459e7adcb4f7f91366c70d0, on @user_script:1.", AddStatusUnknown},
		{"ERR user_script:1: attempt to index local 't' (a nil value) script: 8a168f767e029c17e797bfba7f6372859975d27b, on @user_script:1.", AddStatusUnknown},
		{"OOM command not allowed when used memory > 'maxmemory'. script: b95342632280dac18c0b847e83ea702519c4acf9, on @user_script:1.", AddStatusUnknown},
		{"ERR Error running script (call to f_cd96d716ab60cd099459e7adcb4f7f91366c70d0): @user_script:1: WRONGTYPE Operation against a key holding the wrong kind of value", AddStatusUnknown},
		{"ERR Error running script (call to f_b95342632280dac18c0b847e83ea702519c4acf9): @user_script:1: @user_script: 1: -OOM command not allowed when used memory > 'maxmemory'.", AddStatusUnknown},
		// 一覧の接頭辞でも、印があれば走った後。
		// (NOSCRIPT は go-redis が ErrNoScript に置き換えるので、ここでは BUSY と
		// NOPERM で見る。)
		{"BUSY x script: 0000000000000000000000000000000000000000, on @user_script:1.", AddStatusUnknown},
		{"NOPERM x script: 0000000000000000000000000000000000000000, on @user_script:1.", AddStatusUnknown},
		// 印が無くても、走る前と確定できないものは Unknown。
		{"ERR Connection timed out", AddStatusUnknown},
		{"ERR Error running script (call to f_b95342632280dac18c0b847e83ea702519c4acf9): not enough memory", AddStatusUnknown},
		{"ERR upstream connect error or disconnect/reset before headers", AddStatusUnknown},
		{"ERR Error compiling script (new function): user_script:1: unexpected symbol near '+'", AddStatusUnknown},
		{"OOM command not allowed when used memory > 'maxmemory'.", AddStatusUnknown},
		// 合成の入力: 包んだスクリプトは shebang が無いので、replica では本体の
		// 書き込みで印付きの READONLY になる。印の無い READONLY は proxy などの
		// 応答でしかありえず、走ったかは分からない。
		{"READONLY You can't write against a read only replica.", AddStatusUnknown},
		{"MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk.", AddStatusUnknown},
		{"NOREPLICAS Not enough good replicas to write.", AddStatusUnknown},
	} {
		t.Run(tc.reply, func(t *testing.T) {
			t.Parallel()
			err := replyServer(t, tc.reply).EvalSha(context.Background(), "0000000000000000000000000000000000000000", nil).Err()
			var rerr redis.Error
			require.ErrorAs(t, err, &rerr)
			require.Equal(t, tc.reply, err.Error())
			assert.Equal(t, tc.want, addFailureStatus(fmt.Errorf("mkq: x: %w", err)))
		})
	}
}

// WithJobID names an existing job while the deduplication key points at
// another job: the id check comes first, so the result is that job,
// existing.
func TestQueue_AddWithStatusExistingIDWinsOverDeduplication(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	x, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "x"}, WithJobID("X"), WithDeduplication("k", time.Minute))
	require.NoError(t, err)
	require.Equal(t, AddStatusCreated, status)
	_, status, err = q.AddWithStatus(ctx, bulkPayload{Inbox: "y"}, WithJobID("Y"))
	require.NoError(t, err)
	require.Equal(t, AddStatusCreated, status)

	job, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "again"}, WithJobID("Y"), WithDeduplication("k", time.Minute))
	require.NoError(t, err)
	assert.Equal(t, AddStatusExisting, status)
	assert.Equal(t, "Y", job.ID)
	assert.NotEqual(t, x.ID, job.ID)

	legacy, err := q.Add(ctx, bulkPayload{Inbox: "again"}, WithJobID("Y"), WithDeduplication("k", time.Minute))
	require.NoError(t, err, "the dedup key holds X, not Y: not a hit")
	assert.Equal(t, "Y", legacy.ID)
}

// A ctx that is done before sending is failed: nothing was sent.
func TestQueue_AddWithStatusCancelledBeforeSendIsFailed(t *testing.T) {
	t.Parallel()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"})
	assert.Equal(t, AddStatusFailed, status)
	assert.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, ErrAddOutcomeUnknown)

	results, err := q.AddBulkWithStatus(ctx, []BulkJob[bulkPayload]{{Payload: bulkPayload{Inbox: "a"}}, {Payload: bulkPayload{Inbox: "b"}}})
	require.NoError(t, err)
	for _, r := range results {
		assert.Equal(t, AddStatusFailed, r.Status)
		assert.ErrorIs(t, r.Err, context.Canceled)
		assert.Nil(t, r.Job)
	}

	_, err = q.Add(ctx, bulkPayload{Inbox: "a"})
	assert.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, ErrAddOutcomeUnknown, "Add does not wrap with the status sentinel")
}

// lossyEvalConn loses the reply of every EVALSHA after it was written:
// Redis ran the script, and the client cannot tell.
type lossyEvalConn struct {
	net.Conn
	wroteEval atomic.Bool
}

func (c *lossyEvalConn) Write(b []byte) (int, error) {
	if bytes.Contains(bytes.ToLower(b), []byte("evalsha")) {
		c.wroteEval.Store(true)
	}
	return c.Conn.Write(b)
}

func (c *lossyEvalConn) Read(b []byte) (int, error) {
	if c.wroteEval.Load() {
		_ = c.Close()
		return 0, &net.OpError{Op: "read", Net: "tcp", Err: errors.New("reset")}
	}
	return c.Conn.Read(b)
}

func lossyTestClient(t *testing.T, prefix string) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := NewClient(ctx, Config{
		Redis: redis.UniversalOptions{
			Addrs: []string{statusTestRedisAddr()},
			Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
				var d net.Dialer
				conn, err := d.DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return &lossyEvalConn{Conn: conn}, nil
			},
		},
		KeyPrefix: prefix,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// A lost reply is unknown, matches ErrAddOutcomeUnknown and the transport
// error, and is not sent again: the job was added exactly once.
func TestQueue_AddWithStatusLostReplyIsUnknown(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	check := internalTestClient(t, prefix)
	c := lossyTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	job, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"})
	assert.Nil(t, job)
	assert.Equal(t, AddStatusUnknown, status)
	assert.ErrorIs(t, err, ErrAddOutcomeUnknown)
	var opErr *net.OpError
	assert.ErrorAs(t, err, &opErr)

	results, err := q.AddBulkWithStatus(ctx, []BulkJob[bulkPayload]{{Payload: bulkPayload{Inbox: "b"}}, {Payload: bulkPayload{Inbox: "c"}}})
	require.NoError(t, err)
	for _, r := range results {
		assert.Equal(t, AddStatusUnknown, r.Status)
		assert.ErrorIs(t, r.Err, ErrAddOutcomeUnknown)
		assert.ErrorAs(t, r.Err, &opErr)
		assert.Nil(t, r.Job)
	}

	// Redis が走らせ終えたかは別の接続からは順序が保証されないので、3 件に
	// なるまでは待つ。3 件を超えたら (送り直した) すぐに落とす。
	var over atomic.Int64
	require.Eventually(t, func() bool {
		n, err := check.rdb.LLen(ctx, q.keys.Wait()).Result()
		if err != nil {
			return false
		}
		if n > 3 {
			over.Store(n)
			return true
		}
		return n == 3
	}, 5*time.Second, 10*time.Millisecond)
	require.Zero(t, over.Load(), "each job ran once: Redis added it and nothing was resent")
	n, err := check.rdb.LLen(ctx, q.keys.Wait()).Result()
	require.NoError(t, err)
	assert.EqualValues(t, 3, n)
}

// A request that could not be sent at all is failed.
func TestQueue_AddWithStatusNotSentIsFailed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := internalTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")

	// スクリプトは読み込み済みのまま、送る側の接続だけを dial できなくする。
	orig := c.rdb
	var dials atomic.Int64
	unreachable := redis.NewClient(&redis.Options{
		Addr:          statusTestRedisAddr(),
		DialerRetries: 1,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused")}
		},
	})
	t.Cleanup(func() { _ = unreachable.Close() })
	c.rdb = unreachable
	t.Cleanup(func() { c.rdb = orig })

	_, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"})
	assert.Equal(t, AddStatusFailed, status)
	assert.NotErrorIs(t, err, ErrAddOutcomeUnknown)
	assert.True(t, lua.NotRun(err))

	results, err := q.AddBulkWithStatus(ctx, []BulkJob[bulkPayload]{{Payload: bulkPayload{Inbox: "b"}}})
	require.NoError(t, err)
	assert.Equal(t, AddStatusFailed, results[0].Status)
	assert.NotErrorIs(t, results[0].Err, ErrAddOutcomeUnknown)
	assert.Nil(t, results[0].Job)
	assert.Positive(t, dials.Load())

	n, err := orig.LLen(ctx, q.keys.Wait()).Result()
	require.NoError(t, err)
	assert.Zero(t, n)
}

// A connection whose setup fails (AUTH or SELECT) sends nothing: failed.
func TestQueue_AddWithStatusConnectionSetupFailureIsFailed(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string]*redis.Options{
		"select": {Addr: statusTestRedisAddr(), DB: 999},
		"auth":   {Addr: statusTestRedisAddr(), Username: "mkqtest-no-such-user", Password: "x"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
			c := internalTestClient(t, prefix)
			q := Define[bulkPayload](c, "deliver")

			// スクリプトは読み込み済みのまま、送る側の接続だけを初期化で失敗させる。
			orig := c.rdb
			broken := redis.NewClient(opts)
			t.Cleanup(func() { _ = broken.Close() })
			c.rdb = broken
			t.Cleanup(func() { c.rdb = orig })

			_, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"})
			assert.Equal(t, AddStatusFailed, status, "%v", err)
			assert.NotErrorIs(t, err, ErrAddOutcomeUnknown)
			results, err := q.AddBulkWithStatus(ctx, []BulkJob[bulkPayload]{{Payload: bulkPayload{Inbox: "b"}}})
			require.NoError(t, err)
			assert.Equal(t, AddStatusFailed, results[0].Status, "%v", results[0].Err)

			n, err := orig.Exists(ctx, q.keys.ID(), q.keys.Wait()).Result()
			require.NoError(t, err)
			assert.Zero(t, n)
		})
	}
}

// A closed client sends nothing: failed.
func TestQueue_AddWithStatusClosedClientIsFailed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
	c := lossyTestClient(t, prefix)
	q := Define[bulkPayload](c, "deliver")
	require.NoError(t, c.Close())

	_, status, err := q.AddWithStatus(ctx, bulkPayload{Inbox: "a"})
	assert.Equal(t, AddStatusFailed, status)
	assert.ErrorIs(t, err, redis.ErrClosed)
	results, err := q.AddBulkWithStatus(ctx, []BulkJob[bulkPayload]{{Payload: bulkPayload{Inbox: "b"}}})
	require.NoError(t, err)
	assert.Equal(t, AddStatusFailed, results[0].Status)
	assert.ErrorIs(t, results[0].Err, redis.ErrClosed)
}

// A BullMQ error code (here -5, a missing parent) is "error" in the
// status script's reply and failed, on every add script. The public API
// cannot set a parent, so the script is called with its arguments.
func TestQueue_AddStatusScriptReportsErrorCodes(t *testing.T) {
	t.Parallel()
	for name, opts := range scriptOpts {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			prefix := fmt.Sprintf("mkqtest-%s-%d", t.Name(), time.Now().UnixNano())
			c := internalTestClient(t, prefix)
			q := Define[bulkPayload](c, "deliver")

			pa, err := q.prepareAdd(bulkPayload{Inbox: "child"}, opts)
			require.NoError(t, err)
			args, err := proto.EncodeAddArgs(proto.AddArgs{
				Prefix:    q.keys.Base(),
				Name:      pa.jobName,
				Timestamp: pa.timestampMs,
				ParentKey: q.keys.Base() + "no-such-parent",
			})
			require.NoError(t, err)
			res, err := c.scripts.Run(ctx, pa.call.Name, pa.call.Keys, args, pa.call.Args[1], pa.call.Args[2])
			require.NoError(t, err)
			assert.Equal(t, []any{"error", int64(-5), int64(0)}, res)

			out := q.finishAdd(pa, bulkPayload{Inbox: "child"}, res, nil)
			assert.Equal(t, AddStatusFailed, out.status)
			assert.Nil(t, out.job)
			assert.EqualError(t, out.err, "mkq: lua add returned error code -5")
		})
	}
}

func TestParseAddStatusResult(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		res     any
		status  AddStatus
		id      string
		matched bool
		wantErr bool
	}{
		{"created", []any{"created", "7", int64(0)}, AddStatusCreated, "7", false, false},
		{"existing", []any{"existing", "x", int64(1)}, AddStatusExisting, "x", true, false},
		{"deduplicated", []any{"deduplicated", "3", int64(1)}, AddStatusDeduplicated, "3", true, false},
		{"numeric id", []any{"created", int64(8), int64(0)}, AddStatusCreated, "8", false, false},
		{"negative id", []any{"created", int64(-5), int64(0)}, AddStatusFailed, "", false, true},
		{"error code", []any{"error", int64(-7), int64(0)}, AddStatusFailed, "", false, true},
		{"positive error", []any{"error", int64(1), int64(0)}, AddStatusUnknown, "", false, true},
		{"unknown kind", []any{"what", "1", int64(0)}, AddStatusUnknown, "", false, true},
		{"bad id", []any{"created", 1.5, int64(0)}, AddStatusUnknown, "", false, true},
		{"short", []any{"error"}, AddStatusUnknown, "", false, true},
		{"not a table", "1", AddStatusUnknown, "", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, id, matched, err := parseAddStatusResult(tc.res)
			assert.Equal(t, tc.status, status)
			assert.Equal(t, tc.id, id)
			assert.Equal(t, tc.matched, matched)
			assert.Equal(t, tc.wantErr, err != nil, "err: %v", err)
		})
	}
}
