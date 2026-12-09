package lua

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("MKQ_TEST_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	require.NoError(t, rdb.Ping(context.Background()).Err())
	return rdb
}

// pipelineHook records each pipeline the client sends.
type pipelineHook struct {
	mu    sync.Mutex
	sizes []int
	retry []bool // whether every command of the pipeline may be resent
	all   [][]string
}

func (h *pipelineHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *pipelineHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return next
}
func (h *pipelineHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		names := make([]string, len(cmds))
		resend := true
		evalsha := false
		for i, c := range cmds {
			names[i] = c.Name()
			resend = resend && !c.NoRetry()
			evalsha = evalsha || c.Name() == "evalsha"
		}
		h.mu.Lock()
		h.all = append(h.all, names)
		// 新しい接続の初期化 (HELLO など) も pipeline として通るので数えない。
		if evalsha {
			h.sizes = append(h.sizes, len(cmds))
			h.retry = append(h.retry, resend)
		}
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

// RunBatch re-uploads a script that Redis no longer knows and sends only
// the calls that got NOSCRIPT once more. The cached SHA of one script is
// swapped for one Redis has never seen, which is what a SCRIPT FLUSH
// looks like to the client, without flushing the scripts other tests
// sharing this Redis are using.
func TestScripter_RunBatchReloadsAfterNoScript(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	s, err := NewScripter(ctx, rdb, nil)
	require.NoError(t, err)

	s.mu.Lock()
	good := s.scripts[GetCounts].sha
	s.scripts[GetCounts] = &loadedScript{source: s.scripts[GetCounts].source, sha: "0000000000000000000000000000000000000000"}
	s.mu.Unlock()

	hook := &pipelineHook{}
	rdb.AddHook(hook)
	prefix := "mkqtest-runbatch-" + t.Name() + ":q:"
	counts := Call{Name: GetCounts, Keys: []string{prefix}, Args: []any{"wait"}}
	release := Call{Name: ReleaseLock, Keys: []string{prefix + "1:lock"}, Args: []any{"token", 1000}}
	results, errs := s.RunBatch(ctx, rdb.Pipeline, []Call{counts, release})
	for i := range errs {
		require.NoError(t, errs[i], "call %d", i)
		assert.NotNil(t, results[i])
	}
	assert.Equal(t, []int{2, 1}, hook.sizes, "only the NOSCRIPT call is sent again (all pipelines: %v)", hook.all)
	assert.Equal(t, []bool{false, false}, hook.retry, "go-redis must not resend a batch on its own")

	s.mu.RLock()
	defer s.mu.RUnlock()
	assert.Equal(t, good, s.scripts[GetCounts].sha, "the script is loaded again")
}

// A call that fails, on the client or with an error reply from Redis,
// fails on its own; the others in the batch still run.
func TestScripter_RunBatchKeepsOtherCallsOnError(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	s, err := NewScripter(ctx, rdb, nil)
	require.NoError(t, err)

	prefix := "mkqtest-runbatch-" + t.Name() + ":q:"
	ok := Call{Name: GetCounts, Keys: []string{prefix}, Args: []any{"wait"}}
	unknown := Call{Name: ScriptName("noSuchScript-1"), Keys: []string{prefix}}
	// KEYS[1] が無いので、スクリプトは Redis の中でエラーになる。
	serverErr := Call{Name: GetCounts, Args: []any{"wait"}}
	results, errs := s.RunBatch(ctx, rdb.Pipeline, []Call{ok, unknown, serverErr, ok})
	require.NoError(t, errs[0])
	require.Error(t, errs[1])
	require.Error(t, errs[2])
	var rerr redis.Error
	assert.ErrorAs(t, errs[2], &rerr, "an error reply from Redis")
	require.NoError(t, errs[3])
	assert.NotNil(t, results[0])
	assert.NotNil(t, results[3])
}

// A pipeline that could not be sent at all, because no connection could
// be dialed, is sent again: noRetryCmd keeps go-redis from doing it, and
// nothing reached Redis, so it is safe.
func TestScripter_RunBatchResendsWhenNotSent(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	s, err := NewScripter(ctx, rdb, nil)
	require.NoError(t, err)

	var dials atomic.Int64
	flaky := redis.NewClient(&redis.Options{
		Addr: rdb.Options().Addr,
		// go-redis のプールも接続の確立を試し直すので、1 回にして
		// RunBatch の送り直しだけが効くようにする。
		DialerRetries: 1,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if dials.Add(1) <= 2 {
				return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("refused")}
			}
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	})
	t.Cleanup(func() { _ = flaky.Close() })

	prefix := "mkqtest-runbatch-" + t.Name() + ":q:"
	call := Call{Name: GetCounts, Keys: []string{prefix}, Args: []any{"wait"}}
	results, errs := s.RunBatch(ctx, flaky.Pipeline, []Call{call})
	require.NoError(t, errs[0])
	assert.NotNil(t, results[0])
	assert.GreaterOrEqual(t, dials.Load(), int64(3))
}

// failAfterEvalConn fails the first read after an EVALSHA was written: the
// request reached Redis and the reply is lost, the case where it is
// unknown whether the calls ran.
type failAfterEvalConn struct {
	net.Conn
	wroteEval atomic.Bool
}

func (c *failAfterEvalConn) Write(b []byte) (int, error) {
	if bytes.Contains(bytes.ToLower(b), []byte("evalsha")) {
		c.wroteEval.Store(true)
	}
	return c.Conn.Write(b)
}

func (c *failAfterEvalConn) Read(b []byte) (int, error) {
	if c.wroteEval.Load() {
		_ = c.Close()
		return 0, &net.OpError{Op: "read", Net: "tcp", Err: errors.New("reset")}
	}
	return c.Conn.Read(b)
}

// A pipeline that may have reached Redis is not sent again, by go-redis or
// by RunBatch: a resent add script would queue the job twice.
func TestScripter_RunBatchDoesNotResendWhatMayHaveRun(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	s, err := NewScripter(ctx, rdb, nil)
	require.NoError(t, err)

	lossy := redis.NewClient(&redis.Options{
		Addr: rdb.Options().Addr,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			var d net.Dialer
			conn, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &failAfterEvalConn{Conn: conn}, nil
		},
	})
	t.Cleanup(func() { _ = lossy.Close() })
	hook := &pipelineHook{}
	lossy.AddHook(hook)

	prefix := "mkqtest-runbatch-" + t.Name() + ":q:"
	call := Call{Name: GetCounts, Keys: []string{prefix}, Args: []any{"wait"}}
	_, errs := s.RunBatch(ctx, lossy.Pipeline, []Call{call, call})
	require.Error(t, errs[0])
	require.Error(t, errs[1])
	assert.Equal(t, []int{2}, hook.sizes, "sent once (all pipelines: %v)", hook.all)
}
