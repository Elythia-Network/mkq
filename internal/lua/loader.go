package lua

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

// Logger is the minimal logging surface lua.Scripter uses for
// NOSCRIPT-reload diagnostics. Decoupled from mkq.Logger to avoid
// an internal->root import cycle; mkq.Logger satisfies this
// interface implicitly because mkq.Logger.Debug shares the same
// (string, ...slog.Attr) signature.
type Logger interface {
	Debug(msg string, attrs ...slog.Attr)
}

type noopLogger struct{}

func (noopLogger) Debug(string, ...slog.Attr) {}

// ScriptName identifies a vendored entry-point script.
type ScriptName string

// Vendored entry-point scripts. The numeric suffix mirrors BullMQ's
// convention of encoding the expected KEYS count in the filename.
const (
	AddStandardJob        ScriptName = "addStandardJob-9"
	AddDelayedJob         ScriptName = "addDelayedJob-6"
	AddPrioritizedJob     ScriptName = "addPrioritizedJob-9"
	MoveToActive          ScriptName = "moveToActive-11"
	MoveToFinished        ScriptName = "moveToFinished-14"
	ExtendLock            ScriptName = "extendLock-2"
	ReleaseLock           ScriptName = "releaseLock-1"
	RetryJob              ScriptName = "retryJob-11"
	MoveToDelayed         ScriptName = "moveToDelayed-11"
	MoveStalledJobsToWait ScriptName = "moveStalledJobsToWait-9"
	AddJobScheduler       ScriptName = "addJobScheduler-11"
	UpdateJobScheduler    ScriptName = "updateJobScheduler-12"
	UpdateProgress        ScriptName = "updateProgress-3"
	UpdateData            ScriptName = "updateData-1"
	AddLog                ScriptName = "addLog-2"
	GetCounts             ScriptName = "getCounts-1"
	GetRanges             ScriptName = "getRanges-1"
	GetMetrics            ScriptName = "getMetrics-2"
	RemoveJob             ScriptName = "removeJob-2"
	Drain                 ScriptName = "drain-5"
	Promote               ScriptName = "promote-9"
	ReprocessJob          ScriptName = "reprocessJob-9"
	Pause                 ScriptName = "pause-7"
)

// mkq's own scripts, kept under scripts/mkq/ so script/sync-lua.sh (which
// mirrors only the vendored top-level and includes/ files) leaves them
// alone. They add operations BullMQ has no script for; they never stand
// in for a BullMQ script.
const (
	GetJobStatus ScriptName = "mkq/getJobStatus-9"
)

// mkq's own scripts that wrap a vendored add script and report what it
// did (see scripts/mkq/addWithStatus.lua). They take the KEYS and ARGV
// of the script they wrap and reply {kind, result, dedupMatched}.
const (
	AddStandardJobWithStatus    ScriptName = "mkq/addStandardJobWithStatus-9"
	AddDelayedJobWithStatus     ScriptName = "mkq/addDelayedJobWithStatus-6"
	AddPrioritizedJobWithStatus ScriptName = "mkq/addPrioritizedJobWithStatus-9"
)

// Scripter executes vendored Lua scripts via EVALSHA, with transparent
// re-loading on NOSCRIPT.
//
// A Scripter is safe for concurrent use.
type Scripter struct {
	client redis.Scripter
	logger Logger

	mu      sync.RWMutex
	scripts map[ScriptName]*loadedScript

	// loadGroup deduplicates concurrent SCRIPT LOAD calls for the
	// same script name. Without it, N goroutines that simultaneously
	// observe NOSCRIPT after a Redis flush would each issue their
	// own SCRIPT LOAD round-trip; singleflight collapses them into
	// one upload, with the rest waiting on the shared result.
	loadGroup singleflight.Group
}

type loadedScript struct {
	source string
	sha    string
}

// NewScripter resolves and pre-loads the vendored entry-point scripts
// against the given Redis client. The returned Scripter caches each
// script's SHA so subsequent calls round-trip a single EVALSHA.
//
// logger may be nil; in that case a noop is used. Only NOSCRIPT-reload
// events are currently logged (Debug level).
func NewScripter(ctx context.Context, client redis.Scripter, logger Logger) (*Scripter, error) {
	if logger == nil {
		logger = noopLogger{}
	}
	s := &Scripter{
		client:  client,
		logger:  logger,
		scripts: make(map[ScriptName]*loadedScript),
	}
	for _, name := range []ScriptName{
		// 包まれる元の 3 つ (add*Job) も読み込んでおく。mkq の Add と AddBulk
		// はもう包んだ側 (*WithStatus) しか送らない。それでも残すのは、Run は
		// 読み込み済みのスクリプトしか呼べず、包んだスクリプトが元と同じ
		// ものを書くことを確かめるテスト (TestQueue_AddWithStatusWritesWhatBullMQWrites)
		// が、元のスクリプトを同じ Scripter で直接呼んで比べる基準にしている
		// ため。SCRIPT LOAD が 3 回増えるだけで、送る経路には影響しない。
		AddStandardJob, AddDelayedJob, AddPrioritizedJob,
		MoveToActive, MoveToFinished, ExtendLock, ReleaseLock,
		RetryJob, MoveToDelayed, MoveStalledJobsToWait,
		AddJobScheduler, UpdateJobScheduler,
		UpdateProgress, UpdateData, AddLog,
		GetCounts, GetRanges, GetMetrics,
		RemoveJob, Drain, Promote, ReprocessJob, Pause,
		GetJobStatus,
		AddStandardJobWithStatus, AddDelayedJobWithStatus, AddPrioritizedJobWithStatus,
	} {
		if _, err := s.load(ctx, name); err != nil {
			return nil, fmt.Errorf("preload %s: %w", name, err)
		}
	}
	return s, nil
}

// Run executes the named script. On NOSCRIPT (e.g. after a Redis
// SCRIPT FLUSH or restart) the script is re-uploaded and the call is
// retried exactly once; further failures are returned to the caller.
func (s *Scripter) Run(ctx context.Context, name ScriptName, keys []string, args ...any) (any, error) {
	ls, err := s.get(name)
	if err != nil {
		return nil, notRun(err)
	}
	res, err := s.client.EvalSha(ctx, ls.sha, keys, args...).Result()
	if err == nil {
		return res, nil
	}
	if !isNoScript(err) {
		return nil, err
	}
	// NOSCRIPT: Redisがflushされた等。再ロードして1度だけretry。
	// 通常は発生しないが、Redis flush / restart 後の最初のRunで観測
	// される。Ops が flush の発生を検知できるよう Debug log を残す。
	s.logger.Debug("mkq: lua script reload after NOSCRIPT",
		slog.String("script", string(name)),
	)
	ls, err = s.load(ctx, name)
	if err != nil {
		return nil, notRun(fmt.Errorf("reload %s after NOSCRIPT: %w", name, err))
	}
	return s.client.EvalSha(ctx, ls.sha, keys, args...).Result()
}

// Call is one script invocation for RunBatch.
type Call struct {
	Name ScriptName
	Keys []string
	Args []any
}

// noRetryCmd is an EVALSHA that go-redis must not send again on its own
// once it may have reached Redis.
//
// **go-redis は、Redis に届いたかもしれないコマンドも送り直す。** 書き込みの
// 失敗に加え、応答の読み取りのタイムアウトや切断 (EOF)、LOADING や TRYAGAIN
// などのエラー応答でも、MaxRetries 回まで送り直す (go-redis v9.24.1 の
// shouldRetry)。単発のコマンドも同じで、pipeline では全コマンドを再送する。
// add のスクリプトは 2 回走ると別の ID でもう 1 件積むので、数千件の
// バッチが丸ごと重複しうる。NoRetry のコマンドが 1 つでも入った pipeline は、
// go-redis が送り直さない。cluster でも、実行されたかもしれないものは
// 送り直さない (MOVED / ASK のように実行されていないと分かるものは、
// 今までどおり移り先へ回す)。
type noRetryCmd struct{ *redis.Cmd }

func (noRetryCmd) NoRetry() bool { return true }

// RunBatch sends calls through one pipeline from newPipe and returns each
// call's result and error in order. Calls that failed with NOSCRIPT are
// re-uploaded and sent once more in a second pipeline; a NOSCRIPT reply
// means Redis did not run that call, so sending it again is safe.
//
// go-redis does not resend the pipeline by itself (see noRetryCmd).
// RunBatch sends a call again only when it was not sent at all, because
// dialing failed (a *net.OpError for "dial") or the pool had no
// connection in time (ErrPoolTimeout), up to batchSendRetries times.
// Other failures before sending, such as a failed AUTH or TLS handshake,
// are not sent again. Any other transport error, a timeout or a cancelled ctx fails
// every call it reached, and whether Redis ran those calls is unknown.
// An error reply is that call's error. Most come before Redis runs the
// call (NOSCRIPT, NOPERM, LOADING and the like), but one raised inside
// the running script, or one from a proxy in between, can come after
// it ran, so an error reply alone does not mean the call did not run.
// Replies go-redis would retry for a single command (LOADING,
// TRYAGAIN and the like) are not retried here.
func (s *Scripter) RunBatch(ctx context.Context, newPipe func() redis.Pipeliner, calls []Call) ([]any, []error) {
	results := make([]any, len(calls))
	errs := make([]error, len(calls))
	pending := make([]int, len(calls))
	for i := range calls {
		pending[i] = i
	}
	reloadFailed := map[int]bool{}
	for attempt := 0; attempt < 2 && len(pending) > 0; attempt++ {
		if attempt > 0 {
			reloaded := map[ScriptName]bool{}
			for _, i := range pending {
				name := calls[i].Name
				if reloaded[name] {
					continue
				}
				reloaded[name] = true
				s.logger.Debug("mkq: lua script reload after NOSCRIPT",
					slog.String("script", string(name)),
				)
				if _, err := s.load(ctx, name); err != nil {
					err = notRun(fmt.Errorf("reload %s after NOSCRIPT: %w", name, err))
					for _, j := range pending {
						if calls[j].Name == name {
							errs[j] = err
							reloadFailed[j] = true
						}
					}
				}
			}
		}
		cmds := make([]*redis.Cmd, len(pending))
		var sent []int
		toSend := make([]int, 0, len(pending))
		for k, i := range pending {
			if reloadFailed[i] {
				continue
			}
			toSend = append(toSend, k)
		}
		for try := 0; len(toSend) > 0; try++ {
			pipe := newPipe()
			for _, k := range toSend {
				i := pending[k]
				ls, err := s.get(calls[i].Name)
				if err != nil {
					errs[i] = notRun(err)
					cmds[k] = nil
					continue
				}
				cmds[k] = evalShaCmd(ctx, ls.sha, calls[i].Keys, calls[i].Args)
				_ = pipe.Process(ctx, noRetryCmd{cmds[k]})
				sent = append(sent, k)
			}
			_, _ = pipe.Exec(ctx) // per-command errors are read below
			// **送れなかったコマンドだけを、自分で送り直す。** noRetryCmd の
			// せいで、go-redis は接続を取れなかった (dial の失敗、プールの待ちの
			// 時間切れ) ときも送り直さない。そのコマンドは Redis に届いていない
			// ので、Add と同じく、間を空けて送り直してよい。**判定はコマンド
			// ごとに行う。** cluster では、MOVED で回した先の dial だけが失敗し、
			// 先に送った分はもう実行されていることがある。Exec の戻り値は
			// 最初のエラーだけなので、それで決めると実行済みの分まで送り直す。
			var again []int
			for _, k := range toSend {
				if cmds[k] != nil && notSent(cmds[k].Err()) {
					again = append(again, k)
				}
			}
			if len(again) == 0 || try >= batchSendRetries || !sleepCtx(ctx, batchRetryBackoff(try)) {
				break
			}
			toSend = again
		}
		slices.Sort(sent)
		sent = slices.Compact(sent)
		var retry []int
		for _, k := range sent {
			if cmds[k] == nil {
				continue
			}
			i := pending[k]
			res, err := cmds[k].Result()
			results[i], errs[i] = res, err
			if isNoScript(err) {
				retry = append(retry, i)
			}
		}
		pending = retry
	}
	return results, errs
}

// notRunError marks an error after which Redis certainly did not run
// the call: the script was not loaded, or loading it again failed.
type notRunError struct{ err error }

func (e *notRunError) Error() string { return e.err.Error() }
func (e *notRunError) Unwrap() error { return e.err }

func notRun(err error) error { return &notRunError{err: err} }

// MarkNotRun wraps err so that NotRun reports true for it. Callers use it
// for a call they decided not to send.
func MarkNotRun(err error) error { return notRun(err) }

// NotRun reports whether an error from RunBatch means Redis did not run
// that call: the script could not be loaded, the client was closed, or
// the call was never sent (see RunBatch). Error replies are not
// included: whether one came before or after the call ran depends on
// the reply (see RunBatch), and the caller decides.
//
// For an error from Run it is not exact: go-redis may have sent the
// command once before the failure it reports.
func NotRun(err error) bool {
	var nr *notRunError
	return errors.As(err, &nr) || errors.Is(err, redis.ErrClosed) || notSent(err)
}

// batchSendRetries is how many times RunBatch sends a pipeline again when
// it could not be sent at all, matching go-redis's default MaxRetries.
const batchSendRetries = 3

func batchRetryBackoff(try int) time.Duration {
	return min(8*time.Millisecond<<try, 512*time.Millisecond)
}

// notSent reports whether err means the pipeline never reached Redis: no
// connection could be dialed or taken from the pool.
func notSent(err error) bool {
	if errors.Is(err, redis.ErrPoolTimeout) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// evalShaCmd builds the EVALSHA command go-redis's EvalSha would send.
func evalShaCmd(ctx context.Context, sha string, keys []string, args []any) *redis.Cmd {
	cmdArgs := []any{"evalsha", sha, len(keys)}
	for _, k := range keys {
		cmdArgs = append(cmdArgs, k)
	}
	cmdArgs = append(cmdArgs, args...)
	cmd := redis.NewCmd(ctx, cmdArgs...)
	if len(keys) > 0 {
		// cluster が送り先のスロットを決めるのに使う (EvalSha と同じ)。
		cmd.SetFirstKeyPos(3)
	}
	return cmd
}

func (s *Scripter) get(name ScriptName) (*loadedScript, error) {
	s.mu.RLock()
	ls, ok := s.scripts[name]
	s.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("script %q not loaded", name)
	}
	return ls, nil
}

func (s *Scripter) load(ctx context.Context, name ScriptName) (*loadedScript, error) {
	// singleflight collapses concurrent reloads for the same script
	// into a single SCRIPT LOAD round-trip; competing goroutines wait
	// on the shared result. The key is the script name so distinct
	// scripts can still load in parallel.
	v, err, _ := s.loadGroup.Do(string(name), func() (any, error) {
		src, err := Preprocess(string(name))
		if err != nil {
			return nil, err
		}
		sha, err := s.client.ScriptLoad(ctx, src).Result()
		if err != nil {
			return nil, fmt.Errorf("script load %s: %w", name, err)
		}
		ls := &loadedScript{source: src, sha: sha}
		s.mu.Lock()
		s.scripts[name] = ls
		s.mu.Unlock()
		return ls, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*loadedScript), nil
}

func isNoScript(err error) bool {
	if err == nil {
		return false
	}
	// go-redis v9 surfaces server-side errors via the redis.Error
	// interface; the string form preserves the original "NOSCRIPT ..."
	// prefix from Redis.
	var rerr redis.Error
	if errors.As(err, &rerr) {
		return strings.HasPrefix(rerr.Error(), "NOSCRIPT")
	}
	return strings.Contains(err.Error(), "NOSCRIPT")
}
