package mkq

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/elythia-network/mkq/internal/lua"
	"github.com/redis/go-redis/v9"
)

// AddStatus is what an add did with one job, as reported by
// Queue.AddWithStatus and Queue.AddBulkWithStatus.
//
// It is a string, like JobBucket, so it can go into logs and metric
// labels as is and be compared by value.
type AddStatus string

const (
	// AddStatusCreated: the job was added.
	AddStatusCreated AddStatus = "created"
	// AddStatusExisting: WithJobID named a job that already exists, in
	// any state. BullMQ's add script added nothing and kept that job as
	// it is (it does not update its payload or options).
	AddStatusExisting AddStatus = "existing"
	// AddStatusDeduplicated: WithDeduplication / WithUnique hit the
	// deduplication key of an earlier job, and nothing was added. The
	// returned id is the one the key holds; the job with that id may no
	// longer exist (a key with a TTL can outlive a job removed by
	// WithKeepCompleted and the like).
	AddStatusDeduplicated AddStatus = "deduplicated"
	// AddStatusFailed: the job was not added. Either it was never sent,
	// Redis refused to run the script with a reply known to come before
	// a script runs (NOSCRIPT, NOPERM, BUSY, LOADING, MOVED, ASK,
	// TRYAGAIN, CLUSTERDOWN, MASTERDOWN, CROSSSLOT, NOAUTH, WRONGPASS,
	// "max number of clients reached", or a failed SELECT while the
	// connection was set up), or BullMQ's script returned one of its
	// error codes, which it does without adding the job (they need a
	// parent job, which mkq's API does not set).
	AddStatusFailed AddStatus = "failed"
	// AddStatusUnknown: the job may or may not have been added. The
	// request may have reached Redis and its reply was lost, the script
	// failed with an error after it started to run (Redis does not undo
	// what a script wrote before an error, so the job can be stored and
	// queued; this happens only in an abnormal state, such as a queue
	// key of the wrong type), or Redis or a proxy in between answered
	// with any other error reply, which cannot be told apart from one
	// given after the script ran. The script runs without flags, so on
	// a replica READONLY comes from its first write and is unknown too,
	// as are OOM, MISCONF and NOREPLICAS.
	AddStatusUnknown AddStatus = "unknown"
)

// withStatusScript maps each BullMQ add script to mkq's script that runs
// it and reports what it did (internal/lua/scripts/mkq/addWithStatus.lua).
//
// Add と AddBulk も包んだ側を使う。判定を Redis の中で本体と同じ呼び出しに
// 入れることで、事前の GET の往復と、その GET と本体の間の競合がなくなる。
// Redis に書く中身は包まれた BullMQ のスクリプトそのもので変わらない。
var withStatusScript = map[lua.ScriptName]lua.ScriptName{
	lua.AddStandardJob:    lua.AddStandardJobWithStatus,
	lua.AddDelayedJob:     lua.AddDelayedJobWithStatus,
	lua.AddPrioritizedJob: lua.AddPrioritizedJobWithStatus,
}

// addOutcome is what one add did, before Add, AddBulk and the status
// APIs shape it into their results.
type addOutcome[T any] struct {
	job    *Job[T]
	status AddStatus
	// dedupMatched is true when the deduplication key held the returned
	// job id before the add. Add and AddBulk report it as
	// ErrDuplicateJob, as they did before the status APIs.
	dedupMatched bool
	// err is the error in the form Add returns it: nil whenever a Job
	// is returned.
	err error
}

// statusErr is the error AddWithStatus and AddBulkWithStatus report.
func (o addOutcome[T]) statusErr() error {
	if o.status == AddStatusUnknown && o.err != nil {
		return fmt.Errorf("%w: %w", ErrAddOutcomeUnknown, o.err)
	}
	return o.err
}

// finishAdd turns one status script reply, or the error in its place,
// into an addOutcome, and counts the job in MetricJobsAddedTotal when
// the status is AddStatusCreated.
func (q *Queue[T]) finishAdd(pa *preparedAdd, payload T, res any, callErr error) addOutcome[T] {
	if callErr != nil {
		return addOutcome[T]{
			status: addFailureStatus(callErr),
			err:    fmt.Errorf("mkq: %s: %w", pa.script, callErr),
		}
	}
	status, jobID, matched, err := parseAddStatusResult(res)
	if err != nil {
		return addOutcome[T]{status: status, err: err}
	}
	job := &Job[T]{
		ID:        jobID,
		Name:      pa.jobName,
		Data:      payload,
		Timestamp: time.UnixMilli(pa.timestampMs),
		queue:     q,
	}
	// jobs_added_total は、この呼び出しが実際に積んだ Job (created) だけを
	// 数える (#192)。dedupMatched では決めない: 既存の ID (existing) は
	// dedupMatched が 0 でも何も積んでおらず、TTL の無い古い重複除去のキーを
	// 同じ ID で作り直したときは dedupMatched が 1 でも積んでいる。
	if status == AddStatusCreated {
		q.client.metrics.CounterAdd(MetricJobsAddedTotal, 1,
			slog.String(AttrQueue, q.name),
			slog.String(AttrJobName, pa.jobName),
		)
	}
	return addOutcome[T]{job: job, status: status, dedupMatched: matched}
}

// addFailureStatus tells an add that certainly did not run from one
// that may have run.
func addFailureStatus(err error) AddStatus {
	if lua.NotRun(err) {
		return AddStatusFailed
	}
	var rerr redis.Error
	if errors.As(err, &rerr) && refusedBeforeRun(rerr) {
		return AddStatusFailed
	}
	return AddStatusUnknown
}

// refusedPrefixes are error replies, without a type of their own in
// go-redis, that Redis gives before it runs a script, or while it sets
// up the connection before anything is sent.
var refusedPrefixes = []string{
	"NOSCRIPT ",
	"BUSY ",
	"CROSSSLOT ",
	// 接続の初期化の SELECT が失敗したとき。EVALSHA の前に返り、スクリプトの
	// 中や途中の proxy からは出ない文言。
	"ERR DB index is out of range",
}

// refusedBeforeRun reports whether an error reply certainly came before
// the script ran: the job was not added.
//
// **走る前の拒否と確定できるものだけを数え、それ以外のエラー応答は
// すべて Unknown にする。** 送った後に印の無いエラー応答が返る経路が
// ある (twemproxy の "-ERR Connection timed out"、Envoy の upstream
// failure、Lua の割り当て失敗 "not enough memory" など) ので、「エラー
// 応答なら走っていない」とは言えない。Unknown に倒れる分には、呼び出し側が
// 確かめてから送り直すだけで済む。
//
// Redis はスクリプトの中で起きたエラーの応答に印を付ける (Redis 7 は
// "script: <sha>, on @user_script:<行>."、Redis 6.2 は "Error running
// script (call to f_<sha>): @user_script:<行>: ...")。印の付いたものは、
// 接頭辞が一覧と同じでも走った後なので除く。包んだスクリプトは shebang の
// 無い互換モードで走るので、replica での READONLY、OOM、MISCONF、
// NOREPLICAS は本体の最初の書き込みで印付きで返る (一覧には入れない)。
// 型で判定できるものは go-redis の型 (v9 の parseTypedRedisError) で見る。
func refusedBeforeRun(rerr redis.Error) bool {
	msg := rerr.Error()
	if strings.Contains(msg, "@user_script") {
		return false
	}
	if redis.IsLoadingError(rerr) || redis.IsTryAgainError(rerr) ||
		redis.IsClusterDownError(rerr) || redis.IsMasterDownError(rerr) ||
		redis.IsMaxClientsError(rerr) || redis.IsAuthError(rerr) ||
		redis.IsPermissionError(rerr) {
		return true
	}
	if _, ok := redis.IsMovedError(rerr); ok {
		return true
	}
	if _, ok := redis.IsAskError(rerr); ok {
		return true
	}
	for _, p := range refusedPrefixes {
		if strings.HasPrefix(msg, p) {
			return true
		}
	}
	return false
}

// parseAddStatusResult reads the reply of addWithStatus.lua:
// {kind, result, dedupMatched}.
func parseAddStatusResult(res any) (AddStatus, string, bool, error) {
	arr, ok := res.([]any)
	if !ok || len(arr) != 3 {
		// スクリプトは走ったが、返事の形が読めない。何を書いたかは分からない。
		return AddStatusUnknown, "", false, fmt.Errorf("mkq: unexpected lua add result %T: %v", res, res)
	}
	kind, _ := arr[0].(string)
	matched, _ := arr[2].(int64)
	var status AddStatus
	switch kind {
	case "created":
		status = AddStatusCreated
	case "existing":
		status = AddStatusExisting
	case "deduplicated":
		status = AddStatusDeduplicated
	case "error":
		// BullMQ のスクリプトは、Job を積まずに負の数を返す。-5 (親が無い) は
		// 何も書く前に返る。-7 (既存の Job が別の親を持つ) は、ID の INCR と
		// getOrSetMaxEvents の後に返り、deferParentRelease 付きなら親の HASH にも
		// 書く。どちらも親を指定するときだけで、mkq の公開 API からは届かない。
		if code, ok := arr[1].(int64); ok && code < 0 {
			return AddStatusFailed, "", false, fmt.Errorf("mkq: lua add returned error code %d", code)
		}
		return AddStatusUnknown, "", false, fmt.Errorf("mkq: unexpected lua add result %v", arr[1])
	default:
		return AddStatusUnknown, "", false, fmt.Errorf("mkq: unexpected lua add result kind %v", arr[0])
	}
	var jobID string
	switch v := arr[1].(type) {
	case string:
		jobID = v
	case int64:
		// 負の数は BullMQ のエラーコード。包む側で "error" に分けているが、
		// 形が崩れても Created にはしない。
		if v < 0 {
			return AddStatusFailed, "", false, fmt.Errorf("mkq: lua add returned error code %d", v)
		}
		jobID = strconv.FormatInt(v, 10)
	default:
		return AddStatusUnknown, "", false, fmt.Errorf("mkq: unexpected lua add result %T: %v", arr[1], arr[1])
	}
	return status, jobID, matched == 1, nil
}
