package mkq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/elythia-network/mkq/internal/keys"
	"github.com/elythia-network/mkq/internal/lua"
	"github.com/elythia-network/mkq/internal/proto"
	"github.com/redis/go-redis/v9"
)

// Queue is a typed handle to a BullMQ-compatible queue.
//
// Construct one via Define[T]; reuse the returned pointer for the
// lifetime of the Client.
type Queue[T any] struct {
	client *Client
	name   string
	keys   keys.Builder
}

// Define returns a Queue handle for name. Calling Define twice with the
// same name is safe; both handles operate on identical Redis state.
//
// Side effect: Define writes mkq's library version into the BullMQ
// `meta` HASH via HSETNX. The non-overwriting semantics matter for
// queues already initialised by a foreign client (BullMQ TS would
// have written `bullmq:<semver>`); we only stamp `mkq:<semver>` when
// the field is missing.
func Define[T any](c *Client, name string, _ ...QueueOption) *Queue[T] {
	q := &Queue[T]{
		client: c,
		name:   name,
		keys:   keys.New(c.keyPrefix, name),
	}
	q.bootstrap()
	return q
}

// bootstrap fires the two best-effort side effects Define needs:
// stamp meta.version (HSETNX, BullMQ-compatible) and add this queue
// to the Client.Queues registry SET. Both are pipelined so Define's
// worst-case latency stays within a single 2s timeout instead of
// stacking — a single Redis round-trip carries both writes.
//
// Errors are intentionally dropped: a Redis hiccup here just means
// the version stays unstamped (interop test will catch the gap on
// the next bull-board read) or Queues() under-reports until the
// next Define for the same name re-runs the SADD.
func (q *Queue[T]) bootstrap() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pipe := q.client.rdb.Pipeline()
	pipe.HSetNX(ctx, q.keys.Meta(), "version", versionTag())
	pipe.SAdd(ctx, q.client.queueRegistryKey(), q.name)
	_, _ = pipe.Exec(ctx)
}

// Name returns the queue name as passed to Define.
func (q *Queue[T]) Name() string { return q.name }

// Add enqueues a new job with the given payload and options. The
// returned Job mirrors the wire-level state Lua just wrote to Redis.
//
// Add chooses one of three vendored Lua scripts based on the supplied
// options:
//
//   - WithDelay rounds to >= 1ms → addDelayedJob-6
//   - WithPriority > 0           → addPrioritizedJob-9
//   - otherwise                  → addStandardJob-9
//
// Combining WithPriority and WithDelay returns ErrPriorityWithDelay.
func (q *Queue[T]) Add(ctx context.Context, payload T, opts ...AddOption) (job *Job[T], err error) {
	ctx, span := q.client.tracer.Start(ctx, SpanQueueAdd, slog.String(AttrQueue, q.name))
	defer func() {
		// dedup hit は trace 上の "error" として扱わない (dashboard の
		// error rate を汚さないため)。SetError 経由ではなく
		// `mkq.dedup.hit=true` attr で記録に切り替える。dedup branch 側
		// で attr セット済み。
		if err != nil && !errors.Is(err, ErrDuplicateJob) {
			span.SetError(err)
		}
		span.End()
	}()

	pa, err := q.prepareAdd(payload, opts)
	if err != nil {
		return nil, err
	}
	span.SetAttrs(slog.String(AttrJobName, pa.jobName))

	// dedup hit を Go 側で検出するため、EVAL 直前の dedup key の値を
	// 取っておく。lua は hit / miss どちらでも返り値が string jobID
	// なので、pre-GET の結果と返り値を比較して hit を識別する。
	// pre-GET と EVAL の間の race は下流ドキュメント通り best-effort。
	var preDedupID string
	if pa.dedupKey != "" {
		preDedupID, _ = q.client.rdb.Get(ctx, pa.dedupKey).Result()
	}

	res, err := q.client.scripts.Run(ctx, pa.call.Name, pa.call.Keys, pa.call.Args...)
	if err != nil {
		return nil, fmt.Errorf("mkq: %s: %w", pa.call.Name, err)
	}

	job, err = q.addedJob(pa, payload, res, preDedupID)
	if job != nil {
		span.SetAttrs(slog.String(AttrJobID, job.ID))
	}
	if errors.Is(err, ErrDuplicateJob) {
		// dedup hit は新規 add ではないので jobs_added_total はインクリ
		// しない。span 上は error 扱いせず attribute で識別だけ残す
		// (defer の SetError ガードと連動)。
		span.SetAttrs(slog.Bool("mkq.dedup.hit", true))
	}
	return job, err
}

// BulkJob is one job for AddBulk: its payload and the options Add would
// take for it.
type BulkJob[T any] struct {
	Payload T
	Opts    []AddOption
}

// BulkAddError reports the entries of an AddBulk call that were not
// added. Errs has one element per entry, in order; nil means that entry
// was added. A deduplication hit is ErrDuplicateJob, as with Add, and
// its Job is still returned.
//
// **errors.Is(err, ErrDuplicateJob) is true as soon as one entry was a
// hit**, even when others failed for real. Use OnlyDuplicates to tell
// "everything was added or already there" from a failure.
type BulkAddError struct {
	Errs []error
}

func (e *BulkAddError) Error() string {
	n := 0
	var first error
	for _, err := range e.Errs {
		if err != nil {
			if first == nil {
				first = err
			}
			n++
		}
	}
	return fmt.Sprintf("mkq: %d of %d jobs were not added (first: %v)", n, len(e.Errs), first)
}

// Unwrap returns the non-nil entry errors, so errors.Is and errors.As see
// them.
func (e *BulkAddError) Unwrap() []error {
	var out []error
	for _, err := range e.Errs {
		if err != nil {
			out = append(out, err)
		}
	}
	return out
}

// OnlyDuplicates reports whether every entry error is ErrDuplicateJob,
// that is, every entry was either added or already queued.
func (e *BulkAddError) OnlyDuplicates() bool {
	for _, err := range e.Errs {
		if err != nil && !errors.Is(err, ErrDuplicateJob) {
			return false
		}
	}
	return true
}

// addBulkChunk is how many jobs AddBulk sends in one pipeline. The reply
// of a pipeline is read under one ReadTimeout, and a timeout leaves the
// whole pipeline in doubt (see RunBatch), so a very large call is split.
const addBulkChunk = 1000

// AddBulk enqueues jobs in pipelined round trips, as BullMQ's
// Queue.addBulk does, instead of one round trip per Add: up to 1000 jobs
// per pipeline. Each job is written by the same Lua script and arguments
// Add would use, so the result in Redis is the same as calling Add for
// each in order. (After a Redis restart, the calls whose script had to be
// loaded again run after the others of their pipeline, so the order can
// differ then.)
//
// Every entry is validated and encoded before anything is sent; if one
// is invalid, AddBulk returns its error (with the entry's index) and adds
// nothing. After that, the pipelines are not a transaction: if some
// entries fail, the others are still added. The error is then a
// *BulkAddError with one error per entry, and the returned slice has a
// Job for each entry that was added or was a deduplication hit (nil for
// the rest).
//
// An error reply from Redis means that entry was not added. A transport
// error, a timeout or a cancelled ctx means it is unknown whether Redis
// ran the entries of that pipeline: resending them may add them twice.
// go-redis does not resend the pipeline on its own for the same reason;
// mkq sends an entry again only when it was not sent at all (a failed
// dial or a pool timeout). Error
// replies that go-redis would retry for a single Add (LOADING, READONLY,
// TRYAGAIN and the like) fail the entry instead.
//
// Unlike BullMQ, which returns the existing job for a deduplication hit
// without an error and throws on the first failure, AddBulk reports both
// per entry, as Add reports them. Entries with WithDeduplication /
// WithUnique cost one more round trip to tell hits apart; like Add, this
// is best effort against other producers using the same key, and an
// entry that repeats a key used earlier in the same call is a hit.
func (q *Queue[T]) AddBulk(ctx context.Context, entries []BulkJob[T]) (jobs []*Job[T], err error) {
	if len(entries) == 0 {
		return nil, nil
	}
	ctx, span := q.client.tracer.Start(ctx, SpanQueueAddBulk,
		slog.String(AttrQueue, q.name), slog.Int(AttrBulkSize, len(entries)))
	defer func() {
		// 重複除去の当たりだけなら error として数えない (Add と同じ)。
		var be *BulkAddError
		if err != nil && (!errors.As(err, &be) || !be.OnlyDuplicates()) {
			span.SetError(err)
		}
		span.End()
	}()

	prepared := make([]*preparedAdd, len(entries))
	for i, e := range entries {
		pa, err := q.prepareAdd(e.Payload, e.Opts)
		if err != nil {
			return nil, fmt.Errorf("mkq: AddBulk entry %d: %w", i, err)
		}
		prepared[i] = pa
	}

	jobs = make([]*Job[T], len(entries))
	errs := make([]error, len(entries))
	// 同じ呼び出しの中で先に同じ重複除去キーで返った ID。後の entry が同じ ID を
	// 返したら当たり。事前の GET はどちらにも空を返すので、それだけでは
	// 見分けられない。
	batchDedup := map[string]string{}
	for start := 0; start < len(entries); start += addBulkChunk {
		end := min(start+addBulkChunk, len(entries))
		q.addChunk(ctx, entries[start:end], prepared[start:end], jobs[start:end], errs[start:end], batchDedup)
	}
	for _, e := range errs {
		if e != nil {
			return jobs, &BulkAddError{Errs: errs}
		}
	}
	return jobs, nil
}

// addChunk sends one pipeline of AddBulk and fills jobs and errs.
func (q *Queue[T]) addChunk(ctx context.Context, entries []BulkJob[T], prepared []*preparedAdd, jobs []*Job[T], errs []error, batchDedup map[string]string) {
	calls := make([]lua.Call, len(prepared))
	hasDedup := false
	for i, pa := range prepared {
		calls[i] = pa.call
		hasDedup = hasDedup || pa.dedupKey != ""
	}

	preDedupIDs := make([]string, len(prepared))
	if hasDedup {
		pipe := q.client.rdb.Pipeline()
		gets := make([]*redis.StringCmd, len(prepared))
		for i, pa := range prepared {
			if pa.dedupKey != "" {
				gets[i] = pipe.Get(ctx, pa.dedupKey)
			}
		}
		_, _ = pipe.Exec(ctx) // redis.Nil (no key) is the usual answer
		for i, g := range gets {
			if g != nil {
				preDedupIDs[i], _ = g.Result()
			}
		}
	}

	results, callErrs := q.client.scripts.RunBatch(ctx, q.client.rdb.Pipeline, calls)
	for i, pa := range prepared {
		if callErrs[i] != nil {
			errs[i] = fmt.Errorf("mkq: %s: %w", pa.call.Name, callErrs[i])
			continue
		}
		// 事前の GET の値か、この呼び出しの中で同じキーに先に返った ID の
		// どちらかと同じ ID が返ったら当たり。
		pre := preDedupIDs[i]
		if id, ok := batchDedup[pa.dedupKey]; ok && pa.dedupKey != "" {
			if res, perr := parseAddResult(results[i]); perr == nil && res == id {
				pre = id
			}
		}
		jobs[i], errs[i] = q.addedJob(pa, entries[i].Payload, results[i], pre)
		if pa.dedupKey != "" && jobs[i] != nil {
			if _, ok := batchDedup[pa.dedupKey]; !ok {
				batchDedup[pa.dedupKey] = jobs[i].ID
			}
		}
	}
}

// preparedAdd is one Add's validated options and encoded script call.
type preparedAdd struct {
	jobName     string
	timestampMs int64
	dedupKey    string
	call        lua.Call
}

// prepareAdd validates opts and encodes the script call for one job,
// without talking to Redis. Add and AddBulk share it so both write the
// same job.
func (q *Queue[T]) prepareAdd(payload T, opts []AddOption) (*preparedAdd, error) {
	cfg := addConfig{}
	for _, o := range opts {
		o(&cfg)
	}

	delayMs := cfg.delay.Milliseconds()
	if delayMs > 0 && cfg.priority > 0 {
		return nil, ErrPriorityWithDelay
	}
	if cfg.dedupSet && cfg.dedupID == "" {
		return nil, fmt.Errorf("mkq: WithDeduplication / WithUnique id must be non-empty")
	}
	if cfg.jobNameSet && cfg.jobName == "" {
		return nil, fmt.Errorf("mkq: WithJobName name must be non-empty")
	}

	dataJSON, err := marshalJobData(payload)
	if err != nil {
		return nil, fmt.Errorf("mkq: marshal payload: %w", err)
	}

	pa := &preparedAdd{jobName: q.name, timestampMs: time.Now().UnixMilli()}
	if cfg.jobName != "" {
		pa.jobName = cfg.jobName
	}

	args := proto.AddArgs{
		Prefix:    q.keys.Base(),
		CustomID:  cfg.jobID,
		Name:      pa.jobName,
		Timestamp: pa.timestampMs,
	}
	// dedup key を AddArgs[9] にも渡しておかないと lua 側の
	// deduplicateJob が SET 対象のキーを知らない。空文字なら
	// EncodeAddArgs が nil として詰めるので非 dedup 用途には影響なし。
	if cfg.dedupID != "" {
		pa.dedupKey = q.keys.Dedup(cfg.dedupID)
		args.DeduplicationKey = pa.dedupKey
	}
	argsBytes, err := proto.EncodeAddArgs(args)
	if err != nil {
		return nil, fmt.Errorf("mkq: encode args: %w", err)
	}

	optsBytes, err := proto.EncodeAddOpts(toProtoOpts(cfg, delayMs))
	if err != nil {
		return nil, fmt.Errorf("mkq: encode opts: %w", err)
	}

	scriptName, ks := q.dispatch(delayMs, cfg.priority)
	pa.call = lua.Call{Name: scriptName, Keys: ks, Args: []any{argsBytes, dataJSON, optsBytes}}
	return pa, nil
}

// addedJob builds the Job an add script returned and counts it.
// preDedupID is the dedup key's value read before the script ran; the
// script returns the existing job's id on a hit, which is how a hit is
// told apart (ErrDuplicateJob, alongside the existing job).
func (q *Queue[T]) addedJob(pa *preparedAdd, payload T, res any, preDedupID string) (*Job[T], error) {
	jobID, err := parseAddResult(res)
	if err != nil {
		return nil, err
	}
	job := &Job[T]{
		ID:        jobID,
		Name:      pa.jobName,
		Data:      payload,
		Timestamp: time.UnixMilli(pa.timestampMs),
		queue:     q,
	}
	if preDedupID != "" && preDedupID == jobID {
		// dedup hit — 既存 job をそのまま返しつつ ErrDuplicateJob で
		// 通知。Job.Data は呼び出し側 payload なので、本当に既存 job
		// の payload が欲しい場合は Queue.Get(jobID) で再取得する。
		return job, ErrDuplicateJob
	}
	q.client.metrics.CounterAdd(MetricJobsAddedTotal, 1,
		slog.String(AttrQueue, q.name),
		slog.String(AttrJobName, pa.jobName),
	)
	return job, nil
}

// dispatch picks the BullMQ Lua entry point and assembles its KEYS list
// per the directives at the top of each .lua file. The slice ordering
// is load-bearing — Lua references KEYS[N] positionally.
//
// delayMs / priority are passed in already-coerced (vs raw cfg) so the
// rounding rules around sub-ms WithDelay live in one place: the caller.
func (q *Queue[T]) dispatch(delayMs int64, priority uint32) (lua.ScriptName, []string) {
	switch {
	case delayMs > 0:
		// addDelayedJob-6 KEYS:
		//   1 marker, 2 meta, 3 id, 4 delayed, 5 completed, 6 events
		return lua.AddDelayedJob, []string{
			q.keys.Marker(),
			q.keys.Meta(),
			q.keys.ID(),
			q.keys.Delayed(),
			q.keys.Completed(),
			q.keys.Events(),
		}
	case priority > 0:
		// addPrioritizedJob-9 KEYS:
		//   1 marker, 2 meta, 3 id, 4 prioritized, 5 delayed,
		//   6 completed, 7 active, 8 events, 9 pc
		return lua.AddPrioritizedJob, []string{
			q.keys.Marker(),
			q.keys.Meta(),
			q.keys.ID(),
			q.keys.Prioritized(),
			q.keys.Delayed(),
			q.keys.Completed(),
			q.keys.Active(),
			q.keys.Events(),
			q.keys.PriorityCounter(),
		}
	default:
		// addStandardJob-9 KEYS:
		//   1 wait, 2 paused, 3 meta, 4 id, 5 completed,
		//   6 delayed, 7 active, 8 events, 9 marker
		return lua.AddStandardJob, []string{
			q.keys.Wait(),
			q.keys.Paused(),
			q.keys.Meta(),
			q.keys.ID(),
			q.keys.Completed(),
			q.keys.Delayed(),
			q.keys.Active(),
			q.keys.Events(),
			q.keys.Marker(),
		}
	}
}

// toProtoOpts adapts the public addConfig to the wire-level proto.AddOpts.
//
// delayMs is the already-coerced millisecond offset (matching BullMQ's
// opts.delay semantics): the vendored Lua adds it to args[4] timestamp
// to derive the absolute delayed target.
func toProtoOpts(cfg addConfig, delayMs int64) proto.AddOpts {
	o := proto.AddOpts{
		Delay:            delayMs,
		Priority:         cfg.priority,
		Attempts:         cfg.attempts,
		Lifo:             cfg.lifo,
		RemoveOnComplete: buildRetentionLimit(cfg.keepCompleted, cfg.keepCompletedAge),
		RemoveOnFail:     buildRetentionLimit(cfg.keepFailed, cfg.keepFailedAge),
	}
	if cfg.backoff != nil {
		o.Backoff = &proto.Backoff{
			Type:   cfg.backoff.Type,
			Delay:  cfg.backoff.Delay.Milliseconds(),
			Jitter: cfg.backoff.Jitter,
		}
	}
	if cfg.dedupID != "" {
		o.Deduplication = &proto.Deduplication{
			ID:        cfg.dedupID,
			TTLMillis: cfg.dedupTTL.Milliseconds(),
		}
	}
	return o
}

// buildRetentionLimit folds the per-Add WithKeep* options into the
// proto wire shape. nil result lets the encoder skip the key entirely.
func buildRetentionLimit(count *int, age *time.Duration) *proto.RetentionLimit {
	if count == nil && age == nil {
		return nil
	}
	rl := &proto.RetentionLimit{Count: count}
	if age != nil {
		// 1-second resolution matches BullMQ. Sub-second values
		// truncate; negatives are passed through to mirror BullMQ's
		// "no validation" stance for `removeOnComplete: { age: -1 }`.
		secs := int(age.Seconds())
		rl.AgeSeconds = &secs
	}
	return rl
}

// Get returns a snapshot of the BullMQ HASH for jobID. Useful for
// admin / inspector flows; the worker dispatch path does not call
// this. Returns ErrJobNotFound when no HASH exists at the expected
// key, and an error matching ErrJobDecode (a *JobDecodeError) when
// the `data` field cannot be decoded into T.
//
// The Job[T] return value carries the user-facing identity (ID /
// Name / Data) and the dequeue counters (AttemptsMade etc.). The
// JobState carries fields that only become meaningful after
// processing starts (ProcessedOn / FinishedOn / ReturnValue / ...).
func (q *Queue[T]) Get(ctx context.Context, jobID string) (*Job[T], *JobState, error) {
	hash, err := q.client.rdb.HGetAll(ctx, q.keys.Job(jobID)).Result()
	if err != nil {
		return nil, nil, fmt.Errorf("mkq: HGetAll %s: %w", jobID, err)
	}
	if len(hash) == 0 {
		return nil, nil, ErrJobNotFound
	}
	job, err := buildJob[T](jobID, hash)
	if err != nil {
		return nil, nil, err
	}
	job.queue = q
	return job, buildJobState(hash), nil
}

// buildJobState extracts the post-processing fields from a HGETALL
// snapshot. Missing fields stay at their Go zero values.
//
// Timestamp fields are parsed via strconv.ParseInt with bitSize=64
// rather than parseInt (which delegates to strconv.Atoi → int) so
// that 13-digit Unix-millisecond values survive on 32-bit platforms
// where int wraps at ~2.1 × 10^9. Mirrors the existing buildJob
// timestamp parsing in worker.go.
func buildJobState(hash map[string]string) *JobState {
	st := &JobState{
		FailedReason: hash["failedReason"],
	}
	if v, err := strconv.ParseInt(hash["processedOn"], 10, 64); err == nil && v > 0 {
		st.ProcessedOn = time.UnixMilli(v)
	}
	if v, err := strconv.ParseInt(hash["finishedOn"], 10, 64); err == nil && v > 0 {
		st.FinishedOn = time.UnixMilli(v)
	}
	if rv := hash["returnvalue"]; rv != "" {
		st.ReturnValue = json.RawMessage(rv)
	}
	if pg := hash["progress"]; pg != "" {
		st.Progress = json.RawMessage(pg)
	}
	if o := hash["opts"]; o != "" {
		st.Opts = json.RawMessage(o)
	}
	if v, err := strconv.ParseInt(hash["delay"], 10, 64); err == nil {
		st.Delay = v
	}
	st.AttemptsAt = decodeJSONInt64s(hash[attemptHistoryField])
	if st_ := hash["stacktrace"]; st_ != "" {
		// BullMQ は stacktrace を JSON エンコードされた文字列配列として保存する。
		// best-effort デコード; 不正入力 → 空スライス。
		var traces []string
		if err := json.Unmarshal([]byte(st_), &traces); err == nil {
			st.Stacktrace = traces
		}
	}
	return st
}

// parseAddResult coerces the polymorphic EVALSHA return into a job id
// string. BullMQ Lua returns the id as a string by appending `""`.
// Negative integer returns are reserved for error codes (e.g. -5 for
// "missing parent key").
func parseAddResult(res any) (string, error) {
	switch v := res.(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	case int64:
		if v < 0 {
			return "", fmt.Errorf("mkq: lua add returned error code %d", v)
		}
		return strconv.FormatInt(v, 10), nil
	default:
		return "", fmt.Errorf("mkq: unexpected lua add result %T: %v", res, res)
	}
}
