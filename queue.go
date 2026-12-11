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

// Add enqueues a new job with the given payload and options. For a new
// job, the returned Job mirrors the wire-level state Lua just wrote to
// Redis. When nothing was added (an existing WithJobID id or a
// deduplication hit), only Job.ID comes from Redis, and the other
// fields are this call's values.
//
// Add chooses one of three vendored Lua scripts based on the supplied
// options:
//
//   - WithDelay rounds to >= 1ms → addDelayedJob-6
//   - WithPriority > 0           → addPrioritizedJob-9
//   - otherwise                  → addStandardJob-9
//
// Combining WithPriority and WithDelay returns ErrPriorityWithDelay.
//
// When WithJobID names a job that already exists, BullMQ's script adds
// nothing and returns that id, and Add returns it with a nil error, the
// same as for a new job (ErrDuplicateJob instead when a deduplication
// key of the call also held that id). Use AddWithStatus to tell the two
// apart.
//
// Add leaves resending to go-redis, which may send the script again
// after the reply was lost (see AddWithStatus for what that means).
func (q *Queue[T]) Add(ctx context.Context, payload T, opts ...AddOption) (*Job[T], error) {
	out := q.addOne(ctx, payload, opts, false)
	if out.err != nil {
		return nil, out.err
	}
	if out.dedupMatched {
		return out.job, ErrDuplicateJob
	}
	return out.job, nil
}

// AddWithStatus is Add, and also reports what the add did (see
// AddStatus). It is meant for callers that keep their own record of the
// jobs, such as a transactional outbox with job ids derived from it.
//
// The error is nil for AddStatusCreated, AddStatusExisting and
// AddStatusDeduplicated, which all return the Job. A deduplication hit
// is not ErrDuplicateJob here: the status says it. For
// AddStatusExisting and AddStatusDeduplicated, Job.ID is the id Redis
// returned, but Job.Data, Job.Name and Job.Timestamp are this call's
// values, not the stored job's: call Queue.Get for those. For
// AddStatusDeduplicated the job with that id may no longer exist (see
// AddStatusDeduplicated).
//
// For AddStatusFailed and AddStatusUnknown the Job is nil and the error
// says why. They are told apart as for AddBulkWithStatus; ctx counts as
// done before sending only when it is already done when the options
// have been validated, just before the script is sent. An AddStatusUnknown error matches ErrAddOutcomeUnknown and
// still matches the underlying error (errors.Is / errors.As).
//
// Unlike Add, AddWithStatus never lets go-redis send the script again
// once it may have reached Redis. go-redis resends a single command
// after a failure that can happen after Redis ran it (the connection
// is closed, or the reply times out, while reading it), and a second
// run would see the job the first run created: a job with a WithJobID
// id would be reported as AddStatusExisting, and a job without one
// would be added twice. AddWithStatus sends it again only when it was
// not sent at all (a failed dial or a pool timeout), and reports
// AddStatusUnknown otherwise. For the same reason, an error reply that
// go-redis would retry for Add (LOADING, TRYAGAIN, CLUSTERDOWN,
// MASTERDOWN and the like) is reported as AddStatusFailed. (READONLY
// from a replica comes from the script's first write and is
// AddStatusUnknown; see AddStatusUnknown.)
func (q *Queue[T]) AddWithStatus(ctx context.Context, payload T, opts ...AddOption) (*Job[T], AddStatus, error) {
	out := q.addOne(ctx, payload, opts, true)
	return out.job, out.status, out.statusErr()
}

// addOne is Add and AddWithStatus. exact sends the script the way
// AddBulk does, without go-redis's own resending (see AddWithStatus).
func (q *Queue[T]) addOne(ctx context.Context, payload T, opts []AddOption, exact bool) (out addOutcome[T]) {
	ctx, span := q.client.tracer.Start(ctx, SpanQueueAdd, slog.String(AttrQueue, q.name))
	defer func() {
		// dedup hit は trace 上の "error" として扱わない (dashboard の
		// error rate を汚さないため)。out.err は当たりを含まないので、
		// 当たりは下の `mkq.dedup.hit=true` attr だけで記録される。
		if out.err != nil {
			span.SetError(out.err)
		}
		span.End()
	}()

	pa, err := q.prepareAdd(payload, opts)
	if err != nil {
		return addOutcome[T]{status: AddStatusFailed, err: err}
	}
	span.SetAttrs(slog.String(AttrJobName, pa.jobName))

	var res any
	switch {
	case ctx.Err() != nil:
		err = lua.MarkNotRun(ctx.Err())
	case exact:
		results, errs := q.client.scripts.RunBatch(ctx, q.client.rdb.Pipeline, []lua.Call{pa.call})
		res, err = results[0], errs[0]
	default:
		res, err = q.client.scripts.Run(ctx, pa.call.Name, pa.call.Keys, pa.call.Args...)
	}

	out = q.finishAdd(pa, payload, res, err)
	if out.job != nil {
		span.SetAttrs(slog.String(AttrJobID, out.job.ID))
	}
	span.SetAttrs(slog.String(AttrAddStatus, string(out.status)))
	if out.dedupMatched {
		span.SetAttrs(slog.Bool("mkq.dedup.hit", true))
	}
	return out
}

// BulkJob is one job for AddBulk: its payload and the options Add would
// take for it.
type BulkJob[T any] struct {
	Payload T
	Opts    []AddOption
}

// BulkAddResult is what AddBulkWithStatus did with one entry. Job, Status
// and Err follow AddWithStatus: Job is set and Err is nil for
// AddStatusCreated, AddStatusExisting and AddStatusDeduplicated; Job is
// nil and Err is set for AddStatusFailed and AddStatusUnknown.
type BulkAddResult[T any] struct {
	Job    *Job[T]
	Status AddStatus
	Err    error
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
// An error reply that Redis gives before it runs a script (see
// AddStatusFailed) means that entry was not added. Any other error
// reply may come after the script ran: from inside the script, whose
// earlier writes remain, or from a proxy in between. A transport
// error, a timeout or a cancelled ctx means it is unknown whether Redis
// ran the entries of that pipeline: resending them may add them twice.
// go-redis does not resend the pipeline on its own for the same reason;
// mkq sends an entry again only when it was not sent at all (a failed
// dial or a pool timeout). Error
// replies that go-redis would retry for a single Add (LOADING,
// TRYAGAIN and the like) fail the entry instead. AddBulkWithStatus
// reports which of these each failed entry was.
//
// Unlike BullMQ, which returns the existing job for a deduplication hit
// without an error and throws on the first failure, AddBulk reports both
// per entry, as Add reports them. An entry that repeats a deduplication
// key used earlier in the same call is a hit (unless the order changed
// after a Redis restart, as above). An entry whose WithJobID
// names a job that already exists is reported as added, as with Add;
// AddBulkWithStatus tells it apart.
func (q *Queue[T]) AddBulk(ctx context.Context, entries []BulkJob[T]) ([]*Job[T], error) {
	outs, err := q.addBulk(ctx, entries)
	if err != nil || outs == nil {
		return nil, err
	}
	return legacyBulk(outs)
}

// AddBulkWithStatus is AddBulk, and also reports per entry what the add
// did, as AddWithStatus does for one job. The results are in the order
// of entries.
//
// The error is non-nil only when an entry is invalid; then nothing is
// sent and the results are nil, as with AddBulk. Otherwise each entry's
// failure is in its BulkAddResult.Err, and AddBulkWithStatus returns a
// nil error even when some entries failed.
//
// How a failed entry is reported:
//
//   - AddStatusFailed: Redis did not add it. The entry was never sent
//     (the script could not be loaded, no connection could be dialed
//     or taken from the pool, the client was closed, or ctx was
//     already done when its chunk of up to 1000 entries started),
//     Redis refused to run the script with a reply known to come before
//     a script runs (the list is in AddStatusFailed, such as NOSCRIPT,
//     NOPERM or LOADING), or BullMQ's script returned an error code
//     without adding the job.
//   - AddStatusUnknown: the entry may have been added. The pipeline may
//     have reached Redis and the reply was lost (a transport error, a
//     timeout, or ctx done after the chunk started, including while
//     waiting for a pooled connection), the script failed with an
//     error after it started to run, leaving its earlier writes in
//     place, or any other error reply came back, which cannot be told
//     apart from one given after the script ran (see AddStatusUnknown).
//     Err matches
//     ErrAddOutcomeUnknown. Resending it may add a job without a
//     WithJobID id twice; resending one with a WithJobID id reports
//     AddStatusExisting if the first send added it.
//
// For AddStatusExisting and AddStatusDeduplicated, Job.Data is the
// entry's payload, not the stored job's (see AddWithStatus).
//
// Entries run in order, so an entry that repeats an id or a
// deduplication key of an earlier entry in the same call is usually
// AddStatusExisting or AddStatusDeduplicated. After a Redis restart,
// the entries whose script had to be loaded again run after the others
// of their pipeline (see AddBulk), so which of them is created can
// change; each status reports what actually happened.
func (q *Queue[T]) AddBulkWithStatus(ctx context.Context, entries []BulkJob[T]) ([]BulkAddResult[T], error) {
	outs, err := q.addBulk(ctx, entries)
	if err != nil || outs == nil {
		return nil, err
	}
	results := make([]BulkAddResult[T], len(outs))
	for i, o := range outs {
		results[i] = BulkAddResult[T]{Job: o.job, Status: o.status, Err: o.statusErr()}
	}
	return results, nil
}

// addBulk is AddBulk and AddBulkWithStatus. The error is the validation
// error of an entry; then nothing was sent.
func (q *Queue[T]) addBulk(ctx context.Context, entries []BulkJob[T]) (outs []addOutcome[T], err error) {
	if len(entries) == 0 {
		return nil, nil
	}
	ctx, span := q.client.tracer.Start(ctx, SpanQueueAddBulk,
		slog.String(AttrQueue, q.name), slog.Int(AttrBulkSize, len(entries)))
	defer func() {
		if err != nil {
			span.SetError(err)
		}
		// 重複除去の当たりだけなら error として数えない (Add と同じ)。
		// 本当に失敗した entry があるときだけ、AddBulk と同じ形のエラーを作る。
		for _, o := range outs {
			if o.err != nil {
				_, bulkErr := legacyBulk(outs)
				span.SetError(bulkErr)
				break
			}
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

	// 重複除去と既存の ID の判定は、包んだスクリプトが Redis の中で 1 件ずつ
	// 行う。同じ呼び出しの中で同じキーや同じ ID が繰り返されても、後の
	// entry は先の entry が書いた後の状態を見るので、ここで覚えておく
	// 必要はない。
	outs = make([]addOutcome[T], len(entries))
	for start := 0; start < len(entries); start += addBulkChunk {
		end := min(start+addBulkChunk, len(entries))
		q.addChunk(ctx, entries[start:end], prepared[start:end], outs[start:end])
	}
	return outs, nil
}

// legacyBulk turns outcomes into what AddBulk returns.
func legacyBulk[T any](outs []addOutcome[T]) ([]*Job[T], error) {
	jobs := make([]*Job[T], len(outs))
	errs := make([]error, len(outs))
	failed := false
	for i, o := range outs {
		jobs[i] = o.job
		switch {
		case o.err != nil:
			errs[i] = o.err
		case o.dedupMatched:
			errs[i] = ErrDuplicateJob
		default:
			continue
		}
		failed = true
	}
	if failed {
		return jobs, &BulkAddError{Errs: errs}
	}
	return jobs, nil
}

// addChunk sends one pipeline of AddBulk and fills outs.
func (q *Queue[T]) addChunk(ctx context.Context, entries []BulkJob[T], prepared []*preparedAdd, outs []addOutcome[T]) {
	calls := make([]lua.Call, len(prepared))
	for i, pa := range prepared {
		calls[i] = pa.call
	}

	var results []any
	var errs []error
	if err := ctx.Err(); err != nil {
		// 送る前に ctx が終わっていれば、何も送っていないと言い切れる。
		// go-redis に渡すと、送ったかどうか分からないエラーと区別できない。
		results = make([]any, len(calls))
		errs = make([]error, len(calls))
		for i := range errs {
			errs[i] = lua.MarkNotRun(err)
		}
	} else {
		results, errs = q.client.scripts.RunBatch(ctx, q.client.rdb.Pipeline, calls)
	}
	for i, pa := range prepared {
		outs[i] = q.finishAdd(pa, entries[i].Payload, results[i], errs[i])
	}
}

// preparedAdd is one Add's validated options and encoded script call.
type preparedAdd struct {
	jobName     string
	timestampMs int64
	// script is the BullMQ add script the call runs, wrapped in the
	// matching status script (call.Name).
	script lua.ScriptName
	call   lua.Call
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
	if cfg.jobID != "" {
		if err := validateJobID(cfg.jobID); err != nil {
			return nil, err
		}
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
		args.DeduplicationKey = q.keys.Dedup(cfg.dedupID)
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
	pa.script = scriptName
	pa.call = lua.Call{Name: withStatusScript[scriptName], Keys: ks, Args: []any{argsBytes, dataJSON, optsBytes}}
	return pa, nil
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
