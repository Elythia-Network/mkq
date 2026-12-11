package mkq

import "time"

// AddOption customises a single Queue.Add call.
type AddOption func(*addConfig)

// QueueOption customises a Queue at Define time.
type QueueOption func(*queueConfig)

type queueConfig struct {
	// reserved for follow-up PRs (concurrency, rate limit, retention).
}

type addConfig struct {
	jobID            string
	jobName          string
	jobNameSet       bool // distinguishes "WithJobName never called" from "called with empty name"
	delay            time.Duration
	attempts         int
	priority         uint32
	lifo             bool
	backoff          *BackoffStrategy
	keepCompleted    *int
	keepFailed       *int
	keepCompletedAge *time.Duration
	keepFailedAge    *time.Duration
	dedupID          string
	dedupTTL         time.Duration
	dedupSet         bool // distinguishes "WithDeduplication never called" from "called with empty id"
}

// WithJobID forces the job id instead of letting Redis INCR allocate
// one. BullMQ uses this to deduplicate enqueue at the application
// layer ("if a job with this id already exists, do nothing").
//
// The add fails with ErrInvalidJobID, without sending anything to
// Redis, when the id
//   - is an integer as BullMQ tells one (`${parseInt(id, 10)}` === id,
//     e.g. "42" or "-1", but not "042"), since an id allocated to a job
//     without WithJobID may take it;
//   - starts with "0:";
//   - contains ":" but does not split into exactly three segments;
//   - names one of the queue's own keys, such as "meta", "wait" or "id",
//     or starts with "de:", "dn:", "metrics:", "repeat:" or "mkq:", under
//     which the queue keeps its deduplication keys, the jobs held back
//     by deduplication, the metrics, the schedulers (and the ids of the
//     jobs a scheduler adds) and mkq's own keys.
//
// The first three rules are BullMQ's: Queue.add in BullMQ refuses the
// same ids (its addBulk does not check "0:"). BullMQ does not check the
// last; it keeps the three-segment form for the jobs of its legacy
// repeatable jobs, "repeat:<key>:<ms>", which it builds itself. An empty
// id lets Redis allocate one, as if WithJobID were not given.
//
// Only this queue's keys are checked. If another queue in the same
// prefix is named after this one plus ":" and more (queues "tenant" and
// "tenant:a:deliver"), its keys sit under this queue's, and a
// three-segment id such as "a:deliver:wait" names one of them.
func WithJobID(id string) AddOption {
	return func(c *addConfig) { c.jobID = id }
}

// WithJobName overrides the per-job BullMQ `name` field, which mkq
// otherwise sets to the queue name. The handler observes the value
// via Job.Name and bull-board displays it as the job's label.
//
// The primary use case is adapter-side per-task-type fan-out: a
// single mkq Queue can carry multiple logical task types whose
// dispatch the handler decodes from Job.Name. mk-go's MkqDriver
// uses this to map asynq-style `mux.HandleFunc(taskType, ...)`
// registration onto mkq's per-queue Process.
//
// An empty name is rejected by Queue.Add (use the option to set a
// real name, omit it to fall back to the queue-name default).
func WithJobName(name string) AddOption {
	return func(c *addConfig) {
		c.jobName = name
		c.jobNameSet = true
	}
}

// WithDelay schedules the job to first become eligible after d. The
// job lands on the delayed ZSET; a worker (or scheduler tick)
// promotes it once the timestamp is reached.
func WithDelay(d time.Duration) AddOption {
	return func(c *addConfig) { c.delay = d }
}

// WithAttempts sets the maximum number of attempts before the job is
// considered permanently failed.
func WithAttempts(n int) AddOption {
	return func(c *addConfig) { c.attempts = n }
}

// WithPriority sets the BullMQ priority. Valid range is 1..2^21-1;
// smaller numbers run first. 0 disables prioritization (the job lands
// on the wait LIST instead of the prioritized ZSET).
func WithPriority(p uint32) AddOption {
	return func(c *addConfig) { c.priority = p }
}

// WithLifo flips the wait list push direction so the job is processed
// LIFO instead of FIFO. Has no effect on priority or delayed jobs.
func WithLifo(lifo bool) AddOption {
	return func(c *addConfig) { c.lifo = lifo }
}

// WithBackoff sets the retry backoff strategy.
func WithBackoff(b BackoffStrategy) AddOption {
	return func(c *addConfig) { c.backoff = &b }
}

// WithKeepCompleted bounds the size of the completed ZSET. n==0 makes
// each completed job removed immediately (BullMQ removeOnComplete=true);
// n>0 keeps the most recent n entries via the vendored
// removeJobsByMaxCount Lua. Not calling WithKeepCompleted preserves
// BullMQ's default (keep all completed jobs).
//
// n must be >= 0. Negative values are forwarded as-is to the
// vendored Lua, where BullMQ's `maxCount > 0` guard skips trimming —
// the practical effect is identical to "keep all", but the value is
// not normalised here so callers should treat negatives as
// programmer error.
func WithKeepCompleted(n int) AddOption {
	return func(c *addConfig) { c.keepCompleted = &n }
}

// WithKeepFailed bounds the size of the failed ZSET, mirroring
// WithKeepCompleted's semantics (and its n>=0 expectation) for the
// failure path.
func WithKeepFailed(n int) AddOption {
	return func(c *addConfig) { c.keepFailed = &n }
}

// WithKeepCompletedAge drops completed jobs older than age relative
// to each subsequent finalisation tick. Mirrors BullMQ's
// `removeOnComplete: { age: <seconds> }`. Resolution is one second;
// a sub-second value rounds to zero and the age is left off the wire
// entirely, so nothing is trimmed by age — on any worker, not just
// mkq's. Use WithKeepCompleted(0) to mean "remove immediately".
//
// Combine with WithKeepCompleted to cap by both count and age in
// the same call (BullMQ's `{count, age}` shape).
func WithKeepCompletedAge(age time.Duration) AddOption {
	return func(c *addConfig) { c.keepCompletedAge = &age }
}

// WithKeepFailedAge is the failed-side analogue of
// WithKeepCompletedAge.
func WithKeepFailedAge(age time.Duration) AddOption {
	return func(c *addConfig) { c.keepFailedAge = &age }
}

// WithDeduplication opts the Add into BullMQ's deduplication wire
// path. Within ttl from the previous Add carrying the same id, a
// repeat Add does NOT create a new job — it returns the prior job's
// handle alongside ErrDuplicateJob.
//
// id must be non-empty; an empty id surfaces as an error from
// Queue.Add. ttl <= 0 disables auto-expiry of the dedup key (the
// key sticks until the corresponding job is finalised; matches
// BullMQ's "no ttl" branch).
//
// TTL resolution is one millisecond — sub-millisecond values
// truncate to zero and therefore behave like ttl <= 0 (no auto-
// expiry, key persists until job finalisation). Callers that
// expected a microsecond-grained window should round up to the
// nearest millisecond explicitly.
//
// Wire compatibility: this is BullMQ's `JobsOptions.deduplication`,
// stored at `{prefix}:{queue}:de:<id>` with PX ttl. mkq reads the
// dedup key inside the same Lua call that runs BullMQ's add script to
// surface ErrDuplicateJob (AddStatusDeduplicated with AddWithStatus),
// so the detection holds under concurrent writers. The one exception
// is Add's own script resent by go-redis (see ErrDuplicateJob).
func WithDeduplication(id string, ttl time.Duration) AddOption {
	return func(c *addConfig) {
		c.dedupID = id
		c.dedupTTL = ttl
		c.dedupSet = true
	}
}

// WithUnique is the asynq-compat alias for WithDeduplication. Lets
// mk-go's adapter keep the asynq.Unique(ttl) call sites readable
// while internally translating to BullMQ's wire path.
//
// asynq derives the dedup id from `task.Type() + sha256(payload)`;
// adapters that want strict asynq parity should reproduce that
// derivation when constructing the id arg.
func WithUnique(id string, ttl time.Duration) AddOption {
	return WithDeduplication(id, ttl)
}
