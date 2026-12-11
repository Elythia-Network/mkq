package mkq

import (
	"errors"
	"fmt"
	"time"
)

// ErrPriorityWithDelay is returned by Queue.Add when both WithPriority
// and WithDelay are supplied. BullMQ stores the priority in the HASH
// but the dispatch is delayed-only, so the priority would not affect
// dequeue ordering — surfacing the conflict avoids a silent footgun.
//
// A future PR may add a combined dispatch (delayed + prioritized) that
// removes this restriction.
var ErrPriorityWithDelay = errors.New("mkq: WithPriority cannot be combined with WithDelay")

// ErrInvalidJobID is returned by Queue.Add, Queue.AddWithStatus,
// Queue.AddBulk and Queue.AddBulkWithStatus when the id given to
// WithJobID cannot be a job id. Nothing is sent to Redis. See
// WithJobID for the rules.
var ErrInvalidJobID = errors.New("mkq: invalid job id")

// ErrUnrecoverable, when wrapped into a handler's returned error,
// instructs the worker to skip the retry path even if WithAttempts
// would otherwise allow another attempt. The job transitions straight
// to failed.
//
// This mirrors BullMQ's UnrecoverableError class for foreign-language
// workers: bull-board reports the same final-failed shape regardless
// of whether the rejection came from a JS Worker or mkq.
//
//	return fmt.Errorf("invalid input: %w", mkq.ErrUnrecoverable)
var ErrUnrecoverable = errors.New("mkq: unrecoverable error (skip retry)")

// ErrJobNotFound is returned by Queue.Get and the mutation methods
// (UpdateProgress / UpdateData / Log) when the BullMQ HASH for the
// target jobID is missing — the job either never existed, was
// removed via WithKeepCompleted(0), or expired from a separate
// retention policy.
var ErrJobNotFound = errors.New("mkq: job not found")

// ErrJobDecode marks a failure to decode a job's BullMQ `data` field
// into the payload type T. Every *JobDecodeError matches it through
// errors.Is, so a caller can tell a job that will never decode (a
// payload written by another producer, a schema that moved on) from a
// Redis transport error, a context cancellation or ErrJobNotFound,
// none of which carry this mark:
//
//	job, state, err := queue.Get(ctx, jobID)
//	switch {
//	case errors.Is(err, mkq.ErrJobNotFound):
//	case errors.Is(err, mkq.ErrJobDecode):
//		// quarantine: retrying the read will not help
//	case err != nil:
//		// transient; retry later
//	}
//
// Any error a JobDataUnmarshaler (or a json.Unmarshaler within T)
// returns carries the mark, even one it wrapped from a transient failure
// (say, fetching the body from other storage). An unmarshaler that can
// fail transiently should return its own sentinel, and the caller should
// check for it before ErrJobDecode.
var ErrJobDecode = errors.New("mkq: job data decode failed")

// JobDecodeError is the error Queue.Get returns, and Queue.ListJobs
// sets (wrapped) as ListedJob.Err, when a job's `data` field cannot be
// decoded into T, whether by encoding/json or by a JobDataUnmarshaler
// implementation.
//
// When a worker fails to decode the job it fetched, the handler does not
// run and the attempt fails with this error (wrapped). By default that is
// an ordinary failed attempt, retried under WithAttempts; a Worker given
// WithUnrecoverableDecodeErrors fails the job at once instead. Either way,
// an unmarshaler error that wraps a DelayedError puts the job back in
// delayed, and one that wraps ErrUnrecoverable fails the job at once even
// without the option (see JobDataUnmarshaler). The error
// is not returned to the caller: it reaches BackoffContext.Err when the
// attempt is retried, and the tracer's span only when the job fails for
// good (no attempt left, no retry delay, or WithUnrecoverableDecodeErrors);
// the job's failedReason in Redis keeps only its text. An error a handler
// returns may also wrap a JobDecodeError for another job (one it read
// with Queue.Get, say); compare JobID with the job being processed to
// tell them apart. WithUnrecoverableDecodeErrors does not look at the
// handler's error, so such an error is retried as usual.
//
// It matches ErrJobDecode via errors.Is, and unwraps to the decoder's
// own error, so errors.Is / errors.As still reach a
// *json.SyntaxError, a *json.UnmarshalTypeError or a sentinel returned
// by UnmarshalJobData.
type JobDecodeError struct {
	// JobID is the id of the job whose data failed to decode.
	JobID string
	// Err is the error returned by the decoder.
	Err error
}

// Error returns "unmarshal data: " followed by the decoder's error,
// without the job id. Queue.Get returns the error as is; Queue.ListJobs
// (in ListedJob.Err) and the worker wrap it with the job id.
func (e *JobDecodeError) Error() string {
	// v1.7.0 までと同じ文言にする。Worker ではこの文字列が failedReason として
	// Redis に残り、BullMQ の UI や監視が読むため (#191)。
	return fmt.Sprintf("unmarshal data: %v", e.Err)
}

// Unwrap returns the decoder's error.
func (e *JobDecodeError) Unwrap() error { return e.Err }

// Is reports whether target is ErrJobDecode.
func (e *JobDecodeError) Is(target error) bool { return target == ErrJobDecode }

// ErrJobDetached is returned by Job mutation methods when the Job
// was constructed without a queue back-pointer (e.g. zero-valued
// for tests). All Job values produced by the mkq API — Queue.Add,
// Queue.Get, and the handler-dispatch path — carry the back-pointer
// automatically.
var ErrJobDetached = errors.New("mkq: job has no queue back-pointer (constructed outside mkq?)")

// ErrJobActive is returned by Queue.RemoveJob when the target job
// is currently locked (in active state). BullMQ's removeJob-2.lua
// returns 0 in this case; mkq surfaces it as ErrJobActive so callers
// can retry after the in-flight handler finishes.
var ErrJobActive = errors.New("mkq: job is active (locked) and cannot be removed")

// ErrJobIsScheduler is returned by Queue.RemoveJob when the job is
// the current iteration of a recurring schedule (jobId begins with
// "repeat:"). Removing such a job individually would orphan the
// schedule; use Queue.RemoveSchedule for the whole schedule instead.
// BullMQ's removeJob-2.lua returns -8 in this case.
var ErrJobIsScheduler = errors.New("mkq: job is owned by a scheduler; use RemoveSchedule")

// ErrJobNotInDelayed is returned by Queue.PromoteJob when the
// target job is not currently in the delayed ZSET (already promoted,
// already finished, or never delayed). BullMQ's promote-9.lua
// returns -3 in this case.
var ErrJobNotInDelayed = errors.New("mkq: job is not in the delayed state")

// ErrJobNotInExpectedState is returned by Queue.RetryJob when the
// target job is not in the source state requested via
// WithRetryFromState (default: "failed"). BullMQ's reprocessJob-9.lua
// returns -3 in this case.
var ErrJobNotInExpectedState = errors.New("mkq: job is not in the expected source state for retry")

// ErrDuplicateJob is returned by Queue.Add (alongside a Job[T]
// handle) when WithDeduplication / WithUnique suppresses the new
// enqueue because a prior job with the same dedup id is still
// within its TTL window (two cases below where a job was added
// anyway). Callers can errors.Is-check this sentinel
// to distinguish "I just enqueued" from "the prior job is still
// pending."
//
// The returned Job[T] is a partial view: only Job.ID is the
// surviving job's identity (the lua returns the prior job's id
// here). Job.Data and Job.Timestamp are the *current call's*
// values — mkq cannot fish the prior payload out of Redis without
// a second round trip, so callers who need it should follow up with
// Queue.Get(jobID).
//
// Detection is atomic: mkq reads the dedup key inside the same Lua
// call that adds the job. ErrDuplicateJob means the dedup key held
// the returned job id before the call. Two cases differ. First, Add
// lets go-redis resend the script after the reply was lost, and if
// the first run added the job and wrote the dedup key, the resent run
// usually sees that key (unless the job was already processed and
// removed in between) and reports this call's own job as a hit
// (ErrDuplicateJob). mkq_jobs_added_total, which counts only the runs
// that report a new job, then misses the job the first run added.
// AddWithStatus does not resend.
//
// Second, when WithJobID names the id held by a
// deduplication key without a TTL whose job is gone, BullMQ drops the
// stale key and adds the job again. Add reports that as ErrDuplicateJob,
// as before AddWithStatus existed, but the job was added and is counted
// in mkq_jobs_added_total (AddWithStatus reports AddStatusCreated).
var ErrDuplicateJob = errors.New("mkq: job suppressed by deduplication; existing job returned")

// ErrAddOutcomeUnknown is matched by the error of Queue.AddWithStatus
// and of each Queue.AddBulkWithStatus entry whose status is
// AddStatusUnknown: the job may or may not have been added. The
// request may have reached Redis and the reply was lost, the script
// failed with an error after it started to run (its earlier writes
// remain), or Redis or a proxy answered with an error reply that is not
// known to come before a script runs. The error also matches the
// underlying transport, context or redis.Error error.
var ErrAddOutcomeUnknown = errors.New("mkq: add outcome unknown")

// DelayedError, when returned (or wrapped) by a handler, moves the job
// back to the delayed set for Delay without consuming an attempt. The
// job keeps its ID and history, and is dispatched again once the delay
// elapses, with the same number of attempts left as before. The same
// holds when a JobDataUnmarshaler returns (or wraps) one while the worker
// rebuilds the job; the handler then does not run.
//
// Use it when the job itself is fine but now is the wrong time to run
// it — the downstream it talks to is known to be down, or asked to be
// left alone for a while — so that waiting does not eat into the retry
// budget meant for real failures.
//
//	if breakerOpen(host) {
//		return nil, fmt.Errorf("%s is down: %w", host, mkq.Delay(time.Until(nextProbe)))
//	}
//
// This mirrors BullMQ's DelayedError, which a JS handler throws after
// job.moveToDelayed: the transition is the same moveToDelayed script
// with its skip-attempt flag set, so nothing changes on the wire.
//
// A Delay of zero or less makes the job eligible again right away; it
// still goes through the delayed set and is never counted as a failure.
//
// If an error wraps both a DelayedError and ErrUnrecoverable, the delay
// wins: the job is put back rather than failed.
type DelayedError struct {
	Delay time.Duration
}

func (e *DelayedError) Error() string {
	return fmt.Sprintf("mkq: job delayed for %s", e.Delay)
}

// Delay returns a *DelayedError asking the worker to put the job back
// for d without consuming an attempt. See DelayedError.
func Delay(d time.Duration) error {
	return &DelayedError{Delay: d}
}
