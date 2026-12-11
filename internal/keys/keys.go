// Package keys builds BullMQ-compatible Redis keys.
//
// BullMQ namespaces every queue under "{prefix}:{queue}:..." with ":" as a
// separator. The exact set of keys mkq cares about is documented in
// mkq-design.md §5.1; the helpers below mirror BullMQ verbatim so vendored
// Lua scripts and foreign workers see identical layout.
package keys

import (
	"strconv"
	"strings"
)

// DefaultPrefix is BullMQ's default keyPrefix when none is configured.
const DefaultPrefix = "bull"

// Builder produces the per-queue key set. Build it once per Queue and
// reuse: every method is a deterministic string concatenation.
type Builder struct {
	// Prefix is the BullMQ "keyPrefix" (e.g. "bull" or "host:bull").
	Prefix string
	// Queue is the queue name (e.g. "deliver").
	Queue string
}

// New constructs a Builder, defaulting Prefix to DefaultPrefix when empty.
func New(prefix, queue string) Builder {
	if prefix == "" {
		prefix = DefaultPrefix
	}
	return Builder{Prefix: prefix, Queue: queue}
}

// Base returns the queue-level prefix that all keys share, including the
// trailing ":". BullMQ Lua scripts pass this as args[1] (key prefix).
func (b Builder) Base() string {
	return b.Prefix + ":" + b.Queue + ":"
}

// Wait, Active, Delayed, Prioritized, Completed, Failed, Paused — top
// level state keys.
func (b Builder) Wait() string        { return b.Base() + "wait" }
func (b Builder) Active() string      { return b.Base() + "active" }
func (b Builder) Delayed() string     { return b.Base() + "delayed" }
func (b Builder) Prioritized() string { return b.Base() + "prioritized" }
func (b Builder) Completed() string   { return b.Base() + "completed" }
func (b Builder) Failed() string      { return b.Base() + "failed" }
func (b Builder) Paused() string      { return b.Base() + "paused" }
func (b Builder) Stalled() string     { return b.Base() + "stalled" }

// WaitingChildren is the ZSET of parent jobs waiting for their children
// (BullMQ flows). mkq never writes it, but BullMQ producers in other
// languages can, so status lookups read it.
func (b Builder) WaitingChildren() string { return b.Base() + "waiting-children" }

// StalledCheck is BullMQ's per-queue TTL guard preventing concurrent
// workers from all running the stalled scan simultaneously.
func (b Builder) StalledCheck() string { return b.Base() + "stalled-check" }

// Meta is the queue-global HASH (paused flag, limiter config, etc.).
func (b Builder) Meta() string { return b.Base() + "meta" }

// ID is the INCR counter for auto-generated job ids.
func (b Builder) ID() string { return b.Base() + "id" }

// Marker is BullMQ's blocking-worker wakeup ZSET.
func (b Builder) Marker() string { return b.Base() + "marker" }

// PriorityCounter (BullMQ "pc") breaks ties between equal-priority jobs
// to preserve FIFO within a priority bucket.
func (b Builder) PriorityCounter() string { return b.Base() + "pc" }

// Events is the Redis Stream that BullMQ QueueEvents subscribes to.
func (b Builder) Events() string { return b.Base() + "events" }

// Limiter is the rate-limiter token bucket HASH.
func (b Builder) Limiter() string { return b.Base() + "limiter" }

// Repeat is the ZSET of repeat job templates.
func (b Builder) Repeat() string { return b.Base() + "repeat" }

// Schedule returns the per-scheduleID HASH key under the repeat
// namespace. BullMQ stores each scheduler's template (data, opts,
// every, ic counter) at `{prefix}:{queue}:repeat:<scheduleID>`.
func (b Builder) Schedule(scheduleID string) string {
	return b.Base() + "repeat:" + scheduleID
}

// Dedup returns the per-id deduplication key BullMQ writes when an
// Add carries `opts.de` (deduplication options). The composition
// `{prefix}:{queue}:de:<id>` mirrors BullMQ TS's
// `${queueKeys.de}:${job.deduplicationId}` from scripts.ts addJob.
func (b Builder) Dedup(id string) string {
	return b.Base() + "de:" + id
}

// Metrics returns the BullMQ-spec per-target metrics HASH key
// (`{prefix}:{queue}:metrics:{target}`). Companion data LIST lives at
// the same key with `:data` appended; collectMetrics in
// moveToFinished-14.lua does the suffixing itself, so callers never
// need a separate MetricsData helper. target is "completed" or
// "failed" — callers are expected to derive it from a JobBucket.
func (b Builder) Metrics(target string) string {
	return b.Base() + "metrics:" + target
}

// Job returns the per-job HASH key.
func (b Builder) Job(jobID string) string { return b.Base() + jobID }

// JobLogs returns the per-job log LIST key.
func (b Builder) JobLogs(jobID string) string { return b.Job(jobID) + ":logs" }

// JobLock returns the per-job lock STRING key.
func (b Builder) JobLock(jobID string) string { return b.Job(jobID) + ":lock" }

// JobUint is a convenience for callers that have a numeric job id.
func (b Builder) JobUint(jobID uint64) string {
	return b.Base() + strconv.FormatUint(jobID, 10)
}

// queueKeyNames are the names of the queue's own keys that sit beside
// the job HASHes under Base(). A job id equal to one of them would
// name the same Redis key as the queue's own key. "de" is in BullMQ's
// key list though nothing writes it.
var queueKeyNames = map[string]struct{}{
	"wait": {}, "active": {}, "delayed": {}, "prioritized": {},
	"completed": {}, "failed": {}, "paused": {}, "stalled": {},
	"waiting-children": {}, "stalled-check": {}, "meta": {}, "id": {},
	"marker": {}, "pc": {}, "events": {}, "limiter": {}, "repeat": {},
	"de": {},
}

// queueKeyFamilies are the first segments of the queue's own keys that
// take a further name after a ":". A job id of the form
// "<family>:<a>:<b>" names one of them:
//   - "de": the deduplication key of the id "a:b" (Dedup);
//   - "dn": the job the vendored scripts keep for that deduplication id
//     to add again once the active job finishes;
//   - "metrics": the data LIST of a metrics key (Metrics);
//   - "repeat": the scheduler "a:b" (Schedule), and the ids a scheduler
//     gives the jobs it adds ("repeat:<scheduleID>:<ms>");
//   - "mkq": mkq's own keys, such as a worker's wake key
//     ("mkq:wake:<uuid>").
var queueKeyFamilies = []string{"de", "dn", "metrics", "repeat", "mkq"}

// CollidesWithQueueKey reports whether a job HASH with id jobID, at
// Job(jobID), would be the same Redis key as one of the queue's own
// keys: those built by the other Builder methods, those the vendored
// Lua scripts build from the prefix, and mkq's own.
//
// Only this queue's keys are checked. A queue whose name is this
// queue's name followed by ":" and more (queues "tenant" and
// "tenant:a:deliver") keeps its keys under this queue's Base(), so a
// three-segment id such as "a:deliver:wait" still names one of the
// other queue's keys.
func CollidesWithQueueKey(jobID string) bool {
	if _, ok := queueKeyNames[jobID]; ok {
		return true
	}
	for _, f := range queueKeyFamilies {
		if strings.HasPrefix(jobID, f+":") {
			return true
		}
	}
	return false
}
