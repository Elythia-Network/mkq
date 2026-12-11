package mkq

import (
	"context"
	"fmt"

	"github.com/elythia-network/mkq/internal/lua"
)

// JobStatus names the Redis list or set a job ID sits in, as reported by
// Queue.GetJobStatus. The values other than JobStatusMissing and
// JobStatusDangling match the strings BullMQ's Job.getState returns.
//
// JobStatus is about where the job is, while JobState (returned by
// Queue.Get) is a snapshot of the job's HASH fields.
type JobStatus string

const (
	// JobStatusWaiting: the job is in the wait list, including while the
	// queue is paused (BullMQ 6 keeps paused jobs in wait), or in the
	// legacy paused list a BullMQ 5 pause left behind. BullMQ 6 has no
	// separate "paused" status, and neither does mkq: whether the queue is
	// paused is a property of the queue, read with Queue.IsPaused.
	//
	// The value is "waiting", as in BullMQ's getState, not "wait" like
	// JobBucketWait, which names the Redis key.
	JobStatusWaiting JobStatus = "waiting"
	// JobStatusActive: a worker has taken the job (the active list).
	JobStatusActive JobStatus = "active"
	// JobStatusDelayed: the job waits for its delay or retry backoff.
	JobStatusDelayed JobStatus = "delayed"
	// JobStatusPrioritized: the job waits in the prioritized set.
	JobStatusPrioritized JobStatus = "prioritized"
	// JobStatusCompleted: the job finished and is kept in the completed set.
	JobStatusCompleted JobStatus = "completed"
	// JobStatusFailed: the job failed for good and is kept in the failed set.
	JobStatusFailed JobStatus = "failed"
	// JobStatusWaitingChildren: a BullMQ flow parent waiting for its
	// children. mkq does not create flows; BullMQ producers in other
	// languages sharing the queue can.
	JobStatusWaitingChildren JobStatus = "waiting-children"
	// JobStatusMissing: the job has no HASH, and its ID is in none of the
	// sets and lists checked for JobStatusDangling. Either it never
	// existed, or it was removed (by RemoveJob, or by the retention of
	// completed and failed jobs). mkq-specific; BullMQ's getState does not
	// look at the HASH and reports such an ID as "unknown".
	//
	// A key of that name that is not a HASH (an ID that collides with
	// another key of the queue, such as "wait", "id" or "<id>:lock")
	// counts as no HASH. An ID that collides with another HASH of the
	// queue cannot be told apart from a job, such as "meta",
	// "repeat:<schedule id>" (the template of an mkq schedule), and
	// "<id>:processed" or "<id>:failed" (what a BullMQ flow parent keeps
	// of its children).
	//
	// The wait and legacy paused lists are not searched when the HASH is
	// missing, so an ID left only in one of them is reported as
	// JobStatusMissing, not JobStatusDangling. Searching them costs O(N)
	// per lookup, and looking up IDs that no longer exist (removed by
	// retention, say) is the common case.
	JobStatusMissing JobStatus = "missing"
	// JobStatusDangling: the job has no HASH, but its ID is still in the
	// completed, failed, delayed, prioritized or waiting-children set, or
	// in the active list. Normal operation never leaves a job like this;
	// it points at partly lost data. mkq-specific; BullMQ's getState would
	// report the set or list the ID is in. When no key of that name
	// exists at all, Queue.Get returns ErrJobNotFound for it. It is not what BullMQ calls an orphaned job
	// (data with no state entry); that is JobStatusUnknown.
	JobStatusDangling JobStatus = "dangling"
	// JobStatusUnknown: the HASH exists but the ID is in none of the lists
	// and sets above. Under the same conditions BullMQ's getState also
	// returns "unknown". BullMQ calls such a job an orphaned job, and its
	// Queue.removeOrphanedJobs removes them.
	//
	// mkq's scripts move a job between the lists and sets atomically, so
	// they do not leave a job like this. BullMQ did: its removeOrphanedJobs
	// documentation names a regression introduced in v5.66.6 (#3694), where
	// removing jobs by max age dropped them from the state set but left
	// their data behind. Other than that, it points at lost or hand-edited
	// data.
	JobStatusUnknown JobStatus = "unknown"
)

// getJobStatusChunk is how many IDs GetJobStatuses sends in one pipeline.
//
// **AddBulk の 1000 より小さい。** 上限は 2 つの時間を縛る。1 つは応答を
// 読む ReadTimeout (既定 3 秒)。もう 1 つは Redis 全体を止める時間で、
// Redis は 1 つのクライアントの pipeline を、受け取ってバッファにある分だけ
// 続けて実行するので、その間は Worker のロックの延長なども待たされる。
//
// 1 件の照会で一番重いのは、HASH はあるのにどこにも無い (unknown) ID と、
// wait の末尾にいる古い waiting のジョブで、LPOS でリストを最後まで読む。
// 100 万件のリストを LPOS で最後まで読むと 1 回で約 27ms かかった
// (redis:7-alpine、手元の実測)。20 件なら最悪でも約 27ms × 20 ≒ 0.54 秒。
// この見積もりは長いリスト 1 本分で、unknown の ID は active / wait /
// paused の 3 本を読む。BullMQ 6 では paused は通常空で、active は並行数
// ぶんしか無いので、実際に長くなるのは wait だけになる。往復の回数は
// 1 件ずつ送るのに比べ 1/20 になる。
const getJobStatusChunk = 20

// GetJobStatus reports which list or set of the queue jobID is in right
// now. It runs one Lua script, so the HASH check and the lookups see one
// consistent moment. When the HASH exists, the order of the lookups is
// that of BullMQ's getState (completed, failed, delayed, prioritized,
// active, wait, paused, waiting-children). When it does not, the result
// is JobStatusDangling or JobStatusMissing (see there).
//
// The result is what Redis held when the script ran. A worker or another
// client can move the job right after, so treat it as an observation, not
// a guarantee.
//
// It costs O(1) for each set and O(N) for each of the active, wait and
// legacy paused lists, which are searched with LPOS (Redis 6.0.6 or
// later). The worst cases are a job in no list or set (JobStatusUnknown)
// and an old job near the end of a long wait list; without a HASH, only
// the sets and the active list are searched.
//
// Unlike GetJobStatuses, the script is sent as one command, which
// go-redis may send again after a lost reply (it reads only, and one
// lookup is short).
//
// An empty jobID is rejected.
func (q *Queue[T]) GetJobStatus(ctx context.Context, jobID string) (JobStatus, error) {
	if jobID == "" {
		return "", fmt.Errorf("mkq: jobID must be non-empty")
	}
	call := q.jobStatusCall(jobID)
	res, err := q.client.scripts.Run(ctx, call.Name, call.Keys, call.Args...)
	if err != nil {
		return "", fmt.Errorf("mkq: getJobStatus %s: %w", jobID, err)
	}
	return parseJobStatus(res)
}

// GetJobStatuses is GetJobStatus for many IDs. The result has one status
// per ID, in the order of jobIDs; an ID given twice is looked up twice.
//
// Each ID is looked up by its own run of the script, so each status is
// consistent on its own, but the statuses are not one snapshot of the
// queue: jobs can move between two lookups, so two statuses may describe
// different moments, and an ID given twice may get two different
// statuses. The runs are sent in pipelines of up to 20 IDs, so a large
// call costs one round trip per 20 IDs. Splitting the lookups into
// separate runs bounds how long each one holds Redis, but does not
// promise that other clients are served between two runs of the same
// pipeline.
//
// A pipeline is sent again only when it could not be sent at all (a
// failed dial or a pool timeout). A timeout or other failure after it was
// sent is returned as an error rather than resent by go-redis, so a slow
// pipeline does not run its heavy lookups several times over. A call that
// Redis did not run because it no longer knew the script (NOSCRIPT, after
// a SCRIPT FLUSH or a restart) is sent once more after loading the script
// again. The lookups
// only read, so the caller may simply call again. On any error (including
// an empty ID, which is rejected before anything is sent, or a cancelled
// ctx) GetJobStatuses returns nil and the error.
func (q *Queue[T]) GetJobStatuses(ctx context.Context, jobIDs []string) ([]JobStatus, error) {
	if len(jobIDs) == 0 {
		return nil, nil
	}
	for i, id := range jobIDs {
		if id == "" {
			return nil, fmt.Errorf("mkq: GetJobStatuses entry %d: jobID must be non-empty", i)
		}
	}
	out := make([]JobStatus, len(jobIDs))
	for start := 0; start < len(jobIDs); start += getJobStatusChunk {
		end := min(start+getJobStatusChunk, len(jobIDs))
		calls := make([]lua.Call, 0, end-start)
		for _, id := range jobIDs[start:end] {
			calls = append(calls, q.jobStatusCall(id))
		}
		results, errs := q.client.scripts.RunBatch(ctx, q.client.rdb.Pipeline, calls)
		for k := range calls {
			i := start + k
			if errs[k] != nil {
				return nil, fmt.Errorf("mkq: GetJobStatuses entry %d (%s): %w", i, jobIDs[i], errs[k])
			}
			st, err := parseJobStatus(results[k])
			if err != nil {
				return nil, fmt.Errorf("mkq: GetJobStatuses entry %d (%s): %w", i, jobIDs[i], err)
			}
			out[i] = st
		}
	}
	return out, nil
}

// jobStatusCall builds the getJobStatus-9 invocation for jobID. The first
// eight keys are in the order of BullMQ's getStateV2-8.lua.
func (q *Queue[T]) jobStatusCall(jobID string) lua.Call {
	return lua.Call{
		Name: lua.GetJobStatus,
		Keys: []string{
			q.keys.Completed(),
			q.keys.Failed(),
			q.keys.Delayed(),
			q.keys.Active(),
			q.keys.Wait(),
			q.keys.Paused(),
			q.keys.WaitingChildren(),
			q.keys.Prioritized(),
			q.keys.Job(jobID),
		},
		Args: []any{jobID},
	}
}

// parseJobStatus checks the script's reply against the statuses it can
// return.
func parseJobStatus(res any) (JobStatus, error) {
	var s string
	switch v := res.(type) {
	case string:
		s = v
	case []byte:
		s = string(v)
	default:
		return "", fmt.Errorf("mkq: unexpected getJobStatus result %T: %v", res, res)
	}
	switch st := JobStatus(s); st {
	case JobStatusWaiting, JobStatusActive, JobStatusDelayed, JobStatusPrioritized,
		JobStatusCompleted, JobStatusFailed, JobStatusWaitingChildren,
		JobStatusMissing, JobStatusDangling, JobStatusUnknown:
		return st, nil
	default:
		return "", fmt.Errorf("mkq: unexpected getJobStatus result %q", s)
	}
}
