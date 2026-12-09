package mkq

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elythia-network/mkq/internal/keys"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// SharedWaiter lets the Workers of one queue share a single wait on the
// queue's marker, instead of each dispatcher blocking in its own BZPOPMIN
// (#153). Pass it to each Worker with WithSharedWaiter.
//
// A dispatcher with nothing to do asks the SharedWaiter to wake it. The
// SharedWaiter keeps one BZPOPMIN on the marker while at least one
// dispatcher is waiting, and hands each marker it takes to one waiting
// dispatcher, the way a marker wakes one blocked BZPOPMIN. The dequeue
// scripts put the marker back while work is left, so the wake-ups chain
// as they do without sharing. A delay marker carries its due time to the
// dispatcher it wakes, which then waits for that time (#150).
//
// The point is the many Workers with one slot each that a caller runs to
// resize a queue at run time: with N of them, N connections sit blocked
// in BZPOPMIN and each wakes on its own idle timeout. Workers sharing one
// SharedWaiter hold one such connection between them. The Redis layout
// and the scripts do not change.
//
// A SharedWaiter starts with the first Worker that uses it and stops when
// the last one stops; a later Worker starts it again. It is safe for
// concurrent use.
type SharedWaiter struct {
	rdb    redis.UniversalClient
	marker string
	prefix string // queue key base, to check a Worker's queue
	logger Logger

	mu      sync.Mutex
	users   int           // Workers using the waiter
	waiting []*markerWait // dispatchers waiting, oldest first
	gen     *waiterGen    // the running loop, nil when stopped

	// wakes counts the dispatchers woken by a marker or a timeout. Tests
	// read it.
	wakes atomic.Int64
}

// waiterGen is one run of the loop, from the first Worker to the last.
//
// **世代ごとに wake key と kick を分ける。** 最後の Worker が止まる途中で
// 次の Worker が始めると、止まる loop と始まる loop が同時にいる。同じ wake
// key だと、止める合図を新しい loop が取って古い loop が最後まで待ち続けたり、
// 古い loop の後片付けの DEL が新しい loop の切り上げの合図を消したりする。
type waiterGen struct {
	wakeKey string
	kick    chan struct{} // a dispatcher started waiting
	stop    chan struct{} // closed to stop the loop
	done    chan struct{} // closed when the loop has returned
	// blockingUntil is when the BZPOPMIN in flight times out (zero when
	// none is in flight). Guarded by SharedWaiter.mu.
	blockingUntil time.Time
}

// markerWait is one dispatcher waiting for a marker.
type markerWait struct {
	ch       chan markerResult // buffered (1): the loop never blocks on it
	deadline time.Time
	// precise is set for a wait that must end on time: the delay owner
	// waiting for the due time (#150). Others may wake up to a second late.
	precise bool
	// sawSuccess is set once a BZPOPMIN made during this wait timed out
	// cleanly. Guarded by SharedWaiter.mu.
	sawSuccess bool
}

type markerResult struct {
	ts     int64 // delay marker's due time (ms), 0 for any other marker
	marker bool  // a marker was taken for this waiter
	err    error
}

// NewSharedWaiter returns a SharedWaiter for q's marker, or nil for a nil
// q (WithSharedWaiter(nil) shares nothing).
func NewSharedWaiter[T any](q *Queue[T]) *SharedWaiter {
	if q == nil {
		return nil
	}
	return newSharedWaiter(q.client, q.keys)
}

func newSharedWaiter(c *Client, b keys.Builder) *SharedWaiter {
	return &SharedWaiter{
		rdb:    c.rdb,
		marker: b.Marker(),
		prefix: b.Base(),
		logger: c.logger,
	}
}

// testSharedWaiterFor, when set by a test, gives every Worker that was not
// passed WithSharedWaiter one SharedWaiter per client and queue, so the
// whole test suite can run with sharing (MKQ_TEST_SHARED_WAITER=1).
var testSharedWaiterFor func(c *Client, b keys.Builder) *SharedWaiter

// WithSharedWaiter makes the Worker wait for work through sw instead of
// its own BZPOPMIN. sw must be made for the queue passed to Process, on
// the same Client. A nil sw shares nothing.
func WithSharedWaiter(sw *SharedWaiter) WorkerOption {
	return func(c *workerConfig) { c.sharedWaiter = sw }
}

// acquire registers a Worker and starts the loop if it is not running.
func (s *SharedWaiter) acquire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.users++
	if s.gen != nil {
		return
	}
	g := &waiterGen{
		wakeKey: s.prefix + "mkq:wake:shared:" + uuid.NewString(),
		kick:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	s.gen = g
	go s.loop(g)
}

// release unregisters a Worker and stops the loop after the last one.
// It returns once that loop has returned.
func (s *SharedWaiter) release() {
	s.mu.Lock()
	s.users--
	g := s.gen
	if s.users > 0 || g == nil {
		s.mu.Unlock()
		return
	}
	s.gen = nil
	s.mu.Unlock()
	close(g.stop)
	// BZPOPMIN は ctx で止まらないので、この世代の wake key で起こす。
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_ = s.rdb.ZAdd(ctx, g.wakeKey, redis.Z{Score: 0, Member: "stop"}).Err()
	cancel()
	<-g.done
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	_ = s.rdb.Del(ctx, g.wakeKey).Err()
	cancel()
}

// wait blocks until the waiter hands this dispatcher a marker, timeout
// passes, or stop is closed. It returns what awaitMarker returns: the due
// time of a delay marker (0 otherwise) and a marker-wait error. precise
// asks to be woken on time even when under a second is left (see
// prepareBlock).
func (s *SharedWaiter) wait(stop <-chan struct{}, timeout time.Duration, precise bool) (int64, error) {
	mw := &markerWait{ch: make(chan markerResult, 1), deadline: time.Now().Add(timeout), precise: precise}
	s.mu.Lock()
	g := s.gen
	if g == nil {
		// Worker が使っている間は動いている。来ないはずだが、待てる相手が
		// いないので、すぐ戻って取り出しをやり直させる。
		s.mu.Unlock()
		return 0, nil
	}
	s.waiting = append(s.waiting, mw)
	// **撃っている BZPOPMIN より早い期限なら、切り上げさせる。** BZPOPMIN は
	// 途中で止められないので、アイドルの長い待ちの最中に遅延の担当 (#150) が
	// 短い期限で加わると、期限に起こせない。この世代の wake key に押して
	// 戻らせ、早い期限で撃ち直す。
	cut := !g.blockingUntil.IsZero() && g.blockingUntil.After(mw.deadline.Add(sharedExpireSlack))
	if cut {
		g.blockingUntil = time.Time{}
	}
	s.mu.Unlock()
	if cut {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = s.rdb.ZAdd(ctx, g.wakeKey, redis.Z{Score: 0, Member: "cut"}).Err()
		cancel()
	}
	select {
	case g.kick <- struct{}{}:
	default:
	}

	// **時間切れは loop が知らせる。** BZPOPMIN が時間切れで戻ったところで、
	// 期限の過ぎた dispatcher を起こす。自分のタイマーで先に起きると、
	// BZPOPMIN が接続をふさいでいる間に取り出しを撃つので、接続がもう 1 本
	// 要る。自分のタイマーは、loop が知らせなかったときの保険。
	t := time.NewTimer(timeout + sharedWaitGrace)
	defer t.Stop()
	select {
	case r := <-mw.ch:
		return r.ts, r.err
	case <-t.C:
	case <-stop:
	}
	s.leave(mw)
	return 0, nil
}

// leave takes mw off the queue when its dispatcher stops waiting.
//
// **ちょうど渡されていたら、marker を戻す。** loop は列から外して chan に
// 入れるまでを mu の中で行うので、列に残っていなければ chan に入っている。
// 取った marker を誰も使わないと、その仕事に気付く dispatcher がいなくなる。
func (s *SharedWaiter) leave(mw *markerWait) {
	s.mu.Lock()
	queued := s.remove(mw)
	s.mu.Unlock()
	if !queued {
		if r := <-mw.ch; r.marker {
			s.putBack(r.ts)
		}
	}
}

// remove drops mw from the queue and reports whether it was still there.
// Callers hold s.mu.
func (s *SharedWaiter) remove(mw *markerWait) bool {
	for i, w := range s.waiting {
		if w == mw {
			s.waiting = append(s.waiting[:i], s.waiting[i+1:]...)
			return true
		}
	}
	return false
}

// sharedWaitGrace is how long a dispatcher waits past its timeout for
// the loop to wake it before giving up on its own.
const sharedWaitGrace = 2 * time.Second

// loop keeps one BZPOPMIN on the marker while a dispatcher is waiting.
func (s *SharedWaiter) loop(g *waiterGen) {
	defer close(g.done)
	for {
		select {
		case <-g.stop:
			return
		default:
		}
		block, covered, ok := s.prepareBlock(g)
		if !ok {
			select {
			case <-g.kick:
				continue
			case <-g.stop:
				return
			}
		}
		popped, err := s.rdb.BZPopMin(context.Background(), block, s.marker, g.wakeKey).Result()
		s.mu.Lock()
		g.blockingUntil = time.Time{}
		s.mu.Unlock()
		switch {
		case err == nil && popped.Key == s.marker:
			var ts int64
			if popped.Member == "1" {
				ts = int64(popped.Score)
			}
			if !s.deliver(markerResult{ts: ts, marker: true}) {
				// 待つ dispatcher がもういない。marker を戻して、次に待つ
				// dispatcher か他のプロセスの Worker に任せる。
				s.putBack(ts)
			}
		case err == nil:
			// この世代の wake key。止める合図なら次の周の stop で抜け、
			// 早い期限の切り上げなら、次の周で撃ち直す。
		case errors.Is(err, redis.Nil):
			s.mu.Lock()
			s.expireLocked(covered.Add(sharedExpireSlack), false)
			// 期限まで届かずに残った待ち手にも、marker 待ちが通ったことを残す
			// (broadcast を参照)。
			for _, w := range s.waiting {
				w.sawSuccess = true
			}
			s.mu.Unlock()
		default:
			// **失敗は待っている dispatcher 全員に返し、自分では眠らない
			// (#159)。** 共有しない Worker では、それぞれの BZPOPMIN が失敗を
			// 受け取り、dispatcher が眠りを伸ばしながら撃ち直す。全員に返せば
			// 列は空になり、次の BZPOPMIN は眠り終えた dispatcher が戻って
			// きたときに撃つので、撃ち直しの間隔も同じになる。
			s.broadcast(markerResult{err: err})
			s.logger.Debug("mkq: shared marker wait failed",
				slog.String("marker", s.marker),
				slog.String(AttrError, err.Error()),
			)
		}
	}
}

// prepareBlock decides the next BZPOPMIN and marks it in flight: how long
// it blocks (block) and until when it covers the waiting dispatchers
// (covered). ok is false when none waits.
//
// **いちばん早い期限で切る。** 遅延の担当 (#150) は期限まで待つのに marker
// 待ちのタイムアウトを使うので、アイドルの長い待ちに合わせると、担当が期限に
// 起きない。期限の来た dispatcher だけを起こし、残りは次の BZPOPMIN で待ち
// 続ける。
//
// **決めることと「撃っている」の印を、同じロックの中で行う。** 分けると、
// その間に早い期限の dispatcher が加わったとき、印が無いので切り上げを頼まず、
// 撃たれた長い BZPOPMIN の後ろで期限を過ぎる。
func (s *SharedWaiter) prepareBlock(g *waiterGen) (block time.Duration, covered time.Time, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// **期限どおりに起きる必要がある dispatcher (遅延の担当) で、待っている間に
	// 残りが 1 秒を切ったものは、BZPOPMIN を撃たずに起こす。** BZPOPMIN は
	// 1 秒より短く待てないので、撃つと期限より遅れて起こすことになる (期限の
	// 直前に別の dispatcher へ marker を渡した後など)。起こされた担当は、残りが
	// 1 秒を切っていれば自分で正確に眠る (今入ったばかりの担当を起こしても、
	// 取り出しが 1 回増えるだけで空回りしない)。アイドルの待ちは早く起きても遅く
	// 起きても困らないので起こさない。起こすと、ジョブが流れている間、空の
	// 取り出しが増える。
	now := time.Now()
	s.expireLocked(now.Add(markerWaitFloor), true)
	if len(s.waiting) == 0 {
		return 0, time.Time{}, false
	}
	first := s.waiting[0].deadline
	for _, w := range s.waiting[1:] {
		if w.deadline.Before(first) {
			first = w.deadline
		}
	}
	// **go-redis は BZPOPMIN の待ち時間を秒に切り捨てて送る** (formatSec)。
	// 起こす範囲も、切り捨てた秒で決める。切り捨てる前の値で決めると、期限まで
	// 最大 1 秒残っている dispatcher まで起こす。
	block = max(first.Sub(now).Truncate(time.Second), markerWaitFloor)
	covered = now.Add(block)
	g.blockingUntil = covered
	return block, covered, true
}

// deliver hands r to the oldest waiting dispatcher.
func (s *SharedWaiter) deliver(r markerResult) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.waiting) == 0 {
		return false
	}
	w := s.waiting[0]
	s.waiting = s.waiting[1:]
	w.ch <- r
	s.wakes.Add(1)
	return true
}

// expireLocked wakes the dispatchers whose timeout is up to limit (only
// those that asked to be precise, if preciseOnly), as a timed-out BZPOPMIN
// of their own would. The caller holds s.mu.
//
// After a BZPOPMIN timed out, limit is the time it covered (plus a little
// slack): dispatchers that started waiting during it with a later timeout
// keep waiting. **時刻ではなく、撃った BZPOPMIN が覆っていた期限で決める。**
// BZPOPMIN の時間切れが期限の少し手前に戻ると、「今、期限を過ぎたか」で決めた
// ときに誰も起こさずに次を撃つ。その次が失敗すると、通った BZPOPMIN の成功が
// dispatcher に伝わらない (#159 の戻りの判定が崩れる)。
//
// Before a BZPOPMIN, prepareBlock uses it to wake the precise waits with
// under a second left.
func (s *SharedWaiter) expireLocked(limit time.Time, preciseOnly bool) {
	kept := s.waiting[:0]
	for _, w := range s.waiting {
		if w.deadline.After(limit) || (preciseOnly && !w.precise) {
			kept = append(kept, w)
			continue
		}
		w.ch <- markerResult{}
		s.wakes.Add(1)
	}
	s.waiting = kept
}

// sharedExpireSlack lets expireLocked, after a timed-out BZPOPMIN, wake a
// dispatcher whose timeout falls just after the time it covered.
const sharedExpireSlack = 50 * time.Millisecond

// broadcast hands r, a failed marker wait, to every waiting dispatcher.
//
// **この待ちの間に BZPOPMIN が通っていた dispatcher には、失敗ではなく時間
// 切れとして返す (#159)。** BZPOPMIN は秒に切り捨てた長さしか待たないので、
// 1 回の待ちに BZPOPMIN を何回か撃つことがある。共有しない Worker なら、その
// dispatcher の BZPOPMIN は通って (時間切れで) 終わっていたはずで、marker 待ちが
// 戻ったと判断し、失敗の後の眠りを最初に戻す。失敗だけを返すと、それが起きない。
// 次の待ちで同じ失敗を受け取る。
func (s *SharedWaiter) broadcast(r markerResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.waiting {
		if w.sawSuccess {
			w.ch <- markerResult{}
		} else {
			w.ch <- r
		}
		s.wakes.Add(1)
	}
	s.waiting = nil
}

// putBack re-adds a marker that was taken but not used: the delay marker
// with its due time (LT, so an earlier one is kept), or the base marker.
func (s *SharedWaiter) putBack(ts int64) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if ts > 0 {
		_ = addDelayMarkerLT(ctx, s.rdb, s.marker, ts)
		return
	}
	_ = s.rdb.ZAdd(ctx, s.marker, redis.Z{Score: 0, Member: "0"}).Err()
}

// String helps logs and test failures.
func (s *SharedWaiter) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return "SharedWaiter(" + s.marker + ", users=" + strconv.Itoa(s.users) + ")"
}
