package mkq

import (
	"encoding/json"
	"reflect"
	"strings"
)

// JobDataMarshaler is implemented by payload types that write their own
// BullMQ `data` field.
//
// When the payload type T of a Queue implements it (with a value or a
// pointer receiver), or T is a pointer type whose element implements it,
// Queue.Add, Queue.UpsertScheduleEvery, Queue.UpsertSchedulePattern,
// Queue.UpdateJobData and Job.UpdateData store the bytes MarshalJobData
// returns instead of the output of json.Marshal. A nil pointer T is written
// as JSON null without calling the method, as json.Marshal does.
//
// Methods promoted from an embedded field count: a struct embedding an
// implementation is written by the embedded MarshalJobData alone, and its
// other fields are not written (the same trap as a promoted MarshalJSON).
//
// For an interface type T, the writers use the method of the dynamic value,
// while the readers have no concrete type to allocate and fall back to
// json.Unmarshal; use a concrete T to have both sides use the methods.
//
// mkq writes the bytes as they are: it neither validates nor compacts them.
// The implementation must return a single valid JSON value (BullMQ and
// bull-board read the field with JSON.parse), and should return what
// json.Marshal would have written so that foreign readers see the same
// value. An error aborts the call before anything reaches Redis.
//
// encoding/json の json.Marshaler とは別のメソッドにしている。json.Marshal は
// MarshalJSON の出力をもう一度走査して検査と compact をやり直すので、呼び出し側が
// 組み立て済みの data を持っていても、ジョブごとに全体を読み直すことになる
// (json.RawMessage の field も同じ)。Elythia の配送は 1 つの投稿を inbox の数
// だけ積むので、この走査がそのまま CPU になる (elythia#4274)。
type JobDataMarshaler interface {
	MarshalJobData() ([]byte, error)
}

// JobDataUnmarshaler is implemented by payload types that read their own
// BullMQ `data` field.
//
// When *T implements it, or T is a pointer type that implements it, the
// worker dispatch path, Queue.Get and Queue.ListJobs pass the raw `data`
// field to UnmarshalJobData instead of json.Unmarshal. For a pointer T, mkq
// allocates the element first, and a `null` data field leaves Job.Data nil
// without calling the method, as json.Unmarshal does. The slice is a fresh
// copy owned by the callee, which may retain it. It is not called when the
// field is missing or empty, matching the json.Unmarshal path (Job.Data stays
// the zero value). Promoted methods count, as with JobDataMarshaler.
//
// mkq does not validate the bytes first; an implementation that skips parts
// of the value also skips their validation. A returned error fails the
// reconstruction the same way a json.Unmarshal error does: it reaches the
// caller inside a *JobDecodeError (for Queue.ListJobs, in ListedJob.Err),
// so errors.Is matches both ErrJobDecode and the returned error. In a
// worker, a returned error that wraps a DelayedError or ErrUnrecoverable
// is honoured as if the handler had returned it: the job is put back in
// delayed, or failed without a retry.
type JobDataUnmarshaler interface {
	UnmarshalJobData(data []byte) error
}

// marshalJobData encodes v for the BullMQ `data` field.
func marshalJobData[T any](v T) ([]byte, error) {
	// T がポインタ型 (*P) なら、any(v) が *P のメソッドを拾う。値の型なら
	// any(&v) が T と *T の両方の receiver を拾う。T = *P のときの &v は **P で
	// メソッドを持たないので、先に any(v) を見る。
	if m, ok := any(v).(JobDataMarshaler); ok {
		if isNilPointer(v) {
			// json.Marshal と同じく null にする (値の receiver なら panic する)。
			return []byte("null"), nil
		}
		return m.MarshalJobData()
	}
	if m, ok := any(&v).(JobDataMarshaler); ok {
		return m.MarshalJobData()
	}
	return json.Marshal(v)
}

// jsonWhitespace is the whitespace JSON allows around a value (RFC 8259).
// strings.TrimSpace より狭い。U+00A0 などを落とすと、json.Unmarshal が構文エラーに
// する data を null として扱ってしまう。
const jsonWhitespace = " \t\n\r"

// isNilPointer reports whether v is a nil pointer.
func isNilPointer(v any) bool {
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

// unmarshalJobData decodes the BullMQ `data` field raw into v.
func unmarshalJobData[T any](raw string, v *T) error {
	if u, ok := any(v).(JobDataUnmarshaler); ok {
		return u.UnmarshalJobData([]byte(raw))
	}
	// T がポインタ型 (*P) で *P が実装しているとき。json.Unmarshal と同じく、
	// null なら nil のままにし、それ以外は要素を確保してから渡す。
	if _, ok := any(*new(T)).(JobDataUnmarshaler); ok {
		rv := reflect.ValueOf(v).Elem()
		if rv.Kind() == reflect.Pointer {
			if strings.Trim(raw, jsonWhitespace) == "null" {
				rv.SetZero()
				return nil
			}
			if rv.IsNil() {
				rv.Set(reflect.New(rv.Type().Elem()))
			}
			return rv.Interface().(JobDataUnmarshaler).UnmarshalJobData([]byte(raw))
		}
	}
	return json.Unmarshal([]byte(raw), v)
}
