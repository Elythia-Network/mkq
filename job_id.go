package mkq

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/elythia-network/mkq/internal/keys"
)

// validateJobID checks an id given to WithJobID. The first three rules
// are BullMQ's (Job.validateOptions and Queue.add); the last is mkq's
// own.
func validateJobID(id string) error {
	if isBullMQIntegerID(id) {
		return fmt.Errorf("%w: %q is an integer, which may also be allocated to a job without WithJobID", ErrInvalidJobID, id)
	}
	// "0" は上の整数で拒否している。Queue.add は "0:" で始まる ID も拒否する。
	if strings.HasPrefix(id, "0:") {
		return fmt.Errorf("%w: %q starts with \"0:\"", ErrInvalidJobID, id)
	}
	// BullMQ は、古い repeatable job の ID ("repeat:<key>:<ms>") のために
	// 3 つに分かれる形だけを通している。同じ条件にそろえる。"repeat:" で
	// 始まる ID は、下のキュー自身のキーの検査で拒否する。
	if strings.Contains(id, ":") && strings.Count(id, ":") != 2 {
		return fmt.Errorf("%w: %q contains \":\" but is not three segments", ErrInvalidJobID, id)
	}
	if keys.CollidesWithQueueKey(id) {
		return fmt.Errorf("%w: %q names one of the queue's own keys", ErrInvalidJobID, id)
	}
	return nil
}

// isBullMQIntegerID reports whether BullMQ treats id as an integer:
// `${parseInt(id, 10)}` === id. That holds when id is exactly how
// JavaScript prints the number it parses to, and for "NaN", which
// parseInt returns for it and prints back unchanged.
func isBullMQIntegerID(id string) bool {
	switch id {
	case "NaN":
		return true
	case "-0":
		// parseInt は -0 を返すが、JavaScript は "0" と出す。
		return false
	}
	f, err := strconv.ParseFloat(id, 64)
	// parseInt は小数点の前で止まるので、整数でない値は元の文字列に戻らない。
	// 1e21 からは JavaScript が指数の形で出すので、数字の並びとは一致しない。
	if err != nil || f != math.Trunc(f) || math.Abs(f) >= 1e21 {
		return false
	}
	// JavaScript も Go の 'f' と -1 も、往復できる最短の桁を出して残りを 0 で
	// 埋め、符号は先頭の "-" だけにする。そのため一致するのは、先頭の 0 も
	// "+" も指数も無い数字の並びだけになる。2^53 を超えて丸められる数も、
	// 元の文字列とは一致しない。
	return strconv.FormatFloat(f, 'f', -1, 64) == id
}
