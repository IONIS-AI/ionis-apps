// Package units converts a source's decimal text to an exact integer unit, without floating point.
// Used by every loader that stores a frequency.
package units

import (
	"math"
	"math/big"
	"strings"
	"time"
)

// DateTimeFits reports whether t can be stored in a ClickHouse DateTime (Unix seconds 0 to 2^32-1).
// Outside that range the native encoder wraps it to a different date.
func DateTimeFits(t time.Time) bool {
	u := t.Unix()
	return u >= 0 && u <= math.MaxUint32
}

// Scaled returns v multiplied by 10^places as an integer: Scaled("7032.9", 3) is 7032900 (kHz text to
// Hz). reason is "" on success; otherwise "<name> negative", "<name> empty", "<name> invalid" or
// "<name> finer than the unit" (more significant decimals than places: rejected, never rounded).
func Scaled(v string, places int, name string) (uint64, string) {
	if strings.HasPrefix(v, "-") {
		return 0, name + " negative"
	}
	if v == "" {
		return 0, name + " empty"
	}
	// Decimal or exponent notation (WSPRnet once sent 8.1e-05 MHz: 81 Hz), parsed exactly as a fraction.
	if strings.ContainsAny(v, "+/") || strings.Count(strings.ToLower(v), "e") > 1 {
		return 0, name + " invalid"
	}
	r, ok := new(big.Rat).SetString(v)
	if !ok {
		return 0, name + " invalid"
	}
	r.Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(places)), nil)))
	if !r.IsInt() {
		return 0, name + " finer than the unit"
	}
	n := r.Num()
	if !n.IsUint64() {
		return 0, name + " invalid"
	}
	return n.Uint64(), ""
}
