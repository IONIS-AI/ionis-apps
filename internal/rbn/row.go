// Package rbn turns one line of a Reverse Beacon Network daily file into an rbn.bronze row.
// The same rules as WSPR: a value is kept as RBN sent it in a type that can hold it; a value the column cannot hold rejects the row with a reason, which the loader counts.
// Nothing is wrapped, clamped or cut.
package rbn

import (
	"strconv"
	"strings"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/bands"
	"github.com/IONIS-AI/ionis-apps/internal/units"
)

// ContWidth is rbn.bronze's FixedString(2) continent width.
const ContWidth = 2

// Row is one rbn.bronze row. FrequencyHz keeps RBN's tenth of a kHz (OURS-1); Speed is signed, so a
// negative speed is kept as sent (OURS-3). Speed 0 and TxMode "" mean the source sent none (11-column
// files before 2011, or an empty field).
type Row struct {
	Timestamp   time.Time
	DeCall      string
	DePfx       string
	DeCont      string
	FrequencyHz uint64
	Band        int32
	DxCall      string
	DxPfx       string
	DxCont      string
	SpotType    string
	SNR         int16
	Speed       int16
	TxMode      string
}

// Header reports whether a record is a header or an RBN marker line rather than a spot.
func Header(f []string) bool {
	return len(f) > 0 && (strings.HasPrefix(f[0], "callsign") || strings.HasPrefix(f[0], "("))
}

// Convert maps one CSV record: 11 columns (2009-2010) or 13 (speed and tx_mode from 2011).
func Convert(f []string) (r Row, reason string) {
	if len(f) != 11 && len(f) != 13 {
		return r, "not 11 or 13 columns"
	}
	ts, err := time.Parse("2006-01-02 15:04:05", strings.TrimSuffix(f[10], "+00"))
	if err != nil {
		return r, "timestamp invalid"
	}
	if r.Timestamp = ts; !units.DateTimeFits(ts) {
		return r, "timestamp out of range"
	}
	r.DeCall, r.DePfx, r.DxCall, r.DxPfx, r.SpotType = f[0], f[1], f[5], f[6], f[8]
	if r.DeCont = f[2]; len(r.DeCont) > ContWidth {
		return r, "de_cont too long"
	}
	if r.DxCont = f[7]; len(r.DxCont) > ContWidth {
		return r, "dx_cont too long"
	}
	if r.FrequencyHz, reason = units.Scaled(f[3], 3, "frequency"); reason != "" {
		return r, reason
	}
	r.Band, _ = bands.GetBand(float64(r.FrequencyHz) / 1_000_000.0)
	snr, err := strconv.ParseInt(f[9], 10, 16)
	if err != nil {
		return r, numReason("snr", f[9], err)
	}
	r.SNR = int16(snr)
	if len(f) == 13 {
		if f[11] != "" {
			spd, err := strconv.ParseInt(f[11], 10, 16)
			if err != nil {
				return r, numReason("speed", f[11], err)
			}
			r.Speed = int16(spd)
		}
		r.TxMode = f[12]
	}
	return r, ""
}

func numReason(name, v string, err error) string {
	if v == "" {
		return name + " empty"
	}
	if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
		return name + " out of range"
	}
	return name + " invalid"
}
