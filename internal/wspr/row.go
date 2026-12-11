package wspr

// row.go — the one place a WSPR spot becomes a wspr.bronze row.
//
// Every WSPR loader hands its source's fields to Convert, as text, so every input obeys the same rules:
//
//   - A value is kept as the source sent it, in a type that can hold it. Nothing is wrapped into an
//     unsigned type, clamped to 0 or cut to a width.
//   - A row whose value cannot be held, or cannot be what the column says it is, is rejected with a
//     reason, and the loader counts the reasons per file. Bronze keeps what arrived only when its type
//     can hold it (IONIS Data Spec, wspr.bronze OURS-3, OURS-4).
//   - frequency is stored in Hz. The archive sends MHz with 6 decimals and is converted as text,
//     exactly; wspr.live sends Hz (OURS-1).
//   - code is signed: the source sends -1 (OURS-3). version is kept whole (OURS-2).

import (
	"strconv"
	"strings"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/bands"
	"github.com/IONIS-AI/ionis-apps/internal/units"
)

// Widths of wspr.bronze's fixed-width text columns. A longer value is rejected, never cut.
const (
	CallWidth = 16
	GridWidth = 8
)

// Source is one spot's fields as the source sent them, as text. Empty means the source sent nothing.
type Source struct {
	ID, Reporter, ReporterGrid, SNR, Frequency, Callsign, Grid string
	Power, Drift, Distance, Azimuth, Version, Code             string
	Time                                                       time.Time
	FrequencyMHz                                               bool // archive: MHz; wspr.live: Hz
}

// Row is one wspr.bronze row.
type Row struct {
	ID           uint64
	Timestamp    time.Time
	Reporter     string
	ReporterGrid string
	SNR          int8
	FrequencyHz  uint64
	Callsign     string
	Grid         string
	Power        int8
	Drift        int8
	Distance     uint32
	Azimuth      uint16
	Band         int32
	Version      string
	Code         int8
}

// Convert applies the rules above. reason is "" for a kept row, otherwise a short label such as
// "frequency negative" or "snr out of range", which the loader counts.
func Convert(s Source) (r Row, reason string) {
	var ok bool
	if r.ID, ok = parseUint(s.ID, 64); !ok || r.ID == 0 {
		return r, "id invalid"
	}
	if r.Timestamp = s.Time.UTC(); !units.DateTimeFits(r.Timestamp) {
		return r, "timestamp out of range"
	}
	if r.Reporter, ok = fits(s.Reporter, CallWidth); !ok {
		return r, "reporter too long"
	}
	if r.ReporterGrid, ok = fits(s.ReporterGrid, GridWidth); !ok {
		return r, "reporter_grid too long"
	}
	if r.Callsign, ok = fits(s.Callsign, CallWidth); !ok {
		return r, "callsign too long"
	}
	if r.Grid, ok = fits(s.Grid, GridWidth); !ok {
		return r, "grid too long"
	}
	var n int64
	if n, reason = signed(s.SNR, 8, "snr"); reason != "" {
		return r, reason
	}
	r.SNR = int8(n)
	if n, reason = signed(s.Power, 8, "power"); reason != "" {
		return r, reason
	}
	r.Power = int8(n)
	if n, reason = signed(s.Drift, 8, "drift"); reason != "" {
		return r, reason
	}
	r.Drift = int8(n)
	if n, reason = signed(s.Code, 8, "code"); reason != "" {
		return r, reason
	}
	r.Code = int8(n)
	var u uint64
	if u, reason = unsigned(s.Distance, 32, "distance"); reason != "" {
		return r, reason
	}
	r.Distance = uint32(u)
	if u, reason = unsigned(s.Azimuth, 16, "azimuth"); reason != "" {
		return r, reason
	}
	r.Azimuth = uint16(u)
	if r.FrequencyHz, reason = hz(s.Frequency, s.FrequencyMHz); reason != "" {
		return r, reason
	}
	r.Band, _ = bands.GetBand(float64(r.FrequencyHz) / 1_000_000.0)
	r.Version = s.Version
	return r, ""
}

// SplitArchiveLine splits one line of WSPRnet's monthly CSV. A backslash makes the next byte literal:
// "GM3RXU\," is the callsign "GM3RXU," (spot ids 38447903, 339290536; OURS-5). There is no quoting.
//
// The backslash is not always an escape: 2025-10 has 10,920 lines like "VA3ROM\,EN58jk", where it ends
// the callsign. So the plain split is used when it gives 15 columns, and the escape-aware one otherwise.
func SplitArchiveLine(line string) []string {
	plain := strings.Split(line, ",")
	if len(plain) == 15 || !strings.Contains(line, `\`) {
		return plain
	}
	var fields []string
	var b strings.Builder
	for i := 0; i < len(line); i++ {
		switch c := line[i]; {
		case c == '\\' && i+1 < len(line):
			i++
			b.WriteByte(line[i])
		case c == ',':
			fields = append(fields, b.String())
			b.Reset()
		default:
			b.WriteByte(c)
		}
	}
	return append(fields, b.String())
}

// ArchiveSource maps a split archive line to a Source. The archive's band column (12) is not used:
// band is computed from the frequency. reason is non-empty unless the line has exactly 15 fields.
func ArchiveSource(f []string) (s Source, reason string) {
	if len(f) != 15 {
		return s, "not 15 columns"
	}
	sec, err := strconv.ParseInt(f[1], 10, 64)
	if err != nil {
		return s, "timestamp invalid"
	}
	return Source{
		ID: f[0], Time: time.Unix(sec, 0), Reporter: f[2], ReporterGrid: f[3], SNR: f[4],
		Frequency: f[5], FrequencyMHz: true, Callsign: f[6], Grid: f[7], Power: f[8], Drift: f[9],
		Distance: f[10], Azimuth: f[11], Version: f[13], Code: f[14],
	}, ""
}

// LiveTime parses wspr.live's "2006-01-02 15:04:05" (UTC).
func LiveTime(t string) (time.Time, bool) {
	ts, err := time.Parse("2006-01-02 15:04:05", t)
	return ts, err == nil
}

func fits(v string, width int) (string, bool) { return v, len(v) <= width }

func parseUint(v string, bits int) (uint64, bool) {
	u, err := strconv.ParseUint(v, 10, bits)
	return u, err == nil
}

func signed(v string, bits int, name string) (int64, string) {
	if v == "" {
		return 0, name + " empty"
	}
	n, err := strconv.ParseInt(v, 10, bits)
	if err != nil {
		if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
			return 0, name + " out of range"
		}
		return 0, name + " invalid"
	}
	return n, ""
}

func unsigned(v string, bits int, name string) (uint64, string) {
	if strings.HasPrefix(v, "-") {
		return 0, name + " negative"
	}
	if v == "" {
		return 0, name + " empty"
	}
	u, err := strconv.ParseUint(v, 10, bits)
	if err != nil {
		if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
			return 0, name + " out of range"
		}
		return 0, name + " invalid"
	}
	return u, ""
}

// hz converts the source frequency to whole Hz, exactly: the archive's MHz has 6 decimals (1 Hz),
// wspr.live already sends Hz.
func hz(v string, mhz bool) (uint64, string) {
	places := 0
	if mhz {
		places = 6
	}
	return units.Scaled(v, places, "frequency")
}
