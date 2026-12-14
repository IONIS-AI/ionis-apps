package wspr

// live.go — one line of a wspr.live day file, read the same way by every writer of wspr.bronze.

import (
	"encoding/json"
	"errors"
	"strings"
)

// liveRow is one line of a wspr.live day file. Numbers are kept as their text, so Convert sees
// exactly what the source sent.
type liveRow struct {
	ID       json.Number `json:"id"`
	T        string      `json:"t"`
	RxSign   string      `json:"rx_sign"`
	RxLoc    string      `json:"rx_loc"`
	SNR      json.Number `json:"snr"`
	Freq     json.Number `json:"frequency"`
	TxSign   string      `json:"tx_sign"`
	TxLoc    string      `json:"tx_loc"`
	Power    json.Number `json:"power"`
	Drift    json.Number `json:"drift"`
	Distance json.Number `json:"distance"`
	Azimuth  json.Number `json:"azimuth"`
	Version  string      `json:"version"`
	Code     json.Number `json:"code"`
}

// ErrServerError means a line is wspr.live's own error text: its server writes the error into a
// body it has already started with status 200 (spec OURS-11), so the day is cut short, not one
// spot bad. The whole file is refused.
var ErrServerError = errors.New("the file holds a wspr.live server error, so the day is cut short; fetch it again")

// ParseLive reads one non-empty line of a wspr.live day file. id is the spot's id as sent, for a
// reject's example ("" when the line has none). reason is non-empty when the line is not a spot
// ("json invalid", "timestamp invalid"), which the caller counts; Convert decides everything else.
func ParseLive(line string) (s Source, id, reason string, err error) {
	var v liveRow
	if e := json.Unmarshal([]byte(line), &v); e != nil {
		if strings.Contains(line, "__exception__") || strings.HasPrefix(strings.TrimSpace(line), "Code: ") {
			return s, "", "", ErrServerError
		}
		return s, "", "json invalid", nil
	}
	id = v.ID.String()
	ts, ok := LiveTime(v.T)
	if !ok {
		return s, id, "timestamp invalid", nil
	}
	return Source{
		ID: id, Time: ts, Reporter: v.RxSign, ReporterGrid: v.RxLoc, SNR: v.SNR.String(),
		Frequency: v.Freq.String(), Callsign: v.TxSign, Grid: v.TxLoc, Power: v.Power.String(),
		Drift: v.Drift.String(), Distance: v.Distance.String(), Azimuth: v.Azimuth.String(),
		Version: v.Version, Code: v.Code.String(),
	}, id, "", nil
}
