package solarparse

import (
	"encoding/json"
	"fmt"
	"time"
)

// NOAAKpRow is one element of NOAA SWPC's products/noaa-planetary-k-index.json:
// {"time_tag":"2026-12-08T00:00:00","Kp":1.00,"a_running":4,"station_count":8}. It is the
// estimated planetary Kp, a 7-day window refreshed through the day; station_count rises as late
// magnetometer data arrive. A null or missing value is nil. An element that cannot be read keeps
// its JSON in Raw and the reason in ParseErr.
type NOAAKpRow struct {
	Index        int
	Raw          string
	T            time.Time
	Kp           *float32
	ARunning     *uint16
	StationCount *uint8
	ParseErr     string
}

// ParseNOAAKp reads the whole JSON array. A body that is not a JSON array is an error: that is
// NOAA changing the shape (it did in 2026), and nothing can be read from it.
func ParseNOAAKp(body []byte) ([]NOAAKpRow, error) {
	var elems []json.RawMessage
	if err := json.Unmarshal(body, &elems); err != nil {
		return nil, fmt.Errorf("not a JSON array: %w", err)
	}
	if len(elems) == 0 {
		return nil, fmt.Errorf("an empty array")
	}
	rows := make([]NOAAKpRow, 0, len(elems))
	for i, e := range elems {
		rows = append(rows, parseNOAAElem(i, e))
	}
	return rows, nil
}

func parseNOAAElem(i int, e json.RawMessage) NOAAKpRow {
	r := NOAAKpRow{Index: i, Raw: string(e)}
	var v struct {
		TimeTag      *string  `json:"time_tag"`
		Kp           *float64 `json:"Kp"`
		ARunning     *float64 `json:"a_running"`
		StationCount *float64 `json:"station_count"`
	}
	if err := json.Unmarshal(e, &v); err != nil {
		r.ParseErr = "element: " + err.Error()
		return r
	}
	if v.TimeTag == nil {
		r.ParseErr = "no time_tag"
		return r
	}
	t, err := time.Parse("2006-01-02T15:04:05", *v.TimeTag)
	if err != nil {
		r.ParseErr = "time_tag: " + err.Error()
		return r
	}
	r.T = t.UTC()
	if v.Kp != nil {
		if *v.Kp < 0 || *v.Kp > 9 {
			r.ParseErr = fmt.Sprintf("Kp %v outside 0-9", *v.Kp)
			return r
		}
		k := float32(*v.Kp)
		r.Kp = &k
	}
	if v.ARunning != nil {
		if *v.ARunning < 0 || *v.ARunning > 65535 || *v.ARunning != float64(int(*v.ARunning)) {
			r.ParseErr = fmt.Sprintf("a_running %v is not a count", *v.ARunning)
			return r
		}
		a := uint16(*v.ARunning)
		r.ARunning = &a
	}
	if v.StationCount != nil {
		if *v.StationCount < 0 || *v.StationCount > 255 || *v.StationCount != float64(int(*v.StationCount)) {
			r.ParseErr = fmt.Sprintf("station_count %v is not a count", *v.StationCount)
			return r
		}
		c := uint8(*v.StationCount)
		r.StationCount = &c
	}
	return r
}
