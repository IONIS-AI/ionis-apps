package main

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
)

// contest.log_metadata: one row per log section, its header values and how many QSO: lines it
// holds. The logging station's callsign is read for attribution only and never stored, so a row
// can't be traced to its log (by design: the table's spec).
//
// It used to be written once by a separate script (ingest_log_metadata.py), which stopped at a
// file's first END-OF-LOG, dropped a log with no CALLSIGN: header, and stored CLAIMED-SCORE -1 as
// 4294967295. contest-ingest now writes it in the same pass as bronze (one writer).

// logMeta is what a log's header says, as the header holds it (upper-cased where the table's
// readers group on it, as the script did).
type logMeta struct {
	Contest, CreatedBy, CategoryMode                            string
	CatOperator, CatAssisted, CatPower, CatBand, CatTransmitter string
	CatStation, CatOverlay, Location                            string
	ClaimedScore                                                *int64
	QSOCount                                                    uint32
}

// setHeader records one header line's value, if it is one log_metadata keeps.
func (m *logMeta) setHeader(key, value string) {
	switch key {
	case "CONTEST":
		m.Contest = asciiUpper(value)
	case "CREATED-BY":
		m.CreatedBy = value
	case "CATEGORY-OPERATOR":
		m.CatOperator = asciiUpper(value)
	case "CATEGORY-ASSISTED":
		m.CatAssisted = asciiUpper(value)
	case "CATEGORY-POWER":
		m.CatPower = asciiUpper(value)
	case "CATEGORY-BAND":
		m.CatBand = asciiUpper(value)
	case "CATEGORY-MODE":
		m.CategoryMode = asciiUpper(value)
	case "CATEGORY-TRANSMITTER", "CATEGORY_TRANSMITTER":
		m.CatTransmitter = asciiUpper(value)
	case "CATEGORY-STATION":
		m.CatStation = asciiUpper(value)
	case "CATEGORY-OVERLAY":
		m.CatOverlay = asciiUpper(value)
	case "LOCATION":
		m.Location = asciiUpper(value)
	case "CLAIMED-SCORE":
		m.ClaimedScore = claimedScore(value)
	}
}

// claimedScore reads CLAIMED-SCORE as a signed integer, thousands separators (commas) removed. It
// is NULL when absent or unreadable, never 0 and never wrapped: a log's -1 stays -1.
func claimedScore(v string) *int64 {
	n, err := strconv.ParseInt(strings.ReplaceAll(strings.TrimSpace(v), ",", ""), 10, 64)
	if err != nil {
		return nil
	}
	return &n
}

// metaModeFromSource is the mode when the header names none, from the archive directory, as the
// script did: a season ending cw or ph, or a series naming rtty or digi.
func metaModeFromSource(src string) string {
	for _, part := range strings.Split(strings.ToLower(src), "/") {
		switch {
		case strings.HasSuffix(part, "cw"):
			return "CW"
		case strings.HasSuffix(part, "ph"), strings.HasSuffix(part, "ssb"):
			return "SSB"
		case strings.Contains(part, "rtty"):
			return "RTTY"
		case strings.Contains(part, "digi"):
			return "DIGI"
		}
	}
	return ""
}

// loggerRules normalise CREATED-BY to a logging program's family; first match wins. Ported from
// the script unchanged, so the logger column keeps its values.
var loggerRules = []struct {
	re   *regexp.Regexp
	name string
}{
	{regexp.MustCompile(`(?i)N1MM (Logger|LOGGER)\+?`), "N1MM Logger+"},
	{regexp.MustCompile(`(?i)N3FJP`), "N3FJP"},
	{regexp.MustCompile(`(?i)Win-Test`), "Win-Test"},
	{regexp.MustCompile(`(?i)WriteLog`), "WriteLog"},
	{regexp.MustCompile(`(?i)TR4W`), "TR4W"},
	{regexp.MustCompile(`(?i)CTESTWIN`), "CTESTWIN"},
	{regexp.MustCompile(`(?i)MixW`), "MixW"},
	{regexp.MustCompile(`(?i)CT Version`), "CT (K1EA)"},
	{regexp.MustCompile(`(?i)^SD `), "SD (EI5DI)"},
	{regexp.MustCompile(`(?i)AATest`), "AATest"},
	{regexp.MustCompile(`(?i)DXLog\.net|DXLog `), "DXLog.net"},
	{regexp.MustCompile(`(?i)zlistw|zlog`), "zlog"},
	{regexp.MustCompile(`(?i)GenLog`), "GenLog"},
	{regexp.MustCompile(`(?i)SkookumLogger`), "SkookumLogger"},
	{regexp.MustCompile(`(?i)MacLoggerDX`), "MacLoggerDX"},
	{regexp.MustCompile(`(?i)RUMlogNG|RUMlog`), "RUMlogNG"},
	{regexp.MustCompile(`(?i)Log4OM`), "Log4OM"},
	{regexp.MustCompile(`(?i)UCXLog`), "UCXLog"},
	{regexp.MustCompile(`(?i)TLF`), "TLF"},
	{regexp.MustCompile(`(?i)HAM OFFICE`), "HAM OFFICE"},
	{regexp.MustCompile(`(?i)LOGic`), "LOGic"},
	{regexp.MustCompile(`(?i)TR Log`), "TR Log"},
	{regexp.MustCompile(`(?i)UR5EQF`), "UR5EQF Log"},
	{regexp.MustCompile(`(?i)LM Version`), "LM (DL8WAA)"},
	{regexp.MustCompile(`(?i)RTCL`), "RTCL (JK1IQK)"},
	{regexp.MustCompile(`(?i)SDC VER`), "SDC"},
	{regexp.MustCompile(`(?i)BV Contest`), "BV Contest Log"},
	{regexp.MustCompile(`(?i)Adif2Cab|ADIF2CABR|ADIF2CBR`), "Adif2Cabrillo"},
	{regexp.MustCompile(`(?i)WA7BNM|Web2Cabrillo`), "WA7BNM Web2Cabrillo"},
	{regexp.MustCompile(`(?i)CQWW.*Converter|CQWPX.*Converter`), "Adif2Cabrillo"},
	{regexp.MustCompile(`(?i)WW-DIGI.*Converter`), "Adif2Cabrillo"},
	{regexp.MustCompile(`(?i)Cab?rillo.for.Windows`), "Cabrillo for Windows"},
	{regexp.MustCompile(`(?i)DQR_Log`), "DQR_Log"},
	{regexp.MustCompile(`(?i)AALog`), "AALog"},
	{regexp.MustCompile(`(?i)CQPwin`), "CQPwin"},
	{regexp.MustCompile(`(?i)QARTest`), "QARTest"},
	{regexp.MustCompile(`(?i)CQRLOG`), "CQRLOG"},
	{regexp.MustCompile(`(?i)YFKtest`), "YFKtest"},
	{regexp.MustCompile(`(?i)RCKLog`), "RCKLog"},
	{regexp.MustCompile(`(?i)Xlog`), "Xlog"},
	{regexp.MustCompile(`(?i)Logger32`), "Logger32"},
	{regexp.MustCompile(`(?i)CabConverter`), "CabConverter"},
}

// normalizeLogger names the logging program's family, or keeps an unknown CREATED-BY (60
// characters at most), or "Unknown" when there is none.
func normalizeLogger(raw string) string {
	t := strings.TrimSpace(raw)
	if t == "" {
		return "Unknown"
	}
	for _, r := range loggerRules {
		if r.re.MatchString(raw) {
			return r.name
		}
	}
	if utf8.RuneCountInString(t) > 60 {
		return string([]rune(t)[:60])
	}
	return t
}

// metaBatch holds log_metadata rows for one INSERT.
type metaBatch struct {
	contest, mode, logger                                        *proto.ColLowCardinality[string]
	createdBy                                                    *proto.ColStr
	catOp, catAs, catPow, catBand, catTx, catSt, catOv, location *proto.ColLowCardinality[string]
	year                                                         *proto.ColUInt16
	claimed                                                      *proto.ColNullable[int64]
	qsoCount                                                     *proto.ColUInt32
}

func newMetaBatch() *metaBatch {
	lc := func() *proto.ColLowCardinality[string] { return new(proto.ColStr).LowCardinality() }
	return &metaBatch{
		contest: lc(), mode: lc(), logger: lc(), createdBy: new(proto.ColStr),
		catOp: lc(), catAs: lc(), catPow: lc(), catBand: lc(), catTx: lc(), catSt: lc(), catOv: lc(), location: lc(),
		year: new(proto.ColUInt16), claimed: proto.NewColNullable[int64](new(proto.ColInt64)), qsoCount: new(proto.ColUInt32),
	}
}

func (b *metaBatch) add(m *logMeta, src string, year uint16) {
	mode := m.CategoryMode
	if mode == "" {
		mode = metaModeFromSource(src)
	}
	b.contest.Append(m.Contest)
	b.year.Append(year)
	b.mode.Append(mode)
	b.createdBy.Append(m.CreatedBy)
	b.logger.Append(normalizeLogger(m.CreatedBy))
	b.catOp.Append(m.CatOperator)
	b.catAs.Append(m.CatAssisted)
	b.catPow.Append(m.CatPower)
	b.catBand.Append(m.CatBand)
	b.catTx.Append(m.CatTransmitter)
	b.catSt.Append(m.CatStation)
	b.catOv.Append(m.CatOverlay)
	b.location.Append(m.Location)
	if m.ClaimedScore != nil {
		b.claimed.Append(proto.NewNullable(*m.ClaimedScore))
	} else {
		b.claimed.Append(proto.Null[int64]())
	}
	b.qsoCount.Append(m.QSOCount)
}

func (b *metaBatch) rows() int { return b.year.Rows() }

func (b *metaBatch) reset() {
	for _, c := range []interface{ Reset() }{b.contest, b.mode, b.logger, b.createdBy, b.catOp, b.catAs, b.catPow, b.catBand, b.catTx, b.catSt, b.catOv, b.location, b.year, b.claimed, b.qsoCount} {
		c.Reset()
	}
}

func (b *metaBatch) insert(ctx context.Context, conn *ch.Client, table string) error {
	if b.rows() == 0 {
		return nil
	}
	in := proto.Input{
		{Name: "contest", Data: b.contest}, {Name: "year", Data: b.year}, {Name: "mode", Data: b.mode},
		{Name: "created_by_raw", Data: b.createdBy}, {Name: "logger", Data: b.logger},
		{Name: "category_operator", Data: b.catOp}, {Name: "category_assisted", Data: b.catAs},
		{Name: "category_power", Data: b.catPow}, {Name: "category_band", Data: b.catBand},
		{Name: "category_transmitter", Data: b.catTx}, {Name: "category_station", Data: b.catSt},
		{Name: "category_overlay", Data: b.catOv}, {Name: "location", Data: b.location},
		{Name: "claimed_score", Data: b.claimed}, {Name: "qso_count", Data: b.qsoCount},
	}
	return conn.Do(ctx, ch.Query{Body: fmt.Sprintf("INSERT INTO %s %s VALUES", table, in.Columns()), Input: in})
}
