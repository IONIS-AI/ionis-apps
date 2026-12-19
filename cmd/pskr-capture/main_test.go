package main

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type msg struct {
	topic   string
	payload []byte
}

func (m msg) Duplicate() bool   { return false }
func (m msg) Qos() byte         { return 0 }
func (m msg) Retained() bool    { return false }
func (m msg) Topic() string     { return m.topic }
func (m msg) MessageID() uint16 { return 0 }
func (m msg) Payload() []byte   { return m.payload }
func (m msg) Ack()              {}

var _ mqtt.Message = msg{}

// Whatever arrives, the original bytes come back out of the written line.
func TestPayloadBytesRecoverable(t *testing.T) {
	cases := [][]byte{
		[]byte(`{"sq":73113037412,"f":3574299,"md":"FT8","rp":-10,"sc":"EA4BPO","rl":"FN41fl75","b":"80m"}`), // real, compact
		[]byte(`{"sq": 1, "sc": "K1ABC"}`), // valid JSON with spaces: must not be compacted
		[]byte(`not json at all <&>`),      // invalid: kept as text
	}
	for _, p := range cases {
		c := &capture{lines: make(chan record, 1)}
		c.onMessage(nil, msg{"pskr/filter/v2/x", p})
		r := <-c.lines
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(r); err != nil {
			t.Fatal(err)
		}
		var back struct {
			Payload     json.RawMessage `json:"payload"`
			PayloadText *string         `json:"payload_text"`
		}
		if err := json.Unmarshal(buf.Bytes(), &back); err != nil {
			t.Fatal(err)
		}
		got := []byte(back.Payload)
		if back.PayloadText != nil {
			got = []byte(*back.PayloadText)
		}
		if !bytes.Equal(got, p) {
			t.Errorf("payload %q came back as %q", p, got)
		}
	}
}

// A full buffer is counted for an event line, never silently lost.
func TestDropIsCounted(t *testing.T) {
	c := &capture{lines: make(chan record)} // unbuffered, no reader: every send drops
	c.onMessage(nil, msg{"t", []byte(`{}`)})
	c.onMessage(nil, msg{"t", []byte(`{}`)})
	if c.dropped.Load() != 2 || c.stats.dropped.Load() != 2 {
		t.Errorf("dropped %d / %d, want 2 / 2", c.dropped.Load(), c.stats.dropped.Load())
	}
}

// Silent once after the threshold, nothing while it stays quiet, resumed once a message is back.
func TestQuiet(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	after := 5 * time.Minute
	cases := []struct {
		now, last time.Duration
		silent    bool
		back      time.Duration // 0: none yet
		want      string
	}{
		{4*time.Minute + 59*time.Second, 0, false, 0, ""},
		{5 * time.Minute, 0, false, 0, "silent"},
		{20 * time.Minute, 0, true, 0, ""},
		{20 * time.Minute, 19*time.Minute + 55*time.Second, true, 19 * time.Minute, "resumed"},
		{20 * time.Minute, 19 * time.Minute, false, 0, ""},
	}
	for _, c := range cases {
		var back time.Time
		if c.back != 0 {
			back = t0.Add(c.back)
		}
		got, d := quiet(t0.Add(c.now), t0.Add(c.last), c.silent, back, after)
		if got != c.want {
			t.Errorf("%+v: got %q (%s), want %q", c, got, d, c.want)
		}
	}
	if _, d := quiet(t0.Add(20*time.Minute), t0.Add(19*time.Minute+55*time.Second), true, t0.Add(19*time.Minute), after); d != "first message back at 2026-12-16T12:19:00Z" {
		t.Errorf("resumed names %q, want the first message back", d)
	}
}

// A rejoin is due once silent for the threshold on a subscription up as long, then again each
// threshold until messages return.
func TestRejoinDue(t *testing.T) {
	t0 := time.Date(2026, 12, 17, 16, 39, 48, 0, time.UTC)
	after := 5 * time.Minute
	cases := []struct {
		now        time.Duration
		silent     bool
		connected  time.Duration // -1: no subscription yet
		lastRejoin time.Duration // -1: none
		want       bool
	}{
		{5 * time.Minute, false, -time.Hour, -1, false},             // not marked silent yet
		{5*time.Minute + 2*time.Second, true, -time.Hour, -1, true}, // first rejoin
		{7 * time.Minute, true, -time.Hour, 5 * time.Minute, false}, // too soon after the last
		{10 * time.Minute, true, -time.Hour, 5 * time.Minute, true}, // again after the threshold
		{4 * time.Minute, true, -time.Hour, -1, false},              // a message under the threshold ago
		{6 * time.Minute, true, 4 * time.Minute, -1, false},         // subscription restored 2 min ago
		{9 * time.Minute, true, 4 * time.Minute, -1, true},          // ... and silent 5 min on it
		{9 * time.Minute, true, -1, -1, false},                      // never subscribed
	}
	for _, c := range cases {
		var lr, cn time.Time
		if c.lastRejoin >= 0 {
			lr = t0.Add(c.lastRejoin)
		}
		if c.connected != -1 {
			cn = t0.Add(c.connected)
		}
		if got := rejoinDue(t0.Add(c.now), t0, c.silent, cn, lr, after); got != c.want {
			t.Errorf("%+v: got %v, want %v", c, got, c.want)
		}
	}
}

// Dec 17 replayed: the feed stops; look writes "silent" and starts a rejoin, starts none a
// minute later, another after the threshold, and none once a message is back.
func TestLookRejoinsWhileSilent(t *testing.T) {
	t0 := time.Date(2026, 12, 17, 16, 39, 48, 0, time.UTC)
	after := 5 * time.Minute
	c := &capture{lines: make(chan record, 100)}
	c.lastMsg.Store(t0.UnixNano())
	c.connected.Store(t0.Add(-time.Hour).UnixNano())
	calls := make(chan string, 10)
	c.rejoin = func(reason string) { calls <- reason }
	wait := func(want bool, when string) {
		t.Helper()
		select {
		case r := <-calls:
			if !want {
				t.Fatalf("%s: unexpected rejoin (%s)", when, r)
			}
		case <-time.After(200 * time.Millisecond):
			if want {
				t.Fatalf("%s: no rejoin", when)
			}
		}
		for c.rejoining.Load() { // the goroutine clears it after rejoin returns
			time.Sleep(time.Millisecond)
		}
	}
	c.look(t0.Add(5*time.Minute+2*time.Second), after)
	wait(true, "first look after the threshold")
	if ev := <-c.lines; ev.Event != "silent" {
		t.Fatalf("first event %q, want silent", ev.Event)
	}
	c.look(t0.Add(6*time.Minute), after)
	wait(false, "a minute later")
	c.look(t0.Add(10*time.Minute+2*time.Second), after)
	wait(true, "a threshold later")
	// a message arrives
	back := t0.Add(11 * time.Minute)
	c.lastMsg.Store(back.UnixNano())
	c.backAt.Store(back.UnixNano())
	c.look(t0.Add(16*time.Minute), after)
	wait(false, "after messages return")
	if ev := <-c.lines; ev.Event != "resumed" {
		t.Fatalf("event %q, want resumed", ev.Event)
	}
}

// The silence left by a restarting process is the same time to every start, until it ends.
func TestSilenceKeptAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	if _, ok := takeSilence(dir); ok {
		t.Fatal("silence found where none was kept")
	}
	last := time.Date(2026, 12, 17, 16, 39, 48, 854794543, time.UTC)
	if err := keepSilence(dir, last); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ { // kept until the silence ends, so a failed start finds it again
		got, ok := takeSilence(dir)
		if !ok || !got.Equal(last) {
			t.Fatalf("take %d: %v %v, want %v", i, got, ok, last)
		}
	}
	endSilence(dir)
	if _, ok := takeSilence(dir); ok {
		t.Fatal("silence still kept after it ended")
	}
}
