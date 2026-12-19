// pskr-capture records the PSK Reporter MQTT feed exactly as it arrives.
//
// WHY THIS REPLACES pskr-collector (Judge, 2026-09-26). The old collector was the
// archive writer and it was not faithful: it dropped every non-HF spot (--hf-only
// defaulted on, ~0.4% of the feed), erased every grid that was not 4 or 6 characters
// (28% of grid values in a 60 s sample -- PSK Reporter sends 8- and 10-character grids),
// turned a missing timestamp into 1970, kept 8 of the 13 fields each message carries
// (sequence number, transmit time, both DXCC entities and the band label were never
// stored), rewrote everything into its own JSON, connected in plain TCP, and could
// drop spots silently when its buffer filled. What it filtered is gone for good.
//
// WHAT THIS WRITES. One JSON line per MQTT message, hourly-rotated gzip:
//
//	{"rx":"<receive time, RFC3339 nanoseconds>","topic":"pskr/filter/v2/...","payload":{...exact bytes...}}
//
// The payload is embedded byte-for-byte when it is valid, compact JSON; otherwise it is
// kept as a string in "payload_text", so either way the original bytes are recoverable. Nothing is filtered, renamed or normalised --
// that is the ingester's job, done with named patches, so the archive stays upstream's
// bytes (DATA-DICTIONARY §0).
//
// EVENTS ARE RECORDED, NOT LOGGED AWAY. Connect, connection loss, reconnect and any
// message dropped because the write buffer was full go into the same file as event
// lines ({"rx":...,"event":"..."}), so a gap in the capture is evidence in the archive,
// not a line in a journal that rotates away. Together with PSK Reporter's per-message
// sequence number (sq), that makes capture loss measurable going forward.
//
// A QUIET FEED IS RECORDED TOO (#78:A4). When no message has arrived for -silent (5 min),
// a "silent" event is written, and a "resumed" event when messages come back, so a
// gap in what PSK Reporter sent is in the archive with its start and end. This covers
// only "capture running, feed quiet": while pskr-capture itself is not running (power
// cut, reboot) nothing is written, and that gap shows as missing hours instead.
//
// A QUIET FEED IS REJOINED (#78:C14-02). On 2026-12-17 the broker stopped delivering on our
// subscription for 2 h 16 min while the connection stayed up: MQTT keepalive kept passing, so
// the client never saw a lost connection, and the capture wrote "silent" and waited, while PSK
// Reporter's sequence advanced 3.8 million. Now, silent for -silent with the connection up, it
// writes a "restart" event and exits through its normal shutdown (the hour's file closed and
// renamed) with status 75, and systemd (Restart=on-failure) starts a fresh process: a new client,
// a clean session, a fresh subscription. A restart needs a full -silent on the current
// subscription too, so a connection paho has just restored is given time to deliver. The
// silence stays open across the restart: the exiting process leaves the last message's time in
// <capture root>/.silent-since, and the new one starts silent from it, so the outage is one
// "silent" and one "resumed" however many restarts it takes. Exiting, rather than reconnecting the same client, is deliberate: paho warns against
// reusing a client after Disconnect, and the shutdown path already drains and closes the file.
// While the connection is down, paho's own reconnect is left to run. The feed is never quiet for
// minutes in normal running (tens of thousands of messages a minute), so a restart costs nothing
// when the quiet is upstream's.
//
// A FILE IS COMPLETE ONLY WHEN RENAMED. Each hour is written to <name>.jsonl.gz.partial
// and renamed to <name>.jsonl.gz only after a clean close, so a crash leaves a file
// marked incomplete by its name -- not a truncated gzip that reads as a short hour.
//
// DELIVERY. TLS to mqtt.pskreporter.info:1884. QoS 1 is requested; the broker grants it
// on the subscription but PSK Reporter publishes at QoS 0, so delivery is at most once.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
	mqtt "github.com/eclipse/paho.mqtt.golang"
)

var Version = "dev"

// record is one line of the capture file.
type record struct {
	RX          string          `json:"rx"`
	Topic       string          `json:"topic,omitempty"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	PayloadText *string         `json:"payload_text,omitempty"`
	Event       string          `json:"event,omitempty"`
	Detail      string          `json:"detail,omitempty"`
	Count       int64           `json:"count,omitempty"`
}

type capture struct {
	dir     string
	rotate  time.Duration
	lines   chan record
	dropped atomic.Int64 // dropped since the last drop event was written
	lastMsg atomic.Int64 // unix nanoseconds of the last message received
	quiet   atomic.Bool  // a "silent" event is open
	backAt  atomic.Int64 // unix nanoseconds of the first message after it, 0 until one comes
	// rejoin gets a fresh connection (main: a restart); nil in tests that don't use it.
	rejoin    func(reason string)
	rejoinAt  atomic.Int64 // unix nanoseconds of the last rejoin started, 0 for none
	connected atomic.Int64 // unix nanoseconds the current subscription was granted, 0 for none
	rejoining atomic.Bool  // a rejoin is running
	stats     struct{ received, written, dropped, events atomic.Int64 }

	mu       sync.Mutex
	f        *os.File
	gz       *gzip.Writer
	enc      *json.Encoder
	partial  string
	final    string
	openedAt time.Time
}

func now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

// onMessage runs on the MQTT client's goroutine: it copies the bytes and never blocks.
func (c *capture) onMessage(_ mqtt.Client, m mqtt.Message) {
	c.stats.received.Add(1)
	t := time.Now().UnixNano()
	c.lastMsg.Store(t)
	if c.quiet.Load() {
		c.backAt.CompareAndSwap(0, t)
	}
	p := m.Payload()
	r := record{RX: now(), Topic: m.Topic()}
	// Embedded as JSON only when the encoder will write back exactly these bytes: it
	// compacts embedded JSON, so a payload with any insignificant whitespace is kept as
	// text instead. PSK Reporter's payloads are compact today; the guarantee must not
	// depend on that.
	var compact bytes.Buffer
	if json.Valid(p) && json.Compact(&compact, p) == nil && bytes.Equal(compact.Bytes(), p) {
		r.Payload = append(json.RawMessage(nil), p...)
	} else {
		s := string(p)
		r.PayloadText = &s
	}
	select {
	case c.lines <- r:
	default:
		c.dropped.Add(1) // recorded as an event line by the writer, never silent
		c.stats.dropped.Add(1)
	}
}

func (c *capture) event(name, detail string) {
	c.stats.events.Add(1)
	c.lines <- record{RX: now(), Event: name, Detail: detail} // events block rather than drop
}

// quiet decides the silence events. Given the last message's time, whether a "silent" event
// is open, the first message's time since it (zero: none yet) and the threshold, it returns the
// event to write ("silent", "resumed" or "") and its detail.
func quiet(now, last time.Time, silent bool, back time.Time, after time.Duration) (string, string) {
	switch {
	case !silent && now.Sub(last) >= after:
		return "silent", fmt.Sprintf("no message since %s", last.UTC().Format(time.RFC3339Nano))
	case silent && !back.IsZero():
		return "resumed", fmt.Sprintf("first message back at %s", back.UTC().Format(time.RFC3339Nano))
	}
	return "", ""
}

// rejoinDue says whether to get a fresh connection: the feed has been silent for at least after,
// the current subscription (zero: none yet) has been up at least after, and the last rejoin
// (zero: none) was at least after ago.
func rejoinDue(now, last time.Time, silent bool, connected, lastRejoin time.Time, after time.Duration) bool {
	return silent && now.Sub(last) >= after && !connected.IsZero() && now.Sub(connected) >= after &&
		(lastRejoin.IsZero() || now.Sub(lastRejoin) >= after)
}

const silentSince = ".silent-since"

// keepSilence records an open silence for the next process: the last message's time, in the
// capture root, which the ingester never reads (it takes only capture-*.jsonl.gz).
func keepSilence(dir string, last time.Time) error {
	return os.WriteFile(filepath.Join(dir, silentSince), []byte(fmt.Sprint(last.UnixNano())), 0o644)
}

// takeSilence reads what keepSilence left: the last message's time, and whether there was one.
// The file stays until the silence ends (endSilence), so a start that fails keeps it too.
func takeSilence(dir string) (time.Time, bool) {
	b, err := os.ReadFile(filepath.Join(dir, silentSince))
	if err != nil {
		return time.Time{}, false
	}
	var ns int64
	if _, err := fmt.Sscan(string(b), &ns); err != nil || ns <= 0 {
		return time.Time{}, false
	}
	return time.Unix(0, ns), true
}

// endSilence removes the kept silence once messages are back.
func endSilence(dir string) {
	if dir != "" {
		os.Remove(filepath.Join(dir, silentSince))
	}
}

// watch writes the silence events until ctx ends. It looks every 10 s, so "silent" is written
// within 10 s of the threshold; a gap that ends inside those 10 s is not recorded. "resumed"
// names the first message back, stamped on arrival.
func (c *capture) watch(ctx context.Context, after time.Duration) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			c.look(time.Now(), after)
		case <-ctx.Done():
			return
		}
	}
}

// look is one look of watch at time now: the silence events, then a rejoin if one is due.
func (c *capture) look(now time.Time, after time.Duration) {
	var back time.Time
	if b := c.backAt.Load(); b != 0 {
		back = time.Unix(0, b)
	}
	last := time.Unix(0, c.lastMsg.Load())
	ev, d := quiet(now, last, c.quiet.Load(), back, after)
	switch ev {
	case "silent":
		c.backAt.Store(0)
		c.quiet.Store(true)
		// A message that came between the look and the flag would go unseen: take it as back.
		if l := c.lastMsg.Load(); now.Sub(time.Unix(0, l)) < after {
			c.backAt.CompareAndSwap(0, l)
		}
	case "resumed":
		c.quiet.Store(false)
		c.backAt.Store(0)
		c.rejoinAt.Store(0)
		endSilence(c.dir)
	}
	if ev != "" {
		c.event(ev, d)
	}
	var lastRejoin, connected time.Time
	if r := c.rejoinAt.Load(); r != 0 {
		lastRejoin = time.Unix(0, r)
	}
	if t := c.connected.Load(); t != 0 {
		connected = time.Unix(0, t)
	}
	// backAt: a message that came during this look (the silent case above) is a return, not a rejoin.
	if c.rejoin != nil && c.backAt.Load() == 0 && rejoinDue(now, last, c.quiet.Load(), connected, lastRejoin, after) &&
		c.rejoining.CompareAndSwap(false, true) {
		c.rejoinAt.Store(now.UnixNano())
		reason := fmt.Sprintf("no message since %s", last.UTC().Format(time.RFC3339Nano))
		go func() {
			defer c.rejoining.Store(false)
			c.rejoin(reason)
		}()
	}
}

func (c *capture) open(t time.Time) error {
	day := filepath.Join(c.dir, t.Format("2006"), t.Format("01"), t.Format("02"))
	for _, d := range []string{c.dir, filepath.Join(c.dir, t.Format("2006")), filepath.Join(c.dir, t.Format("2006"), t.Format("01")), day} {
		if err := os.MkdirAll(d, 0o775|os.ModeSetgid); err != nil {
			return err
		}
		_ = os.Chmod(d, 0o775|os.ModeSetgid)
	}
	c.final = filepath.Join(day, "capture-"+t.Format("150405")+".jsonl.gz")
	c.partial = c.final + ".partial"
	f, err := os.OpenFile(c.partial, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	c.f, c.gz = f, gzip.NewWriter(f)
	c.enc = json.NewEncoder(c.gz)
	c.enc.SetEscapeHTML(false)
	c.openedAt = t
	return nil
}

// close finishes the gzip stream, syncs, and only then renames the file to its final name.
func (c *capture) close() error {
	if c.f == nil {
		return nil
	}
	err1 := c.gz.Close()
	err2 := c.f.Sync()
	err3 := c.f.Close()
	c.f = nil
	for _, e := range []error{err1, err2, err3} {
		if e != nil {
			return fmt.Errorf("closing %s (left as .partial): %w", c.partial, e)
		}
	}
	return os.Rename(c.partial, c.final)
}

func (c *capture) write(r record) {
	t := time.Now().UTC()
	if c.f == nil || t.Sub(c.openedAt) >= c.rotate {
		if err := c.close(); err != nil {
			log.Print(err)
		}
		if err := c.open(t); err != nil {
			log.Printf("open: %v -- exiting so systemd restarts and the gap is visible", err)
			os.Exit(1)
		}
	}
	if n := c.dropped.Swap(0); n > 0 {
		if err := c.enc.Encode(record{RX: now(), Event: "dropped", Detail: "write buffer full", Count: n}); err != nil {
			log.Printf("write: %v", err)
			os.Exit(1)
		}
	}
	if err := c.enc.Encode(r); err != nil {
		log.Printf("write: %v -- exiting", err)
		os.Exit(1)
	}
	c.stats.written.Add(1)
}

// writer owns the file. It stops on stop (not on the signal context), so main can
// disconnect and write the final "stopped" event while the writer is still reading.
func (c *capture) writer(stop <-chan struct{}, done chan<- struct{}) {
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		select {
		case r := <-c.lines:
			c.mu.Lock()
			c.write(r)
			c.mu.Unlock()
		case <-tick.C:
			c.mu.Lock()
			if c.f != nil {
				_ = c.gz.Flush()
				_ = c.f.Sync()
			}
			c.mu.Unlock()
		case <-stop:
			c.mu.Lock()
			for {
				select {
				case r := <-c.lines:
					c.write(r)
					continue
				default:
				}
				break
			}
			if err := c.close(); err != nil {
				log.Print(err)
			}
			c.mu.Unlock()
			close(done)
			return
		}
	}
}

func main() {
	var (
		broker = flag.String("broker", "ssl://mqtt.pskreporter.info:1884", "MQTT broker URL (TLS)")
		topic  = flag.String("topic", "pskr/filter/v2/#", "MQTT topic filter -- everything by default")
		outDir = flag.String("outdir", "", "Capture root (default: $IONIS_PSKR_DATA_DIR/capture)")
		rotate = flag.Duration("rotate", time.Hour, "File rotation interval")
		buf    = flag.Int("buffer", 1_000_000, "Messages buffered between the MQTT callback and the writer")
		every  = flag.Duration("stats", time.Minute, "Stats log interval")
		silent = flag.Duration("silent", 5*time.Minute, "Write a \"silent\" event after this long without a message, \"resumed\" when they return (0: off)")
	)
	flag.Parse()
	dir := *outDir
	if dir == "" {
		d, err := common.ResolvePath("", "IONIS_PSKR_DATA_DIR", "outdir", "PSKR data directory")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		dir = filepath.Join(d, "capture")
	}
	c := &capture{dir: dir, rotate: *rotate, lines: make(chan record, *buf)}
	c.lastMsg.Store(time.Now().UnixNano())
	if last, ok := takeSilence(dir); ok { // restarted in a silence: it is still open
		c.lastMsg.Store(last.UnixNano())
		c.quiet.Store(true)
	}
	log.Printf("pskr-capture v%s  broker %s  topic %s  -> %s", Version, *broker, *topic, dir)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	stop, done := make(chan struct{}), make(chan struct{})
	go c.writer(stop, done)

	host, _ := os.Hostname()
	opts := mqtt.NewClientOptions().AddBroker(*broker).
		SetClientID(fmt.Sprintf("ionis-capture-%s-%d", host, os.Getpid())).
		SetTLSConfig(&tls.Config{ServerName: "mqtt.pskreporter.info", MinVersion: tls.VersionTLS12}).
		SetAutoReconnect(true).SetCleanSession(true).
		SetConnectionLostHandler(func(_ mqtt.Client, err error) {
			c.connected.Store(0) // no subscription until the next is granted
			c.event("connection_lost", err.Error())
		}).
		SetReconnectingHandler(func(_ mqtt.Client, _ *mqtt.ClientOptions) { c.event("reconnecting", "") }).
		SetOnConnectHandler(func(cl mqtt.Client) {
			c.event("connected", *broker)
			tok := cl.Subscribe(*topic, 1, c.onMessage)
			tok.Wait()
			if err := tok.Error(); err != nil {
				c.event("subscribe_failed", err.Error())
				return
			}
			c.connected.Store(time.Now().UnixNano())
			c.event("subscribed", fmt.Sprintf("%s granted %v", *topic, tok.(*mqtt.SubscribeToken).Result()))
		})
	cl := mqtt.NewClient(opts)
	if t := cl.Connect(); t.Wait() && t.Error() != nil {
		log.Printf("connect: %v", t.Error())
		os.Exit(1)
	}
	var restart atomic.Bool
	c.rejoin = func(reason string) {
		if !cl.IsConnectionOpen() || c.connected.Load() == 0 {
			return // the connection is down and paho is reconnecting: leave it to
		}
		if c.backAt.Load() != 0 || time.Since(time.Unix(0, c.lastMsg.Load())) < *silent {
			return // messages came back since the look
		}
		c.event("restart", reason+"; connected but nothing arrives: exiting for a fresh client")
		if err := keepSilence(dir, time.Unix(0, c.lastMsg.Load())); err != nil {
			c.event("restart", "could not keep the silence for the next process: "+err.Error())
		}
		restart.Store(true)
		cancel()
	}
	if *silent > 0 {
		go c.watch(ctx, *silent)
	}
	go func() {
		t := time.NewTicker(*every)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				log.Printf("received=%d written=%d dropped=%d events=%d buffered=%d",
					c.stats.received.Load(), c.stats.written.Load(), c.stats.dropped.Load(), c.stats.events.Load(), len(c.lines))
			case <-ctx.Done():
				return
			}
		}
	}()
	<-ctx.Done()
	cl.Disconnect(500)
	why := "shutdown signal"
	if restart.Load() {
		why = "restart: the feed was silent"
	}
	c.lines <- record{RX: now(), Event: "stopped", Detail: why}
	close(stop)
	<-done
	log.Printf("stopped: received=%d written=%d dropped=%d", c.stats.received.Load(), c.stats.written.Load(), c.stats.dropped.Load())
	if restart.Load() {
		os.Exit(75) // EX_TEMPFAIL: systemd's Restart=on-failure starts a fresh process
	}
}
