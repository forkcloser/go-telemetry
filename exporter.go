package telemetry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"mime"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/forkcloser/go-xhttp"
	"github.com/forkcloser/go-xhttp/retry"
)

const (
	// batchRecords and batchBytes bound one request of logs, as it is before
	// it is compressed. A request the house's collector takes is 16 MiB at
	// most.
	batchRecords = 512
	batchBytes   = 4 << 20
	// recordBytes bounds one log record: a larger one is dropped and counted.
	recordBytes = 256 << 10
	// queueBytes bounds what the queue holds, whatever its count of records.
	queueBytes = 16 << 20
	// exportTimeout bounds one request.
	exportTimeout = 30 * time.Second
	// longestWait bounds how long an endpoint that could not take a request
	// for now is left alone before the next when it names no wait, and
	// longestAsked when it names one, whatever it asks for.
	longestWait  = time.Minute
	longestAsked = 5 * time.Minute

	scopeName = "github.com/forkcloser/go-telemetry"

	// protobuf is the Content-Type of a request, and of the answer to it.
	protobuf = "application/x-protobuf"
)

// The fields of OTLP's envelopes: the export requests, ResourceLogs and
// ResourceMetrics, ScopeLogs and ScopeMetrics, Resource and
// InstrumentationScope.
const (
	requestResources = 1

	resourceEnvelopeResource = 1
	resourceEnvelopeScopes   = 2

	scopeEnvelopeScope = 1
	scopeEnvelopeItems = 2

	resourceAttributes = 1

	scopeFieldName = 1
)

// Config is what varies between exporters. It is the program's to fill, from
// wherever the program has its configuration: this package reads none of
// its own, and none from the environment.
type Config struct {
	// Endpoint is the base URL of an OTLP/HTTP receiver: logs go to its
	// /v1/logs and metrics to its /v1/metrics. With none, the exporter
	// exports nothing: its handler is never enabled, its instruments count
	// nothing, and nothing runs.
	Endpoint string
	// Headers are added to every request.
	Headers http.Header
	// Transport is how the endpoint is reached: the exporter makes its own
	// go-xhttp clients under it, one for the logs and one for the metrics,
	// and uses no other. Its zero value is go-xhttp's strictest: https, one
	// key exchange, the curve P-384 with ML-KEM-1024, and an endpoint known
	// by keys of ML-DSA-87 or of the curve P-521 from its root down, which
	// is an endpoint under an authority of the program's own. An endpoint
	// that needs less is one the program says so of here: a collector of
	// the public web with go-xhttp's AnyHybrid and AnyKeys, most often,
	// and an http one with Cleartext, which New panics on when it has not
	// been said. A program hands the exporter no client of its own and
	// shares no connection with it.
	Transport xhttp.Config
	// Service, Version and Instance are the resource's service.name,
	// service.version and service.instance.id. With no Instance, host.name
	// is the host's name.
	Service  string
	Version  string
	Instance string
	// Attributes are the resource's other attributes.
	Attributes []slog.Attr
	// Interval is how often the exporter sends what it holds; zero is
	// DefaultInterval.
	Interval time.Duration
	// Queue is how many log records the exporter holds at most, between two
	// sends and while the endpoint is out of reach. Past it the oldest are
	// dropped and counted. Zero is DefaultQueue. The queue is 16 MiB at most
	// whatever its count.
	Queue int
	// OnError is told each failed export, one at a time. It must not log
	// through this exporter's own handler.
	OnError func(error)
	// CrashDelivery is how long a watcher ([Watch]) may take to deliver the
	// report of a crash, and so the longest it goes on after the program
	// when the endpoint is out of reach: it stops sooner, once the wait
	// before its next try would not end in that time. Zero is
	// DefaultCrashDelivery.
	CrashDelivery time.Duration
	// NoRuntimeMetrics leaves out the Go runtime's own metrics, which an
	// exporter sends with the program's unless it is set: the goroutines,
	// the memory used, allocated and aimed at, the collections done, and how
	// the runtime is set, under the names OpenTelemetry's conventions give
	// them, go.goroutine.count and go.memory.used among them. A name the
	// program has an instrument of is the program's: the runtime's metric of
	// that name is left out, set or not.
	NoRuntimeMetrics bool
}

// Exporter sends an application's log records and metrics to an OTLP/HTTP
// endpoint. It never makes the application wait. Records the endpoint cannot
// take for now, because it is out of reach or answers 429, 502, 503 or 504,
// wait in a queue in memory and are sent again at a later interval; when
// the queue is full its oldest records are dropped and counted. A batch the
// endpoint refuses outright is dropped, and so are the records the endpoint
// says it rejected of a batch it took.
//
// An endpoint that could not take a request for now is left alone before the
// next: for as long as its Retry-After asks, or for a wait that starts at the
// interval and doubles with each request in a row it could not take, drawn
// at random around that: a minute at most of its own, and five when the
// endpoint asks. The logs and
// the metrics each wait on their own, and a request the endpoint answers
// otherwise ends the wait. Shutdown sends what is held whatever the wait.
//
// With the application's metrics it sends the Go runtime's own, unless its
// Config says not to ([Config.NoRuntimeMetrics]).
type Exporter struct {
	// Nil for an exporter with no endpoint, which does nothing.
	sender *sender
}

// way is where the requests of one kind go, the client that takes them
// there, and what the endpoint is owed before the next. The logs and the
// metrics have a client each, and so a connection each: on one connection of
// HTTP/2 a request the endpoint is slow to read fills the window the two
// would share, and the other waits behind it. A way is the one goroutine's
// that sends along it.
type way struct {
	address string
	client  *http.Client

	// waits are how long the endpoint is left alone after a request it could
	// not take for now, turned how many it could not take in a row, and until
	// the time before which an exporter sends it no other.
	waits  retry.Options
	turned int
	until  time.Time
}

// heard keeps what the endpoint is owed after a request. After one it could
// not take for now, answered with resp or not at all, that is the wait a
// retry would make: what its Retry-After asks, or a backoff longer with each
// such request in a row. After any other, nothing.
func (w *way) heard(later bool, resp *http.Response) {
	if !later {
		w.turned = 0

		return
	}

	w.turned++

	wait, obeyed := w.waits.Delay(w.turned, resp)
	if !obeyed {
		// It asks for longer than is obeyed: the longest that is, then.
		wait = w.waits.MaxRetryAfter
	}

	w.until = time.Now().Add(wait)
}

// resting reports whether the endpoint is still owed a wait.
func (w *way) resting() bool { return time.Now().Before(w.until) }

// sentAgain are the statuses OTLP names as worth sending a request again for.
func sentAgain() []int {
	return []int{
		http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout,
	}
}

// sender is what an exporter with an endpoint is made of.
type sender struct {
	logs     way
	metrics  way
	headers  http.Header
	resource []byte // a Resource message
	interval time.Duration
	onError  func(error)
	telling  sync.Mutex // held while onError is told
	started  time.Time

	// The log records waiting to be sent, each a LogRecord message, oldest
	// first, and their bound.
	queueMu     sync.Mutex
	queue       [][]byte
	queuedBytes int
	queueSize   int

	full   chan struct{} // told when the queue holds a batch
	stop   chan struct{}
	done   chan struct{}
	closed atomic.Bool
	once   sync.Once

	mu          sync.Mutex
	instruments []instrument
	byName      map[string]instrument

	// What the exporter has to say about itself, sent as metrics.
	droppedRecords *Counter
	failedExports  *Counter

	// What the Go runtime has to say about itself, sent with them; nil when
	// the Config leaves it out.
	runtime *runtimeReader
}

// New returns an exporter under config, and starts it. Shutdown stops it.
// It panics on an endpoint that is no URL, on an endpoint with no Service: a
// record nobody can attribute is worth nothing; as go-xhttp does, on a
// Transport that is wrong; and on an endpoint its Transport sends nothing
// to, which is one that is neither http nor https, an http one without
// Transport.Cleartext, and any at all with Transport.Offline.
func New(config Config) *Exporter {
	if config.Endpoint == "" {
		return &Exporter{}
	}

	base, client := config.reached()

	interval := config.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}

	size := config.Queue
	if size <= 0 {
		size = DefaultQueue
	}

	// No shorter than the interval, which is when the next request would go.
	waits := retry.Options{Backoff: interval, MaxBackoff: longestWait, MaxRetryAfter: longestAsked}

	made := &sender{
		logs: way{address: base.JoinPath("v1", "logs").String(), client: client, waits: waits},
		metrics: way{
			address: base.JoinPath("v1", "metrics").String(),
			client:  xhttp.NewClient(config.Transport),
			waits:   waits,
		},
		headers:   config.Headers,
		resource:  resource(config),
		interval:  interval,
		onError:   config.OnError,
		started:   time.Now(),
		queueSize: size,
		full:      make(chan struct{}, 1),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
		byName:    map[string]instrument{},
	}

	exporter := &Exporter{sender: made}

	made.droppedRecords = exporter.Counter(
		"telemetry.log.dropped",
		"{record}",
		"Log records dropped: the queue was full, the record too large, the endpoint refused or rejected them, or the exporter stopped with the endpoint out of reach.",
	).With()
	made.failedExports = exporter.Counter("telemetry.export.failed", "{request}",
		"Export requests the endpoint did not take, in whole or in part.").With()

	if !config.NoRuntimeMetrics {
		made.runtime = newRuntimeReader()
	}

	go made.run()

	return exporter
}

// reached is the endpoint of a Config that has one, and a client of its own
// that reaches it. It panics as New says.
func (config Config) reached() (*url.URL, *http.Client) {
	// An endpoint may hold a password, and what a panic says is read where
	// a password is not to be: one that does not parse is not shown at all,
	// nor is the parser's error, which quotes it.
	base, err := url.Parse(config.Endpoint)
	if err != nil {
		panic("telemetry: the endpoint is no URL; it is not shown here, since it may hold a password")
	}

	if base.Host == "" {
		panic(fmt.Sprintf("telemetry: the endpoint %s is no URL: it names no host", base.Redacted()))
	}

	if config.Service == "" {
		panic("telemetry: an exporter with an endpoint needs a Service")
	}

	// An endpoint its Transport sends nothing to is as wrong as one that is
	// no URL: every request would fail the same way for as long as the
	// program runs, and be sent again all the same.
	switch {
	case base.Scheme != "http" && base.Scheme != "https":
		panic(fmt.Sprintf("telemetry: the endpoint %s is neither http nor https", base.Redacted()))
	case base.Scheme == "http" && !config.Transport.Cleartext:
		panic(fmt.Sprintf("telemetry: the endpoint %s is in cleartext, which its Transport does not send: "+
			"Transport.Cleartext must be set", base.Redacted()))
	case config.Transport.Offline:
		panic(
			"telemetry: an exporter with an endpoint has a Transport that is offline: Transport.Offline must be unset",
		)
	}

	return base, xhttp.NewClient(config.Transport)
}

// resource writes the Resource message of every request.
func resource(config Config) []byte {
	attrs := []slog.Attr{slog.String("service.name", config.Service)}

	if config.Version != "" {
		attrs = append(attrs, slog.String("service.version", config.Version))
	}

	if config.Instance != "" {
		attrs = append(attrs, slog.String("service.instance.id", config.Instance))
	} else if host, err := os.Hostname(); err == nil {
		attrs = append(attrs, slog.String("host.name", host))
	}

	written := message{}

	for _, attr := range append(attrs, config.Attributes...) {
		appendAttr(&written, resourceAttributes, attr)
	}

	return written
}

// Shutdown sends what the exporter still holds and stops it, within ctx.
// What is logged or counted after it goes nowhere. It may be called twice.
// Records the endpoint could not take by then are lost, and the error, an
// [ErrExport], says how many.
func (e *Exporter) Shutdown(ctx context.Context) error {
	if e.sender == nil {
		return nil
	}

	made := e.sender

	made.once.Do(func() {
		made.closed.Store(true)
		close(made.stop)
	})

	select {
	case <-made.done:
	case <-ctx.Done():
		return fmt.Errorf("telemetry: shutdown: %w", context.Cause(ctx))
	}

	made.queueMu.Lock()
	lost := len(made.queue)
	made.queueMu.Unlock()

	if lost > 0 {
		return fmt.Errorf("%w: %d log records were still waiting when the exporter stopped", ErrExport, lost)
	}

	return nil
}

// run sends the logs and the metrics, each on a schedule and a connection
// of its own, until told to stop, and once more then. Neither waits for the
// other: a request of logs the endpoint is slow to read or to answer, or a
// round of several, holds no metrics back. Nor does a wait the endpoint is
// owed for the one hold the other; the last of each is sent whatever the
// wait.
func (s *sender) run() {
	defer close(s.done)

	logs := make(chan struct{})

	go func() {
		defer close(logs)

		s.runLogs()
	}()

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if !s.metrics.resting() {
				s.sendMetrics()
			}
		case <-s.stop:
			// The last metrics count what the last logs dropped.
			<-logs
			s.sendMetrics()

			return
		}
	}
}

// runLogs sends the logs at every interval and whenever a batch of records
// is waiting, unless the endpoint is owed a wait, until told to stop, and
// once more then.
func (s *sender) runLogs() {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.full:
		case <-ticker.C:
		case <-s.stop:
			s.sendLogs()

			return
		}

		// A batch that fills during a wait does not cut it short.
		if !s.logs.resting() {
			s.sendLogs()
		}
	}
}

// enqueue takes a written log record. It never waits: when the queue is
// past its bound the oldest records make room, dropped and counted, so that
// what an endpoint finds when it comes back is the latest.
func (s *sender) enqueue(record []byte) {
	if s.closed.Load() || len(record) > recordBytes {
		s.droppedRecords.Add(1)

		return
	}

	s.queueMu.Lock()
	s.queue = append(s.queue, record)
	s.queuedBytes += len(record)
	waiting := s.trim()
	s.queueMu.Unlock()

	if waiting >= batchRecords {
		select {
		case s.full <- struct{}{}:
		default:
		}
	}
}

// trim drops the oldest records while the queue is past its bound, counts
// them, and returns how many records are left. The caller holds the lock.
func (s *sender) trim() int {
	dropped := 0

	for len(s.queue) > s.queueSize || s.queuedBytes > queueBytes {
		s.queuedBytes -= len(s.queue[0])
		s.queue[0] = nil
		s.queue = s.queue[1:]
		dropped++
	}

	if dropped > 0 {
		s.droppedRecords.Add(uint64(dropped))
	}

	return len(s.queue)
}

// take removes the oldest records from the queue: most of them at most, and
// no more than a batch holds, by count and by size.
func (s *sender) take(most int) [][]byte {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()

	count, size := 0, 0

	for count < len(s.queue) && count < min(most, batchRecords) {
		// A record is smaller than a batch, so the first one always fits.
		if count > 0 && size+len(s.queue[count]) > batchBytes {
			break
		}

		size += len(s.queue[count])
		count++
	}

	batch := s.queue[:count:count]
	s.queue = s.queue[count:]
	s.queuedBytes -= size

	return batch
}

// putBack returns a batch the endpoint could not take for now to the front
// of the queue, where it came from, within the queue's bound.
func (s *sender) putBack(batch [][]byte) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()

	s.queue = append(batch, s.queue...)

	for _, record := range batch {
		s.queuedBytes += len(record)
	}

	s.trim()
}

// sendLogs sends the records that are waiting when it is called, a batch a
// request, until none of them is left or the endpoint cannot take one for
// now: that batch goes back to the queue and waits for a later round. A
// batch the endpoint refuses outright is dropped: sending it again would be
// refused again. So are the records of a batch the endpoint took and says it
// rejected some of, as many as it says.
//
// What is logged while a round is at it waits for the next: a round that
// went on for as long as records came would never end under a program that
// logs steadily, and would send a record a request.
func (s *sender) sendLogs() {
	s.queueMu.Lock()
	waiting := len(s.queue)
	s.queueMu.Unlock()

	for waiting > 0 {
		batch := s.take(waiting)
		if len(batch) == 0 {
			return
		}

		waiting -= len(batch)

		records := message{}

		for _, record := range batch {
			records.nested(scopeEnvelopeItems, record)
		}

		later, err := s.export(&s.logs, envelope(s.resource, records))
		if err == nil {
			continue
		}

		s.failed(err)

		if later {
			s.putBack(batch)

			return
		}

		// All of it; or of a request the endpoint took, as many as it says
		// it rejected.
		lost := int64(len(batch))

		if some, took := errors.AsType[*partly](err); took {
			lost = min(lost, some.lost)
		}

		s.droppedRecords.Add(uint64(lost)) // #nosec G115 -- between zero and the batch
	}
}

// sendMetrics sends every instrument's series as they stand, and the Go
// runtime's metrics unless the Config left them out.
func (s *sender) sendMetrics() {
	s.mu.Lock()
	instruments := append([]instrument(nil), s.instruments...)
	s.mu.Unlock()

	metrics := message{}

	now := time.Now()

	for _, each := range instruments {
		if metric := each.metric(s.started, now); metric != nil {
			metrics.nested(scopeEnvelopeItems, metric)
		}
	}

	if s.runtime != nil {
		for _, metric := range s.runtime.read(s.started, now, s.named) {
			metrics.nested(scopeEnvelopeItems, metric)
		}
	}

	if len(metrics) == 0 {
		return
	}

	// A failed request loses nothing: the next one carries every sum again.
	if _, err := s.export(&s.metrics, envelope(s.resource, metrics)); err != nil {
		s.failed(err)
	}
}

// named reports whether the program has an instrument of that name.
func (s *sender) named(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, has := s.byName[name]

	return has
}

// envelope wraps the items of one scope, log records or metrics already
// written under their field, into an export request for one resource.
func envelope(resource []byte, items message) []byte {
	scope, scoped, resourced, request := message{}, message{}, message{}, message{}

	scope.text(scopeFieldName, scopeName)

	scoped.nested(scopeEnvelopeScope, scope)
	scoped = append(scoped, items...)

	resourced.nested(resourceEnvelopeResource, resource)
	resourced.nested(resourceEnvelopeScopes, scoped)

	request.nested(requestResources, resourced)

	return request
}

func (s *sender) failed(err error) {
	s.failedExports.Add(1)

	if s.onError != nil {
		// The logs and the metrics fail apart, and a program's OnError is
		// told of one at a time.
		s.telling.Lock()
		defer s.telling.Unlock()

		s.onError(err)
	}
}

// The fields of what an OTLP endpoint answers. To a request it took, the same
// for logs and for metrics: a response that holds a partial success, which
// holds how many items were rejected and why. To a request it did not take:
// a Status, which holds a message.
const (
	responsePartialSuccess = 1

	partialRejected = 1
	partialMessage  = 2

	statusMessage = 2
)

// answerBytes bounds what is read of an endpoint's answer: OTLP has a client
// bound it, at this size unless it has a reason for another, and take a
// longer answer for a request that failed and is not to be sent again.
const answerBytes = 4 << 20

// partly is the error of a request the endpoint took, with a 2xx, and may not
// have kept whole: it says it rejected some of the request's items, which
// OTLP calls a partial success, or what it says could not be read. It is an
// [ErrExport].
type partly struct {
	address string
	// lost is how many items the endpoint says it rejected, and none when
	// what it says was not read: nobody knows then.
	lost int64
	why  string
}

// Error is ErrExport's words and what the endpoint rejected; or, of an
// answer that was not read, that alone: the endpoint took the request, and
// whether it kept the batch is not known.
func (p *partly) Error() string {
	if p.lost == 0 {
		return p.address + " " + p.why
	}

	return fmt.Sprintf("%v: %s %s", ErrExport, p.address, p.why)
}

func (*partly) Unwrap() error { return ErrExport }

// shown is what an endpoint said, as an error ends with it: its start, after
// a colon, and nothing when it said nothing.
func shown(said string) string {
	const most = 512

	said, _ = head(strings.TrimSpace(said), most)

	// A start cut at the end of a line ends with that line's end.
	if said = strings.TrimSpace(said); said == "" {
		return ""
	}

	return ": " + said
}

// inProtobuf reports whether an answer says it is written as OTLP's are.
func inProtobuf(resp *http.Response) bool {
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))

	return err == nil && media == protobuf
}

// taken is what is wrong with a request the endpoint took, from its answer:
// nothing, or a partly. An answer that is not under OTLP's Content-Type says
// nothing. Neither does one that rejects nothing and has something to say
// all the same, which is how an endpoint warns of a request it took whole.
func taken(address string, resp *http.Response, answer []byte) error {
	if !inProtobuf(resp) {
		return nil
	}

	var (
		// A message written in several parts is the parts one after the other.
		partial []byte
		count   int64
		said    string
	)

	whole := read(answer, func(found field) {
		if found.number == responsePartialSuccess && found.wire == wireBytes {
			partial = append(partial, found.held...)
		}
	})

	whole = whole && read(partial, func(found field) {
		switch {
		case found.number == partialRejected && found.wire == wireVarint:
			count = int64(found.value) // #nosec G115 -- an int64 on the wire, negative as it was written
		case found.number == partialMessage && found.wire == wireBytes:
			said = string(found.held)
		}
	})

	switch {
	case !whole:
		return &partly{address: address, why: "took the request, and its answer is not read: it is not well formed"}
	case count <= 0:
		return nil
	}

	return &partly{
		address: address,
		lost:    count,
		why:     fmt.Sprintf("rejected %d of the items it was sent%s", count, shown(said)),
	}
}

// reason is what an endpoint says of a request it did not take, as an error
// ends with it: the message of its Status, or the start of an answer that is
// something else, the page of a proxy before it for one.
func reason(resp *http.Response, answer []byte) string {
	if !inProtobuf(resp) {
		return shown(string(answer))
	}

	said := ""

	// Well formed to its end or not: the message comes first, and is not
	// lost to what follows it.
	read(answer, func(found field) {
		if found.number == statusMessage && found.wire == wireBytes {
			said = string(found.held)
		}
	})

	return shown(said)
}

// compressor is the zstd encoder of every request, made when the first one
// is sent and kept: it is what holds the tables a request is compressed
// with, and to make them again for each is hundreds of kilobytes to
// allocate and clear.
//
//nolint:gochecknoglobals // an encoder is the package's, as the memory it spares is the process's
var compressor = sync.OnceValue(func() *zstd.Encoder {
	// A megabyte: what an encoder keeps for good grows with its window, and
	// records are like the ones just before them, not the ones megabytes
	// back.
	const window = 1 << 20

	made, err := zstd.NewWriter(nil,
		// The fastest level: an exporter's work is taken from the program's.
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		// One request at a time, each in the goroutine that sends it: the
		// logs and the metrics are seldom at it together, and a second
		// encoder would be kept for those moments alone.
		zstd.WithEncoderConcurrency(1),
		// What is kept from one request to the next is the program's memory.
		zstd.WithLowerEncoderMem(true),
		zstd.WithWindowSize(window),
	)
	if err != nil {
		// Of options there are none of, which these are not.
		panic(err)
	}

	return made
})

// compressed is the body of a request as one frame of zstd, which the house's
// stores take and OTLP does not have every endpoint take.
func compressed(body []byte) []byte {
	return compressor().EncodeAll(body, nil)
}

// export is post for an exporter's request, which exportTimeout bounds.
func (s *sender) export(along *way, body []byte) (later bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), exportTimeout)
	defer cancel()

	return s.post(ctx, along, body)
}

// post sends one request, within ctx. Anything but a 2xx is an error, and
// later says whether the same request may be taken another time: the
// endpoint was not reached, or answered 429, 502, 503 or 504, the statuses
// OTLP names as worth sending again. A 2xx whose answer says the endpoint
// rejected some of the request, or cannot be read, is an error as well, a
// partly, and never one to send again; nor is any answer longer than is
// read. The way keeps what the endpoint is owed after it.
func (s *sender) post(ctx context.Context, along *way, body []byte) (later bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, along.address, bytes.NewReader(compressed(body)))
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrExport, err)
	}

	// Every request is one that may be sent twice, as it is when the endpoint
	// could not take it: the entry says so to a transport, and one with no
	// value puts no header on the wire. Before the program's headers, which
	// may hold a key of their own.
	req.Header["Idempotency-Key"] = nil

	maps.Copy(req.Header, s.headers)

	req.Header.Set("Content-Type", protobuf)
	req.Header.Set("Content-Encoding", "zstd")

	var resp *http.Response

	defer func() { along.heard(later, resp) }()

	resp, err = along.client.Do(req)
	if err != nil {
		return true, fmt.Errorf("%w: %w", ErrExport, err)
	}

	defer func() { _ = resp.Body.Close() }()

	// Without what the address may hold of a password, as the standard
	// library's own errors name it.
	address := req.URL.Redacted()
	took := resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices

	answer, err := io.ReadAll(io.LimitReader(resp.Body, answerBytes+1))

	switch {
	case len(answer) > answerBytes:
		why := fmt.Sprintf(
			"answered %s with more than %d MiB, which is not read",
			resp.Status,
			answerBytes>>20,
		)

		if took {
			return false, &partly{address: address, why: why}
		}

		return false, fmt.Errorf("%w: %s %s", ErrExport, address, why)
	case took && err != nil:
		return false, &partly{
			address: address,
			why:     fmt.Sprintf("took the request, and its answer is not read: %v", err),
		}
	case took:
		return false, taken(address, resp, answer)
	}

	err = fmt.Errorf("%w: %s answered %s%s", ErrExport, address, resp.Status, reason(resp, answer))

	return slices.Contains(sentAgain(), resp.StatusCode), err
}
