package telemetry_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/forkcloser/go-xhttp"

	"github.com/forkcloser/go-telemetry"
)

// TestARequestIsCompressed: every request is zstd and says so, which the
// stand-in holds each one to in every test; and records that are like one
// another are a small part of their size on the way.
func TestARequestIsCompressed(t *testing.T) {
	t.Parallel()

	got := receive(t)

	config := got.config()
	config.Interval = time.Hour

	exporter := telemetry.New(config)
	logger := slog.New(exporter.Handler(nil))

	const logged = 200

	for index := range logged {
		logger.Info("a record like the ones around it", "index", index, "route", "/v1/doors/open")
	}

	shutdown(t, exporter)

	if received := len(got.records()); received != logged {
		t.Fatalf("%d records received, want %d", received, logged)
	}

	got.mu.Lock()
	defer got.mu.Unlock()

	if got.bodyBytes == 0 || got.sentBytes*4 > got.bodyBytes {
		t.Errorf("%d bytes sent for requests of %d, want a quarter at most", got.sentBytes, got.bodyBytes)
	}
}

// TestARequestIsBoundedInBytes: 4 MiB of records at most, before they are
// compressed, whatever their count.
func TestARequestIsBoundedInBytes(t *testing.T) {
	t.Parallel()

	got := receive(t)

	config := got.config()
	config.Interval = time.Hour

	exporter := telemetry.New(config)
	logger := slog.New(exporter.Handler(nil))

	const logged, each = 40, 200 << 10

	for range logged {
		logger.Info("a large record", "weight", strings.Repeat("x", each))
	}

	shutdown(t, exporter)

	if received := len(got.records()); received != logged {
		t.Fatalf("%d records received, want %d", received, logged)
	}

	got.mu.Lock()
	defer got.mu.Unlock()

	for _, request := range got.logs {
		size := 0

		for _, record := range request.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords() {
			size += proto.Size(record)
		}

		if size > 4<<20 {
			t.Errorf("a request of %d bytes of records, want 4 MiB at most", size)
		}
	}
}

// TestWhatIsSentAgainKeepsItsPlace: a batch the endpoint could not take goes
// back before what was logged while it was out.
func TestWhatIsSentAgainKeepsItsPlace(t *testing.T) {
	t.Parallel()

	got := receive(t)
	got.setAnswer(http.StatusServiceUnavailable)

	release := got.holding()

	defer release()

	config := got.config()
	config.Interval = time.Hour

	exporter := telemetry.New(config)
	logger := slog.New(exporter.Handler(nil))

	// A whole batch, which is sent without waiting for the interval.
	const batch = 512

	for index := range batch {
		logger.Info("of the batch", "index", index)
	}

	// The batch is out, and refused once the stand-in answers.
	got.waitAsked(t)
	logger.Info("logged meanwhile", "index", batch)

	got.setAnswer(0)
	release()

	shutdown(t, exporter)

	reported := got.records()
	if len(reported) != batch+1 {
		t.Fatalf("%d records received, want %d", len(reported), batch+1)
	}

	for place, record := range reported {
		if index := whole(mapped(record.GetAttributes())["index"]); index != int64(place) {
			t.Fatalf("the record logged as number %d arrived as number %d", index, place)
		}
	}
}

// TestAFullBatchDoesNotWaitForTheInterval: 512 records waiting are sent at
// once.
func TestAFullBatchDoesNotWaitForTheInterval(t *testing.T) {
	t.Parallel()

	got := receive(t)

	config := got.config()
	config.Interval = time.Hour

	exporter := telemetry.New(config)
	defer shutdown(t, exporter)

	logger := slog.New(exporter.Handler(nil))

	for range 512 {
		logger.Info("one of a batch")
	}

	got.waitAsked(t)
}

// TestARecordTooLargeIsDroppedAndCounted: one of more than 256 KiB.
func TestARecordTooLargeIsDroppedAndCounted(t *testing.T) {
	t.Parallel()

	got := receive(t)
	exporter := telemetry.New(got.config())
	logger := slog.New(exporter.Handler(nil))

	logger.Info("too large", "weight", strings.Repeat("x", 300<<10))
	logger.Info("small")

	shutdown(t, exporter)

	reported := got.records()
	if len(reported) != 1 || reported[0].GetBody().GetStringValue() != "small" || got.dropped() != 1 {
		t.Errorf(
			"%d records received and %d counted as dropped, want the small one and 1",
			len(reported),
			got.dropped(),
		)
	}
}

// TestWhatIsLoggedAfterShutdownGoesNowhere: it is not kept either, and a
// second Shutdown has nothing to say of it.
func TestWhatIsLoggedAfterShutdownGoesNowhere(t *testing.T) {
	t.Parallel()

	got := receive(t)
	exporter := telemetry.New(got.config())
	logger := slog.New(exporter.Handler(nil))

	shutdown(t, exporter)

	logger.Info("after the end")

	if err := exporter.Shutdown(t.Context()); err != nil || len(got.records()) != 0 {
		t.Errorf("a second Shutdown: %v, with %d records received; want nil and none", err, len(got.records()))
	}
}

// TestTheHeadersOfAConfigAreOnEveryRequest: logs and metrics alike.
func TestTheHeadersOfAConfigAreOnEveryRequest(t *testing.T) {
	t.Parallel()

	got := receive(t)

	config := got.config()
	config.Headers = http.Header{"Authorization": {"Bearer token"}, "X-Scope": {"house"}}

	exporter := telemetry.New(config)

	slog.New(exporter.Handler(nil)).Info("a record")
	exporter.Counter("requests", "", "").Add(1)

	shutdown(t, exporter)

	got.mu.Lock()
	defer got.mu.Unlock()

	if len(got.headers) < 2 {
		t.Fatalf("%d requests received, want one of logs and one of metrics", len(got.headers))
	}

	for _, headers := range got.headers {
		if headers.Get("Authorization") != "Bearer token" || headers.Get("X-Scope") != "house" {
			t.Errorf("a request with the headers %v", headers)
		}
	}
}

// TestTheResourceNamesTheInstanceOrTheHost: a Config with an Instance is
// known by it, and one with none by the host's name.
func TestTheResourceNamesTheInstanceOrTheHost(t *testing.T) {
	t.Parallel()

	resource := func(instance string) map[string]any {
		got := receive(t)

		config := got.config()
		config.Instance = instance

		exporter := telemetry.New(config)

		slog.New(exporter.Handler(nil)).Info("a record")
		shutdown(t, exporter)

		got.mu.Lock()
		defer got.mu.Unlock()

		if len(got.logs) != 1 {
			t.Fatalf("%d requests of logs, want 1", len(got.logs))
		}

		return mapped(got.logs[0].GetResourceLogs()[0].GetResource().GetAttributes())
	}

	if named := resource("one"); named["service.instance.id"] != "one" || named["host.name"] != nil {
		t.Errorf(
			"with an Instance: instance %v, host %v; want one, and no host",
			named["service.instance.id"],
			named["host.name"],
		)
	}

	if unnamed := resource(""); unnamed["service.instance.id"] != nil || text(unnamed["host.name"]) == "" {
		t.Errorf(
			"with no Instance: instance %v, host %v; want none, and the host's name",
			unnamed["service.instance.id"],
			unnamed["host.name"],
		)
	}
}

// TestAnInstrumentHasTwoThousandSeriesAtMost: what comes past them is
// counted in one more, marked as the overflow.
func TestAnInstrumentHasTwoThousandSeriesAtMost(t *testing.T) {
	t.Parallel()

	got := receive(t)

	config := got.config()
	config.Interval = time.Hour

	exporter := telemetry.New(config)
	requests := exporter.Counter("requests", "", "")

	const most, past = 2000, 100

	for user := range most + past {
		requests.With(slog.String("user", strconv.Itoa(user))).Add(1)
	}

	shutdown(t, exporter)

	points := got.lastMetrics()["requests"].GetSum().GetDataPoints()

	overflowed := int64(0)

	for _, point := range points {
		if mapped(point.GetAttributes())["otel.metric.overflow"] == true {
			overflowed += point.GetAsInt()
		}
	}

	if len(points) != most+1 || overflowed != past {
		t.Errorf("%d series, %d counted in the overflow; want %d and %d", len(points), overflowed, most+1, past)
	}
}

// TestBoundsThatRepeatAreAMistake: a histogram's bounds rise, each past the
// one before.
func TestBoundsThatRepeatAreAMistake(t *testing.T) {
	t.Parallel()

	defer func() {
		if recover() == nil {
			t.Error("a histogram with the bound 1 twice did not panic")
		}
	}()

	telemetry.New(telemetry.Config{}).Histogram("spread", "", "", 1, 1)
}

// absent is a value whose methods fail on the pointer that is nil. They
// panic by their own word, and not by reading through the pointer: what is
// tested is what the exporter makes of the panic, whatever raised it, and on
// Windows a fault that a program recovers can write below its goroutine's
// stack, on the processors whose saved state is the largest, and corrupt the
// heap of this whole test binary (https://github.com/golang/go/issues/81238).
type absent struct{ name string }

func (a *absent) Error() string {
	if a == nil {
		panic("Error, of the pointer that is nil")
	}

	return a.name
}

type unnamed struct{ name string }

func (u *unnamed) String() string {
	if u == nil {
		panic("String, of the pointer that is nil")
	}

	return u.name
}

// bursting is a value whose own method panics.
type bursting struct{}

func (bursting) String() string { panic("the value's own") }

// TestAValueWhoseMethodPanicsIsWrittenAsSlogWritesIt: a nil pointer of a
// type that is an error or a Stringer as "<nil>", and any other value whose
// method panics as the panic. Never as a panic in the program's own call: a
// log, a series' attributes, a resource's.
func TestAValueWhoseMethodPanicsIsWrittenAsSlogWritesIt(t *testing.T) {
	t.Parallel()

	got := receive(t)

	var (
		failed *absent
		who    *unnamed
	)

	config := got.config()
	config.Attributes = []slog.Attr{slog.Any("owner", who)}

	exporter := telemetry.New(config)

	slog.New(exporter.Handler(nil)).Error("failed", "err", failed, "who", who, "what", bursting{})
	exporter.Counter("requests", "", "").With(slog.Any("who", who), slog.Any("what", bursting{})).Add(1)

	shutdown(t, exporter)

	reported := got.records()
	if len(reported) != 1 {
		t.Fatalf("%d records received, want 1", len(reported))
	}

	attrs := mapped(reported[0].GetAttributes())

	if attrs["err"] != "<nil>" || attrs["who"] != "<nil>" || attrs["what"] != "!PANIC: the value's own" {
		t.Errorf("logged as %q, %q, %q", attrs["err"], attrs["who"], attrs["what"])
	}

	points := got.lastMetrics()["requests"].GetSum().GetDataPoints()
	if len(points) != 1 {
		t.Fatalf("%d series of the counter, want 1", len(points))
	}

	if series := mapped(
		points[0].GetAttributes(),
	); series["who"] != "<nil>" ||
		series["what"] != "!PANIC: the value's own" {
		t.Errorf("the series is of %q, %q", series["who"], series["what"])
	}

	got.mu.Lock()
	defer got.mu.Unlock()

	if owner := mapped(got.logs[0].GetResourceLogs()[0].GetResource().GetAttributes())["owner"]; owner != "<nil>" {
		t.Errorf("the resource's owner is %q", owner)
	}
}

// TestARoundOfLogsSendsWhatWasWaitingWhenItBegan: a record logged during a
// request of logs is not sent in the round that request is of, which would
// send a record a request for as long as one is logged during each. It waits
// for the next round.
func TestARoundOfLogsSendsWhatWasWaitingWhenItBegan(t *testing.T) {
	t.Parallel()

	got := receive(t)

	config := got.config()
	// No round but the one a full batch begins, and the last.
	config.Interval = time.Hour

	exporter := telemetry.New(config)
	logger := slog.New(exporter.Handler(nil))

	var requests atomic.Int32

	got.mu.Lock()
	got.onLogs = func() {
		requests.Add(1)
		logger.Info("logged while a request is out")
	}
	got.mu.Unlock()

	const batch = 512

	for range batch {
		logger.Info("one of a full batch")
	}

	for deadline := time.Now().Add(patient); requests.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a full batch was not sent")
		}
	}

	// Long enough for a round that went on to make many more requests.
	time.Sleep(100 * time.Millisecond)

	if made := requests.Load(); made != 1 {
		t.Errorf("%d requests of logs in the round of one batch, want 1", made)
	}

	shutdown(t, exporter)

	// The record logged during the first request, in the last round; the
	// one logged during that, after the exporter stopped, goes nowhere.
	if made, received := requests.Load(), len(got.records()); made != 2 || received != batch+1 {
		t.Errorf("%d requests of logs and %d records in all, want 2 and %d", made, received, batch+1)
	}
}

// TestTheMetricsDoNotWaitForTheLogs: while the endpoint keeps a request of
// logs waiting, the metrics go on being sent.
func TestTheMetricsDoNotWaitForTheLogs(t *testing.T) {
	t.Parallel()

	got := receive(t)

	arrived, kept := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(kept) })

	defer release()

	got.mu.Lock()
	got.onLogs = sync.OnceFunc(func() {
		close(arrived)
		<-kept
	})
	got.mu.Unlock()

	exporter := telemetry.New(got.config())

	exporter.Counter("requests", "", "").Add(1)
	slog.New(exporter.Handler(nil)).Info("kept waiting")

	select {
	case <-arrived:
	case <-time.After(patient):
		t.Fatal("the request of logs never came")
	}

	const more = 3

	before := got.metricsRequests()

	for deadline := time.Now().Add(patient); got.metricsRequests() < before+more; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d requests of metrics came while a request of logs was kept waiting, want %d",
				got.metricsRequests()-before, more)
		}
	}

	release()
	shutdown(t, exporter)
}

// TestTheLastMetricsCountWhatTheLastLogsDropped: a batch the endpoint
// refuses as the exporter stops is counted in the metrics it stops with.
func TestTheLastMetricsCountWhatTheLastLogsDropped(t *testing.T) {
	t.Parallel()

	got := receive(t)

	got.mu.Lock()
	got.logsAnswer = http.StatusBadRequest
	// Long enough for metrics that did not wait for the logs to be sent
	// before the batch is refused.
	got.onLogs = func() { time.Sleep(100 * time.Millisecond) }
	got.mu.Unlock()

	exporter := telemetry.New(got.config())

	slog.New(exporter.Handler(nil)).Info("refused as the exporter stops")
	shutdown(t, exporter)

	if dropped := got.dropped(); dropped != 1 {
		t.Errorf("the last metrics count %d records dropped, want the 1 refused", dropped)
	}
}

// TestOnErrorIsToldOfOneFailureAtATime: the logs and the metrics fail apart,
// and a program's OnError is never in two of its calls at once.
func TestOnErrorIsToldOfOneFailureAtATime(t *testing.T) {
	t.Parallel()

	got := receive(t)
	got.setAnswer(http.StatusBadRequest)

	var (
		inside, told atomic.Int32
		together     atomic.Bool
	)

	config := got.config()
	config.OnError = func(error) {
		if inside.Add(1) > 1 {
			together.Store(true)
		}

		// Long enough for the other's failure to come meanwhile.
		time.Sleep(5 * time.Millisecond)
		inside.Add(-1)
		told.Add(1)
	}

	exporter := telemetry.New(config)
	logger := slog.New(exporter.Handler(nil))

	exporter.Counter("requests", "", "").Add(1)

	const failures = 20

	for deadline := time.Now().Add(patient); told.Load() < failures; time.Sleep(time.Millisecond) {
		logger.Info("refused")

		if time.Now().After(deadline) {
			t.Fatalf("OnError was told %d failures, want %d", told.Load(), failures)
		}
	}

	shutdown(t, exporter)

	if together.Load() {
		t.Error("OnError was called for a failure while it was at another")
	}
}

// TestAnErrorDoesNotTellTheEndpointsPassword: what an endpoint's address
// holds of one is not in the error of a request it refused.
func TestAnErrorDoesNotTellTheEndpointsPassword(t *testing.T) {
	t.Parallel()

	got := receive(t)
	got.setAnswer(http.StatusBadRequest)

	told := make(chan error, 8)

	config := got.config()
	config.Endpoint = strings.Replace(got.URL, "http://", "http://sender:hunter2@", 1)
	config.OnError = func(err error) { told <- err }

	exporter := telemetry.New(config)

	slog.New(exporter.Handler(nil)).Info("a record")

	_ = exporter.Shutdown(t.Context())

	select {
	case err := <-told:
		if strings.Contains(err.Error(), "hunter2") || !strings.Contains(err.Error(), "sender") {
			t.Errorf("the error of a refused request: %v", err)
		}
	default:
		t.Error("a refused request was told to no one")
	}
}

// secured is the stand-in over https and over HTTP/2, as an https endpoint
// is reached, with a certificate of its own: signed by itself, on the curve
// P-521, which the zero Transport takes; or, when lesser is set, the one
// net/http/httptest gives a server, of RSA and 2048 bits, which it does not.
func secured(tb testing.TB, lesser bool) *receiver {
	tb.Helper()

	return stand(tb, func(handler http.Handler) *httptest.Server {
		server := httptest.NewUnstartedServer(handler)
		server.EnableHTTP2 = true

		if !lesser {
			server.TLS = &tls.Config{Certificates: []tls.Certificate{onP521(tb)}, MinVersion: tls.VersionTLS13}
		}

		server.StartTLS()

		return server
	}, func(what string) { tb.Error(what) })
}

// onP521 is the certificate of a server at this host's addresses, signed by
// itself and so its own root, with a key on the curve P-521.
func onP521(tb testing.TB) tls.Certificate {
	tb.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "a telemetry endpoint"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
	}

	encoded, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		tb.Fatal(err)
	}

	return tls.Certificate{Certificate: [][]byte{encoded}, PrivateKey: key}
}

// TestTheMetricsDoNotWaitForLogsTheEndpointHasNotRead: over HTTP/2 the
// requests of one connection share a window, which a request the endpoint
// has not read fills. The metrics go on being sent while the endpoint keeps
// more logs unread than that window holds: they have a connection of their
// own.
func TestTheMetricsDoNotWaitForLogsTheEndpointHasNotRead(t *testing.T) {
	t.Parallel()

	got := secured(t, false)

	arrived, kept := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(kept) })

	defer release()

	var first sync.Once

	got.before = func(r *http.Request) {
		if r.ProtoMajor != 2 {
			got.sayf("a request over %s, want HTTP/2", r.Proto)
		}

		if r.URL.Path == "/v1/logs" {
			first.Do(func() { close(arrived) })
			<-kept
		}
	}

	roots := x509.NewCertPool()
	roots.AddCert(got.Certificate())

	config := got.config()
	config.Transport = xhttp.Config{Roots: roots}
	// One request of all the records, when the exporter is told to send.
	config.Interval = 50 * time.Millisecond

	exporter := telemetry.New(config)
	logger := slog.New(exporter.Handler(nil))

	exporter.Counter("requests", "", "").Add(1)

	// 3 MiB in one request: a connection's window is 1 MiB with Go's server.
	for range 15 {
		logger.Info("a large record", "filler", strings.Repeat("x", 200<<10))
	}

	select {
	case <-arrived:
	case <-time.After(patient):
		t.Fatal("the request of logs never came")
	}

	const more = 5

	before := got.metricsRequests()

	for deadline := time.Now().Add(patient); got.metricsRequests() < before+more; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d requests of metrics came while the endpoint kept 3 MiB of logs unread, want %d",
				got.metricsRequests()-before, more)
		}
	}

	release()
	shutdown(t, exporter)
}

// TestTheExporterReachesItsEndpointUnderItsTransport: the client is the
// exporter's own, made under Config.Transport. An https endpoint whose
// certificate the baseline does not know is reached when the Transport names
// its root, and refused when it does not.
func TestTheExporterReachesItsEndpointUnderItsTransport(t *testing.T) {
	t.Parallel()

	got := secured(t, false)

	roots := x509.NewCertPool()
	roots.AddCert(got.Certificate())

	told := make(chan error, 8)

	config := got.config()
	config.Transport = xhttp.Config{Roots: roots}
	config.OnError = func(err error) { told <- err }

	trusting := telemetry.New(config)

	slog.New(trusting.Handler(nil)).Info("to an endpoint the transport trusts")
	shutdown(t, trusting)

	if reported := got.records(); len(reported) != 1 || len(told) != 0 {
		t.Fatalf(
			"under a Transport with the endpoint's root: %d records, %d errors; want 1 and none",
			len(reported),
			len(told),
		)
	}

	config.Transport = xhttp.Config{}

	wary := telemetry.New(config)

	slog.New(wary.Handler(nil)).Info("to an endpoint the baseline does not trust")

	_ = wary.Shutdown(t.Context())

	select {
	case err := <-told:
		if _, unknown := errors.AsType[x509.UnknownAuthorityError](
			err,
		); !unknown ||
			!errors.Is(err, telemetry.ErrExport) {
			t.Errorf("under the baseline: %v, want the certificate refused as of an unknown authority", err)
		}
	default:
		t.Error("under the baseline: nothing was refused")
	}

	if reported := got.records(); len(reported) != 1 {
		t.Errorf("%d records after the baseline's turn, want the 1 of before", len(reported))
	}

	// An endpoint the Transport trusts, known by a key its zero level does
	// not take: refused for that until the program names a level that does.
	lesser := secured(t, true)

	roots = x509.NewCertPool()
	roots.AddCert(lesser.Certificate())

	// Its own errors: the exporter before left more than was read of it.
	refused := make(chan error, 8)

	config = lesser.config()
	config.Transport = xhttp.Config{Roots: roots}
	config.OnError = func(err error) { refused <- err }

	strict := telemetry.New(config)

	slog.New(strict.Handler(nil)).Info("to an endpoint known by a key the zero level does not take")

	_ = strict.Shutdown(t.Context())

	select {
	case err := <-refused:
		if !errors.Is(err, xhttp.ErrWeakKey) || !errors.Is(err, telemetry.ErrExport) {
			t.Errorf("at the zero level of keys: %v, want the endpoint refused for its key", err)
		}
	default:
		t.Error("at the zero level of keys: nothing was refused")
	}

	taken := make(chan error, 8)

	config.Transport = xhttp.Config{Roots: roots, Certificates: xhttp.AnyKeys}
	config.OnError = func(err error) { taken <- err }

	named := telemetry.New(config)

	slog.New(named.Handler(nil)).Info("to the same endpoint, at a level that takes its key")
	shutdown(t, named)

	if reported := lesser.records(); len(reported) != 1 || len(taken) != 0 {
		t.Errorf("with AnyKeys named: %d records, %d errors; want the 1 sent then, and none", len(reported), len(taken))
	}
}

// TestTheStatusesSentAgainForAreOTLPs: a batch the endpoint answers 429, 502,
// 503 or 504 is kept and sent again; one it answers with any other status
// that is no 2xx, a 408 and a 500 among them, is sent once and dropped.
func TestTheStatusesSentAgainForAreOTLPs(t *testing.T) {
	t.Parallel()

	again := []int{
		http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout,
	}

	for _, status := range []int{
		http.StatusMultipleChoices, http.StatusNotModified, http.StatusBadRequest, http.StatusUnauthorized,
		http.StatusForbidden, http.StatusNotFound, http.StatusRequestTimeout, http.StatusConflict,
		http.StatusRequestEntityTooLarge, http.StatusTooEarly, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusNotImplemented, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusHTTPVersionNotSupported,
		http.StatusInsufficientStorage,
	} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()

			got := turnedAway(t, func(got *receiver) { got.logsAnswer = status })
			exporter := telemetry.New(got.config())

			slog.New(exporter.Handler(nil)).Info("answered", "status", status)

			kept := slices.Contains(again, status)
			if kept {
				got.arrived(t, logsPath, 2)
				got.back()
			}

			shutdown(t, exporter)

			received, dropped, sent := len(got.records()), got.dropped(), got.requests(logsPath)

			switch {
			case kept && (received != 1 || dropped != 0):
				t.Errorf("%d records received and %d counted as dropped, want the record kept and sent again",
					received, dropped)
			case !kept && (received != 0 || dropped != 1 || sent != 1):
				t.Errorf(
					"%d records received, %d counted as dropped, %d requests of logs, want it sent once and dropped",
					received,
					dropped,
					sent,
				)
			}
		})
	}
}

// TestNoRequestSaysOnTheWireThatItMayBeSentTwice: an exporter's requests are
// marked for a transport as ones that may be sent again, and the mark is no
// header: the endpoint sees none, but the one a program gives.
func TestNoRequestSaysOnTheWireThatItMayBeSentTwice(t *testing.T) {
	t.Parallel()

	for name, given := range map[string][]string{
		"no key of the program's": nil,
		"a key of the program's":  {"the program's own"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := receive(t)

			config := got.config()
			if given != nil {
				config.Headers = http.Header{"Idempotency-Key": given}
			}

			exporter := telemetry.New(config)

			slog.New(exporter.Handler(nil)).Info("sent once")
			shutdown(t, exporter)

			got.mu.Lock()
			defer got.mu.Unlock()

			if len(got.headers) == 0 {
				t.Fatal("no request came")
			}

			for _, header := range got.headers {
				if key := header.Values(
					"Idempotency-Key",
				); len(key) != len(given) ||
					len(key) == 1 && key[0] != given[0] {
					t.Errorf("a request came with the Idempotency-Key %q, want %q", key, given)
				}
			}
		})
	}
}
