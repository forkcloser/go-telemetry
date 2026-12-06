package telemetry_test

// What an endpoint answers a request it took: OTLP's partial success, which
// says how many of the request's items it rejected, and why.

import (
	"bytes"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	logsservice "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metricsservice "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/forkcloser/go-telemetry"
)

const logsPath, metricsPath = "/v1/logs", "/v1/metrics"

// rejecting is the answer of an endpoint that took a request of logs and
// rejected count of its records, as the generated code writes it.
func rejecting(tb testing.TB, count int64, said string) []byte {
	tb.Helper()

	answer, err := proto.Marshal(&logsservice.ExportLogsServiceResponse{
		PartialSuccess: &logsservice.ExportLogsPartialSuccess{RejectedLogRecords: count, ErrorMessage: said},
	})
	if err != nil {
		tb.Fatal(err)
	}

	return answer
}

// heard keeps what an exporter's OnError is told.
type heard struct {
	mu   sync.Mutex
	errs []error
}

func (h *heard) hear(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.errs = append(h.errs, err)
}

func (h *heard) all() []error {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]error(nil), h.errs...)
}

// sum is the last value an exporter sent of one of its counters.
func (r *receiver) sum(name string) int64 {
	total := int64(0)

	for _, point := range r.lastMetrics()[name].GetSum().GetDataPoints() {
		total += point.GetAsInt()
	}

	return total
}

// answeredWith logs count records through an exporter of its own, which
// sends them in the one request it makes of logs, as it stops; the stand-in
// answers that request with answer, under the Content-Type kind. It returns
// the stand-in and what OnError was told.
func answeredWith(t *testing.T, count int, answer []byte, kind string) (*receiver, []error) {
	t.Helper()

	got := receive(t)
	got.setReply(logsPath, answer)

	got.mu.Lock()
	got.replyType = kind
	got.mu.Unlock()

	var told heard

	config := got.config()
	// Nothing is sent before the exporter stops: one request holds them all.
	config.Interval = time.Hour
	config.OnError = told.hear

	exporter := telemetry.New(config)
	logger := slog.New(exporter.Handler(nil))

	for range count {
		logger.Info("a record the endpoint may reject")
	}

	shutdown(t, exporter)

	return got, told.all()
}

// refused is the whole of the error OnError is told of a request got did not
// take, in whole or in part: ErrExport's words, its address, and what it did
// with the request.
func refused(got *receiver, did string) string {
	return telemetry.ErrExport.Error() + ": " + got.URL + did
}

// TestRecordsTheEndpointRejectsAreDroppedAndTold: an endpoint that takes a
// request and says it rejected two of its records has two counted as dropped
// and its reason told, once, and is not sent the request again.
func TestRecordsTheEndpointRejectsAreDroppedAndTold(t *testing.T) {
	t.Parallel()

	const logged, turned = 5, 2

	got, told := answeredWith(t, logged, rejecting(t, turned, " two of them are too old\n"), "")

	if len(told) != 1 {
		t.Fatalf("OnError was told %d times of one request rejected in part: %v", len(told), told)
	}

	const want = "/v1/logs rejected 2 of the items it was sent: two of them are too old"

	if said := told[0].Error(); !errors.Is(told[0], telemetry.ErrExport) || said != refused(got, want) {
		t.Errorf("OnError was told %q, want an ErrExport that reads %q", said, refused(got, want))
	}

	if dropped := got.dropped(); dropped != turned {
		t.Errorf("%d records counted as dropped, want the %d rejected", dropped, turned)
	}

	if failed := got.sum("telemetry.export.failed"); failed != 1 {
		t.Errorf("%d requests counted as failed, want 1", failed)
	}

	// Sent once: a second time would be the same records again.
	if received := len(got.records()); received != logged {
		t.Errorf("the endpoint received %d records, want the %d logged, once", received, logged)
	}
}

// TestTheRejectedAreCountedWithinTheBatch: the count is the endpoint's, as
// the generated code reads it, and never more than the request held.
func TestTheRejectedAreCountedWithinTheBatch(t *testing.T) {
	t.Parallel()

	const logged = 3

	// The same answer among fields this package knows nothing of, of each
	// kind a message is written with.
	among := protowire.AppendTag(nil, 9, protowire.Fixed32Type)
	among = protowire.AppendFixed32(among, 7)
	among = protowire.AppendTag(among, 10, protowire.Fixed64Type)
	among = protowire.AppendFixed64(among, 7)
	among = protowire.AppendTag(among, 11, protowire.VarintType)
	among = protowire.AppendVarint(among, 7)
	among = protowire.AppendTag(among, 12, protowire.BytesType)
	among = protowire.AppendBytes(among, []byte("unknown"))
	among = append(among, rejecting(t, 2, "among others")...)

	unlike := protowire.AppendTag(nil, 1, protowire.BytesType)
	unlike = protowire.AppendBytes(unlike, []byte{0x08, 0x02, 0x0a, 0x00})

	for name, answer := range map[string][]byte{
		"one":                      rejecting(t, 1, ""),
		"all of them":              rejecting(t, logged, "all"),
		"more than it was sent":    rejecting(t, 100, "more"),
		"as many as a count holds": rejecting(t, math.MaxInt64, "most"),
		"among fields unknown":     among,
		// A message may be written in parts, which read as one.
		"in two parts": append(rejecting(t, 1, ""), rejecting(t, 0, "said in the second part")...),
		// A field written as another kind than its own is one nobody knows.
		"its count's number on a field of bytes": unlike,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			decoded := &logsservice.ExportLogsServiceResponse{}
			if err := proto.Unmarshal(answer, decoded); err != nil {
				t.Fatal(err)
			}

			count, said := decoded.GetPartialSuccess().
				GetRejectedLogRecords(),
				decoded.GetPartialSuccess().
					GetErrorMessage()

			got, told := answeredWith(t, logged, answer, "")

			if dropped := got.dropped(); dropped != min(count, logged) {
				t.Errorf("%d records counted as dropped, want %d of %d rejected", dropped, min(count, logged), count)
			}

			want := "/v1/logs rejected " + strconv.FormatInt(count, 10) + " of the items it was sent"
			if said != "" {
				want += ": " + said
			}

			if len(told) != 1 || told[0].Error() != refused(got, want) {
				t.Errorf("OnError was told %v, want once, %q", told, refused(got, want))
			}
		})
	}
}

// TestAnAnswerThatRejectsNothingIsNoFailure: nothing is dropped and nothing
// told of an answer that rejects nothing, a warning among them, or that is
// not under OTLP's Content-Type.
func TestAnAnswerThatRejectsNothingIsNoFailure(t *testing.T) {
	t.Parallel()

	whole := rejecting(t, 2, "not under its Content-Type")

	type answer struct {
		body []byte
		kind string
	}

	for name, sent := range map[string]answer{
		"nothing":            {},
		"a warning":          {body: rejecting(t, 0, "this endpoint goes away in March")},
		"a count below zero": {body: rejecting(t, -2, "less than none")},
		"JSON": {
			body: []byte(`{"partialSuccess":{"rejectedLogRecords":"2"}}`),
			kind: "application/json",
		},
		"protobuf called text":         {body: whole, kind: "text/plain"},
		"no Content-Type one can read": {body: whole, kind: "application/x-protobuf; ="},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, told := answeredWith(t, 1, sent.body, sent.kind)

			if len(told) != 0 {
				t.Errorf("OnError was told %v", told)
			}

			if dropped, failed := got.dropped(), got.sum("telemetry.export.failed"); dropped != 0 || failed != 0 {
				t.Errorf("%d records counted as dropped and %d requests as failed, want none", dropped, failed)
			}

			if received := len(got.records()); received != 1 {
				t.Errorf("the endpoint received %d records, want the 1 logged", received)
			}
		})
	}
}

// oversized is an answer longer than the 4 MiB that are read of one, whose
// first 4 MiB and one byte are well formed and reject 2: the fields after
// the partial success take two bytes each.
func oversized(tb testing.TB) []byte {
	tb.Helper()

	long := rejecting(tb, 2, "an answer of an odd length.")
	if len(long)%2 == 0 {
		tb.Fatalf("the answer is %d bytes, an even number", len(long))
	}

	for len(long) < 4<<20+3 {
		long = protowire.AppendVarint(protowire.AppendTag(long, 11, protowire.VarintType), 7)
	}

	return long
}

// TestAnAnswerThatIsNotReadIsAFailure: an endpoint took the request, and
// what it says of it is not well formed, or longer than is read. Nobody
// knows what it rejected: the request is told as failed, once, nothing is
// counted as dropped, and nothing is sent again.
func TestAnAnswerThatIsNotReadIsAFailure(t *testing.T) {
	t.Parallel()

	const malformed = "/v1/logs took the request, and its answer is not read: it is not well formed"

	whole := rejecting(t, 2, "cut short")

	// A partial success that says 2, and is not well formed after that.
	broken := protowire.AppendTag(nil, 1, protowire.BytesType)
	broken = protowire.AppendBytes(broken, []byte{0x08, 0x02, 0x0e})

	// A field whose number is one past the last there is.
	beyond := protowire.AppendVarint(nil, 1<<29<<3)
	beyond = append(append(beyond, 0x00), whole...)

	type answer struct {
		body []byte
		want string
	}

	for name, sent := range map[string]answer{
		"cut short":                         {body: whole[:len(whole)-1], want: malformed},
		"cut in its count":                  {body: whole[:3], want: malformed},
		"cut in a field of a fixed width":   {body: append(bytes.Clone(whole), 0x49, 1, 2, 3), want: malformed},
		"a field with no number":            {body: append([]byte{0x00, 0x00}, whole...), want: malformed},
		"a field of a number past the last": {body: beyond, want: malformed},
		"a kind of field there is none of":  {body: append(bytes.Clone(whole), 0x0e), want: malformed},
		"a partial success not well formed": {body: broken, want: malformed},
		"a length no answer has": {
			body: []byte{0x0a, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f},
			want: malformed,
		},
		"longer than is read": {
			body: oversized(t),
			want: "/v1/logs answered 200 OK with more than 4 MiB, which is not read",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, told := answeredWith(t, 1, sent.body, "")

			// The address and what happened, and no word that the endpoint
			// did not take the batch: it took it.
			if len(told) != 1 || !errors.Is(told[0], telemetry.ErrExport) || told[0].Error() != got.URL+sent.want {
				t.Errorf("OnError was told %v, want once, an ErrExport that reads %q", told, got.URL+sent.want)
			}

			if dropped, failed := got.dropped(), got.sum("telemetry.export.failed"); dropped != 0 || failed != 1 {
				t.Errorf("%d records counted as dropped and %d requests as failed, want none and 1", dropped, failed)
			}

			if received := len(got.records()); received != 1 {
				t.Errorf("the endpoint received %d records, want the 1 logged, once", received)
			}
		})
	}
}

// TestAnAnswerCutOnItsWayIsAFailure: the endpoint took the request, and its
// answer ended before its length: told, with nothing counted as dropped.
func TestAnAnswerCutOnItsWayIsAFailure(t *testing.T) {
	t.Parallel()

	got := receive(t)
	got.setReply(logsPath, rejecting(t, 2, "never read to its end"))

	got.mu.Lock()
	got.replyShort = 10
	got.mu.Unlock()

	var told heard

	config := got.config()
	config.Interval = time.Hour
	config.OnError = told.hear

	exporter := telemetry.New(config)

	slog.New(exporter.Handler(nil)).Info("taken, and the answer cut")
	shutdown(t, exporter)

	const want = "/v1/logs took the request, and its answer is not read: unexpected EOF"

	// Once: the request of metrics has an empty answer, and none to cut.
	if errs := told.all(); len(errs) != 1 || !errors.Is(errs[0], telemetry.ErrExport) ||
		errs[0].Error() != got.URL+want {
		t.Errorf("OnError was told %v, want once, an ErrExport that reads %q", errs, got.URL+want)
	}

	if dropped := got.dropped(); dropped != 0 {
		t.Errorf("%d records counted as dropped, want none", dropped)
	}
}

// TestARefusalLongerThanIsReadIsNotSentAgain: an answer past the bound makes
// the request one not to send again whatever its status, which OTLP asks of
// a client: the batch of a 503 that would have waited is dropped.
func TestARefusalLongerThanIsReadIsNotSentAgain(t *testing.T) {
	t.Parallel()

	got := receive(t)
	got.setReply(logsPath, bytes.Repeat([]byte("a line of a long page\n"), 4<<20/22+1))

	got.mu.Lock()
	got.logsAnswer = http.StatusServiceUnavailable
	got.replyType = "text/html"
	got.mu.Unlock()

	var told heard

	config := got.config()
	config.Interval = time.Hour
	config.OnError = told.hear

	exporter := telemetry.New(config)

	slog.New(exporter.Handler(nil)).Info("refused at length")

	// Nothing is left waiting: Shutdown has no record to count as lost.
	shutdown(t, exporter)

	const want = "/v1/logs answered 503 Service Unavailable with more than 4 MiB, which is not read"

	if errs := told.all(); len(errs) != 1 || !errors.Is(errs[0], telemetry.ErrExport) ||
		errs[0].Error() != refused(got, want) {
		t.Errorf("OnError was told %v, want once, an ErrExport that reads %q", errs, refused(got, want))
	}

	if dropped := got.dropped(); dropped != 1 {
		t.Errorf("%d records counted as dropped, want the 1 that was refused", dropped)
	}
}

// TestDataPointsTheEndpointRejectsAreTold: a request of metrics rejected in
// part is told as one of logs is.
func TestDataPointsTheEndpointRejectsAreTold(t *testing.T) {
	t.Parallel()

	answer, err := proto.Marshal(&metricsservice.ExportMetricsServiceResponse{
		PartialSuccess: &metricsservice.ExportMetricsPartialSuccess{
			RejectedDataPoints: 4,
			ErrorMessage:       "out of range",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	got := receive(t)
	got.setReply(metricsPath, answer)

	var told heard

	config := got.config()
	config.Interval = time.Hour
	config.OnError = told.hear

	exporter := telemetry.New(config)

	exporter.Counter("requests", "", "").Add(1)
	shutdown(t, exporter)

	const want = "/v1/metrics rejected 4 of the items it was sent: out of range"

	if errs := told.all(); len(errs) != 1 || !errors.Is(errs[0], telemetry.ErrExport) ||
		errs[0].Error() != refused(got, want) {
		t.Errorf("OnError was told %v, want once, an ErrExport that reads %q", errs, refused(got, want))
	}
}

// status is what OTLP has an endpoint answer a request it did not take with:
// a Status, of a code, a message and details.
func status(said string, details int) []byte {
	answer := protowire.AppendTag(nil, 1, protowire.VarintType)
	answer = protowire.AppendVarint(answer, 3)

	if said != "" {
		answer = protowire.AppendTag(answer, 2, protowire.BytesType)
		answer = protowire.AppendString(answer, said)
	}

	if details > 0 {
		answer = protowire.AppendTag(answer, 3, protowire.BytesType)
		answer = protowire.AppendBytes(answer, bytes.Repeat([]byte{0x01}, details))
	}

	return answer
}

// TestAnErrorEndsWithWhatTheEndpointSays: the message of the Status an
// endpoint refuses a request with, and not the bytes of it; the start of an
// answer that is no Status; and nothing of a Status that says nothing.
func TestAnErrorEndsWithWhatTheEndpointSays(t *testing.T) {
	t.Parallel()

	const protobuf = "application/x-protobuf"

	type answer struct {
		body []byte
		kind string
		want string
	}

	for name, sent := range map[string]answer{
		"a Status": {
			body: status(" the body is no OTLP\n", 100),
			kind: protobuf,
			want: "/v1/logs answered 403 Forbidden: the body is no OTLP",
		},
		"a Status that says nothing": {
			body: status("", 100),
			kind: protobuf,
			want: "/v1/logs answered 403 Forbidden",
		},
		"a Status cut in its details": {
			body: status("said before the details", 100)[:60],
			kind: protobuf,
			want: "/v1/logs answered 403 Forbidden: said before the details",
		},
		"what is no Status under its name": {
			body: []byte{0x0e, 0x12, 0x03, 'n', 'o', 't'},
			kind: protobuf,
			want: "/v1/logs answered 403 Forbidden",
		},
		"a page": {
			body: []byte("<html>not through this proxy</html>\n"),
			kind: "text/html; charset=utf-8",
			want: "/v1/logs answered 403 Forbidden: <html>not through this proxy</html>",
		},
		"a page longer than an error shows": {
			body: bytes.Repeat([]byte("x"), 2000),
			kind: "text/plain",
			want: "/v1/logs answered 403 Forbidden: " + strings.Repeat("x", 512),
		},
		"a page in lines, longer than an error shows": {
			body: bytes.Repeat([]byte("a line of the page\n"), 100),
			kind: "text/html",
			// The lines that fit in 512 bytes, without the end of the last.
			want: "/v1/logs answered 403 Forbidden: " + strings.TrimSpace(strings.Repeat("a line of the page\n", 26)),
		},
		"an empty answer": {
			body: []byte{},
			kind: "text/plain",
			want: "/v1/logs answered 403 Forbidden",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := receive(t)
			got.setReply(logsPath, sent.body)

			got.mu.Lock()
			got.logsAnswer = http.StatusForbidden
			got.replyType = sent.kind
			got.mu.Unlock()

			var told heard

			config := got.config()
			config.Interval = time.Hour
			config.OnError = told.hear

			exporter := telemetry.New(config)

			slog.New(exporter.Handler(nil)).Info("refused")
			shutdown(t, exporter)

			errs := told.all()
			if len(errs) != 1 || !errors.Is(errs[0], telemetry.ErrExport) ||
				errs[0].Error() != refused(got, sent.want) {
				t.Errorf("OnError was told %q, want once, an ErrExport that reads %q", errs, refused(got, sent.want))
			}
		})
	}
}

// grouped reports whether a message, or the partial success it holds, has a
// field written as a group: a way of writing protobuf no longer in use, which
// the generated code still reads and this package does not.
func grouped(written []byte, nested bool) bool {
	for len(written) > 0 {
		number, kind, size := protowire.ConsumeTag(written)
		if size < 0 {
			return false
		}

		if kind == protowire.StartGroupType || kind == protowire.EndGroupType {
			return true
		}

		written = written[size:]

		size = protowire.ConsumeFieldValue(number, kind, written)
		if size < 0 {
			return false
		}

		if nested && number == 1 && kind == protowire.BytesType {
			held, _ := protowire.ConsumeBytes(written)
			if grouped(held, false) {
				return true
			}
		}

		written = written[size:]
	}

	return false
}

// FuzzAnAnswer: whatever an endpoint answers a request it took, the exporter
// goes on, and tells a rejection exactly when the generated code reads one
// in the answer, with its count.
func FuzzAnAnswer(f *testing.F) {
	f.Add([]byte(nil))
	f.Add(rejecting(f, 1, "one"))
	f.Add(rejecting(f, 0, "a warning"))
	f.Add(rejecting(f, -1, ""))
	f.Add(rejecting(f, math.MaxInt64, "most"))
	f.Add([]byte{0x0a, 0x05, 0x08, 0x01, 0x12, 0x01, 0xff})
	f.Add(append(rejecting(f, 3, ""), rejecting(f, 0, "in parts")...))
	f.Add([]byte{0x0a, 0x02, 0x08})
	f.Add([]byte{0x0b, 0x0c, 0x0a, 0x02, 0x08, 0x01})
	f.Add([]byte{0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f})

	sends := open(f)

	f.Fuzz(func(t *testing.T, answer []byte) {
		if len(answer) > 4<<20 {
			t.Skip("longer than an answer is read")
		}

		told := sends.answered(t, answer)

		decoded := &logsservice.ExportLogsServiceResponse{}

		// An answer the generated code refuses is one this package may read
		// all the same, a message in it that is no text for one: it must go
		// on, and that it did is all there is to see.
		if err := proto.Unmarshal(answer, decoded); err != nil || grouped(answer, true) {
			return
		}

		count := decoded.GetPartialSuccess().GetRejectedLogRecords()

		switch {
		case count <= 0 && len(told) != 0:
			t.Errorf("the exporter said %q of an answer that rejects nothing", told)
		case count > 0 && len(told) != 1:
			t.Errorf("the exporter said %q of an answer that rejects %d", told, count)
		case count > 0 && !strings.Contains(told[0], "rejected "+strconv.FormatInt(count, 10)+" of the items"):
			t.Errorf("the exporter said %q of an answer that rejects %d", told[0], count)
		}
	})
}
