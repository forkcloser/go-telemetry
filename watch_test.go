package telemetry_test

// The watcher is tested as it is used: this test binary is run again as a
// program whose main calls Watch first and then ends in one of several ways,
// and what the stand-in endpoint received is read once the run is over. A
// run is over when the program's standard error has been closed by every
// process that holds it, the watcher among them.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	logs "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/forkcloser/go-xhttp"

	"github.com/forkcloser/go-telemetry"
)

const (
	// What a test tells the program it starts, which is this binary: the
	// way it is to end, where it is to report, and how long its watcher may
	// take.
	programVariable  = "TELEMETRY_TEST_PROGRAM"
	endpointVariable = "TELEMETRY_TEST_ENDPOINT"
	deliveryVariable = "TELEMETRY_TEST_DELIVERY"

	// roleVariable is the library's own, internal: the word from Watch to
	// the process it starts, which a test sets to see it is not taken from
	// anyone else.
	roleVariable = "_TELEMETRY_INTERNAL_ROLE"

	// helper begins the ways that are not a program under watch: a process a
	// test needs, which calls no Watch.
	helper = "helper: "

	// The ways of a program that says which process it is before it calls
	// Watch, where its watcher is still the same program and says so too:
	// that is how a test knows the watcher's process, which Watch tells no
	// one.
	saysWhoAndFaults = "says which process it is, then faults"
	saysWhoAndStays  = "says which process it is, then stays"
)

func TestMain(m *testing.M) {
	if way := os.Getenv(programVariable); way != "" {
		os.Exit(program(way))
	}

	m.Run()
}

// program is the main of the program under watch, and returns what it exits
// with.
func program(way string) int {
	if strings.HasPrefix(way, helper) {
		return otherwise(way)
	}

	config := telemetry.Config{
		Endpoint:  os.Getenv(endpointVariable),
		Transport: xhttp.Config{Cleartext: true},
		Service:   "watched",
		Version:   "1.2.3",
	}

	if within, err := time.ParseDuration(os.Getenv(deliveryVariable)); err == nil {
		config.CrashDelivery = within
	}

	if way == saysWhoAndFaults || way == saysWhoAndStays {
		fmt.Fprintf(os.Stderr, "process %d is at Watch\n", os.Getpid())
	}

	telemetry.Watch(config)

	fmt.Fprintf(os.Stdout, "the program is %d\n", os.Getpid())

	switch way {
	case "ends":
	case "exits with 3":
		return 3
	case "panics in another goroutine":
		go func() { panic("oops, in another goroutine") }()

		time.Sleep(patient)
	case "faults", saysWhoAndFaults:
		guarded(nil)
	case saysWhoAndStays:
		time.Sleep(patient)
	case "recovers a fault":
		exporter := telemetry.New(config)

		guarded(exporter)

		_ = exporter.Shutdown(context.Background())

		return 1
	case "unlocks a mutex that is not locked":
		unlocking()
	case "panics with many goroutines":
		debug.SetTraceback("all")

		var waiting sync.WaitGroup

		for range 3000 {
			waiting.Go(func() { time.Sleep(patient) })
		}

		time.Sleep(100 * time.Millisecond)

		panic("with many goroutines")
	default:
		// The ways only some platforms have.
		return otherwise(way)
	}

	return 0
}

type shelf struct{ books []string }

// fault is a fault at the bottom of a few calls.
func fault(depth int) int {
	if depth == 0 {
		// One that is not there.
		return len(map[string]*shelf{}["none"].books)
	}

	return fault(depth-1) + 1
}

// guarded runs into the fault, and reports it through exporter when there is
// one; with none the panic goes on, and ends the program.
func guarded(exporter *telemetry.Exporter) {
	defer func() {
		if exporter == nil {
			return
		}

		if recovered := recover(); recovered != nil {
			exporter.Recovered(recovered, debug.Stack())
		}
	}()

	_ = fault(3)
}

// unlocking ends in a fatal error of the runtime's, and in no other way: a
// program that races, on a map for one, ends in the runtime's fatal error
// when the runtime sees the race, and in a fault when it does not.
func unlocking() {
	var free sync.Mutex

	free.Unlock()
}

// said is what a run printed so far, read while it is still printing.
type said struct {
	mu      sync.Mutex
	printed bytes.Buffer
}

func (s *said) Write(part []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.printed.Write(part)
}

func (s *said) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.printed.String()
}

// watchedRun is one run of the program.
type watchedRun struct {
	// first is the process the test started, status its exit code, and ended
	// how it ended, as the standard library writes it.
	first  int
	status int
	ended  string
	output string
}

// programPID is the process the program's main went on in.
func (r watchedRun) programPID(t *testing.T) int {
	t.Helper()

	found := regexp.MustCompile(`the program is (\d+)`).FindStringSubmatch(r.output)
	if found == nil {
		t.Fatalf("the program did not say which process it is:\n%s", r.output)
	}

	pid, _ := strconv.Atoi(found[1])

	return pid
}

// prepare is the program in one of its ways, not started, with the endpoint
// and what else its environment is to hold.
func prepare(t *testing.T, way, endpoint string, environment ...string) (*exec.Cmd, *said) {
	t.Helper()

	output := &said{}

	again := exec.CommandContext(t.Context(), os.Args[0])

	again.Env = append(os.Environ(),
		programVariable+"="+way,
		endpointVariable+"="+endpoint,
	)
	again.Env = append(again.Env, environment...)
	again.Stdout, again.Stderr = output, output

	return again, output
}

func start(t *testing.T, way, endpoint string, environment ...string) (*exec.Cmd, *said) {
	t.Helper()

	again, output := prepare(t, way, endpoint, environment...)

	if err := again.Start(); err != nil {
		t.Fatal(err)
	}

	return again, output
}

func finish(t *testing.T, again *exec.Cmd, output *said) watchedRun {
	t.Helper()

	err := again.Wait()

	if _, exited := errors.AsType[*exec.ExitError](err); err != nil && !exited {
		t.Fatal(err)
	}

	return watchedRun{
		first:  again.Process.Pid,
		status: again.ProcessState.ExitCode(),
		ended:  again.ProcessState.String(),
		output: output.String(),
	}
}

func watchedProgram(t *testing.T, way, endpoint string, environment ...string) watchedRun {
	t.Helper()

	again, output := start(t, way, endpoint, environment...)

	return finish(t, again, output)
}

// TestAWatchedProgramIsTheProcessThatWasStarted: beside its watcher a program
// runs in the process that was started and ends with its own status, and an
// end that is no crash is not reported.
func TestAWatchedProgramIsTheProcessThatWasStarted(t *testing.T) {
	t.Parallel()

	for way, status := range map[string]int{"ends": 0, "exits with 3": 3} {
		got := receive(t)

		ran := watchedProgram(t, way, got.URL)

		if ran.status != status || ran.programPID(t) != ran.first {
			t.Errorf("a program that %s: status %d, in the process that was started: %t; want %d, in that one\n%s",
				way, ran.status, ran.programPID(t) == ran.first, status, ran.output)
		}

		if reported := got.records(); len(reported) != 0 {
			t.Errorf("a program that %s: %d records reported, want none", way, len(reported))
		}
	}
}

// TestWithNoEndpointWatchDoesNothing: the program runs as it would without
// the call, ends as it ends, and the library has nothing to say.
func TestWithNoEndpointWatchDoesNothing(t *testing.T) {
	t.Parallel()

	for way, status := range map[string]int{"ends": 0, "exits with 3": 3, "panics in another goroutine": 2} {
		ran := watchedProgram(t, way, "")

		if ran.status != status || ran.programPID(t) != ran.first || strings.Contains(ran.output, "telemetry:") {
			t.Errorf("a program that %s, with no endpoint: status %d, want %d\n%s", way, ran.status, status, ran.output)
		}
	}
}

// TestARoleIsTakenFromWatchAlone: the variable Watch sets for the process it
// starts, set by whoever starts the program, is no role: the program runs,
// is watched as it would be, and the library has nothing to say.
func TestARoleIsTakenFromWatchAlone(t *testing.T) {
	t.Parallel()

	for _, said := range []string{
		"watcher", "watcher 3 1", "watcher 0 1", "watcher 3 " + strconv.Itoa(os.Getpid()), "watcher 3 2 4",
		"program", "program 7 8", "program 0 1", "nonsense", " ", "watcher x y",
	} {
		got := receive(t)

		ran := watchedProgram(t, "exits with 3", got.URL, roleVariable+"="+said)

		if ran.status != 3 || ran.programPID(t) != ran.first || strings.Contains(ran.output, "telemetry:") {
			t.Errorf(
				"started with the role %q: status %d, want the program to run and exit with 3\n%s",
				said,
				ran.status,
				ran.output,
			)
		}
	}

	// And it is watched: a crash under such a word is reported.
	for _, said := range []string{"watcher 3 1", "program 7 8"} {
		got := receive(t)

		ran := watchedProgram(t, "faults", got.URL, roleVariable+"="+said)
		if reported := got.records(); ran.status != 2 || len(reported) != 1 {
			t.Errorf("started with the role %q, a crash: status %d, %d records; want 2 and 1\n%s",
				said, ran.status, len(reported), ran.output)
		}
	}
}

// crashed is the one record a run reported, and its attributes.
func crashed(t *testing.T, got *receiver, ran watchedRun) (*logs.LogRecord, map[string]any) {
	t.Helper()

	reported := got.records()
	if len(reported) != 1 {
		t.Fatalf("%d records reported, want the one of the crash\n%s", len(reported), ran.output)
	}

	return reported[0], mapped(reported[0].GetAttributes())
}

// TestACrashIsReported: every end the Go runtime has something to say about,
// in whatever goroutine, is one record: FATAL, with what kind of end it was,
// the line that says it, what the runtime printed and the program's process.
// The program ends as it would unwatched.
func TestACrashIsReported(t *testing.T) {
	t.Parallel()

	for way, want := range map[string]struct {
		kind, message string
		// in is a function the stack holds.
		in string
	}{
		"panics in another goroutine": {
			kind: "panic", message: "oops, in another goroutine", in: "telemetry_test.program.func1",
		},
		"faults": {
			kind: "panic", message: "runtime error: invalid memory address or nil pointer dereference",
			in: "telemetry_test.fault",
		},
		"unlocks a mutex that is not locked": {
			// The runtime's reason is on standard error alone.
			kind: "fatal error", message: "in internal/sync.fatal", in: "telemetry_test.unlocking",
		},
	} {
		got := receive(t)

		ran := watchedProgram(t, way, got.URL)
		record, attrs := crashed(t, got, ran)

		if ran.status != 2 || ran.programPID(t) != ran.first {
			t.Errorf("a program that %s: %s, in the process that was started: %t; want exit status 2, in that one",
				way, ran.ended, ran.programPID(t) == ran.first)
		}

		if record.GetSeverityNumber() != logs.SeverityNumber_SEVERITY_NUMBER_FATAL ||
			record.GetSeverityText() != "FATAL" ||
			record.GetBody().GetStringValue() != want.kind+": "+want.message ||
			record.GetTimeUnixNano() == 0 {
			t.Errorf("a program that %s: severity %v %q, body %q", way,
				record.GetSeverityNumber(), record.GetSeverityText(), record.GetBody().GetStringValue())
		}

		if attrs["exception.type"] != want.kind || attrs["exception.message"] != want.message {
			t.Errorf("a program that %s: %q, %q; want %q, %q", way,
				attrs["exception.type"], attrs["exception.message"], want.kind, want.message)
		}

		if attrs["process.pid"] != int64(ran.first) {
			t.Errorf("a program that %s: process.pid %v, want the program's %d", way, attrs["process.pid"], ran.first)
		}

		// What the program exited with is known where the watcher can read
		// it: on Windows, of a program it is beside.
		var code any
		if runtime.GOOS == "windows" {
			code = int64(ran.status)
		}

		if attrs["process.exit.code"] != code || attrs["crash.signal"] != nil {
			t.Errorf("a program that %s: exit code %v, signal %v; want %v, none",
				way, attrs["process.exit.code"], attrs["crash.signal"], code)
		}

		stack := text(attrs["exception.stacktrace"])

		switch {
		case !strings.Contains(stack, want.in):
			t.Errorf("a program that %s: a stack without %s:\n%s", way, want.in, stack)
		// What the watcher reports is what the runtime printed, whole.
		case !strings.Contains(strings.ReplaceAll(ran.output, "\r\n", "\n"), stack):
			t.Errorf(
				"a program that %s: the stack reported is not what the runtime printed:\n%s\n\n%s",
				way,
				stack,
				ran.output,
			)
		}

		if mark := text(attrs["crash.fingerprint"]); !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(mark) {
			t.Errorf("a program that %s: fingerprint %q, want 32 hexadecimal digits", way, mark)
		}

		if attrs["crash.stacktrace.cut"] != nil {
			t.Errorf("a program that %s: %v bytes cut from a short stack", way, attrs["crash.stacktrace.cut"])
		}
	}
}

// TestTheSameFaultHasTheSameFingerprint: across two runs, where the addresses
// and the goroutines differ; and whether the program recovered the panic and
// reported it itself or was ended by it. Another fault has another.
func TestTheSameFaultHasTheSameFingerprint(t *testing.T) {
	t.Parallel()

	fingerprint := func(way string) string {
		got := receive(t)

		ran := watchedProgram(t, way, got.URL)
		_, attrs := crashed(t, got, ran)

		return text(attrs["crash.fingerprint"])
	}

	first, second := fingerprint("faults"), fingerprint("faults")
	recovered := fingerprint("recovers a fault")
	other := fingerprint("panics in another goroutine")

	if first == "" || first != second {
		t.Errorf("the same fault, twice: %q and %q", first, second)
	}

	if recovered != first {
		t.Errorf("the same fault, recovered and reported by the program: %q, want %q", recovered, first)
	}

	if other == first {
		t.Errorf("another fault has the same fingerprint, %q", other)
	}
}

// ofCoverage is what a test binary built for coverage says on its standard
// error when it cannot write its data as it exits, which is not the program's
// to have said. On Windows it sometimes cannot: every process of this binary
// writes the same file by renaming one onto it, and a rename onto a file that
// another process has open is refused.
var ofCoverage = regexp.MustCompile(`error: coverage (meta-data|counter data) emit failed: [^\n]*\n`)

// TestALongStackIsCutAtItsEnd: a record carries the first 64 KiB of what the
// runtime printed, which holds the reason and the goroutine that crashed,
// and says how much it left out.
func TestALongStackIsCutAtItsEnd(t *testing.T) {
	t.Parallel()

	got := receive(t)

	ran := watchedProgram(t, "panics with many goroutines", got.URL)
	_, attrs := crashed(t, got, ran)

	stack := text(attrs["exception.stacktrace"])
	cut := whole(attrs["crash.stacktrace.cut"])

	output := ofCoverage.ReplaceAllString(strings.ReplaceAll(ran.output, "\r\n", "\n"), "")

	_, printed, found := strings.Cut(output, "panic: with many goroutines")
	if !found {
		t.Fatalf("the program did not panic:\n%s", ran.output)
	}

	printed = "panic: with many goroutines" + printed

	switch {
	case len(stack) > 64<<10 || len(stack) < 60<<10 || !strings.HasSuffix(stack, "\n"):
		t.Errorf("the stack reported is %d bytes, want the 64 KiB before the end of a line", len(stack))
	case !strings.HasPrefix(printed, stack):
		t.Error("the stack reported is not the start of what the runtime printed")
	case int(cut) != len(printed)-len(stack):
		t.Errorf(
			"%d bytes said to be cut, of the %d printed past the %d reported",
			cut,
			len(printed)-len(stack),
			len(stack),
		)
	case attrs["exception.message"] != "with many goroutines":
		t.Errorf("the message of a cut report is %q", attrs["exception.message"])
	}
}

// TestAReportTheEndpointDoesNotTake: one the endpoint cannot take for now is
// sent again until it does, within the time the watcher is given; one it
// cannot take in that time, or refuses, is given up and said on standard
// error. One it refuses is sent once: so is one it fails with a status OTLP
// does not have sent again for, and one it asks to wait for longer than the
// watcher has.
func TestAReportTheEndpointDoesNotTake(t *testing.T) {
	t.Parallel()

	const notDelivered = "the report of this crash was not delivered"

	back := receive(t)
	back.setAnswer(http.StatusServiceUnavailable)

	again, output := start(t, "faults", back.URL)

	// The watcher's first three tries have been refused; the endpoint is
	// back for its fourth.
	back.arrived(t, logsPath, 3)
	back.setAnswer(0)

	if ran := finish(
		t,
		again,
		output,
	); ran.status != 2 || len(back.records()) != 1 ||
		strings.Contains(ran.output, notDelivered) {
		t.Errorf(
			"an endpoint back after a moment: status %d, %d records\n%s",
			ran.status,
			len(back.records()),
			ran.output,
		)
	}

	// No sooner than three quarters of a second, then of two, then of four.
	came := back.arrived(t, logsPath, 4)

	for nth, least := range []time.Duration{750 * time.Millisecond, 1500 * time.Millisecond, 3 * time.Second} {
		if waited := came[nth+1].Sub(came[nth]); waited < least {
			t.Errorf("try %d came %v after the one before, want no sooner than %v", nth+2, waited, least)
		}
	}

	// The first wait is a second and a quarter at most: as much again is
	// what a busy machine is allowed.
	if waited := came[1].Sub(came[0]); waited > 2500*time.Millisecond {
		t.Errorf("the second try came %v after the first, want a second, a quarter less or more", waited)
	}

	type answer struct {
		status     int
		retryAfter string
		// once is whether the report is sent once and no more.
		once bool
	}

	for name, given := range map[string]answer{
		"an endpoint away for longer than the watcher waits": {status: http.StatusServiceUnavailable},
		"an endpoint that refuses the report":                {status: http.StatusBadRequest, once: true},
		"an endpoint that fails":                             {status: http.StatusInternalServerError, once: true},
		"an endpoint that times the request out":             {status: http.StatusRequestTimeout, once: true},
		"an endpoint that asks for longer than the watcher has": {
			status: http.StatusServiceUnavailable, retryAfter: "5", once: true,
		},
	} {
		away := turnedAway(t, func(got *receiver) { got.answer, got.retryAfter = given.status, given.retryAfter })

		started := time.Now()

		ran := watchedProgram(t, "faults", away.URL, deliveryVariable+"=1500ms")

		if ran.status != 2 || !strings.Contains(ran.output, notDelivered) || len(away.records()) != 0 {
			t.Errorf(
				"%s: status %d, said so: %t\n%s",
				name,
				ran.status,
				strings.Contains(ran.output, notDelivered),
				ran.output,
			)
		}

		if sent := away.requests(logsPath); given.once && sent != 1 {
			t.Errorf("%s: the report was sent %d times, want once", name, sent)
		}

		if took := time.Since(started); took > patient/2 {
			t.Errorf("%s: the watcher went on for %v, given 1.5 s", name, took)
		}
	}
}

// TestTheWatcherAsksToTheEndOfItsTime: an endpoint that stays away is asked
// again through the 30 seconds a watcher has when its Config names no other
// time, and is never left alone for much more than eight: six times at
// least, where a wait that went on doubling spends that time on five tries
// or on a wait of twelve seconds and more.
func TestTheWatcherAsksToTheEndOfItsTime(t *testing.T) {
	t.Parallel()

	away := turnedAway(t, func(got *receiver) { got.answer = http.StatusServiceUnavailable })

	started := time.Now()

	ran := watchedProgram(t, "faults", away.URL)

	if ran.status != 2 || !strings.Contains(ran.output, "was not delivered") || len(away.records()) != 0 {
		t.Errorf("status %d, %d records\n%s", ran.status, len(away.records()), ran.output)
	}

	if took := time.Since(started); took > telemetry.DefaultCrashDelivery+patient/4 {
		t.Errorf("the watcher went on for %v, given %v", took, telemetry.DefaultCrashDelivery)
	}

	const tries = 6

	sent := away.requests(logsPath)
	if sent < tries {
		t.Fatalf("the report was sent %d times in %v, want %d at least", sent, telemetry.DefaultCrashDelivery, tries)
	}

	came := away.arrived(t, logsPath, sent)

	// Eight seconds is the longest of the watcher's own waits; the rest is
	// what a busy machine is allowed.
	const longest = 10 * time.Second

	for nth := range came[1:] {
		if waited := came[nth+1].Sub(came[nth]); waited > longest {
			t.Errorf("try %d came %v after the one before, want no later than %v", nth+2, waited, longest)
		}
	}

	// No count of tries ends it: when the sixth came with the time left for
	// one more wait, of eight seconds at most and a second to spare, there
	// is a seventh.
	const room = telemetry.DefaultCrashDelivery - 9*time.Second

	if sixth := came[tries-1].Sub(came[0]); sixth <= room && sent == tries {
		t.Errorf(
			"the report was sent %d times, the last %v after the first; want one more in the time left",
			sent,
			sixth,
		)
	}
}

// TestTheWatcherObeysARetryAfter: an endpoint that cannot take the report
// for now and asks for a wait, one the watcher has the time for and longer
// than any wait of its own, is sent the report again no sooner, and takes it
// then.
func TestTheWatcherObeysARetryAfter(t *testing.T) {
	t.Parallel()

	const asks = 9 * time.Second

	back := turnedAway(t, func(got *receiver) {
		got.answer = http.StatusServiceUnavailable
		got.retryAfter = "9"
	})

	again, output := start(t, "faults", back.URL)

	back.arrived(t, logsPath, 1)
	back.back()

	ran := finish(t, again, output)

	if ran.status != 2 || len(back.records()) != 1 || strings.Contains(ran.output, "was not delivered") {
		t.Errorf("status %d, %d records\n%s", ran.status, len(back.records()), ran.output)
	}

	came := back.arrived(t, logsPath, 2)

	if waited := came[1].Sub(came[0]); waited < asks {
		t.Errorf("the report was sent again %v after the endpoint asked for %v", waited, asks)
	}
}

// TestAReportTheEndpointRejectsIsNotDelivered: an endpoint that takes the
// request and says it rejected the record in it has not taken the report,
// which is said on standard error with the endpoint's reason, and not sent
// again.
func TestAReportTheEndpointRejectsIsNotDelivered(t *testing.T) {
	t.Parallel()

	const reason = "no crash is taken here"

	back := receive(t)
	back.setReply(logsPath, rejecting(t, 1, reason))

	ran := watchedProgram(t, "faults", back.URL)

	if ran.status != 2 || !strings.Contains(ran.output, "the report of this crash was not delivered") ||
		!strings.Contains(ran.output, reason) || len(back.records()) != 1 {
		t.Errorf("a report the endpoint rejects: status %d, %d records received\n%s",
			ran.status, len(back.records()), ran.output)
	}
}

// TestAReportTakenWithAnAnswerNotReadIsSaidSent: an endpoint that takes the
// request, and whose answer is not read, may have kept the report. Standard
// error says what is known, that the report was sent and that nobody knows
// whether it was kept, and not that it was not delivered; and the report is
// not sent again.
func TestAReportTakenWithAnAnswerNotReadIsSaidSent(t *testing.T) {
	t.Parallel()

	const (
		sent         = "telemetry: the report of this crash was sent, and whether the endpoint kept it is not known: "
		unread       = "/v1/logs took the request, and its answer is not read: "
		notDelivered = "was not delivered"
	)

	whole := rejecting(t, 1, "never read to its end")

	type answer struct {
		body []byte
		// short is how many bytes the answer says it has and does not.
		short int
		want  string
	}

	for name, given := range map[string]answer{
		"not well formed": {body: whole[:len(whole)-1], want: unread + "it is not well formed"},
		"longer than is read": {
			body: oversized(t),
			want: "/v1/logs answered 200 OK with more than 4 MiB, which is not read",
		},
		"cut on its way": {body: whole, short: 10, want: unread + "unexpected EOF"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			back := receive(t)
			back.setReply(logsPath, given.body)

			back.mu.Lock()
			back.replyShort = given.short
			back.mu.Unlock()

			ran := watchedProgram(t, "faults", back.URL)

			// The whole line: nothing of the error that says the endpoint
			// did not take the batch.
			line := sent + back.URL + given.want + "\n"

			if ran.status != 2 || !strings.Contains(ran.output, line) ||
				strings.Contains(ran.output, notDelivered) ||
				strings.Contains(ran.output, telemetry.ErrExport.Error()) {
				t.Errorf("status %d, want 2, and standard error to say %q and nothing of a report not delivered\n%s",
					ran.status, line, ran.output)
			}

			if received := len(back.records()); received != 1 {
				t.Errorf("the endpoint received %d records, want the report, once", received)
			}
		})
	}
}
