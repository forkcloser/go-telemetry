package telemetry_test

// What an endpoint that cannot take a request for now is owed before the
// next: OTLP has a client wait for as long as a Retry-After asks, and back
// off, longer each time and at random, when there is none.
//
// The clock is the machine's: an exporter is given no other. So every bound
// held here is one a slow machine keeps as well, a wait that is no shorter
// than owed; the one that is not, a wait that starts over, is held to many
// times what a fast machine takes.

import (
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/forkcloser/go-telemetry"
)

// TestAnEndpointThatCannotTakeARequestIsAskedLessAndLess: with no
// Retry-After, the wait before the next request of logs, and of metrics, is
// no shorter than three quarters of the interval, and twice that for each
// request in a row the endpoint could not take: one it answers 503, and one
// it does not answer at all.
func TestAnEndpointThatCannotTakeARequestIsAskedLessAndLess(t *testing.T) {
	t.Parallel()

	const (
		interval = 20 * time.Millisecond
		asked    = 6
	)

	for name, how := range map[string]func(*receiver){
		"it answers 503":     func(got *receiver) { got.answer = http.StatusServiceUnavailable },
		"it does not answer": func(got *receiver) { got.cut = true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := turnedAway(t, how)

			config := got.config()
			config.Interval = interval

			exporter := telemetry.New(config)

			defer func() {
				got.back()
				shutdown(t, exporter)
			}()

			slog.New(exporter.Handler(nil)).Info("while the endpoint is away")

			for _, path := range []string{logsPath, metricsPath} {
				came := got.arrived(t, path, asked)

				for nth := 1; nth < asked; nth++ {
					least := interval * 3 / 4 << (nth - 1)

					if waited := came[nth].Sub(came[nth-1]); waited < least {
						t.Errorf("%s: request %d came %v after the one before, want no sooner than %v",
							path, nth+1, waited, least)
					}
				}
			}
		})
	}
}

// TestTheFirstWaitIsTheInterval: after one request the endpoint could not
// take, the wait is the interval, a quarter less or more, so the next
// request goes at the first interval after it or at the second. Of thirty
// exporters one at least asks again within an interval and a half: none
// would whose waits began at twice the interval, and of thirty whose wait
// is drawn as it should, each about as likely as not to, all but one in a
// million times do.
func TestTheFirstWaitIsTheInterval(t *testing.T) {
	t.Parallel()

	const (
		interval  = 200 * time.Millisecond
		exporters = 30
	)

	var soon atomic.Int32

	for range exporters {
		t.Run("an exporter", func(t *testing.T) {
			t.Parallel()

			got := turnedAway(t, func(got *receiver) { got.answer = http.StatusServiceUnavailable })

			config := got.config()
			config.Interval = interval

			exporter := telemetry.New(config)

			defer func() {
				got.back()
				shutdown(t, exporter)
			}()

			slog.New(exporter.Handler(nil)).Info("while the endpoint is away")

			came := got.arrived(t, logsPath, 2)

			if came[1].Sub(came[0]) < interval*3/2 {
				soon.Add(1)
			}
		})
	}

	// Once they have all run: they do when this function has returned.
	t.Cleanup(func() {
		if soon.Load() == 0 {
			t.Errorf("none of %d exporters asked again within an interval and a half", exporters)
		}
	})
}

// TestARetryAfterIsObeyed: an endpoint that answers 429 or 503 and asks for
// a wait is sent no request of that kind before the wait is over, whatever
// the interval; a batch that fills meanwhile does not cut the wait short.
// The other kind, which it takes, is sent as before.
func TestARetryAfterIsObeyed(t *testing.T) {
	t.Parallel()

	// Longer than a second, which is the shortest a Retry-After can ask for.
	const asks = 2 * time.Second

	for name, status := range map[string]int{
		"429": http.StatusTooManyRequests,
		"503": http.StatusServiceUnavailable,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := turnedAway(t, func(got *receiver) {
				got.logsAnswer = status
				got.retryAfter = "2"
			})

			exporter := telemetry.New(got.config())

			defer func() {
				got.back()
				shutdown(t, exporter)
			}()

			logger := slog.New(exporter.Handler(nil))
			logger.Info("turned away")

			got.arrived(t, logsPath, 1)

			// A whole batch, which is sent at once when no wait is owed.
			for range 512 {
				logger.Info("one of a batch")
			}

			came := got.arrived(t, logsPath, 2)

			if waited := came[1].Sub(came[0]); waited < asks {
				t.Errorf("the next request of logs came %v after the one turned away, want no sooner than %v",
					waited, asks)
			}

			// The metrics are owed nothing: one request an interval, and far
			// more of them than of logs in those two seconds.
			if metrics := got.requests(metricsPath); metrics < 4 {
				t.Errorf("%d requests of metrics while the logs waited, want one an interval", metrics)
			}
		})
	}
}

// TestAWaitLongerThanAnyIsStillAWait: an endpoint that asks for longer than
// an exporter waits is not asked again at the next interval for that; and
// Shutdown sends what is held whatever the wait.
func TestAWaitLongerThanAnyIsStillAWait(t *testing.T) {
	t.Parallel()

	got := turnedAway(t, func(got *receiver) {
		got.answer = http.StatusServiceUnavailable
		got.retryAfter = "86400"
	})

	exporter := telemetry.New(got.config())

	slog.New(exporter.Handler(nil)).Info("kept through the wait")

	got.arrived(t, logsPath, 1)
	got.arrived(t, metricsPath, 1)

	// Twenty intervals, in which an exporter that owed nothing asks twenty
	// times.
	time.Sleep(400 * time.Millisecond)

	if logs, metrics := got.requests(logsPath), got.requests(metricsPath); logs != 1 || metrics != 1 {
		t.Errorf("%d requests of logs and %d of metrics came during the wait, want the 1 turned away of each",
			logs, metrics)
	}

	got.back()
	shutdown(t, exporter)

	if received, metrics := len(got.records()), got.metricsRequests(); received != 1 || metrics != 1 {
		t.Errorf("%d records and %d requests of metrics received once the exporter stopped, want 1 of each",
			received, metrics)
	}
}

// TestAnAnswerOfAnotherKindEndsTheWait: after requests in a row the endpoint
// could not take, one it takes, or refuses outright, has the next wait start
// over, at the interval, where one more in the row would have been owed 256
// times that.
func TestAnAnswerOfAnotherKindEndsTheWait(t *testing.T) {
	t.Parallel()

	const (
		interval = 10 * time.Millisecond
		row      = 8
	)

	for name, other := range map[string]int{
		"a request it takes":            0,
		"a request it refuses outright": http.StatusBadRequest,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			answers := func(got *receiver, status int) {
				got.mu.Lock()
				defer got.mu.Unlock()

				got.logsAnswer = status
			}

			got := receive(t)
			answers(got, http.StatusServiceUnavailable)

			config := got.config()
			config.Interval = interval

			exporter := telemetry.New(config)

			defer func() {
				got.back()
				shutdown(t, exporter)
			}()

			logger := slog.New(exporter.Handler(nil))
			logger.Info("turned away, then answered otherwise")

			got.arrived(t, logsPath, row)

			// The next one is answered in the other way.
			answers(got, other)
			got.arrived(t, logsPath, row+1)

			// And the two after it start a row of their own.
			answers(got, http.StatusServiceUnavailable)
			logger.Info("turned away once more")

			came := got.arrived(t, logsPath, row+3)

			// Five quarters of the interval and the interval it then waits
			// for, some 25 ms, as against three quarters of 256 intervals,
			// 1.92 s: half of that is a bound only a machine that stands
			// still for a second does not keep.
			const most = interval * 3 / 4 << row / 2

			if waited := came[row+2].Sub(came[row+1]); waited > most {
				t.Errorf(
					"the request after the first of a new row came %v after it, want the first wait again, under %v",
					waited,
					most,
				)
			}
		})
	}
}
