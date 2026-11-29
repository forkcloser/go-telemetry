package telemetry_test

// The Go runtime's own metrics, which an exporter sends with the program's:
// under the names, the units and the kinds OpenTelemetry's conventions give
// them (https://opentelemetry.io/docs/specs/semconv/runtime/go-metrics/), and
// with what the runtime says of itself in the samples the conventions name.

import (
	"math"
	"runtime"
	"runtime/debug"
	runtimemetrics "runtime/metrics"
	"strings"
	"testing"
	"time"

	metrics "go.opentelemetry.io/proto/otlp/metrics/v1"

	"github.com/forkcloser/go-telemetry"
)

const mebibyte = 1 << 20

// said is what the runtime says now under each of the names: its samples
// that are whole numbers.
func runtimeSays(names ...string) map[string]uint64 {
	samples := make([]runtimemetrics.Sample, len(names))
	for at, name := range names {
		samples[at].Name = name
	}

	runtimemetrics.Read(samples)

	says := map[string]uint64{}

	for _, sample := range samples {
		if sample.Value.Kind() == runtimemetrics.KindUint64 {
			says[sample.Name] = sample.Value.Uint64()
		}
	}

	return says
}

// stopped is the metrics an exporter under config sends as it stops, which
// is the one time it sends any: it is given no interval to send at before.
func stopped(t *testing.T, change func(*telemetry.Config)) map[string]*metrics.Metric {
	t.Helper()

	got := receive(t)

	config := got.config()
	config.Interval = time.Hour

	if change != nil {
		change(&config)
	}

	shutdown(t, telemetry.New(config))

	return got.lastMetrics()
}

// one is the value of a metric that is a sum of one series with no
// attribute, which the test fails without.
func one(t *testing.T, sent map[string]*metrics.Metric, name string) int64 {
	t.Helper()

	points := sent[name].GetSum().GetDataPoints()
	if len(points) != 1 || len(points[0].GetAttributes()) != 0 {
		t.Fatalf("%s = %v, want a sum of one series with no attribute", name, sent[name])
	}

	return points[0].GetAsInt()
}

// deep parks its goroutine at the bottom of levels calls, each of a frame of
// a kibibyte and more, until it is let go.
//
//go:noinline
func deep(levels int, parked chan<- struct{}, let <-chan struct{}) byte {
	var frame [1024]byte

	if levels == 0 {
		parked <- struct{}{}

		<-let

		return 0
	}

	frame[levels%len(frame)] = byte(levels)

	return deep(levels-1, parked, let) + frame[levels%len(frame)]
}

// TestTheRuntimesMetricsAreSentAsTheConventionsHaveThem is not parallel: it
// compares what is sent with what the runtime says before and after, which
// only holds while no other test runs.
//
//nolint:paralleltest // see above
func TestTheRuntimesMetricsAreSentAsTheConventionsHaveThem(t *testing.T) {
	const (
		deepOnes, others = 32, 600
		// A megabyte and more of frames, which the runtime gives a stack of
		// two for.
		levels = 1024
	)

	parked, let := make(chan struct{}), make(chan struct{})

	defer close(let)

	for range deepOnes {
		go deep(levels, parked, let)
	}

	for range others {
		go deep(0, parked, let)
	}

	for range deepOnes + others {
		<-parked
	}

	// Memory the runtime has had and given back: what it uses is without it.
	ballast := make([]byte, 64*mebibyte)
	for at := 0; at < len(ballast); at += 4096 {
		ballast[at] = 1
	}

	runtime.KeepAlive(ballast)

	ballast = nil
	_ = ballast

	debug.FreeOSMemory()

	const (
		allocated   = "/gc/heap/allocs:bytes"
		allocations = "/gc/heap/allocs:objects"
		cycles      = "/gc/cycles/total:gc-cycles"
		goal        = "/gc/heap/goal:bytes"
		percent     = "/gc/gogc:percent"
		limit       = "/gc/gomemlimit:bytes"
		total       = "/memory/classes/total:bytes"
		released    = "/memory/classes/heap/released:bytes"
		stacks      = "/memory/classes/heap/stacks:bytes"
	)

	names := []string{allocated, allocations, cycles, goal, percent, limit, total, released, stacks}

	before, goroutines := runtimeSays(names...), runtime.NumGoroutine()
	sent := stopped(t, nil)
	after := runtimeSays(names...)

	// The name, the unit and the kind of each: a Counter only grows, and an
	// UpDownCounter is a sum that does not, never a gauge.
	for name, want := range map[string]struct {
		unit   string
		grows  bool
		series int
	}{
		"go.goroutine.count":    {"{goroutine}", false, 1},
		"go.processor.limit":    {"{thread}", false, 1},
		"go.config.gogc":        {"%", false, 1},
		"go.memory.gc.goal":     {"By", false, 1},
		"go.memory.used":        {"By", false, 2},
		"go.memory.allocated":   {"By", true, 1},
		"go.memory.allocations": {"{allocation}", true, 1},
		"go.memory.gc.cycles":   {"{gc_cycle}", true, 1},
	} {
		metric := sent[name]
		sum := metric.GetSum()

		if sum == nil || sum.GetIsMonotonic() != want.grows || len(sum.GetDataPoints()) != want.series ||
			sum.GetAggregationTemporality() != metrics.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE {
			t.Errorf("%s = %v, want a cumulative sum of %d series, that only grows: %t",
				name, metric, want.series, want.grows)

			continue
		}

		if metric.GetUnit() != want.unit || metric.GetDescription() == "" {
			t.Errorf("%s has the unit %q and the description %q, want %q and one",
				name, metric.GetUnit(), metric.GetDescription(), want.unit)
		}

		for _, point := range sum.GetDataPoints() {
			if point.GetStartTimeUnixNano() == 0 || point.GetTimeUnixNano() < point.GetStartTimeUnixNano() {
				t.Errorf("%s has a point from %d to %d", name, point.GetStartTimeUnixNano(), point.GetTimeUnixNano())
			}
		}
	}

	if t.Failed() {
		t.FailNow()
	}

	// The goroutines there were, and the few an exporter and its requests
	// are.
	if count := one(t, sent, "go.goroutine.count"); count < int64(goroutines) || count > int64(goroutines)+100 {
		t.Errorf("go.goroutine.count = %d, with %d goroutines before the exporter", count, goroutines)
	}

	if threads := one(t, sent, "go.processor.limit"); threads != int64(runtime.GOMAXPROCS(0)) {
		t.Errorf("go.processor.limit = %d, want GOMAXPROCS, %d", threads, runtime.GOMAXPROCS(0))
	}

	if gogc := one(t, sent, "go.config.gogc"); gogc != int64(before[percent]) {
		t.Errorf("go.config.gogc = %d, want %d", gogc, before[percent])
	}

	// What only grows is between what it was before and what it is after.
	for name, sample := range map[string]string{
		"go.memory.allocated":   allocated,
		"go.memory.allocations": allocations,
		"go.memory.gc.cycles":   cycles,
	} {
		if value := uint64(
			one(t, sent, name),
		); value < before[sample] ||
			value > after[sample] {
			t.Errorf(
				"%s = %d, where the runtime said %d before and %d after",
				name,
				value,
				before[sample],
				after[sample],
			)
		}
	}

	if cycled := one(t, sent, "go.memory.gc.cycles"); cycled < 1 {
		t.Errorf("go.memory.gc.cycles = %d after a collection", cycled)
	}

	// The goal moves when a collection begins and when one ends, and at no
	// other time: it is the one the runtime says before, or after, and both
	// are one when no collection came between.
	least, most := min(before[goal], after[goal]), max(before[goal], after[goal])
	if aimed := uint64(one(t, sent, "go.memory.gc.goal")); aimed < least || aimed > most {
		t.Errorf(
			"go.memory.gc.goal = %d, where the runtime said %d before and %d after",
			aimed,
			before[goal],
			after[goal],
		)
	}

	// A limit that is none is no metric.
	if _, has := sent["go.memory.limit"]; has != (before[limit] != math.MaxInt64) {
		t.Errorf("go.memory.limit is sent: %t, with a limit of %d", has, before[limit])
	} else if has && one(t, sent, "go.memory.limit") != int64(before[limit]) {
		t.Errorf("go.memory.limit = %d, want %d", one(t, sent, "go.memory.limit"), before[limit])
	}

	used := map[string]int64{}

	for _, point := range sent["go.memory.used"].GetSum().GetDataPoints() {
		used[text(mapped(point.GetAttributes())["go.memory.type"])] = point.GetAsInt()
	}

	const slack = 16 * mebibyte

	near := func(value int64, sample uint64) bool {
		return value > int64(sample)-slack && value < int64(sample)+slack
	}

	// The stacks of the goroutines parked above, two mebibytes each.
	if stack, has := used["stack"]; !has || stack < deepOnes*2*mebibyte*3/4 || !near(stack, after[stacks]) {
		t.Errorf(
			"go.memory.used of the type stack = %d (sent: %t), where the runtime has %d of stacks, %d goroutines deep",
			stack,
			has,
			after[stacks],
			deepOnes,
		)
	}

	// With the rest, what the runtime has and has not given back.
	if other, has := used["other"]; !has || other <= 0 || !near(used["stack"]+other, after[total]-after[released]) {
		t.Errorf(
			"go.memory.used = %d of the type other (sent: %t) and %d of stack, where the runtime has %d and gave back %d",
			other,
			has,
			used["stack"],
			after[total],
			after[released],
		)
	}
}

// TestTheRuntimesSettingsAreSentAsTheyAreSet: a memory limit when there is
// one, and none when there is none; the collector's percentage, and -1 when
// it is off. Not parallel: it sets both for the whole process.
//
//nolint:paralleltest // see above
func TestTheRuntimesSettingsAreSentAsTheyAreSet(t *testing.T) {
	limit, percent := debug.SetMemoryLimit(-1), debug.SetGCPercent(100)

	t.Cleanup(func() {
		debug.SetMemoryLimit(limit)
		debug.SetGCPercent(percent)
	})

	const set = 1 << 40

	debug.SetMemoryLimit(set)
	debug.SetGCPercent(50)

	sent := stopped(t, nil)

	if limited, gogc := one(t, sent, "go.memory.limit"), one(t, sent, "go.config.gogc"); limited != set || gogc != 50 {
		t.Errorf("go.memory.limit = %d and go.config.gogc = %d, want %d and 50", limited, gogc, int64(set))
	}

	debug.SetMemoryLimit(math.MaxInt64)
	debug.SetGCPercent(-1)

	sent = stopped(t, nil)

	if _, has := sent["go.memory.limit"]; has {
		t.Errorf("go.memory.limit = %v with no limit, want no such metric", sent["go.memory.limit"])
	}

	if gogc := one(t, sent, "go.config.gogc"); gogc != -1 {
		t.Errorf("go.config.gogc = %d with the collector off, want -1", gogc)
	}
}

// TestNoRuntimeMetricsLeavesThemOut: a Config that says so sends none of the
// runtime's metrics, and still the program's and the exporter's own.
func TestNoRuntimeMetricsLeavesThemOut(t *testing.T) {
	t.Parallel()

	for name, leftOut := range map[string]bool{"by default": false, "left out": true} {
		got := receive(t)

		config := got.config()
		config.Interval = time.Hour
		config.NoRuntimeMetrics = leftOut

		exporter := telemetry.New(config)

		exporter.Counter("requests", "{request}", "").Add(1)
		shutdown(t, exporter)

		sent := got.lastMetrics()

		runtimes := 0

		for metric := range sent {
			if strings.HasPrefix(metric, "go.") {
				runtimes++
			}
		}

		// Nine there are, and eight where the process has no memory limit.
		if leftOut && runtimes != 0 || !leftOut && runtimes < 8 {
			t.Errorf("%s: %d metrics of the runtime were sent", name, runtimes)
		}

		for _, own := range []string{"requests", "telemetry.log.dropped", "telemetry.export.failed"} {
			if sent[own].GetSum() == nil {
				t.Errorf("%s: %s was not sent", name, own)
			}
		}
	}
}

// TestANameTheProgramHasIsThePrograms: a program with an instrument under
// one of the runtime's names sends its own and not the runtime's as well: a
// name is one metric in a request. The runtime's others are sent as ever.
func TestANameTheProgramHasIsThePrograms(t *testing.T) {
	t.Parallel()

	got := receive(t)

	config := got.config()
	config.Interval = time.Hour

	exporter := telemetry.New(config)

	exporter.Counter("go.memory.allocated", "By", "The program's own.").Add(7)
	exporter.Gauge("go.goroutine.count", "{goroutine}", "The program's own.").Set(3)
	exporter.Gauge("go.memory.used", "By", "The program's own.").Set(5)

	shutdown(t, exporter)

	got.mu.Lock()
	defer got.mu.Unlock()

	if len(got.metrics) != 1 {
		t.Fatalf("%d requests of metrics, want the one of the exporter stopping", len(got.metrics))
	}

	times := map[string]int{}
	byName := map[string]*metrics.Metric{}

	for _, resource := range got.metrics[0].GetResourceMetrics() {
		for _, scope := range resource.GetScopeMetrics() {
			for _, metric := range scope.GetMetrics() {
				times[metric.GetName()]++
				byName[metric.GetName()] = metric
			}
		}
	}

	for name, count := range times {
		if count != 1 {
			t.Errorf("%s is %d metrics in one request, want 1", name, count)
		}
	}

	if points := byName["go.memory.allocated"].GetSum().GetDataPoints(); len(points) != 1 || points[0].GetAsInt() != 7 {
		t.Errorf("go.memory.allocated = %v, want the program's 7", byName["go.memory.allocated"])
	}

	for name, want := range map[string]float64{"go.goroutine.count": 3, "go.memory.used": 5} {
		if points := byName[name].GetGauge().GetDataPoints(); len(points) != 1 || points[0].GetAsDouble() != want {
			t.Errorf("%s = %v, want the program's gauge at %v", name, byName[name], want)
		}
	}

	for _, runtimes := range []string{"go.memory.allocations", "go.memory.gc.goal", "go.processor.limit"} {
		if byName[runtimes].GetSum() == nil {
			t.Errorf("%s, which the program has no instrument of, was not sent", runtimes)
		}
	}
}
