package telemetry

import (
	"log/slog"
	"math"
	"runtime/metrics"
	"time"
)

// The Go runtime's own metrics, as OpenTelemetry's conventions have them
// (https://opentelemetry.io/docs/specs/semconv/runtime/go-metrics/): the
// names, the units, the descriptions, and the sample of runtime/metrics each
// is computed from. What the conventions call an UpDownCounter is a sum that
// does not only grow, and no gauge.

// The samples read of the runtime, by their place among the ones a
// runtimeReader holds.
const (
	sampleGoroutines = iota
	sampleProcessors
	sampleGOGC
	sampleLimit
	sampleGoal
	sampleAllocated
	sampleAllocations
	sampleCycles
	sampleTotal
	sampleReleased
	sampleStacks

	sampleCount
)

// figure is a metric made of one sample as it is: one series, of no
// attribute.
type figure struct {
	sample                  int
	name, unit, description string
	// grows is a Counter, and not an UpDownCounter.
	grows bool
}

// runtimeReader reads the runtime's metrics when the exporter's are sent, in
// the one goroutine that sends them.
type runtimeReader struct {
	samples [sampleCount]metrics.Sample
	figures []figure
	// The attributes of the two series of go.memory.used, as they are
	// written.
	stack, other string
}

func newRuntimeReader() *runtimeReader {
	reader := &runtimeReader{
		figures: []figure{
			{sampleGoroutines, "go.goroutine.count", "{goroutine}", "Count of live goroutines.", false},
			{
				sampleProcessors, "go.processor.limit", "{thread}",
				"The number of OS threads that can execute user-level Go code simultaneously.", false,
			},
			{
				sampleGOGC, "go.config.gogc", "%",
				"Heap size target percentage configured by the user, otherwise 100.", false,
			},
			{
				sampleLimit, "go.memory.limit", "By",
				"Go runtime memory limit configured by the user, if a limit exists.", false,
			},
			{sampleGoal, "go.memory.gc.goal", "By", "Heap size target for the end of the GC cycle.", false},
			{
				sampleAllocated, "go.memory.allocated", "By",
				"Memory allocated to the heap by the application.", true,
			},
			{
				sampleAllocations, "go.memory.allocations", "{allocation}",
				"Count of allocations to the heap by the application.", true,
			},
			{sampleCycles, "go.memory.gc.cycles", "{gc_cycle}", "Number of completed GC cycles.", true},
		},
		stack: string(attributes(numberAttrs, []slog.Attr{slog.String("go.memory.type", "stack")})),
		other: string(attributes(numberAttrs, []slog.Attr{slog.String("go.memory.type", "other")})),
	}

	for which, name := range [sampleCount]string{
		sampleGoroutines:  "/sched/goroutines:goroutines",
		sampleProcessors:  "/sched/gomaxprocs:threads",
		sampleGOGC:        "/gc/gogc:percent",
		sampleLimit:       "/gc/gomemlimit:bytes",
		sampleGoal:        "/gc/heap/goal:bytes",
		sampleAllocated:   "/gc/heap/allocs:bytes",
		sampleAllocations: "/gc/heap/allocs:objects",
		sampleCycles:      "/gc/cycles/total:gc-cycles",
		sampleTotal:       "/memory/classes/total:bytes",
		sampleReleased:    "/memory/classes/heap/released:bytes",
		sampleStacks:      "/memory/classes/heap/stacks:bytes",
	} {
		reader.samples[which].Name = name
	}

	return reader
}

// whole is a sample as the whole number it is, and whether the runtime has
// it: one of a name this runtime knows nothing of is of no kind, and what is
// made of it is left out.
func (r *runtimeReader) whole(which int) (uint64, bool) {
	value := r.samples[which].Value
	if value.Kind() != metrics.KindUint64 {
		return 0, false
	}

	return value.Uint64(), true
}

// usedName is the one metric that is made of several samples.
const usedName = "go.memory.used"

// read is the runtime's metrics as they stand, each a Metric message, but
// for the ones whose name is taken: a name is one metric in a request, and
// one the program has an instrument of is the program's.
func (r *runtimeReader) read(started, now time.Time, taken func(name string) bool) [][]byte {
	metrics.Read(r.samples[:])

	sent := make([][]byte, 0, len(r.figures)+1)

	for _, each := range r.figures {
		value, has := r.whole(each.sample)

		// No limit is the greatest one there is, and no metric.
		if !has || taken(each.name) || each.sample == sampleLimit && value == math.MaxInt64 {
			continue
		}

		points := message{}
		points.nested(dataPoints, wholePoint("", started, now, value))

		sent = append(sent, summed(header(each.name, each.description, each.unit), points, each.grows))
	}

	if taken(usedName) {
		return sent
	}

	if used := r.used(started, now); used != nil {
		sent = append(sent, used)
	}

	return sent
}

// used is go.memory.used: what the runtime has of the system and has not
// given back, the goroutines' stacks apart from the rest.
func (r *runtimeReader) used(started, now time.Time) []byte {
	total, hasTotal := r.whole(sampleTotal)
	released, hasReleased := r.whole(sampleReleased)
	stacks, hasStacks := r.whole(sampleStacks)

	if !hasTotal || !hasReleased || !hasStacks {
		return nil
	}

	// Each is a part of the one before, read at one moment; were one not,
	// no part is below zero for it.
	held := total - min(released, total)
	stacks = min(stacks, held)

	points := message{}
	points.nested(dataPoints, wholePoint(r.stack, started, now, stacks))
	points.nested(dataPoints, wholePoint(r.other, started, now, held-stacks))

	return summed(header(usedName, "Memory used by the Go runtime.", "By"), points, false)
}

// wholePoint is a data point of a whole number as the runtime gives it, which
// is OTLP's signed one bit for bit: GOGC when it is off is -1 there, and
// here.
func wholePoint(attrs string, started, now time.Time, value uint64) message {
	written := point(attrs, started, now)
	written.fixed(numberAsInt, value)

	return written
}
