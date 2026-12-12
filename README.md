# go-telemetry

The logs, the metrics and the crash reports of a Go program, sent to an
OTLP/HTTP endpoint. The program keeps logging with `log/slog`; nothing is
written to disk, and nothing makes the program wait.

```go
import "github.com/forkcloser/go-telemetry"
```

## Logs and metrics

```go
exporter := telemetry.New(telemetry.Config{
	Endpoint: endpoint, // from wherever the program has its configuration
	Service:  "door",
	Version:  version,
})
defer exporter.Shutdown(ctx)

slog.SetDefault(slog.New(slog.NewMultiHandler(
	terminal,                                      // what the program logs to today
	exporter.Handler(&telemetry.HandlerOptions{}), // the same records, as OTLP
)))

requests := exporter.Counter("http.server.requests", "{request}", "Requests served.")
served := requests.With(slog.String("outcome", "served")) // a series, as a logger's With is a logger
served.Add(1)

exporter.Gauge("queue.length", "{item}", "Items waiting.").Set(12)
exporter.Histogram("http.server.request.duration", "s", "How long.", 0.01, 0.1, 1).Record(0.042)
```

With no endpoint nothing is exported and nothing runs: the handler is never
enabled and the instruments count nothing.

The library reads no configuration of its own, and none from the
environment: a `Config` is the program's to fill, from a flag, a file or a
variable of its choosing.

What an exporter promises:

- **Logging never waits on the endpoint.** A record goes into a queue in
  memory and the call returns.
- **What the endpoint cannot take for now is kept.** When the endpoint is out
  of reach, or answers 429, 502, 503 or 504, the batch goes back to the queue
  and is sent again at a later interval, in order.
- **An endpoint that cannot take a request for now is left alone before the
  next,** as OTLP asks of a client: for as long as its `Retry-After` says,
  or for a wait that starts at the interval and doubles with each request in
  a row it could not take, drawn at random around that so that the programs
  it turned away together do not come back together. No wait of its own is
  longer than a minute, and none the endpoint asks for longer than five,
  whatever it asks. The logs and the metrics each
  wait on their own, a batch that fills meanwhile does not cut a wait short,
  a request the endpoint answers otherwise ends it, and `Shutdown` sends
  what is held whatever the wait.
- **The queue has a cap:** 2048 records by default (`Config.Queue`) and
  16 MiB. Past it the oldest records are dropped, so what the endpoint finds
  when it is back is the latest.
- **A batch refused outright is dropped.** Any other status than those four
  would be the same the next time.
- **Records the endpoint rejects are dropped too.** An endpoint may take a
  request and answer that it rejected some of it, which OTLP calls a partial
  success: as many log records as it says are counted as dropped, `OnError`
  is told what it says of them, and nothing is sent again.
- **An answer is read up to 4 MiB.** A longer one, to a request the endpoint
  took or not, makes the request a failure that is not sent again, as OTLP
  has it. So does the answer to a request it took that is not well formed:
  what it rejected nobody knows, and nothing is counted as dropped.
- **A warning is not told.** An endpoint may take a request whole and have
  something to say all the same. `OnError` is of failures, and hears none.
- **What is dropped is seen.** `telemetry.log.dropped` and
  `telemetry.export.failed` are sent as metrics with the rest, and `Shutdown`
  returns how many records were still waiting when the program stopped.
- **A request is small:** 512 records at most, and 4 MiB of them, before it
  is compressed with zstd, as every request is. OTLP has an endpoint take
  gzip and leaves zstd to it, so the endpoint must be one that takes zstd.
- **Metrics lose nothing to a failed request:** the sums are cumulative.
- **Metrics do not wait for the logs,** nor the logs for them: each is sent
  every interval on a connection of its own, whatever the endpoint takes to
  read or to answer the other.
- **The Go runtime's metrics are sent with the program's,** unless
  `Config.NoRuntimeMetrics` is set: under the names, the units and the kinds
  [OpenTelemetry's conventions](https://opentelemetry.io/docs/specs/semconv/runtime/go-metrics/)
  give them, read from `runtime/metrics` at each send.

  | Metric | Unit | Is |
  |---|---|---|
  | `go.goroutine.count` | `{goroutine}` | The goroutines there are |
  | `go.memory.used` | `By` | What the runtime has of the system and has not given back, by `go.memory.type`: `stack`, `other` |
  | `go.memory.limit` | `By` | The memory limit, when one is set |
  | `go.memory.gc.goal` | `By` | The heap the collector aims at |
  | `go.memory.allocated` | `By` | The bytes allocated since the program started |
  | `go.memory.allocations` | `{allocation}` | The allocations since the program started |
  | `go.memory.gc.cycles` | `{gc_cycle}` | The collections done |
  | `go.processor.limit` | `{thread}` | GOMAXPROCS |
  | `go.config.gogc` | `%` | GOGC, and -1 when it is off |

  A name the program has an instrument of is the program's, and the runtime's
  metric of that name is left out. The three that only grow are counted from
  the program's start and sent as sums since the exporter's. The conventions' histograms, of the scheduler's
  latency and of the collector's pauses, and the processor time by state are
  not sent.

Every request goes through [go-xhttp](https://github.com/forkcloser/go-xhttp),
and through nothing else: the exporter makes clients of its own, one for the
logs and one for the metrics, under `Config.Transport`, which is go-xhttp's
configuration. Its zero value is go-xhttp's strictest: https, one key
exchange, the curve P-384 with ML-KEM-1024, and an endpoint known by keys of
ML-DSA-87 or of the curve P-521 from its root down. That is an endpoint under
an authority of your own. An endpoint that needs less is one the program
says so of. A collector of the public web, whose certificates no public
authority issues on those keys:

```go
telemetry.Config{
	Endpoint:  "https://collector.example.com",
	Service:   "door",
	Transport: xhttp.Config{TLS: xhttp.AnyHybrid, Certificates: xhttp.AnyKeys},
}
```

And one reached in cleartext:

```go
telemetry.Config{
	Endpoint:  "http://collector.internal:4318",
	Service:   "door",
	Transport: xhttp.Config{Cleartext: true},
}
```

What an endpoint is refused for is told to `OnError`, with go-xhttp's own
error in it: `xhttp.ErrHandshakeRefused` for a key exchange the level does
not take, `xhttp.ErrWeakKey` for a key.

A program hands the exporter no client of its own and shares no connection
with it. An endpoint its `Transport` sends nothing to, an `http` one without
`Cleartext`, is a mistake `New` and `Watch` panic on at the start, like an
endpoint that is no URL: it would fail the same way at every request.

## Crash reports

A program calls `Watch` first in `main`:

```go
func main() {
	config := telemetry.Config{Endpoint: endpoint, Service: "door", Version: version}
	telemetry.Watch(config)
	// … the program
}
```

A crash is reported by another process, the **watcher**, since the process
that crashes cannot report it. `Watch` starts the same binary a second time,
and which of the two processes is the watcher depends on where the program
runs:

| Where | The watcher | The program |
|---|---|---|
| Linux, macOS, Windows, started by anything | the second process, set apart | the process that was started |
| Linux, as the first process of a container | the first process | the second process |

**Beside the program.** The program stays the process that was started: its
process number, its signals, its terminal, its exit status and whatever
started it are untouched. The watcher is in a session of its own, holds none
of the program's files but its standard error, and ends when the program
does. It keeps that standard error open until the report of a crash is
delivered or given up: after a crash, whatever reads the program's errors to
their end, a shell's `$(…)`, a CI step, waits that long.

**As the first process of a container.** When the first process of a
container ends the kernel kills every other, a watcher among them, so there
the first process is the watcher and the program its child. The watcher does
what the first process of a container is there to do: it sends the program
every signal it is sent, gives it the terminal when there is one, waits for
the processes left to it, and exits as the program did, with its exit code or
with 128 and the number of the signal that killed it. It keeps none of the
files the container was started with, nor the program's standard input and
output: a socket the program listened on is free when the program ends. A
program that replaces itself with `exec`, to restart in place, is the same
process under the same watcher: the image it becomes finds the watcher
again, and its crash is reported as the first one's would have been, with
the `Config` the first image called `Watch` with, whatever the later one
calls it with.

What is reported:

| How the program ended | Beside the program | As the first process |
|---|---|---|
| a panic, in any goroutine | yes | yes |
| a fatal error of the runtime (a map written twice at once, a deadlock) | yes | yes |
| a panic the program recovered and reported itself (`Exporter.Recovered`) | yes | yes |
| killed by a signal nobody sent on purpose, the kernel's kill for memory among them | no | yes |
| an exit with the status of a fault (Windows) | yes | |
| an exit, whatever its code; an end by SIGINT, SIGTERM, SIGHUP or SIGPIPE | no | no |

The record is a log record, FATAL, its body the type and the message. It
carries:

- `exception.type`, `exception.message` (one line, 1 KiB at most),
  `exception.stacktrace` (what the runtime printed, its first 64 KiB);
- `crash.fingerprint`, 32 hexadecimal digits that are the same for two
  crashes at the same place: made of the kind and the function names of the
  goroutine that crashed, and of nothing that varies between runs. The same
  fault has the same one whether it ended the program or was recovered. A
  record that has this attribute is a crash;
- `process.pid`, and `crash.signal` or `process.exit.code` where the watcher
  is told how the program ended;
- `crash.stacktrace.cut`, the bytes left out of a text longer than 64 KiB.

The watcher takes 30 seconds at most to deliver (`Config.CrashDelivery`),
sending again while the endpoint cannot take the report for now: after a
second, then twice as long each time up to eight seconds, or after what the
endpoint's `Retry-After` asks. A report it does not deliver is lost, and
standard error says so: one the endpoint refuses, one whose next wait would
not end in time, and one that fails in a way no other attempt changes, a
certificate that is not trusted. Of a report the endpoint
took with an answer that could not be read, it says that it was sent and
that whether the endpoint kept it is not known. When the endpoint is away
the watcher goes on for up to those 30 seconds after a crash: as the first
process of a container it holds up the exit, and so the restart, that long;
beside the program it holds the program's standard error open that long.

With no endpoint in its `Config`, `Watch` starts nothing and there is one
process: a program that is not to be watched, under a debugger say, gives it
none, or does not call it.

`Watch` tells the process it starts what that process is through one
variable of its own, `_TELEMETRY_INTERNAL_ROLE`, which that process takes out
of its environment as it reads it. It is internal: no configuration, no part
of what the library offers, and its name and content may change. It is named
here because it is the one thing the library reads of the environment. Set
alone it changes nothing: a process takes a role only when it was also
started with what `Watch` starts it with, a pipe under the number the role
names.

One process leaves it in its environment: the program under a watcher that
is the first process of a container, for the image it may replace itself
with, which is told by it where the watcher is. It names that process by
its number. A process the program starts inherits it and is another
process: it takes no role of it, and when it calls `Watch` itself takes it
out. Nor does that word make a role where nothing of the kind happened: it
is taken only by the process it names, whose parent is the first process
of its container and runs this very program. Under any other first
process, an `init` that started the program for one, it changes nothing.

### Limits

- **A program that replaces itself finds its watcher through `/proc`,** and
  when it is still the same program. In a container with no `/proc`; once
  the program has given up the user, the group or the capabilities it was
  started with, and may no longer read the first process's; or when what it
  replaces itself with is another binary, a newer one among them: the image
  it becomes starts a watcher beside itself, which the kernel ends with the
  container, and its report is sent only if it is sent by then.
- **The watcher must outlive the program.** Where something ends every
  process with the program, a container whose first process is another
  (`docker run --init`, a shell that starts the program), a Windows job
  object that is closed, the report is sent only if it is sent by then.
- **The reason of a runtime fatal error is not in the report.** Go prints
  "fatal error: …" before it starts copying what it prints to the crash
  output, so the report has the stack and where it happened, and the reason
  is on standard error alone.
- **The last logs before a crash are lost:** what the program's exporter had
  queued dies with it, up to one interval of records. No exporter inside a
  program can save them: at a fatal error nothing of the program runs, at a
  panic only what the panicking goroutine deferred, and a request begun at
  the last line loses to the crash. A program that
  cannot lose its last lines also writes them to its standard error
  (`slog.NewMultiHandler`), for whatever runs it to keep.
- **`Watch` runs `main` twice up to its call.** What the program does before
  it, it does in both processes: call it first.
- **Windows containers** are not handled as Linux ones are.

## The files

| File | Holds |
|---|---|
| `wire.go` | A protobuf writer for OTLP's few messages: no generated code, no reflection |
| `value.go` | slog values and attributes as OTLP's `AnyValue` and `KeyValue` |
| `handler.go` | The `slog.Handler`: message as body, level as severity, a group as a map |
| `metrics.go` | Counter, gauge, histogram; cumulative; 2000 series an instrument at most |
| `runtime.go` | The Go runtime's own metrics, read from `runtime/metrics` at each send |
| `exporter.go` | Configuration, the bounded queue, batches, the request |
| `crash.go` | The crash record, the fingerprint, `Recovered` |
| `watch.go` | `Watch`, the watcher beside a program, the delivery |
| `watch_unix.go`, `watch_windows.go` | Starting the watcher beside a program, on each platform |
| `watch_linux.go` | The watcher as the first process of a container |
| `const.go`, `errors.go` | The exported constants, and the one sentinel |

The library imports the standard library, go-xhttp, `golang.org/x/sys`, and
the zstd encoder of `github.com/klauspost/compress`: the standard library
has none.
The tests alone import OpenTelemetry's generated types, to decode what the
library sent.

## What is not built

- Traces.
