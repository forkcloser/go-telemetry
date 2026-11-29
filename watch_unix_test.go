//go:build unix

package telemetry_test

import (
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// otherwise is the ways a program ends that only Unix has.
func otherwise(way string) int {
	switch way {
	case "is killed":
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)

		time.Sleep(patient)
	case "is terminated":
		_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)

		time.Sleep(patient)
	default:
		return onlyHere(way)
	}

	return 0
}

// TestAnEndByASignalIsNotSeenFromBesideTheProgram: the watcher beside a
// program is not its parent, and is not told how it ended: an end the
// runtime printed nothing of is not reported, and the watcher ends with the
// program all the same.
func TestAnEndByASignalIsNotSeenFromBesideTheProgram(t *testing.T) {
	t.Parallel()

	for way, ended := range map[string]string{"is killed": "signal: killed", "is terminated": "signal: terminated"} {
		got := receive(t)

		ran := watchedProgram(t, way, got.URL)

		if ran.ended != ended || len(got.records()) != 0 {
			t.Errorf("a program that %s: %s, %d records; want %s and none", way, ran.ended, len(got.records()), ended)
		}
	}
}

// TestTheWatcherHoldsNoneOfTheProgramsFiles: what a program was started
// with past its standard files, a socket it was handed to listen on, is
// closed in its watcher: once the program has crashed nothing holds it,
// while the watcher is still at its report.
func TestTheWatcherHoldsNoneOfTheProgramsFiles(t *testing.T) {
	t.Parallel()

	got := receive(t)
	release := got.holding()

	defer release()

	// Far longer than the test waits: a file the watcher held would stay
	// open all that time.
	again, output := prepare(t, "faults", got.URL, deliveryVariable+"=1h")

	var given [2]*os.File

	for at := range given {
		reader, writer, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}

		t.Cleanup(func() { _ = reader.Close() })

		given[at] = reader

		again.ExtraFiles = append(again.ExtraFiles, writer)
	}

	if err := again.Start(); err != nil {
		t.Fatal(err)
	}

	for at, writer := range again.ExtraFiles {
		_ = writer.Close()

		// The pipe ends when its last writer is gone.
		_ = given[at].SetReadDeadline(time.Now().Add(patient))

		if _, err := io.ReadAll(given[at]); err != nil {
			t.Errorf("the program's file %d is still held after its crash: %v", 3+at, err)
		}
	}

	got.waitAsked(t)
	release()

	if ran := finish(t, again, output); ran.status != 2 || len(got.records()) != 1 {
		t.Errorf(
			"status %d, %d records; want 2 and the one of the crash\n%s",
			ran.status,
			len(got.records()),
			ran.output,
		)
	}
}

// TestTheWatcherIsNotOfTheProgramsGroup: what is sent to the program's
// process group, a terminal's hangup, a supervisor's kill, does not reach the
// watcher, which goes on to deliver its report.
func TestTheWatcherIsNotOfTheProgramsGroup(t *testing.T) {
	t.Parallel()

	// An endpoint that takes nothing yet: a watcher that is killed has
	// delivered nothing.
	got := receive(t)
	got.setAnswer(http.StatusServiceUnavailable)

	again, output := prepare(t, "faults", got.URL)
	again.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := again.Start(); err != nil {
		t.Fatal(err)
	}

	// The watcher is at its report: the program has crashed.
	got.waitAsked(t)

	// The group is the program's, which has ended and has not been waited
	// for: there may be no one left in it to signal.
	_ = syscall.Kill(-again.Process.Pid, syscall.SIGKILL)

	got.setAnswer(0)

	if ran := finish(t, again, output); len(got.records()) != 1 {
		t.Errorf(
			"%d records after the program's group was killed, want the one of the crash\n%s",
			len(got.records()),
			ran.output,
		)
	}
}

// watcherOf is the process of the watcher beside the program again, once
// both have said which process they are: the one that is not the program.
func watcherOf(t *testing.T, again *exec.Cmd, output *said) int {
	t.Helper()

	said := regexp.MustCompile(`process (\d+) is at Watch`)

	for deadline := time.Now().Add(patient); ; time.Sleep(time.Millisecond) {
		for _, found := range said.FindAllStringSubmatch(output.String(), -1) {
			if pid, err := strconv.Atoi(found[1]); err == nil && pid != again.Process.Pid {
				return pid
			}
		}

		if time.Now().After(deadline) {
			t.Fatalf("the watcher never said which process it is:\n%s", output.String())
		}
	}
}

// TestTheWatcherEndsAtNoOnesWord: a hangup, an interrupt, a quit, a
// termination and a broken pipe sent to the watcher itself do not end it. It
// goes on to deliver the report it is at.
func TestTheWatcherEndsAtNoOnesWord(t *testing.T) {
	t.Parallel()

	got := receive(t)
	got.setAnswer(http.StatusServiceUnavailable)

	again, output := start(t, saysWhoAndFaults, got.URL)

	// The watcher's first try has been refused, and its second is a second
	// away: time enough for a signal to end it, did one end it.
	got.waitAsked(t)

	watcher := watcherOf(t, again, output)

	for _, sig := range []syscall.Signal{
		syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGPIPE,
	} {
		if err := syscall.Kill(watcher, sig); err != nil {
			t.Fatalf("%v to the watcher, process %d: %v", sig, watcher, err)
		}
	}

	got.setAnswer(0)

	if ran := finish(t, again, output); len(got.records()) != 1 ||
		strings.Contains(ran.output, "the report of this crash was not delivered") {
		t.Errorf("%d records after the watcher was sent five signals, want the one of the crash\n%s",
			len(got.records()), ran.output)
	}
}

// TestAWatcherThatEndsBeforeItsProgramIsWaitedFor: the program is its
// watcher's parent, and a watcher that ends first is not left as a process
// that has ended and that nobody waited for, there to signal for as long as
// the program runs.
func TestAWatcherThatEndsBeforeItsProgramIsWaitedFor(t *testing.T) {
	t.Parallel()

	got := receive(t)

	again, output := start(t, saysWhoAndStays, got.URL)

	watcher := watcherOf(t, again, output)

	if err := syscall.Kill(watcher, syscall.SIGKILL); err != nil {
		t.Fatalf("killing the watcher, process %d: %v", watcher, err)
	}

	// A process that has ended can be signalled until it is waited for.
	for deadline := time.Now().Add(patient / 4); !errors.Is(syscall.Kill(watcher, 0), syscall.ESRCH); {
		if time.Now().After(deadline) {
			t.Error("the watcher has ended and its program has not waited for it")

			break
		}

		time.Sleep(time.Millisecond)
	}

	if err := again.Process.Kill(); err != nil {
		t.Fatal(err)
	}

	finish(t, again, output)
}
