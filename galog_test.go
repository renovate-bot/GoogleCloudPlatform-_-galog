//  Copyright 2024 Google LLC
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

package galog

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

const (
	defaultBypassBackendID = "test-bypass-backend"
)

func newTestLogger() *logger {
	return newLogger(func() {})
}

type bypassBackend struct {
	mu     sync.Mutex
	id     string
	entry  *LogEntry
	config Config
}

func newBypassBackend(id string, queueSize int) *bypassBackend {
	return &bypassBackend{id: id, config: newBackendConfig(queueSize)}
}

func (bl *bypassBackend) fetchEntry() *LogEntry {
	var entry *LogEntry
	for i := 1; i <= 10; i++ {
		bl.mu.Lock()
		entry = bl.entry
		bl.mu.Unlock()
		if entry != nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	return entry
}

func (bl *bypassBackend) ID() string {
	return bl.id
}

func (bl *bypassBackend) Log(entry *LogEntry) error {
	bl.mu.Lock()
	defer bl.mu.Unlock()
	bl.entry = entry
	return nil
}

func (bl *bypassBackend) Config() Config {
	return bl.config
}

func (bl *bypassBackend) Shutdown(context.Context) error {
	return nil
}

func TestRegisteredBackendIDs(t *testing.T) {
	tl := newTestLogger()
	tl.SetLevel(DebugLevel)
	tl.SetQueueRetryFrequency(time.Millisecond)

	tests := []struct {
		name      string
		backendID string
	}{
		{"registeredBackendIDs=backend-bypass,0", "backend-bypass,0"},
		{"registeredBackendIDs=backend-bypass,1", "backend-bypass,1"},
		{"registeredBackendIDs=backend-bypass,2", "backend-bypass,2"},
	}

	globalLogger := defaultLogger
	defaultLogger = tl

	t.Cleanup(func() {
		Shutdown(time.Millisecond)
		defaultLogger = globalLogger
	})

	for index, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bb := newBypassBackend(tc.backendID, 0)
			RegisterBackend(context.Background(), bb)

			ids := RegisteredBackendIDs()
			if len(ids) != index+1 {
				t.Errorf("len(RegisteredBackendIDs()) = %d, want: %d", len(ids), index+1)
			}

			if !slices.Contains(ids, tc.backendID) {
				t.Errorf("RegisteredBackendIDs() = %v, should contain: %v", ids, tc.backendID)
			}
		})
	}
}

func TestNonFormat(t *testing.T) {
	tl := newTestLogger()
	tl.SetLevel(DebugLevel)
	tl.SetQueueRetryFrequency(time.Millisecond)

	testArguments := []any{"foobar"}
	expectedMessage := "foobar"

	tests := []struct {
		desc          string
		fc            func(args ...any)
		expectedLevel Level
	}{
		{
			desc:          "debug",
			fc:            tl.Debug,
			expectedLevel: DebugLevel,
		},
		{
			desc:          "info",
			fc:            tl.Info,
			expectedLevel: InfoLevel,
		},
		{
			desc:          "warning",
			fc:            tl.Warn,
			expectedLevel: WarningLevel,
		},
		{
			desc:          "error",
			fc:            tl.Error,
			expectedLevel: ErrorLevel,
		},
		{
			desc:          "fatal",
			fc:            tl.Fatal,
			expectedLevel: FatalLevel,
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			bb := newBypassBackend("bypass-non-format", 0)
			tl.RegisterBackend(context.Background(), bb)
			t.Cleanup(func() {
				tl.UnregisterBackend(bb)
			})

			tc.fc(testArguments...)
			entry := bb.fetchEntry()

			if entry == nil {
				t.Error("bb.entry = nil, want: non-nil")
			} else if entry.Level != tc.expectedLevel {
				t.Errorf("bb.entry.Level = %s, want: %s", bb.entry.Level, tc.expectedLevel)
			} else if entry.Message != expectedMessage {
				t.Errorf("bb.entry.Message = %s, want: %s", bb.entry.Message, expectedMessage)
			}
		})
	}
}

func TestFormat(t *testing.T) {
	tl := newTestLogger()
	tl.SetLevel(DebugLevel)
	tl.SetQueueRetryFrequency(time.Millisecond)

	testFormat := "%s: %d"
	testArguments := []any{"foobar", 33}
	expectedMessage := "foobar: 33"

	tests := []struct {
		desc          string
		fc            func(format string, args ...any)
		expectedLevel Level
	}{
		{
			desc:          "debug",
			fc:            tl.Debugf,
			expectedLevel: DebugLevel,
		},
		{
			desc:          "info",
			fc:            tl.Infof,
			expectedLevel: InfoLevel,
		},
		{
			desc:          "warning",
			fc:            tl.Warnf,
			expectedLevel: WarningLevel,
		},
		{
			desc:          "error",
			fc:            tl.Errorf,
			expectedLevel: ErrorLevel,
		},
		{
			desc:          "fatal",
			fc:            tl.Fatalf,
			expectedLevel: FatalLevel,
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			bb := newBypassBackend("bypass-format", 0)
			tl.RegisterBackend(context.Background(), bb)
			t.Cleanup(func() { tl.UnregisterBackend(bb) })

			tc.fc(testFormat, testArguments...)
			entry := bb.fetchEntry()

			if entry == nil {
				t.Error("bb.entry = nil, want: non-nil")
			} else if entry.Level != tc.expectedLevel {
				t.Errorf("bb.entry.Level = %s, want: %s", bb.entry.Level, tc.expectedLevel)
			} else if entry.Message != expectedMessage {
				t.Errorf("bb.entry.Message = %s, want: %s", bb.entry.Message, expectedMessage)
			}
		})
	}
}

func TestFormatHierarchy(t *testing.T) {
	tl := newTestLogger()
	tl.SetLevel(DebugLevel)
	tl.SetQueueRetryFrequency(time.Millisecond)

	be := newBypassBackend(defaultBypassBackendID, 0)
	tl.RegisterBackend(context.Background(), be)
	t.Cleanup(func() {
		tl.UnregisterBackend(be)
	})

	cfg := be.Config()

	cfg.SetFormat(DebugLevel, "[DEBUG] {{.Message}}")

	tl.Info("foobar")

	format := cfg.Format(DebugLevel)

	entry := be.fetchEntry()
	if entry == nil {
		t.Fatal("be.entry = nil, want: non-nil")
	}

	msg, err := entry.Format(format)

	if err != nil {
		t.Fatalf("should have succeeded, returned error: %+v", err)
	}

	if msg != "[DEBUG] foobar" {
		t.Fatalf("got: %s, expected: %s", msg, "[DEBUG] foobar")
	}

}

type enqueuedBackend struct {
	mu             sync.RWMutex
	entries        []string
	defaultRetries int
	retries        int
	config         Config
}

func newEnqueuedBackend(queueSize int, defaultRetries int) *enqueuedBackend {
	return &enqueuedBackend{
		defaultRetries: defaultRetries,
		retries:        defaultRetries,
		config:         newBackendConfig(queueSize),
	}
}

func (eb *enqueuedBackend) ID() string {
	return "test-enqueued-backend"
}

func (eb *enqueuedBackend) fetchEntries() []string {
	eb.mu.RLock()
	defer eb.mu.RUnlock()
	return eb.entries
}

func (eb *enqueuedBackend) Log(entry *LogEntry) error {
	eb.mu.Lock()
	defer eb.mu.Unlock()
	if eb.retries == 0 {
		eb.entries = append(eb.entries, entry.Message)
		eb.retries = eb.defaultRetries
		return nil
	}

	eb.retries--
	return fmt.Errorf("enqueuedBackend error")
}

func (eb *enqueuedBackend) Config() Config {
	return eb.config
}

func (eb *enqueuedBackend) Shutdown(context.Context) error {
	return nil
}

func TestEnqueued(t *testing.T) {
	tests := []struct {
		desc    string
		message string
	}{
		{
			desc:    "enqueued_foobar",
			message: "foobar",
		},
		{
			desc:    "enqueued_foo-bar",
			message: "foo-bar",
		},
		{
			desc:    "enqueued_foo_bar",
			message: "foo bar",
		},
		{
			desc:    "enqueued_foo",
			message: "foo",
		},
		{
			desc:    "enqueued_bar",
			message: "bar",
		},
	}

	tl := newTestLogger()
	tl.SetQueueRetryFrequency(time.Millisecond)
	eb := newEnqueuedBackend(len(tests), 2)
	tl.RegisterBackend(context.Background(), eb)

	t.Cleanup(func() { tl.UnregisterBackend(eb) })

	for _, tc := range tests {
		tl.Error(tc.message)
	}

	time.Sleep(time.Second)
	entries := eb.fetchEntries()

	if len(entries) != len(tests) {
		t.Errorf("len(eb.entries) = %d, want: %d", len(eb.entries), len(tests))
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			entries := eb.fetchEntries()
			if !slices.Contains(entries, tc.message) {
				t.Errorf("log entry not found: %s", tc.message)
			}
		})
	}
}

func TestInvalidLogFormat(t *testing.T) {
	entry := newEntry(ErrorLevel, "", "foobar")
	_, err := entry.Format("{{.InvalidField}}")
	if err == nil {
		t.Fatal("should have returned error, succeeded instead")
	}
}

func TestValidLogFormat(t *testing.T) {
	entry := newEntry(ErrorLevel, "", "foobar")
	_, err := entry.Format("{{.Message}}")
	if err != nil {
		t.Fatalf("should have succeeded, returned error: %+v", err)
	}
}

func TestNoOpVerbosityFormat(t *testing.T) {
	tl := newTestLogger()
	bb := newBypassBackend(defaultBypassBackendID, 0)
	tl.SetQueueRetryFrequency(time.Millisecond)
	tl.RegisterBackend(context.Background(), bb)
	t.Cleanup(func() { tl.UnregisterBackend(bb) })

	tl.DebugfV(tl.V(1), "foo: %s", "bar")
	if bb.entry != nil {
		t.Errorf("bb.entry = %+v, want: nil", bb.entry)
	}

	tl.InfofV(tl.V(1), "foo: %s", "bar")
	if bb.entry != nil {
		t.Errorf("bb.entry = %+v, want: nil", bb.entry)
	}

	tl.WarnfV(tl.V(1), "foo: %s", "bar")
	if bb.entry != nil {
		t.Errorf("bb.entry = %+v, want: nil", bb.entry)
	}
}

func TestNoOpVerbosityNoFormat(t *testing.T) {
	tl := newTestLogger()
	bb := newBypassBackend(defaultBypassBackendID, 0)
	tl.SetQueueRetryFrequency(time.Millisecond)
	tl.RegisterBackend(context.Background(), bb)
	t.Cleanup(func() { tl.UnregisterBackend(bb) })

	tl.DebugV(tl.V(1), "foobar")
	if bb.entry != nil {
		t.Errorf("bb.entry = %+v, want: nil", bb.entry)
	}

	tl.InfoV(tl.V(1), "foobar")
	if bb.entry != nil {
		t.Errorf("bb.entry = %+v, want: nil", bb.entry)
	}

	tl.WarnV(tl.V(1), "foobar")
	if bb.entry != nil {
		t.Errorf("bb.entry = %+v, want: nil", bb.entry)
	}
}

func TestVerbosityNoFormat(t *testing.T) {
	tl := newTestLogger()
	tl.SetMinVerbosity(2)
	tl.SetLevel(DebugLevel)
	tl.SetQueueRetryFrequency(time.Millisecond)

	bb := newBypassBackend(defaultBypassBackendID, 1)
	tl.RegisterBackend(context.Background(), bb)
	t.Cleanup(func() { tl.UnregisterBackend(bb) })

	tl.DebugV(tl.V(1), "foobar")
	if bb.fetchEntry() == nil {
		t.Error("bb.entry = nil, want: non-nil")
	}
	bb.entry = nil

	tl.InfoV(tl.V(1), "foobar")
	if bb.fetchEntry() == nil {
		t.Error("bb.entry = nil, want: non-nil")
	}
	bb.entry = nil

	tl.WarnV(tl.V(1), "foobar")
	if bb.fetchEntry() == nil {
		t.Error("bb.entry = nil, want: non-nil")
	}
	bb.entry = nil
}

func TestVerbosityFormat(t *testing.T) {
	tl := newTestLogger()
	tl.SetMinVerbosity(2)
	tl.SetLevel(DebugLevel)
	tl.SetQueueRetryFrequency(time.Millisecond)

	bb := newBypassBackend(defaultBypassBackendID, 1)
	tl.RegisterBackend(context.Background(), bb)
	t.Cleanup(func() { tl.UnregisterBackend(bb) })

	tl.DebugfV(tl.V(1), "foo: %s", "bar")
	if bb.fetchEntry() == nil {
		t.Error("bb.entry = nil, want: non-nil")
	}
	bb.entry = nil

	tl.InfofV(tl.V(1), "foo: %s", "bar")
	if bb.fetchEntry() == nil {
		t.Error("bb.entry = nil, want: non-nil")
	}
	bb.entry = nil

	tl.WarnfV(tl.V(1), "foo: %s", "bar")
	if bb.fetchEntry() == nil {
		t.Error("bb.entry = nil, want: non-nil")
	}
	bb.entry = nil
}

func TestSetMinVerbosity(t *testing.T) {
	defaultLogger = newTestLogger()
	defaultVerbosity := defaultLogger.verbosity
	defaultLogger.SetQueueRetryFrequency(time.Millisecond)
	t.Cleanup(func() { defaultLogger.verbosity = defaultVerbosity })

	SetMinVerbosity(100)

	if defaultLogger.verbosity != 100 {
		t.Errorf("verbosityFlag = %d, want: %d", defaultLogger.verbosity, 100)
	}
}

func TestGetMinVerbosity(t *testing.T) {
	defaultLogger = newTestLogger()
	if MinVerbosity() != defaultLogger.verbosity {
		t.Errorf("MinVerbosity() = %d, want: 0", MinVerbosity())
	}
}

func TestSetQueueRetryFrequency(t *testing.T) {
	defaultLogger = newTestLogger()
	retryFrequency := time.Second * 100
	defaultLogger.SetQueueRetryFrequency(time.Millisecond)
	bb := newBypassBackend(defaultBypassBackendID, 0)
	RegisterBackend(context.Background(), bb)

	oldRetryFrequency := QueueRetryFrequency()
	t.Cleanup(func() {
		SetQueueRetryFrequency(oldRetryFrequency)
		UnregisterBackend(bb)
	})

	SetQueueRetryFrequency(retryFrequency)

	if val := QueueRetryFrequency(); val != retryFrequency {
		t.Errorf("QueueRetryFreuency() = %s, want: %s", QueueRetryFrequency(), retryFrequency)
	}
}

func TestBackendConfigFormat(t *testing.T) {
	config := newBackendConfig(0)

	debugFormat := "[{{.Level}}]: ({{.File}}:{{.Line}}) {{.Message}}"
	config.SetFormat(DebugLevel, debugFormat)

	format := config.Format(DebugLevel)
	if format != debugFormat {
		t.Errorf("Format(%s) = %s, want: %s", DebugLevel, format, debugFormat)
	}

	format = config.Format(InfoLevel)
	if format != debugFormat {
		t.Errorf("format = %s, want: %s", format, debugFormat)
	}

	infoFormat := "[{{.Level}}]: {{.Message}}"
	config.SetFormat(InfoLevel, infoFormat)

	format = config.Format(InfoLevel)
	if format != infoFormat {
		t.Errorf("format = %s, want: %s", format, infoFormat)
	}
}

func TestLevelString(t *testing.T) {
	for _, curr := range allLevels {
		if curr.tag != curr.String() {
			t.Errorf("curr.tag = %s, want: %s", curr.tag, curr.String())
		}
	}
}

type flushBackend struct {
	shouldFail bool
	flushed    bool
	config     Config
}

func newFlushBackend(queueSize int, shouldFail bool) *flushBackend {
	return &flushBackend{
		flushed:    false,
		config:     newBackendConfig(queueSize),
		shouldFail: shouldFail,
	}
}

func (bl *flushBackend) ID() string {
	return "test-flush-backend"
}

func (bl *flushBackend) Log(entry *LogEntry) error {
	return nil
}

func (bl *flushBackend) Config() Config {
	return bl.config
}

func (bl *flushBackend) Shutdown(context.Context) error {
	if bl.shouldFail {
		return fmt.Errorf("flushBackend error")
	}
	bl.flushed = true
	return nil
}

func TestFlushSuccess(t *testing.T) {
	tl := newTestLogger()
	tl.SetQueueRetryFrequency(time.Millisecond)
	bb := newFlushBackend(1, false)
	tl.RegisterBackend(context.Background(), bb)
	t.Cleanup(func() { tl.UnregisterBackend(bb) })

	tl.Shutdown(time.Millisecond)

	if !bb.flushed {
		t.Errorf("bb.flushed = false, want: true")
	}
}

func TestFlushFailure(t *testing.T) {
	tl := newTestLogger()
	tl.SetQueueRetryFrequency(time.Millisecond)
	bb := newFlushBackend( /* queueSize= */ 1 /* shouldFail= */, true)
	tl.RegisterBackend(context.Background(), bb)
	t.Cleanup(func() { tl.UnregisterBackend(bb) })

	tl.Shutdown(time.Millisecond)

	if bb.flushed {
		t.Errorf("bb.flushed = true, want: false")
	}
}

// slowBackend is a test backend with slow Log calls: each one takes logDelay
// and, if release isn't nil, first waits until release is closed. It records
// the calls it gets so that tests can check what was written before Shutdown
// returned.
type slowBackend struct {
	id       string
	config   Config
	logDelay time.Duration
	release  chan struct{}

	mu sync.Mutex
	// failures is the number of Log calls that fail before Log succeeds.
	failures int
	// calls lists the Log calls that returned and the Shutdown calls, in the
	// order they happened.
	calls []string
	// shutdownErr is ctx.Err() as seen by the last Shutdown call.
	shutdownErr error
}

func (sb *slowBackend) ID() string {
	return sb.id
}

func (sb *slowBackend) Log(entry *LogEntry) error {
	if sb.release != nil {
		<-sb.release
	}
	time.Sleep(sb.logDelay)

	sb.mu.Lock()
	defer sb.mu.Unlock()
	if sb.failures > 0 {
		sb.failures--
		sb.calls = append(sb.calls, fmt.Sprintf("Log(%s) failed", entry.Message))
		return errors.New("slowBackend error")
	}
	sb.calls = append(sb.calls, fmt.Sprintf("Log(%s)", entry.Message))
	return nil
}

func (sb *slowBackend) Config() Config {
	return sb.config
}

func (sb *slowBackend) Shutdown(ctx context.Context) error {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	sb.calls = append(sb.calls, "Shutdown")
	sb.shutdownErr = ctx.Err()
	return nil
}

// recorded returns the calls the backend got so far.
func (sb *slowBackend) recorded() []string {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return slices.Clone(sb.calls)
}

// lastShutdownErr returns ctx.Err() as seen by the backend's last Shutdown
// call.
func (sb *slowBackend) lastShutdownErr() error {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.shutdownErr
}

func TestShutdownWritesInFlightEntries(t *testing.T) {
	tests := []struct {
		name      string
		queueSize int
		failures  int
		messages  []string
		wantCalls []string
	}{
		{
			name:      "slow_log",
			messages:  []string{"first", "last"},
			wantCalls: []string{"Log(first)", "Log(last)", "Shutdown"},
		},
		{
			// The failed entry goes to the retry queue, which Shutdown flushes.
			name:      "failed_log_retried",
			queueSize: 1,
			failures:  1,
			messages:  []string{"last"},
			wantCalls: []string{"Log(last) failed", "Log(last)", "Shutdown"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tl := newTestLogger()
			tl.SetLevel(InfoLevel)
			sb := &slowBackend{
				id:       "test-slow-backend",
				config:   newBackendConfig(tc.queueSize),
				logDelay: 50 * time.Millisecond,
				failures: tc.failures,
			}
			tl.RegisterBackend(t.Context(), sb)
			// Info returns once the backend has received the entry, before the
			// backend writes it.
			for _, msg := range tc.messages {
				tl.Info(msg)
			}

			const timeout = 5 * time.Second
			start := time.Now()
			tl.Shutdown(timeout)
			elapsed := time.Since(start)

			if calls := sb.recorded(); !slices.Equal(calls, tc.wantCalls) {
				t.Errorf("Shutdown(%v) returned with backend calls %q, want %q", timeout, calls, tc.wantCalls)
			}
			// Shutdown should return once the entries are written, not when the
			// timeout expires. The bound is generous to avoid flakes.
			if elapsed >= timeout/2 {
				t.Errorf("Shutdown(%v) took %v, want less than %v", timeout, elapsed, timeout/2)
			}
		})
	}
}

func TestShutdownWithStuckBackends(t *testing.T) {
	tl := newTestLogger()
	tl.SetLevel(InfoLevel)
	// If Shutdown handled the backends one at a time, a healthy backend handled
	// after a stuck one would get an expired context. Shutdown visits backends
	// in map order, which for a small map is currently a rotation of insertion
	// order (the spec doesn't promise this), so registering healthy and stuck
	// backends alternately puts a healthy backend after a stuck one every time.
	var healthy, stuck []*slowBackend
	for i := range 2 {
		h := &slowBackend{
			id:       fmt.Sprintf("test-healthy-backend-%d", i),
			config:   newBackendConfig(0),
			logDelay: 50 * time.Millisecond,
		}
		s := &slowBackend{
			id:      fmt.Sprintf("test-stuck-backend-%d", i),
			config:  newBackendConfig(0),
			release: make(chan struct{}),
		}
		t.Cleanup(func() { close(s.release) })
		tl.RegisterBackend(t.Context(), h)
		tl.RegisterBackend(t.Context(), s)
		healthy = append(healthy, h)
		stuck = append(stuck, s)
	}
	// Log a single entry: the stuck backends can't receive a second one.
	tl.Info("last")

	const timeout = 300 * time.Millisecond
	done := make(chan struct{})
	go func() {
		defer close(done)
		tl.Shutdown(timeout)
	}()
	// The bound is generous to avoid flakes.
	select {
	case <-done:
	case <-time.After(10 * timeout):
		t.Fatalf("Shutdown(%v) with stuck backends didn't return within %v", timeout, 10*timeout)
	}

	for _, h := range healthy {
		if calls, want := h.recorded(), []string{"Log(last)", "Shutdown"}; !slices.Equal(calls, want) {
			t.Errorf("Shutdown(%v) returned with %s calls %q, want %q", timeout, h.id, calls, want)
		}
		if err := h.lastShutdownErr(); err != nil {
			t.Errorf("Shutdown(%v) called %s Shutdown with ctx.Err() = %v, want nil", timeout, h.id, err)
		}
	}
	for _, s := range stuck {
		if calls, want := s.recorded(), []string{"Shutdown"}; !slices.Equal(calls, want) {
			t.Errorf("Shutdown(%v) returned with %s calls %q, want %q", timeout, s.id, calls, want)
		}
		if err := s.lastShutdownErr(); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Shutdown(%v) called %s Shutdown with ctx.Err() = %v, want %v", timeout, s.id, err, context.DeadlineExceeded)
		}
	}
}

func TestShutdownWithExpiredTimeout(t *testing.T) {
	tests := []struct {
		name    string
		timeout time.Duration
	}{
		{name: "zero", timeout: 0},
		{name: "negative", timeout: -time.Second},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tl := newTestLogger()
			tl.SetLevel(InfoLevel)
			sb := &slowBackend{
				id:      "test-stuck-backend",
				config:  newBackendConfig(0),
				release: make(chan struct{}),
			}
			t.Cleanup(func() { close(sb.release) })
			tl.RegisterBackend(t.Context(), sb)
			tl.Info("in-flight")

			tl.Shutdown(tc.timeout)

			if ids := tl.RegisteredBackendIDs(); len(ids) != 0 {
				t.Errorf("Shutdown(%v) left backends %q registered, want none", tc.timeout, ids)
			}
			if calls := sb.recorded(); len(calls) != 0 {
				t.Errorf("Shutdown(%v) returned with backend calls %q, want none", tc.timeout, calls)
			}
		})
	}
}

func TestShutdownWithTinyTimeoutCallsBackendShutdown(t *testing.T) {
	tl := newTestLogger()
	sb := &slowBackend{id: "test-slow-backend", config: newBackendConfig(0)}
	tl.RegisterBackend(t.Context(), sb)

	// The timeout runs out before Shutdown reaches the backend, which must still
	// get its Shutdown call, with an expired context.
	tl.Shutdown(time.Nanosecond)

	if calls, want := sb.recorded(), []string{"Shutdown"}; !slices.Equal(calls, want) {
		t.Errorf("Shutdown(1ns) returned with backend calls %q, want %q", calls, want)
	}
	if err := sb.lastShutdownErr(); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown(1ns) called the backend's Shutdown with ctx.Err() = %v, want %v", err, context.DeadlineExceeded)
	}
}

func TestFatalWritesEntryBeforeExit(t *testing.T) {
	sb := &slowBackend{
		id:       "test-slow-backend",
		config:   newBackendConfig(0),
		logDelay: 50 * time.Millisecond,
	}
	var callsAtExit []string
	tl := newLogger(func() { callsAtExit = sb.recorded() })
	// Fatal uses the retry frequency as its Shutdown timeout.
	tl.SetQueueRetryFrequency(5 * time.Second)
	tl.RegisterBackend(t.Context(), sb)

	tl.Fatal("last")

	if want := []string{"Log(last)", "Shutdown"}; !slices.Equal(callsAtExit, want) {
		t.Errorf("Fatal(%q) exited with backend calls %q, want %q", "last", callsAtExit, want)
	}
}

// hungRetryBackend fails its first Log call, so the logger queues the entry for
// a retry, and blocks that retry until release is closed.
type hungRetryBackend struct {
	config Config
	// retrying is closed when the retry starts. The logger holds the backend's
	// retry queue lock until the retry returns.
	retrying chan struct{}
	release  chan struct{}

	mu            sync.Mutex
	logCalls      int
	shutdownCalls int
	shutdownErr   error
}

func (hb *hungRetryBackend) ID() string {
	return "test-hung-retry-backend"
}

func (hb *hungRetryBackend) Log(entry *LogEntry) error {
	hb.mu.Lock()
	hb.logCalls++
	call := hb.logCalls
	hb.mu.Unlock()
	switch call {
	case 1:
		return errors.New("hungRetryBackend error")
	case 2:
		close(hb.retrying)
		<-hb.release
	}
	return nil
}

func (hb *hungRetryBackend) Config() Config {
	return hb.config
}

func (hb *hungRetryBackend) Shutdown(ctx context.Context) error {
	hb.mu.Lock()
	defer hb.mu.Unlock()
	hb.shutdownCalls++
	hb.shutdownErr = ctx.Err()
	return nil
}

// shutdownCallsAndErr returns how many times Shutdown was called and ctx.Err()
// as seen by the last call.
func (hb *hungRetryBackend) shutdownCallsAndErr() (int, error) {
	hb.mu.Lock()
	defer hb.mu.Unlock()
	return hb.shutdownCalls, hb.shutdownErr
}

func TestShutdownWithHungRetry(t *testing.T) {
	tests := []struct {
		name string
		// secondEntry logs another entry while the retry hangs, so the logger
		// blocks on the retry queue lock while handling it.
		secondEntry bool
	}{
		{name: "idle"},
		{name: "blocked_queuing", secondEntry: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tl := newTestLogger()
			tl.SetLevel(InfoLevel)
			hb := &hungRetryBackend{
				config:   newBackendConfig(10),
				retrying: make(chan struct{}),
				release:  make(chan struct{}),
			}
			t.Cleanup(func() { close(hb.release) })
			tl.RegisterBackend(t.Context(), hb)

			tl.Info("first")
			<-hb.retrying
			if tc.secondEntry {
				tl.Info("second")
			}

			const timeout = 300 * time.Millisecond
			done := make(chan struct{})
			go func() {
				defer close(done)
				tl.Shutdown(timeout)
			}()
			// The bound is generous to avoid flakes.
			select {
			case <-done:
			case <-time.After(10 * timeout):
				t.Fatalf("Shutdown(%v) with a hung retry didn't return within %v", timeout, 10*timeout)
			}
			if calls, err := hb.shutdownCallsAndErr(); calls != 1 || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Shutdown(%v) called the backend's Shutdown %d times, last with ctx.Err() = %v; want 1 call with %v", timeout, calls, err, context.DeadlineExceeded)
			}
		})
	}
}

func TestParseLevelSuccess(t *testing.T) {
	tests := []struct {
		name     string
		intVal   int
		expected *Level
	}{
		{"validLevel=Error", 1, &ErrorLevel},
		{"validLevel=Warning", 2, &WarningLevel},
		{"validLevel=Info", 3, &InfoLevel},
		{"validLevel=Debug", 4, &DebugLevel},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := ParseLevel(tc.intVal)
			if err != nil {
				t.Errorf("ParseLevel(%d) = %+v, want: nil", tc.intVal, err)
			}

			if parsed.level != tc.expected.level && parsed.tag != tc.expected.tag {
				t.Errorf("ParseLevel(%d) = %+v, want: %+v", tc.intVal, parsed, tc.expected)
			}
		})
	}
}

func TestParseLevelFailure(t *testing.T) {
	tests := []struct {
		name   string
		intVal int
	}{
		{"invalidLevel=0", 0},
		{"invalidLevel=5", 5},
		{"invalidLevel=6", 6},
		{"invalidLevel=7", 7},
		{"invalidLevel=8", 8},
		{"invalidLevel=9", 9},
		{"invalidLevel=10", 10},
	}
	for _, curr := range tests {
		t.Run(curr.name, func(t *testing.T) {
			parsed, err := ParseLevel(curr.intVal)
			if err == nil {
				t.Errorf("ParseLevel(%d) = (%+v, nil), want: (nil, nil)", curr.intVal, parsed)
			}
		})
	}
}

func TestValidLevels(t *testing.T) {
	expected := "ERROR(1), WARNING(2), INFO(3), DEBUG(4)"
	res := ValidLevels()
	if res != expected {
		t.Errorf("ValidLevels() = %s, want: %s", res, expected)
	}
}

func TestPrefix(t *testing.T) {
	bb := newBypassBackend("test-prefix", 0)
	RegisterBackend(context.Background(), bb)

	oldRetryFrequency := QueueRetryFrequency()
	oldExitFunc := defaultLogger.exitFunc

	defer t.Cleanup(func() {
		SetQueueRetryFrequency(oldRetryFrequency)
		SetPrefix("")
		defaultLogger.exitFunc = oldExitFunc
		UnregisterBackend(bb)
	})

	prefix := "application_name"
	SetPrefix(prefix)
	SetQueueRetryFrequency(time.Millisecond)
	defaultLogger.exitFunc = func() {}

	tests := []struct {
		name string
		logF func(format string, args ...any)
		log  func(args ...any)
	}{
		{"error_log", Errorf, Error},
		{"warning_log", Warnf, Warn},
		{"info_log", Infof, Info},
		{"debug_log", Debugf, Debug},
		{"fatal_log", Fatalf, Fatal},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.logF("test prefix message, with prefix: %s", prefix)
			entry := bb.fetchEntry()
			if entry == nil {
				t.Fatalf("bb.entry = nil, want: non-nil")
			}

			if entry.Prefix != prefix {
				t.Errorf("bb.entry.Prefix = %s, want: %s", entry.Prefix, prefix)
			}

			tc.log("test prefix message")
			entry = bb.fetchEntry()
			if entry == nil {
				t.Fatalf("bb.entry = nil, want: non-nil")
			}

			if entry.Prefix != prefix {
				t.Errorf("bb.entry.Prefix = %s, want: %s", entry.Prefix, prefix)
			}
		})
	}
}

func TestVerbositySuccess(t *testing.T) {
	bb := newBypassBackend("test-verbosity", 0)
	RegisterBackend(context.Background(), bb)
	currLevel := CurrentLevel()

	oldRetryFrequency := QueueRetryFrequency()
	defer t.Cleanup(func() {
		SetLevel(currLevel)
		SetQueueRetryFrequency(oldRetryFrequency)
		UnregisterBackend(bb)
	})

	SetLevel(DebugLevel)
	SetQueueRetryFrequency(time.Millisecond)
	SetMinVerbosity(1)

	V(1).Error("verbosity = 1, error()")
	entry := bb.fetchEntry()
	if entry == nil {
		t.Errorf("entry = nil, want: non-nil")
	}

	V(1).Errorf("verbosity = 1, %s", "errorf()")
	entry = bb.fetchEntry()
	if entry == nil {
		t.Errorf("entry = nil, want: non-nil")
	}

	V(1).Info("verbosity = 1, info()")
	entry = bb.fetchEntry()
	if entry == nil {
		t.Errorf("entry = nil, want: non-nil")
	}

	V(1).Infof("verbosity = 1, %s", "infof()")
	entry = bb.fetchEntry()
	if entry == nil {
		t.Errorf("entry = nil, want: non-nil")
	}

	V(1).Warn("verbosity = 1, warn()")
	entry = bb.fetchEntry()
	if entry == nil {
		t.Errorf("entry = nil, want: non-nil")
	}

	V(1).Warnf("verbosity = 1, %s", "warnf()")
	entry = bb.fetchEntry()
	if entry == nil {
		t.Errorf("entry = nil, want: non-nil")
	}

	V(1).Debug("verbosity = 1, debug()")
	entry = bb.fetchEntry()
	if entry == nil {
		t.Errorf("entry = nil, want: non-nil")
	}

	V(1).Debugf("verbosity = 1, %s", "debugf()")
	entry = bb.fetchEntry()
	if entry == nil {
		t.Errorf("entry = nil, want: non-nil")
	}
}

func TestVerbosityFailure(t *testing.T) {
	bb := newBypassBackend("test-verbosity", 0)
	RegisterBackend(context.Background(), bb)
	currLevel := CurrentLevel()

	oldRetryFrequency := QueueRetryFrequency()
	defer t.Cleanup(func() {
		SetLevel(currLevel)
		SetQueueRetryFrequency(oldRetryFrequency)
		UnregisterBackend(bb)
	})

	SetLevel(DebugLevel)
	SetQueueRetryFrequency(time.Millisecond)
	SetMinVerbosity(0)

	V(1).Error("verbosity = 1, error()")
	entry := bb.fetchEntry()
	if entry != nil {
		t.Errorf("entry = non-nil, want: nil")
	}

	V(1).Errorf("verbosity = 1, %s", "errorf()")
	entry = bb.fetchEntry()
	if entry != nil {
		t.Errorf("entry = non-nil, want: nil")
	}

	V(1).Info("verbosity = 1, info()")
	entry = bb.fetchEntry()
	if entry != nil {
		t.Errorf("entry = non-nil, want: nil")
	}

	V(1).Infof("verbosity = 1, %s", "infoff()")
	entry = bb.fetchEntry()
	if entry != nil {
		t.Errorf("entry = non-nil, want: nil")
	}

	V(1).Warn("verbosity = 1, warn()")
	entry = bb.fetchEntry()
	if entry != nil {
		t.Errorf("entry = non-nil, want: nil")
	}

	V(1).Warnf("verbosity = 1, %s", "warnf()")
	entry = bb.fetchEntry()
	if entry != nil {
		t.Errorf("entry = non-nil, want: nil")
	}

	V(1).Debug("verbosity = 1, debug()")
	entry = bb.fetchEntry()
	if entry != nil {
		t.Errorf("entry = non-nil, want: nil")
	}

	V(1).Debugf("verbosity = 1, %s", "debugf()")
	entry = bb.fetchEntry()
	if entry != nil {
		t.Errorf("entry = non-nil, want: nil")
	}
}

func TestInvalidFormat(t *testing.T) {
	entry := newEntry(ErrorLevel, "", "foobar")

	_, err := entry.Format("{{.InvalidField")
	if err == nil {
		t.Fatal("entry.Format() = nil, want: error")
	}

	_, err = entry.Format("{{.InvalidField}}")
	if err == nil {
		t.Fatal("entry.Format() = nil, want: error")
	}
}

func TestFallbackFormat(t *testing.T) {
	cfg := newBackendConfig(10)
	msgFormat := cfg.Format(InfoLevel)
	if msgFormat != fallbackFormat {
		t.Fatalf("cfg.Format(%s) = %s, want: %s", InfoLevel, msgFormat, fallbackFormat)
	}
}

func TestSetBackendQueueSize(t *testing.T) {
	bb := newBypassBackend("test-queue-size", 0)
	currQueueSize := bb.Config().QueueSize()
	want := currQueueSize + 10
	bb.Config().SetQueueSize(want)
	if bb.Config().QueueSize() != want {
		t.Errorf("bb.Config().QueueSize() = %d, want: %d", bb.Config().QueueSize(), want)
	}
}
