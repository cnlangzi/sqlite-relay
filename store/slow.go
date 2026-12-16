package store

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/conn"
)

// The defaults and the limits of the log of the slow statements.
const (
	// defaultSlowThreshold is the time a statement has to take to be
	// logged, when the caller does not set one.
	defaultSlowThreshold = 100 * time.Millisecond
	// slowQueueSize is the number of events the queue of the log holds.
	slowQueueSize = 1024
	// slowSQLLimit is the number of bytes of the SQL a line holds.
	slowSQLLimit = 1024
	// slowTimeFormat is the format of the timestamp of a line.
	slowTimeFormat = "2006-01-02T15:04:05.000Z07:00"
)

// slowLog is the log of the slow statements of the business.
//
// The business path times the statement and hands the event to the queue.
// The goroutine of the log truncates the SQL, formats the line and writes
// it. The business never waits for the writer of the log.
type slowLog struct {
	// mu guards the queue and the state of the log.
	mu sync.Mutex
	// threshold is the time a statement has to take to be logged.
	threshold time.Duration
	// writer is where the lines go.
	writer io.Writer
	// events is the queue of the events.
	events chan conn.SlowEvent
	// dropped counts the events the queue did not take.
	dropped atomic.Uint64
	// count counts the events that took longer than the threshold.
	count atomic.Uint64
	// max is the time the slowest event took since the statistics were read
	// the last time, in nanoseconds.
	max atomic.Int64
	// reported is the number of the events the log told about.
	reported uint64
	// stop is closed when the log has to drain.
	stop chan struct{}
	// done is closed when the goroutine of the log ended.
	done chan struct{}
	// closed reports whether the log stopped taking events.
	closed bool
}

// newSlowLog starts the log of the slow statements.
//
// A threshold that is not greater than zero is the default one. A writer
// that is nil writes to the standard error.
func newSlowLog(threshold time.Duration, w io.Writer) *slowLog {
	if threshold <= 0 {
		threshold = defaultSlowThreshold
	}
	if w == nil {
		w = os.Stderr
	}
	l := &slowLog{
		threshold: threshold,
		writer:    w,
		events:    make(chan conn.SlowEvent, slowQueueSize),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	go l.run()
	return l
}

// observe is the observer of the connections of the store.
//
// It runs on the path of the business: it takes the event into the queue
// without waiting for room and it drops the events the queue cannot hold.
//
// The threshold is fixed when the log starts, so a statement that is fast
// enough reads no lock at all.
func (l *slowLog) observe(ev conn.SlowEvent) {
	if ev.Duration < l.threshold {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.count.Add(1)
	l.observeMax(ev.Duration)
	select {
	case l.events <- ev:
	default:
		l.dropped.Add(1)
	}
}

// observeMax keeps the time of the slowest statement.
//
// The caller holds the lock of the log, so the counter is moved under it.
// The snapshot of the counters reads it without a lock.
func (l *slowLog) observeMax(d time.Duration) {
	if n := int64(d); n > l.max.Load() {
		l.max.Store(n)
	}
}

// takeMax returns the time the slowest statement took and forgets it.
//
// The maximum belongs to the window of the statistics: the statements that
// took longer than the threshold before the window do not pin it.
func (l *slowLog) takeMax() time.Duration {
	if l == nil {
		return 0
	}
	return time.Duration(l.max.Swap(0))
}

// slowStats returns the counters of the log of the slow statements.
//
// The count and the number of the dropped statements are counters of the
// whole life of the log. The maximum is the one of the window: it is taken
// out of the log when the statistics are read.
//
// A store without the log holds no counters: the snapshot of the slow
// statements is the zero value.
func (l *slowLog) slowStats(max time.Duration) SlowStats {
	if l == nil {
		return SlowStats{}
	}
	return SlowStats{
		Count:   l.count.Load(),
		Dropped: l.dropped.Load(),
		Max:     max,
	}
}

// run is the goroutine of the log.
//
// It writes the events of the queue one line at a time. Only this goroutine
// writes, so that the lines do not interleave.
func (l *slowLog) run() {
	defer close(l.done)
	for {
		select {
		case ev := <-l.events:
			l.write(ev)
			l.reportDropped()
		case <-l.stop:
			l.drain()
			l.reportDropped()
			return
		}
	}
}

// drain writes the events that are in the queue.
func (l *slowLog) drain() {
	for {
		select {
		case ev := <-l.events:
			l.write(ev)
		default:
			return
		}
	}
}

// write writes the line of an event.
//
// The SQL is truncated before it is quoted, so that a long statement does
// not fill the line.
func (l *slowLog) write(ev conn.SlowEvent) {
	var b bytes.Buffer
	b.WriteString(time.Now().Format(slowTimeFormat))
	b.WriteString(" sqlite-relay: slow statement: pool=")
	b.WriteString(ev.Pool)
	b.WriteString(" kind=")
	b.WriteString(ev.Kind)
	b.WriteString(" duration=")
	b.WriteString(ev.Duration.String())
	if ev.Err != nil {
		b.WriteString(" error=")
		b.WriteString(strconv.Quote(ev.Err.Error()))
	}
	b.WriteString(" sql=")
	b.WriteString(strconv.Quote(truncateSQL(ev.SQL)))
	b.WriteByte('\n')
	_, _ = l.writer.Write(b.Bytes())
}

// reportDropped writes the line that tells how many events were dropped.
//
// The count is the increase since the last report.
func (l *slowLog) reportDropped() {
	dropped := l.dropped.Load()
	if dropped == l.reported {
		return
	}
	delta := dropped - l.reported
	l.reported = dropped
	_, _ = fmt.Fprintf(l.writer, "sqlite-relay: slow statement log dropped %d events\n", delta)
}

// close stops the log.
//
// The events that are in the queue are written before the call returns.
func (l *slowLog) close() {
	l.mu.Lock()
	l.closed = true
	close(l.stop)
	l.mu.Unlock()
	<-l.done
}

// truncateSQL shortens a SQL that is too long.
func truncateSQL(sql string) string {
	if len(sql) <= slowSQLLimit {
		return sql
	}
	return sql[:slowSQLLimit] + "..."
}
