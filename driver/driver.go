// Package driver captures the committed changes of a SQLite database from its
// write-ahead log.
//
// A committed transaction is never lost: it is either in the spool of the
// consumer or it is already checkpointed into the database file. The space of
// the log is reused only after the consumer has acknowledged the frames.
//
// The driver owns every connection to the primary database inside the
// process. It installs a WAL hook on each of them, reads the committed
// transactions out of the WAL and hands them to the consumer as a stream of
// page level increments.
//
// The driver never writes to the primary database outside of the business
// transactions, it never waits for the consumer on the business path and it
// writes the frames of the log back only when no consumer holds them. A
// driver that does not trust its increments writes them back as well: the
// consumer needs a new baseline anyway.
//
// The frames of the log stay in the log until the consumer acknowledges them:
// close the driver when the consumer is gone for good, the space of the log
// is given back then.
package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/conn"
	"github.com/cnlangzi/sqlite-relay/internal/diskfree"
	"github.com/cnlangzi/sqlite-relay/internal/failure"
	"github.com/cnlangzi/sqlite-relay/internal/wal"
)

// The kinds of the failures of the driver.
//
// A failure belongs to the operation it happened in: the failure is over when
// an operation of the same kind worked once.
type driverKind int

const (
	// driverCheckpoint is the kind of the failures of the checkpoints.
	driverCheckpoint driverKind = iota
	// driverInvariant is the kind of the failures of the invariants of the
	// managed connections.
	driverInvariant
	// driverReclaim is the kind of the failures of the reclaims.
	driverReclaim
	// driverSnapshot is the kind of the failures of the snapshots.
	driverSnapshot
	// driverHook is the kind of the failures of the WAL hook.
	driverHook
)

// ErrSnapshotRequired reports that the increments of the primary database
// are not continuous any more.
//
// The consumer cannot close the gap with the increments of the log, it needs
// a new snapshot of the primary database as the baseline of the stream that
// follows it.
var ErrSnapshotRequired = errors.New("driver: a new snapshot is required")

// walBoundary is the number of frames the driver observed in a generation of
// the write-ahead log.
//
// The frames of a generation start over when SQLite resets the log: a count of
// one generation says nothing about the frames of another one. The boundary
// names the generation it belongs to.
type walBoundary struct {
	// salt1 and salt2 identify the generation the count belongs to.
	salt1 uint32
	salt2 uint32
	// frames is the number of frames the driver observed in the generation.
	frames uint64
}

// config holds the values of the options of a driver.
type config struct {
	// DSN is the mattn DSN of the primary database.
	DSN string
	// BusyTimeout is the busy timeout every managed connection runs with.
	BusyTimeout time.Duration
	// ScanInterval is the interval of the periodic scan that backs up the
	// commit notifications.
	ScanInterval time.Duration
	// ReclaimBytes is the size of the WAL above which the driver tries to
	// give the WAL space back to SQLite.
	ReclaimBytes int64
	// WALMaxBytes is the size of the WAL above which the driver gives
	// the WAL space back to SQLite. It waits for the capture position to be
	// acknowledged while a consumer holds the frames of the log.
	WALMaxBytes int64
	// ReclaimInterval is the shortest interval between two reclaim attempts.
	ReclaimInterval time.Duration
	// ReclaimTimeout bounds how long a reclaim waits for the capture
	// position to be acknowledged.
	ReclaimTimeout time.Duration
	// SnapshotRetries is the number of times a snapshot is retried before it
	// gives up.
	SnapshotRetries int
	// TruncateOnReclaim lets the reclaim shrink the WAL file.
	TruncateOnReclaim bool
	// EventBuffer is the size of the notification channel.
	EventBuffer int
	// ResumePosition is the capture position the driver continues from. It
	// is the position a snapshot returned.
	ResumePosition *Position
	// Quiescer stops and resumes the business connections.
	Quiescer Quiescer
	// SlowObserver watches the statements of the business connections.
	SlowObserver SlowObserver
}

// Defaults of the configuration.
const (
	defaultBusyTimeout     = 5 * time.Second
	defaultScanInterval    = time.Second
	defaultReclaimBytes    = 64 << 20
	defaultWALMaxBytes     = 512 << 20
	defaultReclaimInterval = 5 * time.Minute
	defaultReclaimTimeout  = 5 * time.Second
	defaultSnapshotRetries = 3
	defaultEventBuffer     = 64
	// defaultCheckpointBytes is the size of the live WAL above which a
	// commit of the writer asks the driver to write the acknowledged
	// frames back. It is the same order of magnitude as the 1000 pages of
	// the automatic checkpoint of SQLite.
	defaultCheckpointBytes = 4 << 20
	// defaultCheckpointWait is the time a write-path checkpoint waits for
	// the consumer to acknowledge the frames of the commit. The capture
	// delay of the driver is far below it.
	defaultCheckpointWait = 5 * time.Millisecond
)

// snapshotConns is the number of connections the driver keeps for the
// snapshots. Every snapshot holds the read mark of its boundary on a
// connection of its own.
const snapshotConns = 4

func (c config) withDefaults() config {
	if c.BusyTimeout <= 0 {
		c.BusyTimeout = defaultBusyTimeout
	}
	if c.ScanInterval <= 0 {
		c.ScanInterval = defaultScanInterval
	}
	if c.ReclaimBytes <= 0 {
		c.ReclaimBytes = defaultReclaimBytes
	}
	if c.WALMaxBytes <= 0 {
		c.WALMaxBytes = defaultWALMaxBytes
	}
	if c.ReclaimInterval <= 0 {
		c.ReclaimInterval = defaultReclaimInterval
	}
	if c.ReclaimTimeout <= 0 {
		c.ReclaimTimeout = defaultReclaimTimeout
	}
	if c.SnapshotRetries <= 0 {
		c.SnapshotRetries = defaultSnapshotRetries
	}
	if c.EventBuffer <= 0 {
		c.EventBuffer = defaultEventBuffer
	}
	return c
}

// Option sets a value of the configuration of a driver.
type Option func(*config)

// WithDSN sets the DSN of the primary database.
//
// It is a mattn DSN that points at a file on disk. A database that lives in
// memory has no WAL and cannot be captured.
func WithDSN(dsn string) Option {
	return func(c *config) {
		c.DSN = dsn
	}
}

// WithBusyTimeout sets the busy timeout every managed connection runs with.
func WithBusyTimeout(d time.Duration) Option {
	return func(c *config) {
		c.BusyTimeout = d
	}
}

// WithScanInterval sets the interval of the periodic scan that backs up the
// commit notifications.
func WithScanInterval(d time.Duration) Option {
	return func(c *config) {
		c.ScanInterval = d
	}
}

// WithReclaimBytes sets the size of the WAL above which the driver tries to
// give the WAL space back to SQLite.
func WithReclaimBytes(n int64) Option {
	return func(c *config) {
		c.ReclaimBytes = n
	}
}

// WithWALMaxBytes sets the size of the write-ahead log above which the
// driver gives the WAL space back to SQLite.
//
// The driver waits for the capture position to be acknowledged while a
// consumer holds the frames of the log: the frames the consumer did not take
// may not be written back. A driver that nobody consumes writes the whole log
// back.
//
// The limit counts the live frames of the log: the frames of the generation
// of the log that is alive. A value that is not greater than zero is the
// default of the driver: 512 megabytes.
func WithWALMaxBytes(n int64) Option {
	return func(c *config) {
		c.WALMaxBytes = n
	}
}

// WithReclaimInterval sets the shortest interval between two reclaim attempts.
func WithReclaimInterval(d time.Duration) Option {
	return func(c *config) {
		c.ReclaimInterval = d
	}
}

// WithReclaimTimeout bounds how long a reclaim waits for the capture position
// to be acknowledged.
func WithReclaimTimeout(d time.Duration) Option {
	return func(c *config) {
		c.ReclaimTimeout = d
	}
}

// WithSnapshotRetries sets the number of times a snapshot is retried before it
// gives up.
func WithSnapshotRetries(n int) Option {
	return func(c *config) {
		c.SnapshotRetries = n
	}
}

// WithTruncateOnReclaim lets the reclaim shrink the WAL file.
func WithTruncateOnReclaim(b bool) Option {
	return func(c *config) {
		c.TruncateOnReclaim = b
	}
}

// WithQuiescer sets the quiescer of the business connections.
//
// The abandon of the driver stops the reads for the time of its checkpoint.
// A nil quiescer leaves the reads alone.
func WithQuiescer(q Quiescer) Option {
	return func(c *config) {
		c.Quiescer = q
	}
}

// WithEventBuffer sets the size of the notification channel.
func WithEventBuffer(n int) Option {
	return func(c *config) {
		c.EventBuffer = n
	}
}

// WithSlowObserver sets the observer of the statements of the business
// connections.
//
// The observer is called when a statement of a business connection ends. The
// control connections of the driver are not watched: they are not the
// statements of the business.
func WithSlowObserver(o SlowObserver) Option {
	return func(c *config) {
		c.SlowObserver = o
	}
}

// WithResumePosition sets the capture position the driver continues from. It
// is the position a snapshot returned.
func WithResumePosition(pos Position) Option {
	return func(c *config) {
		c.ResumePosition = &pos
	}
}

// captureAttempts is the number of times a capture round is retried when the
// WAL moves while it is read.
const captureAttempts = 5

// Driver captures the committed changes of a SQLite database.
type Driver struct {
	cfg config

	ctlDB    *sql.DB
	pinDB    *sql.DB
	sealDB   *sql.DB
	snapDB   *sql.DB
	ctlConn  *sql.Conn
	pinConn  *sql.Conn
	sealConn *sql.Conn

	dbPath   string
	walPath  string
	pageSize int
	// diskFree and diskTotal are the bytes that are left on the volume of the
	// primary database and the size of that volume.
	diskFree  uint64
	diskTotal uint64

	events chan Notification

	// quiescer stops and resumes the business connections. It is nil when
	// the business does not have a gate.
	quiescer Quiescer
	// gate holds the statements of the business connections back.
	gate conn.Gate
	// business opens the connections of the business.
	business *conn.Connector
	// conns holds the connections the driver patrols.
	conns *conn.Registry

	// mu guards the state below.
	mu            sync.Mutex
	cursor        Position
	cursorSet     bool
	cursorSeq     uint32
	walBoundary   walBoundary
	startFrames   uint64
	ack           Position
	ackSet        bool
	backfillFence int
	fenceSeen     bool
	ckptStats     CheckpointStats
	reclaimStats  ReclaimStats
	fatalErr      error
	// failures holds the failures of the driver that are not over yet.
	failures     failure.Tracker[driverKind]
	hookPanics   int
	seq          uint64
	walHighWater int64
	lastReclaim  time.Time
	// reclaimSkipped reports that the last reclaim was skipped because a
	// snapshot held the log: the attempt took no write lock and the next
	// attempt may run on the next round.
	reclaimSkipped bool
	// ckptAckMissed reports that a write-path checkpoint waited for the
	// acknowledgement of the consumer and the acknowledgement did not
	// come. Later commits skip the wait until the acknowledgement moves.
	ckptAckMissed     bool
	ckptAckMissAck    Position
	ckptAckMissAckSet bool
	ckptAttempt       ckptAttempt
	commitFrames      uint64
	// capturing reports that the driver hands out the increments of the
	// log to a consumer.
	capturing bool
	// consumerSeen reports that a consumer takes the increments of the log
	// from the driver.
	//
	// The frames of the log are of use to the consumer from then on: the
	// driver may not write them back without it. The flag is never cleared:
	// the frames of the log are of use to the consumer all the same when the
	// log was reset and the acknowledgement was forgotten.
	consumerSeen bool
	// nextForce is the time the next reclaim over the limit may run. It is
	// set when a reclaim did not bring the log below its limit.
	nextForce time.Time
	// forcedBytes is the size the log held when the last reclaim wrote its
	// frames back. The log keeps them until the next write starts a new
	// generation of it.
	forcedBytes int64
	// changeCounter is the change counter of the primary database.
	changeCounter uint32
	// changeCounterSet reports that the change counter is known.
	changeCounterSet bool
	// walLogFrames is the number of frames the write-ahead log holds.
	walLogFrames int
	// walBackfillFrames is the number of frames SQLite has written back
	// into the database file.
	walBackfillFrames int

	// fenceMu serialises the observation of the backfill count with the
	// checkpoints of the driver.
	fenceMu sync.Mutex

	// notifications counts the notifications the WAL hook delivered.
	notifications atomic.Uint64
	// droppedNotifications counts the notifications that the full channel
	// of the notifications did not take.
	droppedNotifications atomic.Uint64
	// scanCompensations counts the capture rounds that returned
	// transactions that no notification announced.
	scanCompensations atomic.Uint64
	// reclaimWriteLocks counts the times a reclaim took the write lock.
	reclaimWriteLocks atomic.Uint64

	// eventsMu guards the channel of the notifications.
	eventsMu     sync.Mutex
	eventsClosed bool

	// captureMu serializes the capture rounds.
	captureMu sync.Mutex
	reader    *wal.Reader
	// deliveredSeen is the number of the notifications that were delivered
	// when the last capture round ended.
	deliveredSeen uint64
	// swallowedSeen is the number of the notifications that were swallowed
	// when the last capture round ended.
	swallowedSeen uint64

	// ckptMu guards the checkpoint manager.
	ckptMu sync.Mutex
	pin    *readPin
	// marks counts the read marks the snapshots hold. The log belongs to
	// the snapshots that hold a mark: the abandon, the shrink and the
	// reclaim of the log may not run while they hold it.
	//
	// The count is a counter of its own: a snapshot that gives its mark
	// back does not wait for the checkpoint manager.
	marks atomic.Int64

	// copyHook is called before the database file of a snapshot is copied.
	// The tests hold the copy to write to the database while it runs.
	copyHook func()

	// markHook is called while a snapshot takes its read mark. The tests
	// write to the database while the mark is taken.
	//
	// The hook runs under the lock of the checkpoint manager: it may write
	// to the database through the business connections, it may not call a
	// method of the driver that takes the lock itself.
	markHook func()

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// Open opens the primary database and starts the driver.
//
// The options that the caller does not set keep their default. A value that
// is not greater than zero is a value that was not set.
func Open(ctx context.Context, opts ...Option) (*Driver, error) {
	cfg := config{}
	for _, opt := range opts {
		opt(&cfg)
	}
	cfg = cfg.withDefaults()
	if cfg.DSN == "" {
		return nil, errors.New("driver: the DSN is empty")
	}
	d := &Driver{
		cfg:       cfg,
		events:    make(chan Notification, cfg.EventBuffer),
		conns:     conn.NewRegistry(),
		capturing: true,
	}
	d.quiescer = cfg.Quiescer
	d.gate = cfg.Quiescer
	if d.gate == nil && cfg.TruncateOnReclaim {
		// The reclaim holds the business while it shrinks the WAL: a write
		// that runs after the write lock is given back restarts the log.
		d.gate = conn.NewGate()
	}
	d.ctx, d.cancel = context.WithCancel(ctx)
	// The first reclaim happens one interval after the driver started, not
	// right away: a reclaim stops the business writers while it waits for the
	// capture position to be acknowledged.
	d.lastReclaim = time.Now()

	cleanup := func() {
		d.cancel()
		d.closePools()
	}

	// The connections of the business. Every connection of them carries the
	// WAL hook and the connection invariants.
	business, err := conn.New(cfg.DSN,
		conn.WithHook(d.walHook),
		conn.WithBusyTimeout(cfg.BusyTimeout),
		conn.WithRegistry(d.conns),
		conn.WithGate(d.gate),
		conn.WithSlowObserver(cfg.SlowObserver),
	)
	if err != nil {
		cleanup()
		return nil, err
	}
	d.business = business

	// The control connections. They are not gated: a quiesce must not stop
	// the driver from checkpointing.
	for _, spec := range []struct {
		db   **sql.DB
		conn **sql.Conn
	}{
		{&d.ctlDB, &d.ctlConn},
		{&d.pinDB, &d.pinConn},
		{&d.sealDB, &d.sealConn},
	} {
		pool, err := d.openPool(1)
		if err != nil {
			cleanup()
			return nil, err
		}
		*spec.db = pool
		conn, err := pool.Conn(ctx)
		if err != nil {
			cleanup()
			return nil, err
		}
		*spec.conn = conn
	}

	// The connections of the snapshots. A snapshot holds the read mark of
	// its boundary on a connection of its own: the checkpoint manager
	// releases the pin it holds and takes it again, the mark of a snapshot
	// has to stand still. The pool has a connection for every snapshot that
	// runs at the same time.
	//
	// The connections of the pool are opened right away: a connection that
	// is opened later creates the database file again when it is gone.
	pool, err := d.openPool(snapshotConns)
	if err != nil {
		cleanup()
		return nil, err
	}
	d.snapDB = pool
	conns := make([]*sql.Conn, 0, snapshotConns)
	for range snapshotConns {
		conn, err := pool.Conn(ctx)
		if err != nil {
			cleanup()
			return nil, err
		}
		conns = append(conns, conn)
	}
	for _, conn := range conns {
		_ = conn.Close()
	}

	if err := d.resolvePaths(); err != nil {
		cleanup()
		return nil, err
	}
	if err := d.readPageSize(); err != nil {
		cleanup()
		return nil, err
	}
	if err := d.recover(); err != nil {
		cleanup()
		return nil, err
	}

	d.wg.Add(1)
	go d.loop()
	return d, nil
}

// Events returns the channel the commit notifications arrive on.
//
// The channel is allowed to be full: a notification may be dropped and
// several commits may be reported as one. The notifications are a wake-up
// hint, the increments themselves are always complete.
func (d *Driver) Events() <-chan Notification {
	return d.events
}

// Scan returns the transactions that were committed since the last call.
//
// The scan advances the capture cursor of the driver. Every change of the
// batch is a whole transaction.
//
// The batch holds the transactions that were committed when the scan began:
// a writer that keeps committing does not keep the scan running, and the
// commits that follow are handed out by the next scan.
//
// A driver that does not capture hands out nothing: the frames of the log
// are of no use to anybody until a baseline establishes a new boundary.
func (d *Driver) Scan(ctx context.Context) (Batch, error) {
	if err := d.fatal(); err != nil {
		return Batch{}, err
	}
	if !d.Capturing() {
		return Batch{}, nil
	}
	d.mu.Lock()
	// A consumer takes the increments of the log from the driver: the frames
	// of the log are of use to it.
	d.consumerSeen = true
	d.mu.Unlock()
	return d.capture(ctx)
}

// ReadChanges returns the transactions that were committed after pos.
//
// The read does not touch the capture cursor of the driver. It is the way to
// continue after a restart, with the position a snapshot or an earlier run
// returned.
func (d *Driver) ReadChanges(ctx context.Context, pos Position) (Batch, error) {
	if err := d.fatal(); err != nil {
		return Batch{}, err
	}
	reader, err := wal.Open(d.walPath)
	if err != nil {
		if errors.Is(err, wal.ErrNoWAL) {
			return Batch{}, nil
		}
		return Batch{}, fmt.Errorf("driver: open WAL: %w", err)
	}
	defer func() { _ = reader.Close() }()

	hdr := reader.Header()
	if !pos.sameGeneration(Position{Salt1: hdr.Salt1, Salt2: hdr.Salt2}) {
		return Batch{}, fmt.Errorf("driver: the WAL was reset, the position %s does not belong to the current generation", pos)
	}
	if err := reader.RewindTo(pos.Frame + 1); err != nil {
		return Batch{}, fmt.Errorf("driver: read WAL: %w", err)
	}
	scan, err := reader.Scan()
	if err != nil {
		return Batch{}, fmt.Errorf("driver: read WAL: %w", err)
	}
	return d.batchOf(scan, pos), nil
}

// CaptureAck records that the increments up to pos have been persisted.
//
// The driver may only write the frames back into the database file that the
// acknowledgement covers. The acknowledgement does not wait for the remote
// side, it only says that the local spool holds the increments.
func (d *Driver) CaptureAck(_ context.Context, pos Position) error {
	if err := d.fatal(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	// A consumer takes the increments of the log from the driver: the frames
	// of the log are of use to it.
	d.consumerSeen = true
	if d.ackSet && !d.cursor.sameGeneration(pos) {
		// The acknowledgement belongs to another generation and says
		// nothing about the frames of the current one.
		return nil
	}
	if d.ackSet && d.ack.sameGeneration(pos) && pos.Frame <= d.ack.Frame {
		// An acknowledgement never goes back. The frames of two
		// generations are counted apart, an acknowledgement of a new
		// generation is not a step back.
		return nil
	}
	d.ack = pos
	d.ackSet = true
	return nil
}

// StartCapture opens the capture.
//
// The capture cursor stays where it is: the method does not touch it. The
// caller arms it with the boundary of the baseline that established the
// stream, the capture continues after it.
//
// The acknowledged position is forgotten: the stream has to be acknowledged
// again before the frames of the log are written back into the database file.
//
// A driver that captures already does nothing: the acknowledgement of the
// capture is not given up. The anchor of the chain opens the capture another
// way: it moves the cursor to its boundary and it gives the acknowledgement
// up in every case.
func (d *Driver) StartCapture() {
	d.mu.Lock()
	defer d.mu.Unlock()
	// A consumer takes the increments of the log from the driver: the frames
	// of the log are of use to it.
	d.consumerSeen = true
	if d.capturing {
		return
	}
	d.capturing = true
	d.clearAck()
}

// StopCapture closes the capture.
//
// The capture cursor is forgotten: the frames of the log are of no use to
// anybody until a baseline establishes a new boundary. The scan hands out no
// increments, the checkpoints do not wait for an acknowledgement and the
// driver writes the frames of the log back into the database file on its own.
// A reset of the log is absorbed silently.
//
// A driver that does not capture already does nothing.
func (d *Driver) StopCapture() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.capturing {
		return
	}
	d.capturing = false
	d.cursor = Position{}
	d.cursorSet = false
	d.cursorSeq = 0
	d.walBoundary = walBoundary{}
	d.startFrames = 0
	d.commitFrames = 0
	d.clearAck()
}

// openCapture opens the capture and forgets the acknowledged position.
//
// The anchor of the chain opens the capture: the frames that were committed
// after its boundary stay in the log until the capture took them. The
// acknowledgement of the old boundary says nothing about the frames of the
// new one.
func (d *Driver) openCapture() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.openCaptureLocked()
}

// openCaptureLocked opens the capture and forgets the acknowledged position.
//
// The caller holds the lock of the driver.
func (d *Driver) openCaptureLocked() {
	// A consumer takes the increments of the log from the driver: the frames
	// of the log are of use to it.
	d.consumerSeen = true
	d.capturing = true
	d.clearAck()
}

// openCaptureAt moves the capture cursor to the given position, records the
// boundary of the log and opens the capture.
//
// The three happen together: a capture round that runs in between them would
// hand out the increments that the anchor holds.
func (d *Driver) openCaptureAt(pos Position, seq uint32, frames uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cursor = pos
	d.cursorSet = true
	d.cursorSeq = seq
	d.walBoundary = walBoundary{salt1: pos.Salt1, salt2: pos.Salt2, frames: frames}
	d.openCaptureLocked()
}

// captureState is the state of the capture cursor of the driver.
//
// The anchor moves the cursor to its boundary: the state is remembered so
// that an anchor that did not come out can give it back.
type captureState struct {
	cursor    Position
	cursorSet bool
	cursorSeq uint32
	boundary  walBoundary
}

// captureStateOf returns the state of the capture cursor.
func (d *Driver) captureStateOf() captureState {
	d.mu.Lock()
	defer d.mu.Unlock()
	return captureState{
		cursor:    d.cursor,
		cursorSet: d.cursorSet,
		cursorSeq: d.cursorSeq,
		boundary:  d.walBoundary,
	}
}

// restoreCaptureState gives the capture cursor back.
//
// The increments between the old cursor and the boundary of an anchor that
// did not come out are captured again.
func (d *Driver) restoreCaptureState(state captureState) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cursor = state.cursor
	d.cursorSet = state.cursorSet
	d.cursorSeq = state.cursorSeq
	d.walBoundary = state.boundary
}

// Capturing reports whether the driver hands out the increments of the log.
func (d *Driver) Capturing() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.capturing
}

// WALMaxBytes returns the size of the write-ahead log above which the driver
// gives the WAL space back to SQLite.
//
// The driver waits for the capture position to be acknowledged while a
// consumer holds the frames of the log.
//
// The value is the one the driver runs with: a limit that is not greater than
// zero is the default of the driver.
func (d *Driver) WALMaxBytes() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cfg.WALMaxBytes
}

// Checkpoint runs a passive checkpoint of the primary database.
//
// The checkpoint only writes back the frames the consumer has acknowledged.
// It does nothing while the acknowledged position is behind the frames that
// would be written back.
func (d *Driver) Checkpoint(ctx context.Context) (CheckpointStats, error) {
	if err := d.fatal(); err != nil {
		return CheckpointStats{}, err
	}
	return d.runCheckpoint(ctx)
}

// Stats returns a snapshot of the state of the driver.
//
// The state of the write-ahead log comes out of the cache of the driver: the
// call reads no pragma and takes no lock of the capture. The cache holds the
// state of the last read of the pragma and the frame count of the last
// commit, so the numbers of the log are at most one scan interval old.
//
// The backfill count comes out of the cache with the frames of the log. The
// acknowledged position is read live and it never goes back, so the two can
// be compared: the frames the driver wrote back never passed the position
// the consumer acknowledged.
func (d *Driver) Stats() Stats {
	// The size of the file of the log is read outside of the lock: the lock
	// is held by the WAL hook of the business.
	var walBytes int64
	if info, err := os.Stat(d.walPath); err == nil {
		walBytes = info.Size()
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	log := d.walLogFrames
	live := int64(0)
	if log > 0 {
		live = int64(log) * int64(d.pageSize)
	}
	unacked := int64(0)
	if n := d.unackedFrames(log); n > 0 {
		unacked = int64(n) * int64(d.pageSize)
	}
	st := Stats{
		Generation:           Position{Salt1: d.cursor.Salt1, Salt2: d.cursor.Salt2},
		CaptureCursor:        d.cursor,
		AckPosition:          d.ack,
		BackfillFrames:       d.walBackfillFrames,
		WALFrames:            log,
		PageSize:             d.pageSize,
		DiskFreeBytes:        d.diskFree,
		DiskTotalBytes:       d.diskTotal,
		CommitFrames:         d.commitFrames,
		WALMaxBytes:          d.cfg.WALMaxBytes,
		WALLiveBytes:         live,
		WALUnackedBytes:      unacked,
		WALHighWater:         d.walHighWater,
		WALBytes:             walBytes,
		Notifications:        d.notifications.Load(),
		DroppedNotifications: d.droppedNotifications.Load(),
		ScanCompensations:    d.scanCompensations.Load(),
		ReclaimWriteLocks:    d.reclaimWriteLocks.Load(),
		Checkpoint:           d.ckptStats,
		Reclaim:              d.reclaimStats,
		HookPanics:           d.hookPanics,
	}
	if entry, ok := d.failures.Current(); ok {
		st.LastError = entry.Err.Error()
	}
	st.LastErrorAt = d.failures.LastAt()
	return st
}

// noteWALState remembers the state of the write-ahead log.
//
// The statistics of the driver read the state out of this cache: they read no
// disk. The state is the one the last read of the pragma reported.
func (d *Driver) noteWALState(log, ckpt int) {
	if log < 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.walLogFrames = log
	d.walBackfillFrames = ckpt
}

// noteWALFrames remembers the number of frames the write-ahead log holds.
//
// The hook of SQLite reports the frame count of the log after a commit: the
// count comes without reading the disk.
func (d *Driver) noteWALFrames(frames int) {
	if frames < 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.walLogFrames = frames
}

// Close stops the driver and releases its connections.
//
// The channel of Events is closed, a consumer that ranges over it ends.
func (d *Driver) Close() error {
	d.closeOnce.Do(func() {
		d.cancel()
		d.wg.Wait()
		d.ckptMu.Lock()
		d.releasePin()
		d.ckptMu.Unlock()
		d.closePools()
		d.closeEvents()
	})
	return nil
}

// closeEvents closes the channel of the notifications.
//
// The channel may have been closed by the caller of the driver, which the
// driver cannot tell apart from its own close.
func (d *Driver) closeEvents() {
	d.eventsMu.Lock()
	defer d.eventsMu.Unlock()
	if d.eventsClosed {
		return
	}
	d.eventsClosed = true
	close(d.events)
}

// closePools releases the connection pools.
func (d *Driver) closePools() {
	for _, c := range []*sql.Conn{d.ctlConn, d.pinConn, d.sealConn} {
		if c != nil {
			_ = c.Close()
		}
	}
	for _, p := range []*sql.DB{d.ctlDB, d.pinDB, d.sealDB, d.snapDB} {
		if p != nil {
			_ = p.Close()
		}
	}
}

// fatal returns the error that makes the driver unusable.
func (d *Driver) fatal() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.fatalErr
}

// resolvePaths finds the database file and its WAL.
func (d *Driver) resolvePaths() error {
	var path string
	err := d.ctlConn.Raw(func(dc any) error {
		mc, ok := dc.(*conn.Conn)
		if !ok {
			return fmt.Errorf("driver: unexpected connection type %T", dc)
		}
		path = mc.Filename()
		return nil
	})
	if err != nil {
		return err
	}
	if path == "" {
		return errors.New("driver: the database has no file, an in-memory database cannot be captured")
	}
	d.dbPath = path
	d.walPath = path + "-wal"
	return nil
}

// readPageSize reads the page size of the database.
func (d *Driver) readPageSize() error {
	var size int
	if err := d.ctlConn.QueryRowContext(d.ctx, "PRAGMA main.page_size").Scan(&size); err != nil {
		return fmt.Errorf("driver: read page size: %w", err)
	}
	if size <= 0 {
		return fmt.Errorf("driver: the database reports a page size of %d", size)
	}
	d.pageSize = size
	// The space that is left on the volume of the primary database: the
	// runtime protects the primary database when the volume fills up.
	if free, total, err := diskfree.Space(d.dbPath); err == nil {
		d.diskFree = free
		d.diskTotal = total
	}
	return nil
}

// recover positions the capture cursor after a restart.
//
// The startup scan reads the whole WAL, which rebuilds the checksum of the
// frames the reader needs to continue in the middle of the WAL.
func (d *Driver) recover() error {
	reader, err := d.walReader()
	if err != nil {
		if errors.Is(err, wal.ErrNoWAL) {
			// There is no WAL yet. The cursor takes the generation of
			// the WAL that shows up later.
			return nil
		}
		return err
	}
	hdr := reader.Header()

	if d.cfg.ResumePosition != nil {
		pos := *d.cfg.ResumePosition
		if !pos.sameGeneration(Position{Salt1: hdr.Salt1, Salt2: hdr.Salt2}) {
			return fmt.Errorf("%w: the WAL was reset, the position %s does not belong to the current generation", ErrSnapshotRequired, pos)
		}
		if err := reader.RewindTo(pos.Frame + 1); err != nil {
			return fmt.Errorf("driver: resume at %s: %w", pos, err)
		}
		d.mu.Lock()
		d.cursor = pos
		d.cursorSet = true
		d.cursorSeq = hdr.CheckpointSeq
		// The position of the resume is the commit frame of the last
		// transaction that was captured: the log holds at least that many
		// committed frames.
		d.commitFrames = pos.Frame
		d.mu.Unlock()
		return nil
	}

	// Start at the beginning of the current generation. The transactions
	// that were committed before the driver was started are still in the
	// WAL and must not be lost. The consumer recognises the ones it has
	// seen already by their position.
	//
	// The frames that the log held already are the business of the
	// consumer: a reset of the log does not lose them, the consumer holds
	// the ones it has seen.
	frames := uint64(0)
	if log, _, err := d.walFrames(d.ctx); err == nil && log > 0 {
		frames = uint64(log)
	}
	d.mu.Lock()
	d.cursor = Position{Salt1: hdr.Salt1, Salt2: hdr.Salt2, WALOffset: walOffset(0, d.pageSize)}
	d.cursorSet = true
	d.cursorSeq = hdr.CheckpointSeq
	d.startFrames = frames
	d.mu.Unlock()
	return nil
}

// walReader returns the reader of the WAL, opening it if needed.
func (d *Driver) walReader() (*wal.Reader, error) {
	if d.reader != nil {
		return d.reader, nil
	}
	reader, err := wal.Open(d.walPath)
	if err != nil {
		return nil, err
	}
	d.reader = reader
	return reader, nil
}

// resetReader forgets the reader so that the next capture opens the WAL
// again.
func (d *Driver) resetReader() {
	if d.reader != nil {
		_ = d.reader.Close()
		d.reader = nil
	}
}

// capture reads the WAL and returns the transactions that were committed
// since the last round.
func (d *Driver) capture(ctx context.Context) (Batch, error) {
	d.captureMu.Lock()
	defer d.captureMu.Unlock()

	var lastErr error
	for attempt := 0; attempt < captureAttempts; attempt++ {
		batch, retry, err := d.captureOnce(ctx)
		if err != nil {
			return Batch{}, err
		}
		if !retry {
			d.noteScanCompensation(batch)
			return batch, nil
		}
		lastErr = errors.New("driver: the WAL kept moving while it was read")
	}
	return Batch{}, lastErr
}

// noteScanCompensation counts a capture round that found transactions that
// no notification announced.
//
// The periodic scan of the driver backs the notifications of the WAL hook
// up. A round that found transactions without a notification found them on
// its own.
//
// The counters of the notifications are read at the end of the round and
// compared with the counters of the round before it. A notification that
// the driver counted after the round ended belongs to the round that finds
// the commit it announced.
func (d *Driver) noteScanCompensation(batch Batch) {
	delivered := d.notifications.Load()
	swallowed := d.droppedNotifications.Load()
	covered := delivered != d.deliveredSeen
	lost := swallowed != d.swallowedSeen
	d.deliveredSeen = delivered
	d.swallowedSeen = swallowed
	if len(batch.Changes) == 0 || (covered && !lost) {
		return
	}
	d.scanCompensations.Add(1)
}

// captureOnce runs a single capture round.
func (d *Driver) captureOnce(ctx context.Context) (Batch, bool, error) {
	reader, err := d.walReader()
	if err != nil {
		if errors.Is(err, wal.ErrNoWAL) {
			return Batch{}, false, nil
		}
		return Batch{}, false, err
	}
	// The reader may hold the header of a generation that SQLite has reset
	// in the meantime. The log on the disk names the generation that the
	// driver compares with, so a reader with a stale header is replaced
	// before the cursor is moved.
	reader, hdr, err := d.currentReader(reader)
	if errors.Is(err, wal.ErrNoWAL) {
		// The WAL is gone. SQLite removes it when the last connection
		// closes the database, so there is nothing left to capture.
		return Batch{}, false, nil
	}
	if err != nil {
		return Batch{}, false, err
	}

	// The WAL was reset since the last round. The cursor moves to the new
	// generation, but only if the old one was captured completely.
	if err := d.handleGenerationChange(hdr); err != nil {
		return Batch{}, false, err
	}

	before, _, err := d.walFrames(ctx)
	if err != nil {
		return Batch{}, false, err
	}
	// The scan stops at the frames the log held when the round began: a
	// writer that keeps appending does not keep the round running, and the
	// consumer is told about the commits of the round. A log whose state
	// SQLite could not report (-1) is read to its end.
	scan, err := reader.ScanUpTo(uint64(before))
	if err != nil {
		return Batch{}, false, fmt.Errorf("driver: read WAL: %w", err)
	}
	d.noteCommitFrame(scan.CommitFrame)
	d.noteChangeCounter(scan)
	after, _, err := d.walFrames(ctx)
	if err != nil {
		return Batch{}, false, err
	}
	// The pragma reports a negative count when it could not read the state
	// of the WAL. The generation check below covers that case.
	if before >= 0 && after >= 0 {
		if err := checkFrames(before, int(scan.CommitFrame), after); err != nil {
			// The WAL was reset while it was read.
			d.resetReader()
			return Batch{}, true, nil
		}
	}
	// The header on disk has to be the one the reader worked with.
	onDisk, err := wal.ReadHeader(d.walPath)
	if errors.Is(err, wal.ErrNoWAL) {
		// The WAL is gone. SQLite removes it when the last connection
		// closes the database, so there is nothing left to capture.
		d.resetReader()
		return Batch{}, false, nil
	}
	if err != nil {
		return Batch{}, false, err
	}
	if onDisk.Salt1 != hdr.Salt1 || onDisk.Salt2 != hdr.Salt2 {
		// The WAL was reset while it was read.
		d.resetReader()
		return Batch{}, true, nil
	}
	// The count belongs to the generation the reader worked with: the log on
	// the disk still names it.
	d.noteWALBoundary(after, hdr.Salt1, hdr.Salt2)

	from := d.cursorPosition()
	batch := d.batchOf(scan, from)
	d.advanceCursorTo(batch.To)
	d.noteWALSize()
	return batch, false, nil
}

// batchOf turns the transactions of a scan into a batch.
//
// The transactions that were captured already are left out. A scan that
// starts at the beginning of the WAL, which happens when the reader was
// reset, would hand them out a second time.
func (d *Driver) batchOf(scan *wal.Scan, from Position) Batch {
	batch := Batch{From: from}
	for _, tx := range scan.Transactions {
		if tx.CommitFrame <= from.Frame {
			continue
		}
		change := changeFromTransaction(tx)
		change.Seq = d.nextSeq()
		change.Pos = Position{
			Salt1:     scan.Header.Salt1,
			Salt2:     scan.Header.Salt2,
			Frame:     tx.CommitFrame,
			WALOffset: walOffset(tx.CommitFrame, d.pageSize),
		}
		batch.Changes = append(batch.Changes, change)
		batch.To = change.Pos
	}
	if len(batch.Changes) == 0 {
		batch.To = from
	}
	return batch
}

// currentReader returns the reader of the WAL and the header it reads.
//
// The reader holds the header of the generation it opened. SQLite resets the
// WAL while the driver holds it: the reader is replaced by one that holds the
// generation of the log on the disk.
//
// The error is wal.ErrNoWAL when the log is gone: SQLite removes it when the
// last connection of the database closes.
func (d *Driver) currentReader(reader *wal.Reader) (*wal.Reader, wal.Header, error) {
	hdr := reader.Header()
	onDisk, err := wal.ReadHeader(d.walPath)
	if err != nil {
		d.resetReader()
		return nil, hdr, err
	}
	if onDisk.Salt1 == hdr.Salt1 && onDisk.Salt2 == hdr.Salt2 {
		return reader, hdr, nil
	}
	// The log on the disk is another generation: the reader reads frames of
	// a generation that is gone.
	d.resetReader()
	reader, err = d.walReader()
	if err != nil {
		return nil, hdr, err
	}
	return reader, reader.Header(), nil
}

// handleGenerationChange moves the cursor to a new WAL generation.
//
// The old generation has to be captured completely, otherwise the increments
// that were not captured are gone and the consumer needs a new snapshot.
func (d *Driver) handleGenerationChange(hdr wal.Header) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	next := Position{Salt1: hdr.Salt1, Salt2: hdr.Salt2}
	if d.cursor.sameGeneration(next) {
		return nil
	}
	if !d.cursorSet {
		// The driver started before the WAL existed. The first
		// generation it sees is the one it captures from.
		d.cursor = Position{Salt1: hdr.Salt1, Salt2: hdr.Salt2, WALOffset: walOffset(0, d.pageSize)}
		d.cursorSet = true
		d.cursorSeq = hdr.CheckpointSeq
		d.walBoundary = walBoundary{}
		d.commitFrames = 0
		d.clearAck()
		return nil
	}
	// The frames that the log held before the driver started are the
	// business of the consumer: it holds the ones it has seen already.
	// Only the frames that the driver had a chance to capture are lost
	// when the log is reset.
	cursor := d.cursor
	reference := max(cursor.Frame, d.startFrames)
	boundary := d.walBoundary
	lost := uint64(0)
	if boundary.salt1 == cursor.Salt1 && boundary.salt2 == cursor.Salt2 && boundary.frames > reference {
		lost = boundary.frames - reference
	}
	// SQLite raises the checkpoint sequence number of the header by one at
	// every reset of the log. A header that is more than one ahead of the
	// generation of the cursor skipped a generation: the driver never saw
	// its frames and they are lost.
	skipped := hdr.CheckpointSeq > d.cursorSeq && hdr.CheckpointSeq-d.cursorSeq > 1
	// The cursor moves to the new generation even when the frames are
	// lost. The consumer needs a new baseline and the driver captures the
	// frames of the new generation. A cursor that stays in the old
	// generation reports the same loss in every round and the consumer
	// rebuilds its stream over and over.
	d.cursor = Position{Salt1: hdr.Salt1, Salt2: hdr.Salt2, Frame: 0, WALOffset: walOffset(0, d.pageSize)}
	d.cursorSet = true
	d.cursorSeq = hdr.CheckpointSeq
	d.walBoundary = walBoundary{}
	d.commitFrames = 0
	d.startFrames = 0
	d.clearAck()
	// The backfill and the checkpoint of the generation that is gone say
	// nothing about the frames of the new one.
	d.walBackfillFrames = 0
	d.ckptStats = CheckpointStats{}
	switch {
	case skipped:
		return skippedGenerationError(cursor, hdr)
	case lost > 0:
		return lostFramesError(cursor, boundary, hdr, lost)
	}
	return nil
}

// lostFramesError describes the frames of a generation of the log that are
// gone.
//
// The error names the generations it compared: the one of the cursor, the one
// of the boundary and the one of the header of the log.
func lostFramesError(cursor Position, boundary walBoundary, hdr wal.Header, lost uint64) error {
	return fmt.Errorf("%w: the WAL was reset from the generation %d/%d at frame %d to the generation %d/%d with %d of %d frames of the generation %d/%d uncaptured",
		ErrSnapshotRequired,
		cursor.Salt1, cursor.Salt2, cursor.Frame,
		hdr.Salt1, hdr.Salt2,
		lost, boundary.frames,
		boundary.salt1, boundary.salt2)
}

// skippedGenerationError describes a generation of the log that the capture
// never saw.
//
// The error names the generations it compared: the one of the cursor and the
// one of the header of the log.
func skippedGenerationError(cursor Position, hdr wal.Header) error {
	return fmt.Errorf("%w: the WAL was reset from the generation %d/%d at frame %d to the generation %d/%d, a generation of the log was skipped",
		ErrSnapshotRequired,
		cursor.Salt1, cursor.Salt2, cursor.Frame,
		hdr.Salt1, hdr.Salt2)
}

// clearAck forgets the acknowledged position.
//
// The acknowledgement of a generation says nothing about the frames of
// another one: the frame numbers of a new generation start over. An
// acknowledgement that is left behind would keep the checkpoint manager from
// writing the frames of the new generation back into the database.
//
// The caller holds the lock of the driver.
func (d *Driver) clearAck() {
	d.ack = Position{}
	d.ackSet = false
}

// noteWALBoundary records the number of frames the WAL holds.
//
// The count belongs to the generation of the header it was read with. The
// boundary of a generation is the last frame that was committed in it. The
// driver needs it to find out whether a reset of the WAL lost frames that it
// had not captured yet.
func (d *Driver) noteWALBoundary(frames int, salt1, salt2 uint32) {
	if frames < 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.cursorSet || salt1 != d.cursor.Salt1 || salt2 != d.cursor.Salt2 {
		// The count belongs to another generation than the one the cursor
		// is in: it says nothing about the frames of this one.
		return
	}
	if uint64(frames) > d.walBoundary.frames {
		d.walBoundary = walBoundary{salt1: salt1, salt2: salt2, frames: uint64(frames)}
	}
}

// noteCommitFrame records the boundary of the committed frames of the WAL.
//
// The boundary is the frame of the last complete transaction of the
// generation that is read now. The frames of a transaction that did not
// commit are not part of it.
func (d *Driver) noteCommitFrame(frame uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if frame > d.commitFrames {
		d.commitFrames = frame
	}
}

// noteBoundary records the number of frames the log holds.
//
// The count belongs to the generation of the log on the disk. The header is
// read before and after the count: a count that was read while the log was
// reset belongs to no generation at all.
func (d *Driver) noteBoundary(ctx context.Context) int {
	before, err := wal.ReadHeader(d.walPath)
	if err != nil {
		return -1
	}
	log, _, err := d.walFrames(ctx)
	if err != nil || log < 0 {
		return -1
	}
	after, err := wal.ReadHeader(d.walPath)
	if err != nil {
		return -1
	}
	if before.Salt1 != after.Salt1 || before.Salt2 != after.Salt2 {
		// The log was reset while the count was read: the count belongs to
		// no generation.
		return log
	}
	d.noteWALBoundary(log, after.Salt1, after.Salt2)
	return log
}

// noteReclaimBoundary records the number of frames the log holds.
//
// The reclaim holds the write lock: the generation of the log cannot change
// while it reads the header and the count.
func (d *Driver) noteReclaimBoundary(frames int) {
	if frames < 0 {
		return
	}
	hdr, err := wal.ReadHeader(d.walPath)
	if err != nil {
		return
	}
	d.noteWALBoundary(frames, hdr.Salt1, hdr.Salt2)
}

// setWALBoundary records the number of frames the WAL holds.
//
// The boundary belongs to the generation of the log that is read now. A
// generation that is left behind does not say anything about the frames of
// the current one.
func (d *Driver) setWALBoundary(frames uint64, salt1, salt2 uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.cursorSet || salt1 != d.cursor.Salt1 || salt2 != d.cursor.Salt2 {
		// The count belongs to another generation than the one the cursor
		// is in: it says nothing about the frames of this one.
		return
	}
	d.walBoundary = walBoundary{salt1: salt1, salt2: salt2, frames: frames}
}

// cursorPosition returns the position the cursor is at.
func (d *Driver) cursorPosition() Position {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cursor
}

// advanceCursorTo moves the cursor to the given position.
func (d *Driver) advanceCursorTo(pos Position) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cursor = pos
	d.cursorSet = true
}

// setCursor moves the cursor to the given position of the generation with the
// given checkpoint sequence number.
//
// The sequence number tells the driver whether a generation of the log was
// skipped: SQLite raises it by one at every reset of the log.
func (d *Driver) setCursor(pos Position, seq uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cursor = pos
	d.cursorSet = true
	d.cursorSeq = seq
}

// nextSeq returns the next number of the change counter.
func (d *Driver) nextSeq() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seq++
	return d.seq
}

// noteWALSize remembers the size of the WAL file.
func (d *Driver) noteWALSize() {
	info, err := os.Stat(d.walPath)
	if err != nil {
		return
	}
	d.mu.Lock()
	if info.Size() > d.walHighWater {
		d.walHighWater = info.Size()
	}
	d.mu.Unlock()
}

// loop runs the periodic work of the driver.
func (d *Driver) loop() {
	defer d.wg.Done()
	ticker := time.NewTicker(d.cfg.ScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-d.ctx.Done():
			return
		case <-ticker.C:
			d.tick()
		}
	}
}

// tick runs one round of the periodic work.
//
// The periodic scan finds the commits that the WAL hook did not report, the
// checkpoint writes back the frames the consumer has acknowledged and the
// reclaim gives the WAL space back to SQLite.
func (d *Driver) tick() {
	ctx := d.ctx
	// The log is bounded even when the driver is fatal: the frames of the
	// log are written back into the database file and the database has to
	// stay writable. A fatal driver does not trust the increments it
	// captured, it does not stop the database from taking the space back.
	limited := d.maybeLimitReclaim(ctx)
	if err := d.fatal(); err != nil {
		return
	}
	// The invariants of the managed connections have to hold. Somebody who
	// set wal_autocheckpoint on a managed connection replaced the WAL hook
	// of that connection and the driver has to report that.
	if err := d.checkInvariants(); err != nil {
		d.fail(driverInvariant, err)
	} else {
		// The invariants hold: the failure of an earlier round is over.
		d.heal(driverInvariant)
	}
	if log := d.noteBoundary(ctx); log >= 0 {
		if d.Capturing() && uint64(log) > d.cursorPosition().Frame {
			d.notify(Notification{DBName: "main", Frames: log})
		}
	}
	if _, err := d.runCheckpoint(ctx); err != nil {
		d.fail(driverCheckpoint, err)
	}
	if !limited {
		d.maybeReclaim(ctx)
	}
}

// maybeReclaim gives the WAL space back when it grew too much.
//
// The reclaim looks at the live frames of the WAL, not at the size of the
// file: the file keeps the high water mark of the log. The reclaim waits
// for the capture position to be acknowledged. A driver that does not
// capture does not reclaim: nobody acknowledges the capture and the
// checkpoint writes the frames back on its own.
func (d *Driver) maybeReclaim(ctx context.Context) {
	if !d.Capturing() {
		return
	}
	log, ckpt, err := d.walFrames(ctx)
	if err != nil || log < 0 {
		return
	}
	// The frames of the generation are already in the database file: the
	// next write restarts the WAL. A reclaim would take the write lock
	// for nothing, unless the caller asked to shrink the file.
	if ckpt >= log {
		if !d.cfg.TruncateOnReclaim {
			return
		}
		info, err := os.Stat(d.walPath)
		if err != nil || info.Size() == 0 {
			return
		}
	}
	size := int64(log) * int64(d.pageSize)
	d.mu.Lock()
	last := d.lastReclaim
	done := d.reclaimStats.Done
	attempted := !d.reclaimStats.At.IsZero()
	skipped := d.reclaimSkipped
	d.mu.Unlock()
	if time.Since(last) < d.cfg.ReclaimInterval {
		if size < d.cfg.ReclaimBytes {
			// The log is below the threshold: the space is given back
			// when the interval has passed.
			return
		}
		// The last attempt did not write the log back: the next attempt
		// waits for the reclaim interval, the writers are not blocked over
		// and over again. A reclaim that was skipped took no write lock: it
		// may run on the next round.
		if attempted && !done && !skipped {
			return
		}
	}
	res, err := d.reclaim(ctx, false)
	d.noteReclaim(res, err)
}

// maybeLimitReclaim gives the WAL space back when it grew over its limit.
//
// The reclaim waits for the capture acknowledgement while a consumer holds
// the frames of the log: the frames the consumer did not take may not be
// written back. A reclaim that does not get the acknowledgement gives up: the
// log keeps growing and the consumer decides what to do with it.
//
// A driver that nobody consumes writes the whole log back: the frames are of
// no use to anybody. The same holds for a driver that does not trust its
// increments: the consumer needs a new baseline anyway.
//
// A reclaim that did not bring the log below its limit is not repeated
// before the reclaim interval has passed: the business writers are not
// blocked over and over again. A reader that held the log is retried in the
// same way.
func (d *Driver) maybeLimitReclaim(ctx context.Context) bool {
	size, err := d.walBytes(ctx)
	if err != nil {
		return false
	}
	d.mu.Lock()
	forced := d.forcedBytes
	next := d.nextForce
	consumer := d.consumerSeen
	capturing := d.capturing
	d.mu.Unlock()
	if forced > 0 && size <= forced {
		// The last reclaim wrote the frames back. The log does not grow until
		// the next write starts a new generation of it.
		return false
	}
	if size <= d.cfg.WALMaxBytes {
		d.mu.Lock()
		d.nextForce = time.Time{}
		d.forcedBytes = 0
		d.mu.Unlock()
		// The log is below its limit: the failure of the reclaim that did
		// not free the space is over.
		d.heal(driverReclaim)
		return false
	}
	if !next.IsZero() && time.Now().Before(next) {
		return false
	}
	// The frames of the log are of no use to anybody when no consumer takes
	// them from the driver. The same holds for a driver that does not trust
	// its increments: the consumer needs a new baseline anyway.
	force := !consumer || !capturing || d.fatal() != nil
	res, err := d.reclaim(ctx, force)
	d.noteReclaim(res, err)
	if err != nil {
		return true
	}
	if res.Done {
		// The frames are written back. The log keeps them until the next
		// write starts a new generation of it.
		d.mu.Lock()
		d.nextForce = time.Time{}
		d.forcedBytes = size
		d.mu.Unlock()
		return true
	}
	// The frames were not written back. The next attempt waits for the
	// reclaim interval: the business writers are not blocked over and over
	// again. A reclaim that was skipped took no write lock: it may run on
	// the next round.
	if !res.skipped {
		d.mu.Lock()
		d.nextForce = time.Now().Add(d.cfg.ReclaimInterval)
		d.mu.Unlock()
	}
	d.fail(driverReclaim, fmt.Errorf("driver: the write-ahead log holds %d bytes, the limit is %d bytes and the reclaim did not free the space", size, d.cfg.WALMaxBytes))
	return true
}

// noteReclaim remembers the outcome of a reclaim.
//
// A reclaim that gave up is not a failure of the driver: the log is given
// back when the reclaim interval has passed. The outcome of the attempt is
// reported in the statistics of the reclaim.
//
// A reclaim that was skipped took no write lock and it did not wait for the
// consumer: it does not start the interval of the next attempt.
func (d *Driver) noteReclaim(res reclaimResult, err error) {
	d.mu.Lock()
	d.reclaimSkipped = res.skipped
	if !res.skipped {
		d.lastReclaim = time.Now()
	}
	d.mu.Unlock()
	d.setReclaimStats(res)
	if err != nil {
		d.fail(driverReclaim, err)
		return
	}
	if res.Done {
		// The reclaim gave the space of the log back: the failure of an
		// earlier reclaim is over.
		d.heal(driverReclaim)
	}
}

// setReclaimStats remembers the result of the last attempt to give the WAL
// space back.
func (d *Driver) setReclaimStats(res reclaimResult) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reclaimStats = ReclaimStats{
		At:        time.Now(),
		Done:      res.Done,
		Reason:    res.Reason,
		Stall:     res.Stall,
		Frames:    res.Frames,
		Truncated: res.Truncated,
	}
}

// fail remembers a failure of the driver.
//
// The kind names the operation the failure belongs to: the failure is over
// when an operation of that kind worked.
func (d *Driver) fail(kind driverKind, err error) {
	d.failures.Fail(kind, err)
}

// heal ends the failure of the kind: an operation of that kind worked.
func (d *Driver) heal(kind driverKind) {
	d.failures.Heal(kind)
}
