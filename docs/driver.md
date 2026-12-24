# Primary Driver

The driver captures the committed changes of a SQLite database from its
write-ahead log. It hands the changes out as a stream of page level
increments and hands back a consistent copy of the database as a snapshot.

The driver installs a WAL hook on the connections of the primary database
inside the process, reads the committed transactions out of the WAL and keeps
the WAL behind the acknowledged position, so that SQLite cannot overwrite
frames the consumer has not persisted yet.

The driver writes nothing into the primary database outside of the business
transactions. It has no table of its own, it replays no SQL and it adds no
write to the business path.

The business reaches the primary database through the `store` package, which
owns the connections of the business.

## Supported usage

### Opening the driver

```go
d, err := driver.Open(ctx, driver.WithDSN("file:/var/lib/app/app.db?_journal_mode=WAL"))
if err != nil {
    return err
}
defer d.Close()
```

The DSN is a `mattn/go-sqlite3` DSN that points at a file on disk. A database
that lives in memory has no WAL and cannot be captured.

`Open` sets the invariants of every physical connection of the control pools
of the driver: `journal_mode=WAL`, `wal_autocheckpoint=0`, a busy timeout and
the WAL hook. The autocheckpoint is switched off before the hook is
installed, because SQLite replaces a registered hook whenever the
autocheckpoint is configured. A connection that does not hold the invariants
makes `Open` fail.

The driver opens no pool for the business. `Connector` hands out the
connector of the business connections, the store opens the pool with it.

### The store

The store is the way of the business into the primary database. It owns the
connections of the business: a write pool that the batch writer uses and a
read pool of read only connections.

```go
st, err := store.Open(ctx,
    store.WithDSN("file:/var/lib/app/app.db?_journal_mode=WAL"),
    store.WithReadDSN("file:/var/lib/app/app.db"),
)
if err != nil {
    return err
}
defer st.Close()
```

The write pool holds a single connection by default: SQLite has one writer
and a second connection of the write pool would only wait for the write lock.
The read pool holds `max(10, 2*runtime.NumCPU())` connections and opens the
database read only, whatever the DSN says.

The store hands out no pool. The business writes through the batch writer and
reads through the read pool, so that no write bypasses the writer and no read
writes to the database.

```go
ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
    _, err := tx.Exec("INSERT INTO accounts(name, balance) VALUES(?, ?)", name, balance)
    return err
})
if err != nil {
    return err
}
if err := ticket.Await(ctx); err != nil {
    return err
}

rows, err := st.Query(ctx, "SELECT name, balance FROM accounts WHERE name = ?", name)
if err != nil {
    return err
}
defer rows.Close()

var balance int
err = st.QueryRow(ctx, "SELECT balance FROM accounts WHERE name = ?", name).Scan(&balance)
```

`Write` hands the action to the batch writer and returns the ticket of the
batch. The action runs in the transaction of its batch: it reads through the
transaction it is given, and it must not end the transaction. `Await` waits
for the commit of the batch.

The writer starts a batch as soon as the first action arrives. While a batch
runs, the actions that arrive form the next batch. An action that fails
rolls back to its savepoint: the other actions of the batch continue. An
error that rolls the whole transaction back takes every write of the batch
with it.

After a commit, the driver writes the acknowledged frames of the WAL back
when the live log has reached 4 MiB. The writer waits a few milliseconds
for the acknowledgement of the consumer and skips the checkpoint when it
does not come. After a wait that timed out, later commits skip the wait
until the acknowledgement moves. The tick of the driver still checkpoints
when the writer is idle.

The checkpoint only runs when it has work to do: the log holds frames that
are not in the database file yet. A reader that holds the log keeps those
frames in the log, and the commits that follow the first one skip the
checkpoint until the frames were written back, until the log started over,
or until the log grew by another 4 MiB. A writer that runs beside a long
reader therefore does not wait for the acknowledgement of the consumer on
every commit.

The ticket of a write is settled when the batch commits: the caller does
not wait for the checkpoint that follows the commit. The latency of a write
covers the wait of the queue, the statements and the commit.

The read pool holds no transaction and writes nothing. A statement that
changes the database fails with the error of SQLite.

The rows of a query hold a read mark on the log until they are closed. A
quiesce waits for them, so the caller closes the rows as soon as it has
them.

The store opens the driver and hands it out: `st.Driver()` is the driver of
the primary database, the consumer of the relay takes it.

The store logs the statements of the business that are slow when
`store.WithSlowLog` is set. The threshold is the time a statement has to
take, and the lines go into the writer the caller gives. A writer that is
nil writes to the standard error, and a threshold that is not greater than
zero is a hundred milliseconds.

```go
st, err := store.Open(ctx,
    store.WithDSN("file:/var/lib/app/app.db?_journal_mode=WAL"),
    store.WithReadDSN("file:/var/lib/app/app.db"),
    store.WithSlowLog(100*time.Millisecond, os.Stderr),
)
```

A line holds the pool the statement ran on, what it did, the time it took
and the statement itself. The business never waits for the log: the
statements that the log cannot take are dropped, and the log tells how many
it dropped. The log is off when the option is not given.

#### The statistics of the store

The store holds the state of the primary database in memory and hands it
out: `store.Store.Stats()` returns a snapshot of the throughput of the
business, of the latencies of the business, of the log of the slow statements
and of the capture of the driver.

| Field | Meaning |
|---|---|
| `Uptime` | the time since the store was opened |
| `Transactions` | the write transactions the writer dispatched |
| `TransactionRate` | the write transactions of the window per second |
| `TransactionPeak` | the highest number of write transactions per second the window saw |
| `Ops` | the write operations the business ran |
| `OpRate` | the write operations of the window per second |
| `OpPeak` | the highest number of write operations per second the window saw |
| `Reads` | the queries the business ran on the read pool |
| `ReadRate` | the queries of the window per second |
| `ReadPeak` | the highest number of queries per second the window saw |
| `Interval` | the span the rates and the peaks cover |
| `WriteLatency` | the percentiles of the write operations of the window |
| `ReadLatency` | the percentiles of the queries of the window |
| `Batch` | the state of the batch writer |
| `Driver` | the state of the driver of the primary database |
| `Slow` | the state of the log of the slow statements |
| `ReadPool` | the statistics of the read pool |

The write transactions are the product of the merging of the writer: they say
how often the database was written. The write operations are the load of the
business: they say how many writes the business ran.

The rates and the peaks are measured over a window: the span the last sixty
samples cover. The samples are taken when the caller reads the statistics, so
the window is as long as the caller polls the store. `Interval` reports the
span the numbers cover. The first window is not established yet: the rates,
the peaks and the percentiles are zero until the caller reads the statistics
the second time.

The peak is the highest rate between two samples of the window. A pair of
samples that is much shorter than the window is measured over the resolution
of the window: two reads of the statistics that happen right after each other
would otherwise report millions of events per second.

`WriteLatency` and `ReadLatency` hold the percentiles of the window: `Count`
is the number of the operations, `P50`, `P95` and `P99` are the latencies the
operations are under and `Max` is the largest latency of the window. The
percentiles are the bounds of the buckets the latencies are in: the histogram
knows the buckets and not the latencies themselves.

`Slow` holds the counters of the log of the slow statements: `Count` is the
number of the statements that took longer than the threshold, `Dropped` is
the number of the statements that did not reach the log because the queue of
the log could not take them, and `Max` is the time the slowest statement of
the window took. A store without the log holds no slow statement.

The state of the driver comes out of the cache of the driver: the statistics
run no pragma and take no lock of the capture. The numbers of the log are at
most one scan interval old.

The rates are sampled lazily: the store takes a sample of its counters
when the caller reads the statistics, so it does no work when nobody reads
them.

The snapshot is read only: the store writes no file of its own and it starts
no server of its own. The caller decides how to show it.

### The capture loop

```go
for {
    select {
    case <-d.Events():
    case <-ticker.C:
    }
    batch, err := d.Scan(ctx)
    if err != nil {
        return err
    }
    for _, change := range batch.Changes {
        if err := spool.Append(change); err != nil {
            return err
        }
    }
    if len(batch.Changes) > 0 {
        if err := spool.Flush(ctx); err != nil {
            return err
        }
        if err := d.CaptureAck(ctx, batch.To); err != nil {
            return err
        }
    }
}
```

`Events` delivers a hint that the WAL moved. The hint may be dropped and
several commits may be reported as one, so the consumer has to look at the
batch and not at the notification. The periodic scan of the driver finds the
commits that no notification reported, so a dropped hint costs a delay and
not an increment.

`Scan` returns the transactions that were committed since the last call. A
change is always a whole transaction, and the batch holds all of them, so
the consumer may merge several transactions into one segment.

The page numbers of a change are in ascending order and `CommitPages` is the
size of the database in pages after the commit. A page beyond that size
belongs to a database that shrank and is not part of the change.

### The acknowledgement

`CaptureAck` says that the increments up to a position are on the spool. The
driver may only write the frames back into the database file that the
acknowledgement covers. As long as that holds, SQLite cannot reset the WAL
and overwrite frames that the consumer has not persisted yet.

The acknowledgement is about the local spool. It does not wait for the remote
side and it does not say that the remote side holds the data.

The acknowledged position has to be persisted. After a restart the driver
takes it in `driver.WithResumePosition` and continues there. Without it the
driver starts at the beginning of the current WAL generation and hands out
the transactions that are still in the WAL. The consumer recognises the ones
it has seen already by their position.

A position belongs to the WAL generation it names. When SQLite resets the
WAL, the salt of the generation changes and the frame number starts over. A
position of an older generation does not say anything about the frames of the
current one. The driver forgets the acknowledged position when the
generation changes: the frames of the old generation are written back into
the database file, the new generation counts its frames from zero.

When SQLite resets the WAL while the driver did not capture all of its
frames, the driver reports `ErrSnapshotRequired`: the increments of the
frames that are gone are lost and the consumer needs a new baseline. The
frames that the WAL held before the driver started do not count: the
consumer holds the increments it has seen already. Only the frames of the
generation that is reset count: the frames of the new generation start
over and they are not lost.

The driver counts the frames of a generation with the generation they belong
to: a count of another generation says nothing about the frames of the
generation that is reset. The capture round, the periodic scan, the forced
reclaim and the anchor record a count only when the header they read names
the generation of the capture cursor. The error of a loss names the
generations it compared and the frame of the cursor and of the boundary.

SQLite raises the checkpoint sequence number of the header by one at every
reset of the log. A header that is more than one ahead of the generation of
the cursor skipped a generation: the driver never saw its frames and they
are lost. The driver reports the loss of a skipped generation as well.

The driver reports the loss once and it continues in the new generation: it
captures the frames of the new generation from its first frame. The consumer
rebuilds its stream and takes a new baseline, the frames of the new generation
follow that baseline.

### The change counter

`ChangeCounter` returns the change counter of the primary database. The
change counter is a field of the file format of SQLite: it sits at offset 24
of the first page of the database. The pager writes the new counter into the
page 1 image of a transaction that writes page 1.

The counter of the primary database is the counter of the newest page 1 image
it holds: the image of the last committed transaction of the log that wrote
page 1, or the page 1 of the database file when the log holds no such image.
The counter does not depend on the generation of the log, so a consumer may
compare it with the counter of a state it holds and find out whether the
primary database is behind that state.

The counter counts the writes of page 1 and not the transactions. The page 1
images of one generation of the log carry the same counter, because the pager
writes the counter of the database file plus one. The counter moves when the
database file holds a newer page 1.

The counter is 32 bits wide and it wraps around. Two counters are only
comparable when fewer than 2^32 writes of page 1 lie between them.

### The WAL space

SQLite writes the frames of the WAL back into the database file and resets
the WAL when the whole log has been written back. The driver holds the
frames back until the consumer has acknowledged them, so the WAL grows while
the consumer is behind.

The driver writes the acknowledged frames back after a commit of the
writer when the live WAL has reached 4 MiB. The writer is idle at that
moment, so SQLite can restart the WAL on the next write. The pin and the
tick of the driver remain the fallback when nobody writes.

The driver gives the space back when the live frames of the WAL are bigger
than `ReclaimBytes` or when `ReclaimInterval` has passed. The size of the
WAL file is not the measure: the file keeps the high water mark of the
log. The reclaim waits for the consumer to acknowledge the frames of the
WAL, takes the write lock and writes the whole log back. The write lock
stops the business writers for the time the checkpoint takes. The readers
keep running. A reader that holds a read mark keeps the checkpoint from
writing the whole log back: the reclaim gives up and the next attempt waits
for the reclaim interval. A consumer that did not acknowledge the frames in
time waits for the reclaim interval as well. The stall stays below the busy
timeout of the connections, so a business write waits instead of failing.

`Stats` reports the stall and the outcome of the last reclaim. A reclaim that
gave up is not a failure of the driver: the business was busy, the log is
given back when the reclaim interval has passed and the reason of the attempt
is reported in `Stats.Reclaim`. `Stats.ReclaimWriteLocks` counts the times a
reclaim took the write lock: it tells how often the business writers waited
for a reclaim.

`TruncateOnReclaim` lets the reclaim shrink the WAL file. SQLite does not
let a truncate run while the write lock is held, so the write lock is given
back before the file is shrunk. The statements of the business wait for
that shrink: a write that runs in between restarts the WAL, and a truncate
of the new generation drops frames the consumer has not captured. The
driver reads the salts and the frame count of the WAL right before the
truncate and gives up when the generation moved or the WAL holds more than
the acknowledged frames. The feature is off by default.

The consumer may also give the log up itself:

```go
if err := d.Abandon(ctx); err != nil {
    return err
}
```

`Abandon` writes the whole log back into the database file and shrinks the
log. The frames of the log are written back without an acknowledgement: the
consumer is the one that gives them up. The driver forgets the acknowledged
position.

A reader that holds the log keeps the file: the frames are in the database
file and the space of the log is reused. The capture continues in the new
generation of the log when the log was shrunk, and in the generation the log
is in when it was not.

The business is held for the time of the checkpoint, and the wait for the
readers that are in flight is bounded by the stall budget. The stall of the
backfill is proportional to the size of the log: a log that grew past a
limit is a big log and the business waits while it is written back. The
result of the attempt is reported in `Stats.Reclaim`.

### The capture of the driver

A driver that nobody watches writes the frames of the WAL back on its own:
the checkpoints do not wait for the acknowledgement of the consumer, they do
not take a read mark and the reclaim does not run. The WAL of a primary
database that no peer consumes behaves like the WAL of a plain SQLite
database.

`StopCapture` closes the capture. The driver forgets its capture cursor, the
scan hands out no increments and the checkpoints do not wait for the
acknowledgement of the consumer. A reset of the log is absorbed silently.

`StartCapture` opens the capture. The acknowledged position is forgotten: the
stream has to be acknowledged again before the frames of the log are written
back into the database file. The capture cursor stays where it is: the
boundary of the baseline that established the stream is not given up.

`Capturing` reports whether the driver captures.

### The limit of the WAL

The log of the primary database has a limit of its own: `WALMaxBytes`, 512
megabytes by default. A value that is not greater than zero is the default.
`WithWALMaxBytes` sets it and `Driver.WALMaxBytes` returns the value the
driver runs with.

The limit counts the live frames of the log: the frames of the generation of
the log that is alive. The size of the WAL file is not the measure: the file is
the high water mark of the log and it does not shrink when the frames are
written back. `Stats.WALLiveBytes` reports the live frames and
`Stats.WALUnackedBytes` reports the frames the consumer did not acknowledge.

When the log grows over the limit, the driver gives the space back while a
consumer holds the frames of the log. The reclaim waits for the capture
acknowledgement of the consumer and writes the frames back when the consumer
has taken them. The frames the consumer did not acknowledge stay in the log:
the consumer may need them. The log was not reset and the consumer keeps the
increments it captured, so the stream of the segments continues.

A consumer that does not catch up keeps the log big. The reclaim gives up
when the acknowledgement does not come in time, the log grows and the driver
reports the situation in `Stats.LastError`. The next attempt waits for the
reclaim interval: the business writers are not blocked over and over again.
The consumer decides what to do with a log that does not fit into its budget.
The frames of the log stay in the log until the consumer acknowledges them:
close the driver when the consumer is gone for good, the space of the log is
given back then.

A driver that nobody consumes writes the whole log back: the frames of the log
are of no use to anybody. The same holds for a driver that does not trust its
increments: the frames that cannot be trusted may not keep the database from
taking them back.

When a reader holds the log, SQLite does not let the driver write the frames
back. The reclaim gives up, the next attempt waits for the reclaim interval
and the driver reports the situation in `Stats.LastError`.

### Snapshots

```go
snap, err := d.Snapshot(ctx, "/var/lib/relay/snapshots/app.db")
if err != nil {
    return err
}
```

A snapshot is a SQLite database file that holds the state of the database at
the position the snapshot returns. The file is a plain database file that
SQLite opens as it is, without a second format in between.

The snapshot copies the database file and overlays the pages of the WAL that
are not in the file yet. It does not stop the business writes and it does
not wait for the WAL to be written back.

The snapshot holds a read mark of its boundary: a read transaction on a
connection of its own. SQLite writes the frames of the log back only up to
the read mark of a reader, so the database file cannot hold a change that was
committed after the boundary of the snapshot. The checkpoint manager keeps
running while the snapshot copies the database file: the frames that are older
than the boundary go back into the database file. The reclaim does not run
while the snapshot holds the log: it could not write the whole log back and
it would stop the business writers for nothing. The reason of the attempt is
reported in `Stats.Reclaim`. The skipped attempt took no write lock: the
reclaim runs again as soon as the snapshot gave the log back.

The read mark belongs to one generation of the log. The reader of a log that
was written back entirely ignores the log, and the reset of the log does not
wait for it. A reset of the log while the mark is taken voids the snapshot:
the driver takes the snapshot again. The chain is not broken, the consumer
does not need a new baseline.

The snapshot reads the frames of the log one at a time and lays the pages it
needs over the copy: the memory it takes does not depend on the size of the
log.

Four snapshots run at the same time: every snapshot holds the read mark of
its boundary on a connection of its own. A snapshot that waits for a
connection waits for the duration of the snapshots that run before it, and
the context of its caller ends that wait.

The read mark of a snapshot belongs to the driver: a caller that gives up
while the copy runs does not take the mark back. The copy stays the state of
the database at its boundary.

The snapshot is bound to a capture position. The increments that follow that
position bring the database up to date without a gap and without a repeat.
The consumer persists the position of the snapshot and hands it to the driver
as the `ResumePosition` after a restart.

A snapshot moves the capture cursor of the driver to the position of the
snapshot. The transactions between the cursor and the snapshot are part of
the snapshot and are not handed out again.

The driver retries a snapshot when the result is not a valid database. A
snapshot that does not come out after `SnapshotRetries` attempts is an error.

### The anchor of the chain

```go
snap, err := d.Anchor(ctx, "/var/lib/relay/snapshots/app.db")
if err != nil {
    return err
}
```

The anchor is the baseline of the chain: the capture continues after the
boundary of the copy. The anchor is a snapshot that opens the capture of the
driver.

The capture opens in the same critical section that fixes the capture cursor:
the frames that were committed after the boundary stay in the log until the
capture took them. The checkpoint manager writes the log back only when the
consumer acknowledged the frames, so the reset of the log cannot take the
frames of the anchor away.

The anchor holds its read mark until the capture opens: the frames that were
committed after the boundary are not written back into the database file
before the capture took them. The integrity check reads the copy alone: it
runs after the read mark is given back.

### The copy of the database

```go
snap, err := d.Copy(ctx, "/var/lib/relay/snapshots/app.db")
if err != nil {
    return err
}
```

The copy is the database as it is now. It does not move the capture cursor of
the driver and it does not touch the boundary of the log: a peer that only
wants a copy of the database does not consume the chain of the spool. The
consistency of the copy is the one of a snapshot.

The copy holds a read mark of its own: a copy and an anchor run at the same
time and each of them holds its own mark.

### The quiesce

```go
if err := st.Quiesce(ctx); err != nil {
    return err
}
defer st.Resume()
```

A quiesce holds the statements of the business back that run outside of a
transaction. A blocked statement waits for the resume instead of failing, so
the window in which nothing runs stays free of errors.

The statements of a transaction that is already open are let through, so that
the transaction can finish. The call returns once the transactions and the
rows that were in flight have finished.

The gate is applied when a statement runs and not when it is prepared, so a
statement that was prepared before the quiesce is held back as well. A
statement that waits for the resume follows the context of its caller and can
be cancelled.

When the context is done before the work in flight drained, the call returns
the error of the context and the gate stays closed: the caller has to resume
it.

The abandon of the driver holds the business for the time of its checkpoint: a
reader holds a read mark on the log and a checkpoint cannot write the log
back while a reader is there. The hold belongs to the driver: a business that
is quiesced keeps its gate closed when the abandon gives the hold back. The
reclaim of the driver does not hold the readers.

The snapshot path does not need the quiesce.

### The statistics

`Stats` reports the state of the driver: the generation of the log, the
capture cursor, the acknowledged position, the frames of the log, the
checkpoint, the reclaim and the failure of the driver.

| Field | Meaning |
|---|---|
| `Notifications` | the number of commit notifications the WAL hook delivered to the consumer |
| `DroppedNotifications` | the number of notifications that the full channel of the notifications did not take |
| `ScanCompensations` | the number of capture rounds that returned transactions that no notification announced |
| `CommitFrames` | the number of frames of the current generation of the log that are committed: the boundary of the last complete transaction |
| `WALFrames` | the number of frames SQLite reports for the log |
| `WALLiveBytes` | the bytes the frames of the generation of the log that is alive hold |
| `WALUnackedBytes` | the bytes the log holds that the consumer did not acknowledge |
| `WALMaxBytes` | the size of the log above which the driver gives the space of the log back |
| `ReclaimWriteLocks` | the number of times a reclaim took the write lock of the database |
| `LastError` | the failure of the driver that is not over yet |
| `LastErrorAt` | when the last failure of the driver happened |

The counters tell how the commits of the primary database reached the
consumer. A notification that the full channel did not take costs a wake-up:
the periodic scan finds the commit anyway, and the round that found it is
counted as a scan compensation.

`CommitFrames` and `WALFrames` answer the same question from two sides.
`CommitFrames` is the boundary the driver read out of the bytes of the log
while it captured, `WALFrames` is the number of frames SQLite reports for
the log at the moment the statistics are taken. The two agree unless the log
moved between the two reads. The frames of a transaction that did not commit
are in neither of them.

`LastError` holds the failure of the driver itself that is not over yet: a
broken invariant of a managed connection, a checkpoint that failed, a panic in
the WAL hook, a snapshot that did not come out, a log that grew over its
limit. It is empty while the driver has no such failure.

A failure belongs to the operation it happened in: the failure is over when
an operation of the same kind worked once. A checkpoint that works does not
clear the failure of a snapshot that did not come out. A reclaim that gave
the space of the log back clears the failure of the log that grew over its
limit.

`LastErrorAt` is the time of the last failure of the driver. The time stays
when the failure is over: it tells when the driver ran into trouble the last
time.

A reclaim that gave up because the business was busy is not a failure of the
driver. A reader held the log, or the consumer did not acknowledge the frames
in time. The log is given back when the reclaim interval has passed and the
outcome of the attempt is reported in `Stats.Reclaim` with `Done`, `Reason`,
`Stall` and `At`. A log that grew over its limit is a failure of the driver:
it is over when the log is below its limit again or when a reclaim gives the
space of the log back.

## Not supported

The driver relies on being the only one that touches the primary database.
The following are outside of the contract. They are not intercepted, they
are not detected in time and they break the continuity of the increments.

### A write connection of your own

A connection to the primary database that the driver did not open and that
writes to it is not managed. It has no WAL hook, it holds no invariant and
the driver does not know about it.

**Consequence**: the driver cannot tell that the database was checkpointed
by that connection. The driver notices when the number of frames SQLite
wrote back grows without the driver asking for it and stops with an error
that names `nBackfill`. The increments that were not acknowledged are lost.

Every write of the application goes through the store: the write pool of the
store is the only handle that may write to the primary database.

### A read-only connection of your own

A connection that only reads the primary database writes nothing and it
checkpoints nothing. It does not break the invariants of the driver: the
frames of the log stay in the log until the driver writes them back.

A reader of the primary holds the log open. The reclaim of the driver may
not empty the log while the reader is there, and the space of the log is
given back when the reader is gone.

The read pool of the store is such a connection: it opens the database read
only, it holds no WAL hook and it is not part of the patrol of the driver.
A reader that holds the log keeps the reclaim from writing the whole log
back until the reader is gone.

### Another process on the same database file

Another process that writes to the same database file commits transactions
the driver does not see in its WAL hook. The periodic scan finds them, but
the driver cannot tell them apart from the transactions of the own process.

**Consequence**: the capture is not complete. A peer that is built from the
increments of the driver alone misses the transactions of the other process.

### A checkpoint from the outside

A checkpoint of the outside writes frames of the WAL back into the database
file that the driver has not acknowledged.

**Consequence**: the same as with a connection of your own. The driver
reports the condition and stops.

The driver stops for good when it finds an unmanaged checkpoint. The frames
that were written back without being acknowledged may be gone from the WAL,
so the increments that follow are not trustworthy any more and the consumer
needs a new snapshot.

### Changing the settings of a managed connection

`PRAGMA wal_autocheckpoint` on a connection of the driver replaces the WAL
hook of that connection with the automatic checkpoint of SQLite. The driver
reads the pragma back on its control connection and reports the condition.

**Consequence**: the automatic checkpoint writes frames back that the
consumer has not acknowledged. The driver puts the hook back, but the frames
that were written back in the meantime are gone from the WAL.

## Platform and versions

| | |
|---|---|
| Platform | Linux/amd64 |
| SQLite | 3.54.1, the version `mattn/go-sqlite3` v1.14.53 carries |
| WAL format | 3007000 |
| Go | 1.24 |

The driver builds its own copy of SQLite through the `mattn/go-sqlite3` fork
that carries the WAL hook. The import path stays `github.com/mattn/go-sqlite3`
and `go.mod` replaces it with the fork, so that a single SQLite ends up in
the binary.

The WAL format version is checked when the WAL header is read. A database
that uses another WAL format is rejected with an error.

## Benchmarks

### Method

The benchmarks run against a database on a tmpfs with the default page size
of 4096 bytes. Every transaction is a single `INSERT` into a table with one
text column.

```
go test -bench . -benchtime 3s -run '^$' ./driver/
```

Measured on Linux/amd64 with an Intel Core i7-3537U at 2.00 GHz, Go 1.27.0
and SQLite 3.54.1. The machine was busy while the numbers were taken, so
they are an upper bound.

### Results

| Benchmark | ns/op | |
|---|---|---|
| `BenchmarkWalHook` | 13.4 | the WAL hook of a commit |
| `BenchmarkCommit` | 28821 | 34697 tx/s, 4140 WAL bytes per transaction |
| `BenchmarkCaptureThroughput` | 116594 | 8577 tx/s |
| `BenchmarkScanEmpty` | 49431 | a capture round that finds nothing |
| `BenchmarkCaptureLatency` | 135498 | 135251 ns from the commit to the capture |
| `BenchmarkCheckpoint` | 135775 | |
| `BenchmarkSnapshot` | 3412584 | |

The WAL hook costs 13 nanoseconds and does not block the business write. It
only hands a notification to the consumer and returns. The hook does not
parse the WAL, it does not touch the disk and it does not wait for
anything.

A transaction that writes one page makes the WAL grow by 4140 bytes, one
frame header and one page. The WAL of a database that writes this many
transactions grows by 143 MB per second at the rate of the commit benchmark
and by 35 MB per second at the rate of the capture benchmark.

A capture round that finds nothing costs 49 microseconds. That is the price
the periodic scan pays for the promise that the driver finds a commit even
when no notification arrives.

A checkpoint writes the whole WAL back into the database file and costs 136
microseconds for a single frame.

### The delay of an increment

The delay between a commit and the peer that holds it has three parts:

| Part | Where it comes from | Measured |
|---|---|---|
| Capture delay | the notification of the WAL hook until `Scan` hands the transaction out | 84 us |
| Merge delay | the time the consumer waits to merge transactions into a segment | the linger of the consumer that fills the spool |
| Write delay | the time the spool needs to put the segment on the disk | the fsync of the spool |

The capture delay is the part the driver is responsible for. It is 84
microseconds at the rate of the benchmark, of which the commit itself is 29
microseconds.

The merge delay belongs to the consumer that fills the spool, the write delay
belongs to the spool. The capture delay is the input the linger of the
consumer is chosen against: a linger that is shorter than the capture delay
buys nothing, because the transaction is not captured yet when the segment is
closed.

The capture throughput of 9502 transactions per second and the WAL growth of
4140 bytes per transaction give the size of the WAL between two
checkpoints: the WAL grows by 35 MB per second, so the write-path
checkpoint threshold of 4 MiB is reached after about a tenth of a second.

The thresholds of the driver follow from these numbers:

| Setting | Default | Why |
|---|---|---|
| `ScanInterval` | 1s | the capture delay of 66 us is far below the interval, the scan is not the bottleneck |
| `ReclaimBytes` | 64 MiB | the live WAL is given back when the write-path checkpoint cannot restart it |
| `ReclaimInterval` | 5m | the lower bound for the space that is given back |
| `ReclaimTimeout` | 5s | the time the consumer has to acknowledge the frames that are held back |
