# SQLite Relay

A committed transaction is never lost: it is either in the spool of the primary side or it is already checkpointed into the primary database. The space of the write-ahead log is reused only after the spool has taken the increments.

SQLite Relay keeps a second copy of a live SQLite database in sync. The primary side reads the committed transactions out of the write-ahead log of the primary database, writes them into a durable spool as a stream of immutable segments and pushes the segments to the peers, which apply the pages of the increments into a plain SQLite file that is a copy of the primary database. The repository ships Go packages, the program `sqlite-relay` that runs a role of a relay and one example program, `examples/relay`, that runs both sides of a relay in one process. The releases of the repository carry the program as a prebuilt binary; an application that embeds the packages owns the process, the listener and the deployment.

The two sides share one stream of segments. The stream carries an **epoch** (its generation) and **sequence numbers** (the counter of the transactions of the stream). The driver turns the committed transactions of the log into **increments**, the **spool** stores them in **segments**, and the protocol server of the primary side pushes the segments to the peers.

A **peer** is a remote end that consumes the stream. It may be a cold backup or a read-only replica. The primary side serves every peer that connects, each peer has an acknowledgement of its own and a segment is collected when every peer acknowledged it. A primary side that never had a peer waits: it captures nothing and the write-ahead log of the primary database behaves like the log of a plain SQLite database.

The relay speaks the language of replication: the spool is the binlog of the primary side, the capture acknowledgement is the write into the binlog, the acknowledgement of a peer is the executed position of a replica, the epoch is the generation of the stream and giving the stream up is a full resynchronization.

```mermaid
flowchart LR
  P[primary db] -->|WAL| D[driver]
  D -->|increments| S[spool: segments]
  S -->|segments over the protocol| B[peer]
  B -->|pages of the increments| C[backup.db]
```

## When to use it

- **A hot backup on another machine.** A local SQLite database that has to
  survive the loss of the host holds a copy on another machine. The primary
  side pushes every committed transaction to the backup side as soon as it
  has captured it, and the business never waits for the network.
- **A standby copy for a reader.** A report or an analytics program reads a
  copy of the database while the application keeps writing. The backup is
  paused, the program reads the file of the backup database and the backup
  is resumed. The primary side keeps capturing while the backup is paused,
  so the copy catches up with the primary afterwards.
- **A read-only replica.** A program reads the copy while the application
  keeps writing and the relay never stops. The replica keeps the increments
  in the write-ahead log next to its database, the program reads whole
  transactions and never has to pause the relay.
- **An offsite copy for disaster recovery.** The backup runs at another site
  and survives a network outage: it reconnects on its own and continues at
  the sequence number it applied, and the segments the backup did not
  acknowledge stay in the spool of the primary side.

## When not to use it

- **Not a multi-writer setup.** The driver has to be the only component that
  writes to the primary database. A second writer, a second process on the
  same file or a connection of your own breaks the continuity of the
  increments, and the relay cannot tell the transactions of the two apart.
- **Not a replication mechanism with consensus.** The protocol serves one
  source and its peers, the shared token of the deployment is the only
  credential, and there is no quorum, no leader election and no resolution
  of a conflict.
- **Not a live-queryable cold backup.** The relay writes the file of the
  backup database while the backup is in sync, so a reader that opens it in
  that moment can see a torn page. The backup has to be paused before the
  file is read. A read-only replica does not have that problem: it keeps
  the increments in the write-ahead log next to its database.
- **Not a point-in-time-recovery tool.** The backup keeps no history: a
  snapshot replaces the old backup database, so the backup holds the state
  of the stream and not a series of points in time.

## Installation

```bash
go get github.com/cnlangzi/sqlite-relay@latest
```

The releases of the repository carry the program `sqlite-relay` as a prebuilt
binary. A release holds the four archives below; the archives of macOS are
absent from a release whose build of macOS failed:

| Archive | Platform |
|---|---|
| `sqlite-relay_v0.2.0_linux_amd64.tar.gz` | Linux on amd64 |
| `sqlite-relay_v0.2.0_linux_arm64.tar.gz` | Linux on arm64 |
| `sqlite-relay_v0.2.0_darwin_amd64.tar.gz` | macOS on Intel |
| `sqlite-relay_v0.2.0_darwin_arm64.tar.gz` | macOS on Apple silicon |

The Linux binaries are statically linked: they carry their own C library and
they run on every distribution. Every release carries a `checksums.txt` with
the sha256 of its archives, so that the download can be verified:

```bash
sha256sum -c checksums.txt
```

The `go.mod` of the consuming program needs the `replace` of the fork:

```go.mod
replace github.com/mattn/go-sqlite3 => github.com/cnlangzi/go-sqlite3 v1.14.53-relay.1
```

The `replace` has to sit in the main module of the consuming program. A
`replace` of a dependency is ignored, so a `replace` inside a module that is
only a dependency of the program has no effect.

The fork carries its own module path, so the requirement of the upstream path
has to be there as well, and `go mod tidy` cannot place it:

```bash
go get github.com/mattn/go-sqlite3
```

That command adds the requirement and the entries of the `go.sum`.
`go mod tidy` reports that the fork is used for two different module paths
and it changes nothing, so the `go.mod` of the consuming program keeps the
requirement by hand. The `go.mod` of this repository does the same.

The reason for the `replace` is the WAL hook. The driver installs it on every
connection it opens (`RegisterWalHook` in `driver/connection.go`) and reads the
committed transactions out of the write-ahead log through it. The hook exists
only in the fork: upstream `mattn/go-sqlite3` v1.14.53 does not carry it, so
the program does not compile without the `replace`.

The build needs Go 1.27 or later, the version of the `go 1.27` directive of
the `go.mod` of this repository.

## Quick start

Both sides read the shared token of the deployment from a file. The file has
to exist, it must not be empty and both sides have to hold the same bytes:
the handshake proves it with a message authentication code.

### The primary side

The primary side owns the primary database, its spool and the protocol
server.

```go
st, err := store.Open(ctx,
    store.WithDSN("file:/var/lib/app/app.db?_journal_mode=WAL"),
    store.WithReadDSN("file:/var/lib/app/app.db"),
)
if err != nil {
    return err
}
defer st.Close()

peer, err := source.Open(ctx, source.Config{
    Driver: st.Driver(),
    Spool: spool.Config{
        Root: "/var/lib/relay/spool",
        Mode: spool.ModeNormal,
    },
    Protocol: protocol.Config{
        TokenFile:  "/etc/relay/token",
        DatabaseID: "app.db",
        StreamID:   1,
    },
    SnapshotDir: "/var/lib/relay/snapshots",
})
if err != nil {
    return err
}
defer peer.Close()

ln, err := net.Listen("tcp", ":9000")
if err != nil {
    return err
}
return peer.Run(ctx, ln)
```

The application closes the source runtime first and the store second. The
runtime captures the transactions that are still pending, writes them into the
spool and marks the stream of the segments as complete, and it can only do
that while the write-ahead log of the primary database is still there: the
store removes the log when it closes its last connection. The application
stops writing to the primary database before it closes the runtime, because a
transaction that is committed afterwards is not in the stream.

### The business code

Every read and write of the business goes through the store. The store owns
the connections to the primary database: the writes go through the batch
writer, the reads go through a pool of read only connections.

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
```

The writer starts a batch as soon as the first action arrives. An action
that fails does not roll back the other actions of its batch.

The store holds the state of the primary database in memory and hands it
out: `st.Stats()` returns a snapshot of the throughput of the business, of
the latencies of the business, of the slow statements and of the capture of
the driver. The store writes no file of its own and it starts no server of
its own: the caller decides how to show the snapshot.

```go
snapshot := st.Stats()
fmt.Printf("transactions: %d (%v/s, peak %v/s), operations: %d (%v/s), reads: %d (%v/s)\n",
    snapshot.Transactions, snapshot.TransactionRate, snapshot.TransactionPeak,
    snapshot.Ops, snapshot.OpRate, snapshot.Reads, snapshot.ReadRate)
fmt.Printf("latencies: writes p50 %v p99 %v, reads p50 %v p99 %v\n",
    snapshot.WriteLatency.P50, snapshot.WriteLatency.P99,
    snapshot.ReadLatency.P50, snapshot.ReadLatency.P99)
```

The throughput is reported in three ways. The write transactions are the
product of the merging of the writer: they say how often the database was
written. The write operations are the load of the business: they say how many
writes the business ran. The queries are the reads of the business on the
read pool.

The rates and the peaks are measured over a window: the span the last sixty
samples cover. The samples are taken when the caller reads the statistics, so
the window is as long as the caller polls the store: a caller that reads the
statistics every second has a window of a minute, a caller that reads them
every ten seconds has a window of ten minutes. `Interval` reports the span
the numbers cover, so that the caller knows the resolution of the peak. The
first window is not established yet: the rates, the peaks and the percentiles
are zero until the caller reads the statistics the second time.

The peak is the highest rate between two samples of the window. A pair of
samples that is much shorter than the window is measured over the resolution
of the window: two reads of the statistics that happen right after each other
would otherwise report millions of events per second.

A connection that the application opens itself with `sql.Open("sqlite3", ...)`
is outside of the contract: it carries no WAL hook and the driver does not
know about it. The driver notices that the frames of the write-ahead log were
written back without its acknowledgement and stops with an error that names
`nBackfill`.

### The backup side

The backup side owns the copy of the primary database.

```go
peer, err := backup.Open(ctx, backup.Config{
    Root: "/var/lib/relay/backups",
    Protocol: protocol.Config{
        TokenFile:  "/etc/relay/token",
        DatabaseID: "app.db",
        StreamID:   1,
        PeerID:     "peer-1",
    },
})
if err != nil {
    return err
}
return peer.Run(ctx, "10.0.0.5:9000")
```

`Run` reconnects on its own with a growing backoff, so the caller does not
wrap it in a reconnect loop.

The cold backup seals a downloaded snapshot and continues with the increments
of the stream while the snapshot is verified in the background. The
increments after the baseline are staged in `backup.db.staging` and
acknowledged up to what is durable there; once the snapshot is verified the
backup promotes it and replays the staged increments. A verification failure
discards the snapshot and the staging log and asks for a new baseline.

### The replica side

The replica side owns a copy of the primary database that the business reads
while the relay writes to it.

```go
peer, err := slave.Open(ctx, slave.Config{
    Root: "/var/lib/relay/replicas",
    Protocol: protocol.Config{
        TokenFile:  "/etc/relay/token",
        DatabaseID: "app.db",
        StreamID:   1,
        PeerID:     "peer-1",
    },
})
if err != nil {
    return err
}
return peer.Run(ctx, "10.0.0.5:9000")
```

The replica is a SQLite database in the write-ahead log mode. The relay
writes the increments of the stream into the log next to it, so a reader that
opens the database sees the committed transactions and never half a
transaction. The business opens the database read-only:

```go
db, err := sql.Open("sqlite3", "file:/var/lib/relay/replicas/app.db/replica.db?mode=ro")
```

A connection that writes to the replica checkpoints the log when it closes
and removes it: the increments of the stream would be lost. The relay notices
that the database of the replica was written by another process and stops.

The relay checkpoints the log when it grew past
`slave.Config.WALCheckpointBytes`. A reader that holds the database keeps the
log from being emptied: the replica reports that in `CheckpointBusy` and the
log grows until the reader is done.

### The programs of the relay

The repository holds one program that runs the roles of a relay. The
subcommand names the role, the flags that name the deployment are the same
for both of them:

```bash
sqlite-relay backup -root /var/lib/relay/backups -token /etc/relay/token \
    -database app.db -stream 1 -peer-id backup-1 -addr 10.0.0.5:9000

sqlite-relay slave -root /var/lib/relay/replicas -token /etc/relay/token \
    -database app.db -stream 1 -peer-id replica-1 -addr 10.0.0.5:9000
```

The program is built with `make binary` or downloaded from the release. It
reports its build with `sqlite-relay version`: the version, the commit and the
date of the build.

`backup` is the cold backup: the business reads the file of the backup
database while the program is paused. `slave` is the replica: the business
reads the database of the replica while the program writes to it. Both of them
write their status into `<root>/<database>/status.json` and their log into
the standard error.

The cold backup may take full copies of the primary database instead of the
increments of the stream: the flag `-full` asks for it and the flag
`-full-interval` sets the time between two copies, a duration like `6h`, 24
hours by default. The copy replaces the whole database, so a business that
reads the file at the moment of the replacement reads the old file and has to
open it again to see the new one. The primary side captures nothing for a
peer that takes full copies: it does not write the log of the primary
database for it.

A snapshot travels over parallel connections: `-snapshot-lanes` sets their
number, eight by default and at most 64. Every lane downloads a range of the
snapshot and writes it at its offset, a lane that breaks continues at the
offset it wrote, and a peer that is restarted continues a partial snapshot
when the snapshot of the source is the same. A full copy travels over the
same lanes and resume record. The progress of the download is in the status
of the program (`Snapshot` in `status.json`) and in its log: a line when the
download starts or resumes, a line every ten seconds, a line when it ends and
a line when the stage of the installation changes. The status also reports
the stage of a pending baseline (`InstallStage`), whether the verification is
running (`Verifying`), the staged sequence number (`StagedSeq`) and the size
of the staging log (`StagingBytes`).

The source checks the name of the peer against `protocol.Config.AllowedPeers`.
A list that is not empty holds the peers that may connect: the name of
`-peer-id` has to be in it. An empty list allows every peer that knows the
token.

### The peers of a configuration file

A deployment that runs more than one peer reads them from a configuration
file. The subcommand `run` reads the file and runs every peer of it in one
process:

```bash
sqlite-relay run -config /etc/relay/peers.yaml
```

```yaml
peers:
  - role: backup
    root: /var/lib/relay/backups
    token: /etc/relay/token
    database: app.db
    stream: 1
    peer-id: backup-1
    addr: 10.0.0.5:9000
  - role: slave
    root: /var/lib/relay/replicas
    token: /etc/relay/token
    database: app.db
    stream: 1
    peer-id: replica-1
    addr: 10.0.0.6:9000
```

| Key | Meaning |
|---|---|
| `role` | the role of the peer: `backup` for the cold backup, `slave` for the replica |
| `root` | the directory of the peer: the database, its state and the status of the peer live below it |
| `token` | the path of the file that holds the shared token |
| `database` | the name of the database of the deployment, the identity of the stream |
| `stream` | the number of the stream of the deployment |
| `peer-id` | the name of the peer: the source tells the peers of a deployment apart by it |
| `addr` | the address of the source, `host:port` |
| `snapshot-lanes` | the number of the connections the peer uses to download a snapshot, 8 by default |
| `verify` | check the integrity of the database before a snapshot is installed, off by default |
| `full` | take a full copy of the primary database instead of the increments of the stream; it belongs to the cold backup alone |
| `full-interval` | the time between two full copies of the database, a duration like `6h`, 24h by default; it belongs to the cold backup alone |
| `checkpoint-bytes` | the size the log of the replica may grow to, 4 MB by default; it belongs to the replica alone |

The keys of an entry are the flags of the roles of the relay without their
leading dash. An entry that holds a key the program does not know ends the
program: a key that is spelled wrong would fall back to a default and the
peer would not reach the source. The file holds one list of peers: a file
with a second document ends the program, the peers of that document would
never run.

Two peers of the file may not share the directory `<root>/<database>` and may
not name the same deployment, that is the same `addr`, `database`, `stream`
and `peer-id`. The program checks the whole file before it opens a peer: an
invalid file leaves no directory behind and the program ends with the code
one.

Every peer of the file holds a directory of its own and writes its status
into `<root>/<database>/status.json`. The name of the peer is the prefix of
the lines of the log of the program.

The signals of the program reach every peer of the file: `SIGUSR1` pauses
every cold backup of the file and `SIGUSR2` resumes them, `SIGTERM` and
`SIGINT` stop the program with the code zero. The replicas of the file
answer neither of the two signals.

The source checks the name of every peer of the file against
`protocol.Config.AllowedPeers` as well: the `peer-id` of an entry has to be
in the list when the list is not empty.

### Pause the backup

The backup is paused before another program reads the file of the backup
database. After `Pause` the file `<Root>/<DatabaseID>/backup.db` belongs to
the business until `Resume`, and the relay does not write it while the
backup is paused.

```go
if err := peer.Pause(ctx); err != nil {
    return err
}
// the business may read /var/lib/relay/backups/app.db/backup.db
if err := peer.Resume(ctx); err != nil {
    return err
}
```

### Pause the peers

The primary side stops the relay to every peer on the command of the operator.
The peers that connect are refused, the runtime captures nothing and the
primary database works as if it had no peer: the write-ahead log of the
primary database is given back to SQLite on its own.

The application decides how the operator reaches the two methods: an HTTP
endpoint, a signal, an interface of its own.

```go
mux.HandleFunc("/relay/pause", func(w http.ResponseWriter, r *http.Request) {
    if err := peer.PausePeers(r.Context()); err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }
    w.WriteHeader(http.StatusNoContent)
})
mux.HandleFunc("/relay/resume", func(w http.ResponseWriter, r *http.Request) {
    if err := peer.ResumePeers(r.Context()); err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }
    w.WriteHeader(http.StatusNoContent)
})
```

The peers are not touched: they wait and they come back on their own. A peer
that connects while the runtime is paused is refused and it sees why. The
peers that were on the line get a resync, they connect again and they take a
new baseline. The increments that follow the baseline reach them as they did
before.

The pause does not survive a restart of the application: the runtime comes up
without a baseline and the peers take one.

The pause of the operator and the protection of the primary database are two
things apart. Both close the admission, and the runtime lifts the protection
on its own. It never lifts the pause.

### Disable a peer

The operator disables a single peer that does not apply the stream or that
holds the spool back. The disabled peer is refused at the handshake and it
holds no segment of the stream back: it holds neither the threshold of the
collection nor the protection of the primary database, its acknowledgement is
not written into the spool and its sessions and snapshot transfer end at
once. The other peers are not touched: the epoch does not move, the segments
stay and the peers that are on the line keep receiving the increments.

```go
mux.HandleFunc("/relay/disable", func(w http.ResponseWriter, r *http.Request) {
    if err := peer.DisablePeer(r.Context(), r.FormValue("peer")); err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }
    w.WriteHeader(http.StatusNoContent)
})
mux.HandleFunc("/relay/enable", func(w http.ResponseWriter, r *http.Request) {
    if err := peer.EnablePeer(r.Context(), r.FormValue("peer")); err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }
    w.WriteHeader(http.StatusNoContent)
})
```

The disabled state is stored in `<Root>/<DatabaseID>/disabled-peers.json` and
it survives a restart and a reset of the spool. The peer stays disabled until
the operator enables it. A peer that is enabled again connects on its own and
takes a new baseline when the segments it needs are gone.

A missing file enables every peer. A file that cannot be read or parsed
enables every peer as well and the failure stays in `Stats().LastError`.

## On-disk layout

The spool of the primary side, below `spool.Config.Root`:

```text
<Root>/<DatabaseID>/
  segments/%016d-%016d.seg   # the published segments (seqStart, seqEnd)
  tmp/%016d.tmp              # the segments that wait for the barrier
  state/stream.json          # the identity of the database, the epoch, the next seq
  state/capture.json         # the durable capture acknowledgement: seq and WAL position
  peers/<peer-id>.ack        # the acknowledgement of a peer: seq and epoch
  disabled-peers.json        # the peers the operator disabled
```

The backup database of the backup side, below `backup.Config.Root`:

```text
<Root>/<DatabaseID>/
  backup.db             # the backup database
  backup.db.new         # the snapshot that is on its way
  backup.db.new.resume  # the resume record of the snapshot that is on its way
  backup.db.staging     # the staged increments of a pending baseline
  state.json            # the state of the backup
  status.json           # the status of the program
```

The replica database of the replica side, below `slave.Config.Root`:

```text
<Root>/<DatabaseID>/
  replica.db             # the replica database
  replica.db-wal         # the write-ahead log of the replica: the increments
  replica.db-shm         # the shared memory of the replica
  replica.db.new         # the snapshot that is on its way
  replica.db.new.resume  # the resume record of the snapshot that is on its way
  state.json             # the state of the replica
  status.json            # the status of the program
```

## Operations and monitoring

| Source | Counter | Meaning |
|---|---|---|
| `source.Peer.Stats()` | `PeerSeq` | the highest sequence number every peer acknowledged |
| `source.Peer.Stats()` | `LagSeq` | the sequence numbers the peers did not acknowledge yet |
| `source.Peer.Stats()` | `Lag` | the time since the last acknowledgement of the slowest peer that holds the threshold back |
| `source.Peer.Stats()` | `Peers` | the state of every peer: the sequence number it confirmed, the time of its last acknowledgement, whether it is on the line, whether it was released and whether the operator disabled it |
| `source.Peer.Stats()` | `DisabledPeers` | the names of the peers the operator disabled |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `UnackedSegments` | the published segments the peer did not apply |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `UnackedBytes` | the bytes of those segments |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `UnackedAge` | the age of the oldest of those segments |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `Disabled` | the operator disabled the peer |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `Isolated` | the runtime isolated the peer: it does not hold the threshold of the collection back |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `CooldownUntil` | when the peer may connect again |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `CooldownStreak` | the number of times the peer was isolated in a row |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `LastProgressSeq` | the sequence number the peer applied the last time it made progress |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `LastProgressAt` | when the peer made progress the last time |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `SnapshotBytes` | the bytes of the snapshot that are on the disk of the peer |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `SnapshotTotal` | the size of the file of the snapshot |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `SnapshotLanes` | the number of the lanes of the snapshot download |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `SnapshotRate` | the rate of the snapshot download in bytes per second |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `SnapshotETA` | the estimated time the snapshot download needs |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `IncrementRate` | the rate the peer applies the increments, in bytes per second |
| `source.Peer.Stats().Peers` (`source.PeerStat`) | `IncrementETA` | the estimated time the peer needs to apply the published segments it did not apply yet |
| `source.Peer.Stats()` | `Pending` | the work the spool holds: the segments that are not published yet, the bytes of the closed segments, the bytes of the segment that is open, the age of the oldest one and whether the spool should sync |
| `source.Peer.Stats()` | `SpoolFull` | the spool reached its limit and the capture stands still |
| `source.Peer.Stats().Driver` (`driver.Stats`) | `WALUnackedBytes` | the bytes the log holds that the consumer did not acknowledge |
| `source.Peer.Stats().Driver` (`driver.Stats`) | `WALLiveBytes` | the bytes the frames of the generation of the log that is alive hold |
| `source.Peer.Stats().Driver` (`driver.Stats`) | `DiskFreeBytes` | the bytes that are left on the volume of the primary database |
| `source.Peer.Stats().Driver` (`driver.Stats`) | `LastError` | the failure of the driver that is not over yet |
| `source.Peer.Stats().Driver` (`driver.Stats`) | `LastErrorAt` | when the last failure of the driver happened |
| `source.Peer.Stats()` | `Capturing` | the runtime captures the increments of the primary database |
| `source.Peer.Stats()` | `Paused` | the relay to the peers is paused by the operator |
| `source.Peer.Stats()` | `Protected` | the runtime protects the primary database: the admission is closed and the capture is closed |
| `source.Peer.Stats()` | `ProtectionReason` | why the protection holds |
| `source.Peer.Stats()` | `ProtectionSince` | when the protection began |
| `source.Peer.Stats()` | `ProtectionCount` | the number of protections the runtime entered |
| `source.Peer.Stats()` | `NextProbeAt` | when the next probe of the recovery may run |
| `source.Peer.Stats()` | `RecoveredAt` | when the last protection was lifted |
| `source.Peer.Stats()` | `SnapshotRequired` | the stream is broken and the peers need a new baseline |
| `source.Peer.Stats()` | `SnapshotReason` | why the stream is broken |
| `source.Peer.Stats()` | `Abandons` | the streams the runtime gave up |
| `source.Peer.Stats()` | `Resyncs` | the resyncs the source asked the peers for |
| `source.Peer.Stats()` | `Connected` | at least one peer is on the line |
| `source.Peer.Stats()` | `LastError` | the failure of the runtime that is not over yet |
| `source.Peer.Stats()` | `LastErrorAt` | when the last failure of the runtime happened |
| `backup.Peer.Stats()` | `Attempts` | the connections opened since the backup started |
| `backup.Peer.Stats()` | `ApplyErrors` | the transactions that could not be applied |
| `backup.Peer.Stats()` | `CorruptSegments` | the segments that did not hold what they said |
| `backup.Peer.Stats()` | `SnapshotRequired` | the number of the times the backup asked for a snapshot |
| `backup.Peer.Stats()` | `StagedSeq` | the highest sequence number durable in the staging log of a pending baseline |
| `backup.Peer.Stats()` | `StagingBytes` | the size of the staging log |
| `backup.Peer.Stats()` | `InstallStage` | the stage of the snapshot installation: `downloading`, `sealed`, `verifying` or `assembling` |
| `backup.Peer.Stats()` | `Verifying` | the sealed snapshot is verified in the background |
| `backup.Peer.Stats()` | `VerifyError` | why the last verification or assembly of a baseline failed |
| `backup.Peer.Stats()` | `Snapshot` | the progress of the snapshot download of the backup |
| `backup.Peer.Stats()` | `LastError` | the failure of the backup that is not over yet |
| `backup.Peer.Stats()` | `LastErrorAt` | when the last failure of the backup happened |
| `slave.Peer.Stats()` | `Attempts` | the connections opened since the replica started |
| `slave.Peer.Stats()` | `ApplyErrors` | the transactions that could not be applied |
| `slave.Peer.Stats()` | `CorruptSegments` | the segments that did not hold what they said |
| `slave.Peer.Stats()` | `SnapshotRequired` | the number of the times the replica asked for a snapshot |
| `slave.Peer.Stats()` | `Snapshot` | the progress of the snapshot download of the replica |
| `slave.Peer.Stats()` | `Checkpoints` | the number of the checkpoints that were run |
| `slave.Peer.Stats()` | `CheckpointBusy` | the number of the checkpoints a reader of the replica held up |
| `slave.Peer.Stats()` | `WALBytes` | the size of the write-ahead log of the replica |
| `slave.Peer.Stats()` | `LastError` | the failure of the replica that is not over yet |
| `slave.Peer.Stats()` | `LastErrorAt` | when the last failure of the replica happened |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `Bytes` | the bytes the spool holds on the disk |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `UnackedBytes` | the bytes of the published segments that no peer acknowledged |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `UnackedAge` | the age of the oldest segment that no peer acknowledged |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `Warn` | the spool holds more bytes than it should |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `WarnBytes` | the size the spool warns about |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `MaxBytes` | the size the spool may not grow beyond |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `DiskFreeBytes` | the bytes left on the file system of the spool |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `Broken` | the stream of the segments has a hole |
| `source.Peer.Stats().Spool` (`spool.Stats`) | `BrokenReason` | why the stream of the segments is broken |
| `store.Store.Stats()` | `Uptime` | the time since the store was opened |
| `store.Store.Stats()` | `Transactions` | the write transactions the writer dispatched |
| `store.Store.Stats()` | `TransactionRate` | the write transactions of the window per second |
| `store.Store.Stats()` | `TransactionPeak` | the highest number of write transactions per second the window saw |
| `store.Store.Stats()` | `Ops` | the write operations the business ran |
| `store.Store.Stats()` | `OpRate` | the write operations of the window per second |
| `store.Store.Stats()` | `OpPeak` | the highest number of write operations per second the window saw |
| `store.Store.Stats()` | `Reads` | the queries the business ran on the read pool |
| `store.Store.Stats()` | `ReadRate` | the queries of the window per second |
| `store.Store.Stats()` | `ReadPeak` | the highest number of queries per second the window saw |
| `store.Store.Stats()` | `Interval` | the span the rates and the peaks cover |
| `store.Store.Stats()` | `WriteLatency` | the percentiles of the write operations of the window |
| `store.Store.Stats()` | `ReadLatency` | the percentiles of the queries of the window |
| `store.Store.Stats()` | `Batch` | the state of the batch writer |
| `store.Store.Stats()` | `Driver` | the state of the driver of the primary database |
| `store.Store.Stats()` | `Slow` | the state of the log of the slow statements |
| `store.Store.Stats()` | `ReadPool` | the statistics of the read pool |
| `store.Store.Stats().Slow` (`store.SlowStats`) | `Count` | the statements that took longer than the threshold |
| `store.Store.Stats().Slow` (`store.SlowStats`) | `Dropped` | the slow statements the queue of the log could not take |
| `store.Store.Stats().Slow` (`store.SlowStats`) | `Max` | the time the slowest statement of the window took |
| `store.Store.Stats().WriteLatency`, `store.Store.Stats().ReadLatency` (`store.LatencyStats`) | `Count` | the operations of the window |
| `store.Store.Stats().WriteLatency`, `store.Store.Stats().ReadLatency` (`store.LatencyStats`) | `P50` | the median latency of the window |
| `store.Store.Stats().WriteLatency`, `store.Store.Stats().ReadLatency` (`store.LatencyStats`) | `P95` | the latency the 95 percent of the operations of the window are under |
| `store.Store.Stats().WriteLatency`, `store.Store.Stats().ReadLatency` (`store.LatencyStats`) | `P99` | the latency the 99 percent of the operations of the window are under |
| `store.Store.Stats().WriteLatency`, `store.Store.Stats().ReadLatency` (`store.LatencyStats`) | `Max` | the largest latency of the window |

The state of the program comes from two places. `store.Store.Stats()` reports
the primary database: the throughput of the business, the latencies of the
writes and of the reads, the slow statements and the state of the capture.
`source.Peer.Stats()` reports the relay: the stream, the spool and the state of
every peer.

The spool of the primary side grows while a peer is offline: the source
keeps the segments that peer did not acknowledge. `spool.Config.MaxBytes` is
the brake: the spool refuses the transactions that do not fit into it. It is
one gigabyte by default. `spool.Config.WarnBytes` is the line the spool warns
about, it is 512 megabytes by default, and `spool.Stats.Warn` reports that the
spool is over it. A threshold that is not greater than zero is the default:
the spool always has a brake.

The volume of every peer is in the statistics of the runtime: the published
segments the peer did not apply, their bytes and the age of the oldest one.
The volume of a peer that was released is a lower bound: the segments it
missed may have been collected already.

A full spool stops the capture without stopping the business. The runtime
keeps the transactions that do not fit into the spool and writes them as soon
as the spool has room again. It hands no capture acknowledgement to the
driver in the meantime, so the frames of the write-ahead log stay in the log.

The write-ahead log of the primary database has a limit of its own:
`driver.WithWALMaxBytes` and `store.WithWALMaxBytes` set it, 512 megabytes by
default. The limit of the spool has to be the bigger one: the spool and the
log live on different disks and the runtime refuses a configuration whose
limits contradict each other. The driver reclaims the log over the limit while a consumer holds
the frames of the log: it waits for the acknowledgement of the consumer and
writes the frames back when the consumer has taken them. A consumer that does
not catch up keeps the log big: the frames stay in the log, the log grows and
the runtime reports it. A driver that nobody consumes writes the whole log
back: the frames are of no use to anybody.

The runtime protects the primary database when the log is at its budget and
the capture stands still: the frames of the log that the capture did not take
away fill the budget of the log and they do not shrink. A capture that frees a
little space in every round does not keep up with a business that writes
faster: the sequence number of the spool moves and the log grows all the same.
A reader of the primary database that holds the log open does not hold the
capture back: the capture takes the frames of the log away. The check runs on
its own: the spool tells the runtime at once that it refuses a transaction.
The protection closes the admission: the peers that connect are refused and no
baseline is produced for them. The sessions that run are ended, the capture is
closed and the stream of the segments is gone: the epoch is raised and the peers
take a new baseline when they come back. The log is not written back: the
driver has no consumer and it gives the space of the log back on its own, the
business does not stand still for the protection. The protection does not
depend on the cleanup succeeding: the capture is closed even when the spool
cannot empty itself. The runtime lifts the protection on its own when the log
is out of the danger: one peer probes the stream and takes a new baseline. The
pause of the operator holds: the runtime never lifts it.

The volume of the primary database matters: the log may grow to its budget
while the capture stands still. The runtime protects the primary database at
once when the volume of the primary database does not hold that space any
more. The volume of the spool and the volume of the snapshots are judged on
their own: the space of the volume of the spool says nothing about the space
of the volume of the primary database.

A peer that does not apply the stream holds the threshold of the collection
back: the segments it did not apply may not be collected and the spool grows.
The runtime isolates such a peer: it takes the peer out of the threshold, it
collects the segments and it ends the session of the peer. The peer waits for
its cooldown before it may connect again: 30 seconds, a minute, 5 minutes and
30 minutes at the most, the time grows with the number of failures in a row.
The epoch of the stream does not change when a single peer is isolated.

A transaction that is bigger than the whole spool gives the stream up: it
never fits into the spool. The runtime writes the log back into the primary
database, raises the epoch and the peers take a new baseline when they come
back. `source.Peer.Stats().Abandons` counts the streams that were given up
that way.

SQLite has no slow query log. The store writes one when
`store.WithSlowLog` is set: the threshold is the time a statement has to
take, and the lines go into the writer the caller gives. A writer that is
nil writes to the standard error.

```go
st, err := store.Open(ctx,
    store.WithDSN("file:/var/lib/app/app.db?_journal_mode=WAL"),
    store.WithReadDSN("file:/var/lib/app/app.db"),
    store.WithSlowLog(100*time.Millisecond, nil),
)
```

A line holds the pool the statement ran on, what it did, the time it took
and the statement itself. The arguments of the statement are not in it.

```
2026-12-13T17:01:02.345+08:00 sqlite-relay: slow statement: pool=read kind=query duration=152.412ms sql="SELECT balance FROM accounts WHERE name = ?"
```

The business never waits for the log: the statements that the log cannot
take are dropped, and the log tells how many it dropped. The log is off when
the option is not given.

The store counts the slow statements in its snapshot:
`store.Store.Stats().Slow` holds how many statements took longer than the
threshold, how many of them the log could not write and how long the
slowest one took.

## Caveats

1. **Only the driver may write to or checkpoint the primary database.** A
   connection of your own or a checkpoint from the outside makes the driver
   stop with an error that names `nBackfill`, because the frames of the log
   were written back without its acknowledgement: the increments that follow
   are not trustworthy and the consumer needs a new snapshot. A second
   process on the same file commits transactions the driver cannot tell
   apart from its own, so the capture is not complete and the peers miss
   them. A `PRAGMA wal_autocheckpoint` on a managed connection replaces the
   WAL hook of that connection: the driver puts the hook back, but the frames
   that were written back in the meantime are gone from the log.
2. **Do not write to the primary database while the source runtime is
   closed.** The stream of the segments has to cover the primary database when
   the runtime closes. A transaction that is committed afterwards is not in
   the stream, the write-ahead log that holds it is reset when the driver
   closes and the runtime cannot see it: the peers need a new baseline.
3. **Pause the backup before another program reads the backup database.** The
   relay writes the file of the backup database while the backup is in sync,
   so a reader that opens it in that moment can see a torn page.
4. **Do not write to the backup database.** A write of the business is not
   part of the stream and it is lost with the next snapshot. A business that
   needs to write takes a copy of the file and works on the copy.
5. **The backup keeps no history.** The backup does not keep the old
   versions of the backup database: a snapshot replaces it and the old one is
   gone.
6. **The connection is not encrypted.** The handshake proves the shared
   token of the deployment with HMAC-SHA256; there is no TLS and there is no
   certificate. An application that needs an encrypted connection wraps the
   listener it hands to `peer.Run`.
7. **The primary database has to be a file on disk in WAL mode.** A database
   that lives in memory has no WAL and cannot be captured.
8. **The consuming program needs the `replace` of the fork.** See
   [Installation](#installation). Without it the program does not compile.
9. **The tested platform is Linux/amd64 with SQLite 3.54.1**, the version
    `mattn/go-sqlite3` v1.14.53 carries. The API of the library is not
    frozen: every release carries the packages of its tag.

## Documentation

- [docs/driver.md](docs/driver.md) — the primary driver: the capture of the
  write-ahead log, the invariants of the managed connections, the store of
  the business and the statistics.
- [docs/source.md](docs/source.md) — the primary side: the capture, the
  acknowledgements, the restart and the continuity of the stream.
- [docs/backup.md](docs/backup.md) — the backup side: the installation of a
  snapshot, the pause and the resume, the state file.
- [docs/slave.md](docs/slave.md) — the replica side: the log of the replica,
  the lag, the checkpoint and the state file.
- [docs/protocol.md](docs/protocol.md) — the wire protocol: the handshake,
  the frames, the messages and the reconnection.
- [docs/spool.md](docs/spool.md) — the durable file queue: the segment
  format, the modes of the barrier and the recovery.

## Development

```bash
make build   # compile every package
make binary  # build the program into dist/
make tests   # run the tests with the race detector
make e2e     # run the end-to-end tests of the relay
make lint    # check the formatting and run golangci-lint
```

`make tools` installs the pinned golangci-lint.

## License

Apache-2.0, see [LICENSE](LICENSE).
