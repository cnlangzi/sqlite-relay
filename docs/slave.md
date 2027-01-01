# Slave

The slave is the replica end of a relay. It holds a copy of the primary
database of the source: a SQLite database in the write-ahead log mode that
the business reads while the relay writes to it.

The relay writes the increments of the stream into the log next to the
database. SQLite reads a transaction of the log as a whole, so a reader never
sees half a transaction: it sees the database as it was after the last
transaction that reached the replica.

The replica is allowed to lag behind the primary. The business that reads it
sees the data of the stream up to the sequence number the replica applied, not
the data of the primary. A read of the replica does not see the writes of the
process: the replica offers no read-your-writes.

The relay is the only writer of the replica. A program that writes to the
replica checkpoints the log when it closes and removes it: the increments of
the stream would be lost. The relay notices that the database of the replica
was written by another process and stops.

The primary side of a relay is described in [docs/source.md](source.md), the
cold backup in [docs/backup.md](backup.md).

## The program

The program `sqlite-relay slave` is the deployment form of the replica:

```bash
sqlite-relay slave -root /var/lib/relay/replicas -token /etc/relay/token \
    -database app.db -stream 1 -peer-id replica-1 -addr 10.0.0.5:9000
```

| Flag | Meaning |
|---|---|
| `-root` | the directory of the replica: the database, its state and the status of the program live below it |
| `-token` | the path of the file that holds the shared token |
| `-database` | the name of the database of the deployment, the identity of the stream |
| `-stream` | the number of the stream of the deployment |
| `-peer-id` | the name of the peer: the source tells the peers of a deployment apart by it |
| `-addr` | the address of the source, `host:port` |
| `-checkpoint-bytes` | the size the log of the replica may grow to before it is checkpointed, 4 MB by default |
| `-snapshot-lanes` | the number of the connections the replica uses to download a snapshot, 8 by default |
| `-verify` | check the integrity of the replica before a snapshot is installed, off by default |

The program writes its status into `<root>/<database>/status.json` and its
log into the standard error. The status is the JSON of the statistics of the
replica: it holds the sequence number the replica applied, the age of its
last acknowledgement, the number of the checkpoints it ran and the size of
its log. The durations in it are nanoseconds. It is a live snapshot of the
running program, it is rewritten every second and it does not have to
survive a crash. The status carries the progress of a snapshot download in
its `Snapshot` field. The log of the program gets a line when a snapshot
download starts or resumes, a line every ten seconds while it downloads and a
line when it ends.

The program stops when it is sent `SIGTERM` or `SIGINT`. It ignores
`SIGUSR1` and `SIGUSR2`: they belong to the cold backup and the replica has
no pause. It reconnects on its own with a growing backoff, so that it
survives a source that is not there for a moment.

The flags of the program are the flags of the cold backup program
`sqlite-relay backup`, apart from the one that belongs to the replica alone:
the replica produces a log and it checkpoints it, the cold backup does not.

The source checks the name of the peer against `protocol.Config.AllowedPeers`.
A list that is not empty holds the peers that may connect: the name of
`-peer-id` has to be in it. An empty list allows every peer that knows the
token.

## The replica of a configuration file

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
    checkpoint-bytes: 4194304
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
| `snapshot-lanes` | the number of the connections the replica uses to download a snapshot, 8 by default |
| `verify` | check the integrity of the replica before a snapshot is installed, off by default |
| `checkpoint-bytes` | the size the log of the replica may grow to, 4 MB by default; it belongs to the replica alone |

The keys of an entry are the flags of the program without their leading dash.
An entry that holds a key the program does not know ends the program: a key
that is spelled wrong would fall back to a default and the peer would not
reach the source. The file holds one list of peers: a file with a second
document ends the program, the peers of that document would never run.

Two peers of the file may not share the directory `<root>/<database>` and may
not name the same deployment, that is the same `addr`, `database`, `stream`
and `peer-id`. The program checks the whole file before it opens a peer: an
invalid file leaves no directory behind and the program ends with the code
one.

The replica of the file holds a directory of its own and writes its status
into `<root>/<database>/status.json`. The name of the peer is the prefix of
the lines of the log of the program.

The replica answers neither `SIGUSR1` nor `SIGUSR2`, not even in a program
that runs the peers of a configuration file: the two signals belong to the
cold backups of the file.

The source checks the name of every peer of the file against
`protocol.Config.AllowedPeers` as well: the `peer-id` of an entry has to be
in the list when the list is not empty.

## The directory layout

```text
<Root>/<DatabaseID>/
  replica.db             # the replica database
  replica.db-wal         # the write-ahead log of the replica: the increments
  replica.db-shm         # the shared memory of the replica: the index of the log
  replica.db.new         # the snapshot that is on its way
  replica.db.new.resume  # the resume record of the snapshot that is on its way
  state.json             # the state of the replica
  status.json            # the status of the program
```

The directory of a database is `<Root>/<DatabaseID>`. The name of the
database is also its identity: the identifier of the database is the first
sixteen bytes of the SHA-256 of its name.

`replica.db` is a SQLite database in the write-ahead log mode: the header of
the database says so and the relay refuses a snapshot that does not.

`replica.db-wal` holds the increments of the stream that the replica applied
and that are not in the database file yet. `replica.db-shm` holds the index
of the log: SQLite builds it and the relay invalidates it when it writes
frames into the log, so that SQLite builds it again from the log.

`replica.db.new` holds the snapshot that is being received. It is not a
database until the installation is finished. `replica.db.new.resume` is the
resume record of the snapshot: it names the manifest of the partial snapshot
and the bytes every lane holds.

## The state file

The state file is the memory of the replica. It is written atomically: the
content goes into a temporary file in the same directory, the file is synced,
it is renamed over the target and the directory is synced.

```json
{
  "version": 1,
  "phase": "ready",
  "databaseID": "app.db",
  "streamID": 1,
  "epoch": 3,
  "appliedSeq": 42,
  "pageSize": 4096,
  "dbPath": "/var/lib/relay/replicas/app.db/replica.db",
  "snapshotBytes": 1048576,
  "snapshotSHA256": "…",
  "walSalt1": 305419896,
  "walSalt2": 591751049
}
```

| Field | Meaning |
|---|---|
| `phase` | `empty`, `installing` or `ready` |
| `databaseID` | the name of the database the replica holds |
| `streamID` | the number of the stream the replica belongs to |
| `epoch` | the generation of the stream the replica is part of |
| `appliedSeq` | the sequence number the replica applied and persisted |
| `pageSize` | the size of the pages of the database |
| `dbPath` | the path of the file of the replica database |
| `snapshotBytes` | the size of the snapshot of the baseline |
| `snapshotSHA256` | the checksum of the snapshot of the baseline |
| `walSalt1`, `walSalt2` | the generation of the log of the replica |

The salts name the generation of the log. The relay is the only writer of
the replica, so it writes the log of one generation. A log that holds the
generation of another writer is refused: the relay stops with
`ErrForeignLog` instead of writing into a log that it does not own.

The phase tells what the replica holds:

- `empty` means that the replica has no baseline. It holds no database and it
  asks for a snapshot when it connects.
- `installing` means that a snapshot was on its way. The database of the
  replica is the old one until the installation is finished.
- `ready` means that the replica has a baseline and that it applies the
  increments of the stream to it.

## The snapshot and the baseline

The replica asks for a snapshot in the hello of its connection when it has no
baseline. The source answers with the manifest of the snapshot and with the
bytes of its file. The replica downloads the snapshot over `SnapshotLanes`
connections, eight by default and at most 64: every lane covers the range
`[Bytes*k/lanes, Bytes*(k+1)/lanes)` of the file and writes its bytes at their
offsets into `replica.db.new`. The lanes write concurrently.

The replica keeps a resume record in `replica.db.new.resume`. The record names
the manifest of the partial snapshot, the number of the lanes and the bytes
every lane holds. It is written after the data of the snapshot is synced,
every 8 MB and every two seconds. A lane that breaks reconnects and
continues at the offset it wrote. A replica that is killed and started again
continues from the prefixes the record names if its manifest and the number of
the lanes match, and starts over when they do not: the partial file and the
record of another snapshot are discarded. A snapshot whose identity does not
match the manifest of the source is discarded the same way: the replica keeps
the database it had and the round fails.

The installation of a snapshot happens in two steps, so that a replica that
was killed in the middle of it holds either the old database or the new one:

1. The file of the snapshot is checked against the manifest: every lane holds
   its whole range, the size matches and is a multiple of the page size, the
   SHA-256 of the whole file matches the checksum and the header of the
   snapshot names the write-ahead log mode. A snapshot that does not match
   its manifest is discarded: `replica.db.new` and `replica.db.new.resume`
   are removed and the round fails.
2. The state file is written with the phase `installing`, the epoch, the
   baseline and the checksum of the file that is installed.
3. The log and the shared memory of the generation that is replaced are
   closed and removed, the file of the snapshot replaces the replica database
   with a rename and the directory is synced. The resume record is removed.
4. The state file is written with the phase `ready` and the baseline as the
   applied sequence. The replica opens its log and its database again.

The replica may check the integrity of the snapshot before it installs it. The
check runs `PRAGMA integrity_check` on the temporary file. It is off by
default.

When the replica starts and the state says `installing`, it finishes the
installation: the temporary file is renamed over the replica database when it
is still there, and the checksum of the replica database is compared with the
state when it is gone. A replica database that does not match the state is
refused with `ErrSnapshotRequired`: the installation did not finish and only a
new snapshot brings the replica back. A replica that was not installing keeps
a partial snapshot whose resume record is valid: the download continues at
the next connection. A temporary file without a valid record is removed.

The baseline of the snapshot is the sequence number of the last transaction of
the stream the snapshot holds. The increments that follow it are applied to
the replica, so that the stream continues without a gap and without a repeat.

## The business reads the replica

The business opens the database of the replica with a read-only connection:

```go
db, err := sql.Open("sqlite3", "file:/var/lib/relay/replicas/app.db/replica.db?mode=ro")
```

The rules of the service mode are:

- **The replica database is read only.** The relay is the only writer of the
  replica. A connection that writes to it checkpoints the log when it closes
  and removes it: the increments of the stream are lost. The relay notices
  that the database was written by another process and stops with
  `ErrForeignWrite`.
- **The business reads the data of the stream, not the data of the primary.**
  The replica lags behind the primary: a read does not hold the writes of the
  process and it may return the state of the database as it was a moment
  ago.
- **The replica has to be on a file system that the business can read.** A
  business that reads the replica on another machine needs a shared file
  system: the replica is a file, not a service. The relay does not serve the
  replica to anybody.
- **The readers open the database again after a new baseline.** A snapshot
  replaces the database of the replica and the log next to it. A reader that
  holds the old file open reads a file that is not the replica any more.

## The lag of the replica

The lag of the replica is the distance between the sequence number it
applied and the end of the stream of the source. The replica knows the first
half of it, the source knows the second one.

The status of the replica holds the sequence number it applied and the age
of its last acknowledgement:

```json
{
  "AppliedSeq": 42,
  "LastAck": "2025-01-01T12:00:00Z",
  "Lag": 1500000000
}
```

`Lag` is the time that passed since the last acknowledgement of the replica.
The number of the transactions the replica did not apply is on the source
side: `source.Stats().Peers` holds the sequence number every peer applied
and the number of the sequence numbers it did not apply (`LagSeq`).

A replica that is far behind still serves the data it has. It catches up
when the source pushes the segments of the stream again.

## The log and the checkpoint

The relay writes the increments of the stream into the log of the replica and
it does not open the database with SQLite while it writes. It opens a
connection when it checkpoints the log: the connection builds the index of
the log and it writes the frames of the log back into the database file.

The relay checkpoints the log when it grew past `WALCheckpointBytes`, 4 MB
by default. The checkpoint does not block: a reader that holds the replica
keeps the log from being emptied, the relay reports that in `CheckpointBusy`
and the log grows until the reader is done. The size of the log is in the
statistics of the replica (`WALBytes`).

A checkpoint that empties the log starts a new generation of it. The relay
writes the salts of the new generation into the state file and it continues
the log of that generation.

## A copy of the replica

A copy of the replica is a copy of a database and of the log next to it: the
copy is only complete when both of them are copied together. The relay
writes the increments of the stream into the log and it writes them into the
database file when it checkpoints the log, so the database file alone does
not hold the transactions that are still in the log.

The relay checkpoints the log when it grew past its threshold. A copy that
is taken while the log holds frames of the stream needs the log next to the
database.

## The stream that breaks

The stream of the source is not continuous any more when the source resets
its spool, when the source cannot provide the sequence number the replica
needs or when a segment does not hold what it says. The source answers with
a `ResyncRequired` and the session ends.

The replica asks for a new snapshot in the hello of its next connection, the
source produces one and the replica installs it over the old database. The
replica adopts the epoch of the new snapshot. The old database is not kept:
the replica holds the state of the stream it is part of.

The installation of a snapshot replaces the database and removes the log and
the shared memory of the generation that is replaced. The readers of the
replica have to open the database again when that happens: a reader that
holds the old file open reads a file that the relay does not write to any
more.

The replica does not wait for a human: the source is at the other end of the
stream and a new baseline is one automatic step.

## The durability

The replica persists the applied sequence at the boundary of a segment, not
at the boundary of a transaction. The log of the replica is synced, the
state file is written with the new applied sequence and only then the
segment is acknowledged. The acknowledgement of the source means that the
transactions up to the sequence number it names are applied and that the
sequence number is persisted.

A replica that was killed after it wrote the frames of a segment and before
it wrote the state holds the frames of the segment but the state still names
the sequence number of the previous segment. The segment is applied again
when the replica starts. The replay is idempotent: the same frames are
written into the same log and the content does not change. No transaction is
skipped.

## The statistics

`Stats` reports the state of the replica:

| Field | Meaning |
|---|---|
| `AppliedSeq` | the sequence number the replica applied and persisted |
| `Epoch` | the generation of the stream the replica is part of |
| `LastAck` | the time of the last acknowledgement the replica sent |
| `Lag` | the time since the last acknowledgement |
| `Connected` | the source is on the line |
| `Attempts` | the number of the connections the replica opened since it started |
| `ApplyErrors` | the number of the transactions that could not be applied to the replica |
| `CorruptSegments` | the number of the segments that did not hold what they said |
| `LastError` | the failure of the replica that is not over yet |
| `LastErrorAt` | when the last failure of the replica happened |
| `LastSnapshot` | the time of the last snapshot that was installed |
| `LastSnapshotBytes` | the size of the last snapshot that was installed |
| `Snapshots` | the number of the snapshots that were installed |
| `SnapshotRequired` | the number of the times the replica asked for a snapshot |
| `SnapshotReason` | the reason of the last request for a snapshot |
| `Snapshot` | the progress of the snapshot download: whether it is active or failed, the bytes on the disk, the size of the snapshot, the lanes, the rate, the estimated time, the start and the bytes resumed |
| `Checkpoints` | the number of the checkpoints that were run |
| `CheckpointBusy` | the number of the checkpoints that were busy: a reader of the replica held the log from being emptied |
| `WALBytes` | the size of the log of the replica |

The counters describe the process that is running: they start over with
every run.

## Not supported

### A business that writes the replica

The relay is the only writer of the replica. A write of the business is not
part of the stream and it is lost with the next snapshot. A business that
needs to write takes a copy of the replica and works on the copy.

### A replica that is promoted to a primary

The replica does not become a primary: the relay writes the log of the
replica and it does not write to the primary database. A replica that has
to serve writes needs a source of its own.

### A write-back from the replica to the primary

The replica does not write to the primary database and the protocol does not
carry the transactions of a replica back to the source.

### The versions of the replica database

The replica does not keep the old versions of its database. A snapshot
replaces the database and the log next to it, the old ones are gone.
