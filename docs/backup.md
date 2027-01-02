# Backup

The backup is the backup end of a relay. It holds a copy of the primary
database of the source: a plain SQLite file that the business may read while
the relay catches up with the increments of the stream.

The backup owns the file. While it is in sync the relay writes the file to
itself: it writes the pages of the transactions of the stream into it and it
makes it durable at the boundary of a segment. The relay holds no connection
to the file while it is in sync, it never opens it with SQLite and it leaves
no `-wal` and no `-shm` file behind.

The backup has no baseline when it starts: it asks the source for a snapshot
of the primary database and seals the downloaded file. The baseline is then
pending: the backup continues with the increments of the stream, stages them
in a local staging log while the snapshot is verified in the background,
promotes the snapshot to the backup database and replays the staged
increments into it. When the pending baseline is assembled, the backup
applies the increments of the stream to its database directly.

The primary side of a relay is described in [docs/source.md](source.md), the
replica in [docs/slave.md](slave.md).

## The program

The program `sqlite-relay backup` is the deployment form of the cold backup:

```bash
sqlite-relay backup -root /var/lib/relay/backups -token /etc/relay/token \
    -database app.db -stream 1 -peer-id backup-1 -addr 10.0.0.5:9000
```

| Flag | Meaning |
|---|---|
| `-root` | the directory of the backup: the database, its state and the status of the program live below it |
| `-token` | the path of the file that holds the shared token |
| `-database` | the name of the database of the deployment, the identity of the stream |
| `-stream` | the number of the stream of the deployment |
| `-peer-id` | the name of the peer: the source tells the peers of a deployment apart by it |
| `-addr` | the address of the source, `host:port` |
| `-verify` | check the integrity of the snapshot in the background while the increments are staged, off by default |
| `-full` | take a full copy of the primary database instead of the increments of the stream, off by default |
| `-full-interval` | the time between two full copies of the database, a duration like `6h`, 24h by default |
| `-snapshot-lanes` | the number of the connections the backup uses to download a snapshot, 8 by default |

The program writes its status into `<root>/<database>/status.json` and its
log into the standard error. The status is the JSON of the statistics of the
backup: it holds the sequence number the backup applied, the stage of a
pending baseline (`InstallStage`), the sequence number durable in its staging
log (`StagedSeq`), the size of the staging log (`StagingBytes`), whether the
verification is running (`Verifying`) and why it failed (`VerifyError`), the
age of its last acknowledgement, the mode of the backup, `incremental` or
`full`, and the state of the backup, `syncing` or `paused`. The durations in
it are nanoseconds. It is a live snapshot of the running program, it is
rewritten every second and it does not have to survive a crash. The status
carries the progress of a snapshot download in its `Snapshot` field. The log
of the program gets a line when a snapshot download starts or resumes, a line
every ten seconds while it downloads, a line when it ends and a line when the
stage of the installation changes.

The signals of the program:

| Signal | Meaning |
|---|---|
| `SIGUSR1` | pause the backup: the business may read the backup database |
| `SIGUSR2` | resume the backup |
| `SIGTERM`, `SIGINT` | stop the program |

The program reconnects on its own with a growing backoff, so that it
survives a source that is not there for a moment.

The flags of the program are the flags of the replica program
`sqlite-relay slave`, apart from the one that belongs to the replica alone:
the replica produces a log and it checkpoints it, the cold backup does not.

The source checks the name of the peer against `protocol.Config.AllowedPeers`.
A list that is not empty holds the peers that may connect: the name of
`-peer-id` has to be in it. An empty list allows every peer that knows the
token.

## The cold backup of a configuration file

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
| `snapshot-lanes` | the number of the connections the backup uses to download a snapshot, 8 by default |
| `verify` | check the integrity of the snapshot in the background while the increments are staged, off by default |
| `full` | take a full copy of the primary database instead of the increments of the stream; it belongs to the cold backup alone and a replica may not hold it |
| `full-interval` | the time between two full copies of the database, a duration like `6h`, 24h by default; it belongs to the cold backup alone and a replica may not hold it |
| `checkpoint-bytes` | the size the log of the replica may grow to; it belongs to the replica alone and a cold backup may not hold it |

The keys of an entry are the flags of the program without their leading dash.
An entry that holds a key the program does not know ends the program: a key
that is spelled wrong would fall back to a default and the peer would not
reach the source. A key that belongs to the other role ends the program as
well: `checkpoint-bytes` belongs to the replica and `full` and
`full-interval` belong to the cold backup. The file holds one list of peers:
a file with a second document ends the program, the peers of that document
would never run.

Two peers of the file may not share the directory `<root>/<database>` and may
not name the same deployment, that is the same `addr`, `database`, `stream`
and `peer-id`. The program checks the whole file before it opens a peer: an
invalid file leaves no directory behind and the program ends with the code
one.

The cold backup of the file holds a directory of its own and writes its
status into `<root>/<database>/status.json`. The name of the peer is the
prefix of the lines of the log of the program.

`SIGUSR1` pauses every cold backup of the file and `SIGUSR2` resumes them:
the business may read the database of every cold backup of the file while
they are paused. The replicas of the file answer neither of the two signals.

The source checks the name of every peer of the file against
`protocol.Config.AllowedPeers` as well: the `peer-id` of an entry has to be
in the list when the list is not empty.

## The directory layout

```text
<Root>/<DatabaseID>/
  backup.db             # the backup database
  backup.db.new         # the snapshot that is on its way
  backup.db.new.resume  # the resume record of the snapshot that is on its way
  backup.db.staging     # the staged increments of a pending baseline
  state.json            # the state of the backup
  status.json           # the status of the program
```

The directory of a database is `<Root>/<DatabaseID>`. The name of the database
is also its identity: the identifier of the database is the first sixteen
bytes of the SHA-256 of its name.

`backup.db` is the backup database. It is a plain SQLite file, there is no
second format and no auxiliary file beside `backup.db.new`,
`backup.db.new.resume`, `backup.db.staging`, `state.json` and `status.json`.

`backup.db.new` holds the snapshot that is being received or verified. It is
not a database until the installation is finished. `backup.db.new.resume` is
the resume record of the snapshot: it names the manifest and the bytes every
lane holds. The record of a sealed snapshot names the whole range of every
lane.

`backup.db.staging` holds the increments that arrive while the baseline is
pending. It is an append-only log of records, every record a four byte big
endian length followed by one segment. A record holds the transactions up to
one flush barrier and is synced before the staged sequence number advances
and before the transactions are acknowledged. The log is removed when the
baseline is assembled or abandoned.

## The state file

The state file is the memory of the backup. It is written atomically: the
content goes into a temporary file in the same directory, the file is synced,
it is renamed over the target and the directory is synced. The temporary file
is removed when the write is done, it holds the state of the backup for the
time of the write.

```json
{
  "version": 1,
  "phase": "ready",
  "databaseID": "app.db",
  "streamID": 1,
  "epoch": 3,
  "appliedSeq": 42,
  "pageSize": 4096,
  "dbPath": "/var/lib/relay/app.db/backup.db",
  "snapshotBytes": 1048576,
  "snapshotSHA256": "…",
  "paused": false,
  "pending": {
    "stage": "verifying",
    "streamID": 1,
    "epoch": 4,
    "baselineSeq": 100,
    "pageSize": 4096,
    "snapshotBytes": 2097152,
    "checksum": "…",
    "checksumVerified": true,
    "preparedChecksum": "…",
    "stagedSeq": 120,
    "stagingBytes": 16384
  },
  "needsSnapshot": false
}
```

| Field | Meaning |
|---|---|
| `phase` | `empty`, `installing` or `ready` |
| `databaseID` | the name of the database the backup holds |
| `streamID` | the number of the stream the backup belongs to |
| `epoch` | the generation of the stream the backup is part of |
| `appliedSeq` | the sequence number the backup applied and persisted |
| `pageSize` | the size of the pages of the database |
| `dbPath` | the path of the file of the backup database |
| `snapshotBytes` | the size of the snapshot of the baseline |
| `snapshotSHA256` | the checksum of the file of the backup database |
| `paused` | the backup does not touch its database |
| `pending` | the identity and the progress of a pending baseline; absent when no baseline is pending |
| `needsSnapshot` | the backup abandoned its baseline and asks for a new baseline |

The `pending` object holds the identity and the progress of a pending
baseline:

| Field | Meaning |
|---|---|
| `stage` | `sealed`, `verifying` or `assembling` |
| `streamID` | the number of the stream of the baseline |
| `epoch` | the generation of the stream of the baseline |
| `baselineSeq` | the sequence number of the baseline |
| `pageSize` | the size of the pages of the snapshot |
| `snapshotBytes` | the size of the snapshot file |
| `checksum` | the SHA-256 of the manifest |
| `checksumVerified` | the checksum of the downloaded file matched the manifest |
| `preparedChecksum` | the SHA-256 of the file after the header of page 1 was rewritten |
| `stagedSeq` | the highest sequence number durable in the staging log |
| `stagingBytes` | the size of the staging log |

A pending baseline belongs to the epoch and the baseline of its snapshot:
the object has to match the manifest and the resume record of the sealed
file, otherwise the backup discards the temporary snapshot, the resume record
and the staging log and asks for a new baseline. The top-level `epoch` and
`appliedSeq` stay those of the backup database until the snapshot is
promoted.

The epoch of the backup and the applied sequence belong together: they are
the two halves of the position of the backup in the stream of the source. The
source refuses a peer that belongs to another generation of the stream, and
the backup asks for a new snapshot when the stream of the source is not
continuous any more.

The phase tells what the backup holds:

- `empty` means that the backup has no baseline. It holds no database and it
  asks for a snapshot when it connects.
- `installing` means that a snapshot was on its way. The database of the
  backup is the old one until the installation is finished.
- `ready` means that the backup has a baseline and that it applies the
  increments of the stream to it.

## The snapshot and the baseline

The backup asks for a snapshot in the hello of its connection when it has no
baseline. The source answers with the manifest of the snapshot and with the
bytes of its file. The backup downloads the snapshot over `SnapshotLanes`
connections, eight by default and at most 64: every lane covers the range
`[Bytes*k/lanes, Bytes*(k+1)/lanes)` of the file and writes its bytes at their
offsets into `backup.db.new`. The lanes write concurrently.

The backup keeps a resume record in `backup.db.new.resume`. The record names
the manifest of the partial snapshot, the number of the lanes and the bytes
every lane holds. It is written after the data of the snapshot is synced,
every 8 MB and every two seconds. A lane that breaks reconnects and
continues at the offset it wrote. A backup that is killed and started again
continues from the prefixes the record names if its manifest and the number of
the lanes match, and starts over when they do not: the partial file and the
record of another snapshot are discarded. A snapshot whose identity does not
match the manifest of the source is discarded the same way: the backup keeps
the database it had and the round fails.

When every lane holds its range, the backup seals the snapshot: it checks the
size and the page size, syncs `backup.db.new` and writes the resume record of
the complete file. Sealing does not read the whole file and the backup does
not wait for the verification to continue with the stream. The state file
records the pending baseline with the stage `sealed` and its identity.

The protocol then opens the ordinary session of the stream while the
background work verifies the snapshot:

1. The file is checked against the manifest: the SHA-256 of the whole file
   matches the checksum. The header of page 1 is rewritten into the header of
   a database with a rollback journal and the file is synced. The backup may
   check the integrity of the prepared file with `PRAGMA integrity_check` on
   the temporary file in read-only mode when `Verify` is set; it is off by
   default. The SHA-256 of the prepared file is then recorded so that a
   restart does not verify it again. `Verify` gates only the integrity check:
   the checksum of the manifest, the preparation and the checksum of the
   prepared file always run.
2. While the verification runs, the incremental session writes the
   transactions after the baseline into `backup.db.staging`. The record of a
   flush barrier is synced before the staged sequence number is written into
   the state file and before the transactions are acknowledged. The backup
   reports the highest sequence number that is durable in the staging log or
   in its database as the durable frontier in the protocol: the source
   collects the segments up to the frontier.
3. The stage `assembling` promotes the verified file: the state file is
   written with the phase `installing`, the epoch, the baseline and the
   checksum of the prepared file, the sidecar files of the old database are
   removed, the file replaces the backup database with a rename and the
   directory is synced. The state file is written with the phase `ready` and
   the baseline as the applied sequence.
4. The backup opens the database and replays the staged transactions in the
   order of their sequence numbers: every page is written at its offset, the
   file is cut to the committed size and the header of page 1 is normalized
   the same way as the increments are applied. The applied sequence number is
   flushed and persisted at the record barrier. The increments that arrive
   during the replay are appended to the staging log and drained by the same
   loop. When the replay caught up with the staging log and the open record is
   empty, the state file drops the pending baseline, the staging log is
   removed and the backup applies the increments to the database directly.

The checksum of the state is the checksum of the prepared file that is
installed. The header of page 1 is rewritten after the checksum of the
manifest was verified, so the file on the disk is not the file the manifest
describes.

A snapshot whose checksum or integrity check fails is discarded: the
temporary file, the resume record and the staging log are removed and the
failure is reported in `VerifyError`. The backup database is not modified and
the backup asks for a new baseline. A failure of the assembly after the
promotion removes the staging log and asks for a new baseline as well: the
promoted baseline is the database of the backup until a new snapshot replaces
it.

The staging log is bounded: it holds at most 16 GiB and keeps 64 MiB of the
volume free. A transaction that does not fit stops the staged sequence number
and the acknowledgement of the backup and the error is counted: the applier
waits for the pending baseline to release the staging log and applies the
transaction after the assembly. The source keeps the segments above the
durable frontier while the transaction waits. A staging write that fails ends
the apply with an error; the database of the backup is left as it is.

When the backup starts and the state says `installing`, it finishes the
installation: the temporary file is renamed over the backup database when it
is still there, and the checksum of the backup database is compared with the
state when it is gone. A backup database that does not match the state is
refused with `ErrSnapshotRequired`: the installation did not finish and only
a new snapshot brings the backup back. A backup that was not installing keeps
a partial snapshot whose resume record is valid: the download continues at
the next connection. A temporary file without a valid record is removed.

The pending baseline is recovered from the state file and the files on the
disk:

- A complete sealed snapshot on the disk is adopted as the sealed baseline
  when its manifest matches the backup. The temporary file, the resume record
  and the staging log of a sealed or verifying baseline belong to the pending
  baseline of the state file. A backup whose file was sealed but whose state
  file does not name the baseline yet keeps the snapshot and creates the
  pending record.
- The staging log is scanned in order and a trailing incomplete or corrupt
  record is truncated to the last complete record; its durability is what the
  backup acknowledges. A staging log that belongs to another baseline, or a
  record that does not continue the sequence numbers, makes the pending
  baseline invalid.
- A verified snapshot whose prepared checksum is recorded is promoted without
  another integrity check; the checksum of the file proves it did not change.
- A promoted baseline with the staging log still on the disk resumes the
  replay from the applied sequence number of the state: the transactions at
  or below the applied sequence number are skipped and the page writes make
  the replay idempotent. A promoted baseline whose staging log is gone and
  whose applied sequence reached the staged sequence is complete.
- A pending baseline whose identity does not match the state, whose staging
  log is missing or invalid, or whose stage cannot be proven is discarded:
  the temporary snapshot, the resume record and the staging log are removed,
  the backup keeps the database it holds and it asks for a new baseline. The
  backup does not ask the source for a snapshot while the sealed file is
  complete: the verification and the assembly do not depend on the transfer
  the source keeps for ten minutes.

The baseline of the snapshot is the sequence number of the last transaction of
the stream the snapshot holds. The increments that follow it are applied to
the backup, so that the stream continues without a gap and without a repeat.

## The increments

The backup applies the transactions of the stream while it is in sync. It does
not open the backup database with SQLite, it writes the pages of the
transactions into the file:

1. Every page of the transaction is written at its offset, `(pgno-1)*pageSize`.
2. The file is cut to the size the database has after the commit,
   `commitPages*pageSize`.
3. The header of page 1 is rewritten: the write version and the read version
   become 1 and the size of the database in the header becomes the number of
   pages the file holds.

The third step turns the backup into a plain database with a rollback
journal. The pages of the primary database carry the flags of the write-ahead
log, and a database with those flags leaves a `-wal` and a `-shm` file behind
and needs a SQLite that knows the path without them. The size of the database
in the header has to match the size of the file, otherwise a reader of the
backup sees a database that does not exist.

A transaction whose pages do not fit the page size of the backup is refused:
the page size of the backup comes from the snapshot and from the header of
the database, the segments of the stream have to agree with it.

## The full mode

A cold backup may take full copies of the primary database instead of the
increments of the stream. The backup asks for a copy on every connection, it
installs it and it comes back for the next one after the refresh interval of
its configuration. The interval is a duration, `-full-interval 6h` or
`full-interval: 6h`, and it is 24 hours by default. An interval that is not
positive is the default one.

The mode is the way the backup joins the source: the source serves it like
every other peer and it pushes no segment of the stream to it. The backup
applies no increment of the stream, it holds a copy of the primary database
and nothing else.

The copy travels over the same snapshot lanes and resume record as a
baseline. The copy replaces the whole database: the file of the snapshot is
renamed over the backup database and the old file is closed before the rename. A
business that reads the backup database at the moment of the replacement
reads the old file, it never reads half a file. It has to open the file again
to see the new copy.

Every copy costs the source the size of the primary database: the source
writes the whole database into its snapshot directory and removes it again.
The interval between two copies belongs to the client: the source does not
decide how often a peer comes back.

A source that serves full copies alone captures nothing: the stream of the
source stays empty and the write-ahead log of the primary database behaves
like the log of a plain SQLite database. A full copy does not hold the stream
back either: its acknowledgement does not count for the collection of the
segments.

A cold backup in the full mode that is paused does not take a new copy: the
file of the backup database may not be replaced under the feet of the
business. It takes the next copy after the resume.

## The durability

The backup persists the applied sequence at the boundary of a segment, not at
the boundary of a transaction. The file of the backup database is synced, the
state file is written with the new applied sequence and only then the
segment is acknowledged. The acknowledgement of the source means that the
transactions up to the sequence number it names are durable on the backup and
that the sequence number is persisted.

A backup that was killed after it wrote the pages of a segment and before it
wrote the state holds the pages of the segment but the state still names the
sequence number of the previous segment. The segment is applied again when
the backup starts. The replay is idempotent: the same pages are written into
the same file and the content does not change. No transaction is skipped.

A pending baseline makes the transactions durable in the staging log at the
flush barrier: the record is synced, the state file is written with the
staged sequence number and only then the transactions are acknowledged. The
staging log is fsynced before the staged sequence number advances and a
trailing record that does not pass its checksum is truncated to the last
complete record when the log is recovered. A transaction that is not durable
in the staging log or in the backup database is never acknowledged: the
source keeps the segments above the frontier.

## The pause and the resume

The backup can be paused. A paused backup does not touch its database, so
that a business program may read it.

`Pause` waits for the source to stop pushing the increments, it waits for the
segment that is applied to end, it makes the applied sequence durable and it
closes the file of the backup database. When the call returns, the backup
database is not written any more: the increments that the source captures in
the meantime pile up in the spool of the source.

`Resume` opens the file of the backup database again and tells the source to
continue after the sequence number the backup applied and persisted.

The rules of the service mode are:

- **Pause before the business opens the backup database.** The relay writes
  the file of the backup database while it is in sync and a reader that is
  open while the relay writes sees a torn page.
- **Close every connection of the business before the resume.** The relay
  writes the file of the backup database again after the resume. The relay
  cannot tell whether a connection of the business is open, it only sees the
  `-journal`, the `-wal` and the `-shm` file of the backup database. A
  leftover journal makes the resume fail with an error that names it.
- **Close every connection of the business before the relay starts.** The
  relay writes the file of the backup database as soon as it connects. The
  same check that the resume runs refuses the start when a journal, a
  write-ahead log or a shared memory file is next to the backup database.
- **The backup database is read only.** The business reads it, it does not
  write it. A business that needs to write takes a copy of the file and works
  on the copy: a file that was written by the business may not be resumed
  into the stream of the source, the pages of the backup and the pages of the
  stream would not agree any more.

A pause that the source does not answer still stops the backup: the backup
does not write its database and the resume puts the source and the backup
back in sync. The error of the pause tells that the source did not confirm
it. The segments that arrived while the pause ran are not lost, the source
sends them again after the resume.

A paused backup does not ask for a snapshot. The business reads the backup
database and the file may not be replaced under its feet. The backup asks
for the snapshot when it is resumed. A backup in the full mode does not take
a new copy while it is paused either: the copy replaces the whole database.

The pause abandons the baseline that is being downloaded, verified or
assembled: the temporary snapshot, the resume record and the staging log are
discarded and the backup database is left as it is. The backup asks for a new
baseline after the resume: the increments that were staged are not applied to
the old database, because the source may already have collected them. The
resume reports the abandoned baseline with `ErrSnapshotRequired`.

The connection to the source stays open while the backup is paused. The source
sees that the backup is paused, it keeps the heartbeat running and it does
not push the increments.

## The persistence of the pause and the restart

A pause is a state that outlives the process: the backup database belongs to
the business until the backup is resumed, and that holds across a restart of
the relay.

The state file records that the backup is paused. The order of the pause is
fixed: the state that says that the backup is paused is written before the
file of the backup database is closed. A backup that is killed between the
two steps finds the state that says that it is paused and it does not open
the database.

A backup that starts while the state says that it is paused:

- does not open the backup database and does not check it,
- does not fail because of the `-journal`, the `-wal` and the `-shm` file the
  business left behind,
- reports the state `paused`.

The backup database is not touched in any of these cases: the file keeps its
content and its modification time and the business may read it and write it
while the relay is down.

The pause is declared to the source again when the backup connects. The
protocol remembers a pause that is asked for while the backup is not
connected and it sends it again as soon as the connection is open. The source
stops pushing the increments, so that the applier does not meet a file that
is closed and the backup does not fall into a loop of reconnections.

The resume clears the state that says that the backup is paused before it
opens the backup database, so that a backup that is killed in between opens
the database again after a restart. The resume checks the epoch of the stream
and the connections of the business the same way it does when the backup was
not restarted.

A backup whose stream was reset while it was paused has no baseline any more.
The pause ends and the resume reports it with `ErrSnapshotRequired`: the
backup asks for a new baseline when it connects again.

The order of a restart that falls into the window of a pause:

1. The backup was paused and the state file says that it is paused.
2. The process dies. The backup database is not written any more.
3. The backup starts and finds the paused state. It does not open the
   database, the business keeps it.
4. The backup connects and declares the pause again. The source stops pushing
   the increments and keeps them in its spool.
5. The business closes its connections and the resume opens the database
   again. The backup catches up with the stream from the sequence number it
   applied and persisted.

The primary side of a relay is described in [docs/source.md](source.md).

## The stream that breaks

The stream of the source is not continuous any more when the source resets its
spool, when the source cannot provide the sequence number the backup needs
or when a segment does not hold what it says. The source answers with a
`ResyncRequired` and the session ends.

The backup asks for a new snapshot in the hello of its next connection, the
source produces one and the backup installs it over the old database. The
backup adopts the epoch of the new snapshot. The old database is not kept:
the backup holds the state of the stream it is part of.

The backup does not wait for a human: the source is at the other end of the
stream and a new baseline is one automatic step.

## The statistics

`Stats` reports the state of the backup:

| Field | Meaning |
|---|---|
| `State` | the state of the backup: `syncing` or `paused` |
| `Mode` | the mode of the backup: `incremental` or `full` |
| `AppliedSeq` | the sequence number the backup applied and persisted in its database |
| `StagedSeq` | the highest sequence number that is durable in the staging log of a pending baseline, zero when no baseline is pending |
| `StagingBytes` | the size of the staging log |
| `InstallStage` | the stage of the snapshot installation: `downloading`, `sealed`, `verifying` or `assembling`; empty when no snapshot is on its way |
| `Verifying` | the sealed snapshot is verified in the background |
| `VerifyError` | the reason the last verification or assembly of a baseline failed |
| `Epoch` | the generation of the stream the backup is part of |
| `LastAck` | the time of the last acknowledgement the backup sent |
| `Lag` | the time since the last acknowledgement |
| `Connected` | the source is on the line |
| `Attempts` | the number of the connections the backup opened since it started |
| `ApplyErrors` | the number of the transactions that could not be applied to the backup database |
| `CorruptSegments` | the number of the segments that did not hold what they said |
| `LastError` | the failure of the backup that is not over yet |
| `LastErrorAt` | when the last failure of the backup happened |
| `LastSnapshot` | the time of the last snapshot that was installed |
| `LastSnapshotBytes` | the size of the last snapshot that was installed |
| `Snapshots` | the number of the snapshots that were installed |
| `SnapshotRequired` | the number of the times the backup asked for a snapshot |
| `SnapshotReason` | the reason of the last request for a snapshot |
| `Snapshot` | the progress of the snapshot download: whether it is active or failed, the bytes on the disk, the size of the snapshot, the lanes, the rate, the estimated time, the start and the bytes resumed |

The protocol reports the durable frontier as the applied sequence of the
backup: while a baseline is pending it is the highest of the baseline sequence
number of the pending snapshot and `StagedSeq`. `AppliedSeq` in the statistics
stays at the sequence number of the backup database until the snapshot is
promoted and the replay advances it.

The counters describe the process that is running: they start over with
every run.

## Not supported

### A business that writes the backup database

The backup database is a copy of the primary database of the source. A write
of the business is not part of the stream and it is lost with the next
snapshot. A business that writes takes a copy of the file.

### A backup that serves while it is in sync

The relay writes the file of the backup database while the backup is in sync.
A business that reads the file at the same time sees a torn page. The backup
has to be paused before the business reads it.

### The versions of the backup database

The backup does not keep the old versions of the backup database. A snapshot
replaces the database of the backup, the old one is gone.

### The data of the segments

The backup writes the pages of the segments into the file of the backup
database. It does not read the pages of the primary database and it does not
write to the primary database.
