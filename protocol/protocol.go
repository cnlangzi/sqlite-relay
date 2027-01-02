// Package protocol carries the segments of a spool to a peer.
//
// The peer dials the source, both sides prove that they share the token of
// the deployment and the source pushes the segments of the spool in the order
// of their sequence numbers. The peer applies the transactions of a segment
// one by one and acknowledges the sequence number it applied. A connection
// that breaks is resumed at the sequence number the peer applied and
// persisted, so that no segment is lost and no segment is applied twice.
//
// The source serves every peer that connects. The peers are independent: each
// of them resumes at the sequence number it applied and each of them
// acknowledges on its own.
//
// The wire format is a fixed frame header followed by the payload of a
// message. The messages are encoded by hand, there is no JSON and no
// protobuf on the wire.
package protocol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/cnlangzi/sqlite-relay/segment"
)

// ProtocolVersion is the version of the protocol this package speaks.
//
// The version is 4: the hello of the peer carries the lanes and the resume
// state of a snapshot and the snapshot data carries the offset of its bytes.
// The new fields are covered by the message authentication code of the
// hello, the layout of the messages changed and a peer of the version 3 does
// not speak this version.
const ProtocolVersion = 4

// MaxSnapshotLanes is the highest number of the lanes of a snapshot
// download. The limit bounds the memory the source holds for one peer.
const MaxSnapshotLanes = 64

// Defaults of the configuration.
const (
	defaultHeartbeatInterval = 5 * time.Second
	defaultIdleTimeout       = 30 * time.Second
	defaultMaxBatchBytes     = 16 << 20
	defaultMaxUnackedBytes   = 8 << 20
	defaultBackoffMin        = time.Second
	defaultBackoffMax        = 60 * time.Second
	defaultRefreshInterval   = 24 * time.Hour
	defaultSnapshotLanes     = 8
)

// Mode is the mode a peer joins in.
//
// The mode is the demand of the peer: the source serves the mode the hello
// of the peer carries.
type Mode uint8

const (
	// ModeIncremental asks for the increments of the stream. The source
	// captures the transactions of the primary database and pushes them to
	// the peer.
	ModeIncremental Mode = 0
	// ModeFull asks for a full copy of the primary database. The peer does
	// not consume the increments of the stream: it takes a copy of the
	// database and it comes back for the next one.
	ModeFull Mode = 1
)

// String returns the name of the mode.
func (m Mode) String() string {
	switch m {
	case ModeIncremental:
		return "incremental"
	case ModeFull:
		return "full"
	}
	return fmt.Sprintf("Mode(%d)", uint8(m))
}

// snapshotModeKey is the key of the mode of the peer in the context.
type snapshotModeKey struct{}

// WithSnapshotMode puts the mode of the peer into the context.
//
// The provider of the snapshots needs the mode of the peer: a peer that
// consumes the stream takes the anchor of the chain, a peer that only wants a
// copy of the primary database takes a copy.
func WithSnapshotMode(ctx context.Context, mode Mode) context.Context {
	return context.WithValue(ctx, snapshotModeKey{}, mode)
}

// SnapshotMode returns the mode of the peer the context belongs to.
//
// A context without a mode is the context of a peer that consumes the stream.
func SnapshotMode(ctx context.Context) Mode {
	mode, _ := ctx.Value(snapshotModeKey{}).(Mode)
	return mode
}

// snapshotPeerKey is the key of the peer in the context.
type snapshotPeerKey struct{}

// WithSnapshotPeer puts the name of the peer into the context.
//
// The provider of the snapshots needs the name: the peer that takes a
// baseline is the one that proves that the relay works again.
func WithSnapshotPeer(ctx context.Context, peerID string) context.Context {
	return context.WithValue(ctx, snapshotPeerKey{}, peerID)
}

// SnapshotPeer returns the name of the peer the context belongs to.
//
// A context without a name is the context of a peer that is not known.
func SnapshotPeer(ctx context.Context) string {
	peerID, _ := ctx.Value(snapshotPeerKey{}).(string)
	return peerID
}

// MaxSegmentsPerBatch is the number of segments one batch may hold.
const MaxSegmentsPerBatch = 64

// Errors of the package.
var (
	// ErrInvalidFrame reports a frame that does not hold what it says.
	ErrInvalidFrame = errors.New("protocol: invalid frame")
	// ErrInvalidMessage reports a message that does not hold what it says.
	ErrInvalidMessage = errors.New("protocol: invalid message")
	// ErrResyncRequired reports that the stream of the segments is not
	// continuous any more and that a new snapshot is needed.
	ErrResyncRequired = errors.New("protocol: a new snapshot is required")
)

// Config holds the settings of a source and of a peer.
type Config struct {
	// TokenFile is the path of the file that holds the shared token.
	TokenFile string
	// DatabaseID is the name of the database the segments belong to.
	DatabaseID string
	// StreamID is the number of the stream. The first generation of the
	// protocol carries one stream.
	StreamID uint64
	// PeerID is the name of the peer. The source checks the name against
	// the list of the peers that may connect.
	//
	// A peer needs a name: the source writes the acknowledgement of the
	// peer into a file of its name. The source itself does not need one.
	PeerID string
	// AllowedPeers holds the identifiers of the peers that may connect.
	// An empty list allows every peer that knows the token.
	AllowedPeers []string
	// HeartbeatInterval is the time between two heartbeats.
	HeartbeatInterval time.Duration
	// IdleTimeout is the time a connection may stay silent before it is
	// closed.
	IdleTimeout time.Duration
	// MaxBatchBytes is the size of the payload of a batch. A segment that
	// does not fit is sent in a batch of its own.
	MaxBatchBytes int64
	// MaxFrameBytes is the size of the payload of a frame.
	MaxFrameBytes int64
	// MaxUnackedBytes is the number of bytes the source may have in flight.
	// The peer may lower it with a flow control message.
	MaxUnackedBytes int64
	// BackoffMin is the shortest delay between two connection attempts.
	BackoffMin time.Duration
	// BackoffMax is the longest delay between two connection attempts.
	BackoffMax time.Duration
	// Mode is the mode the peer joins in. The source ignores it: the mode
	// of a peer is the mode its hello carries.
	Mode Mode
	// RefreshInterval is the time between two pulls of a full copy. Only
	// the full mode uses it. The default is 24 hours.
	RefreshInterval time.Duration
	// SnapshotLanes is the number of the connections a peer uses to
	// download a snapshot. The default is 8, the limit is 64.
	SnapshotLanes int
	// OnPeerConnected is called when a peer proved itself and the source
	// starts to serve it. The callback runs in the handshake, before the
	// answer of the handshake is written: the epoch of the answer is the
	// epoch the callback left behind. The callback returns an error to end
	// the handshake.
	OnPeerConnected func(ctx context.Context, peerID string, mode Mode) error
	// OnSnapshotProgress is called when a snapshot download starts, every
	// ten seconds while it runs and when it ends. The progress of the last
	// call of a download is inactive.
	OnSnapshotProgress func(SnapshotProgress)
}

// withDefaults returns the configuration with the defaults filled in.
func (c Config) withDefaults() Config {
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = defaultHeartbeatInterval
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = defaultIdleTimeout
	}
	if c.MaxBatchBytes <= 0 {
		c.MaxBatchBytes = defaultMaxBatchBytes
	}
	if c.MaxFrameBytes <= 0 {
		c.MaxFrameBytes = MaxFrameBytes
	}
	if c.MaxUnackedBytes <= 0 {
		c.MaxUnackedBytes = defaultMaxUnackedBytes
	}
	if c.BackoffMin <= 0 {
		c.BackoffMin = defaultBackoffMin
	}
	if c.BackoffMax <= 0 {
		c.BackoffMax = defaultBackoffMax
	}
	if c.RefreshInterval <= 0 {
		c.RefreshInterval = defaultRefreshInterval
	}
	if c.SnapshotLanes == 0 {
		c.SnapshotLanes = defaultSnapshotLanes
	}
	return c
}

// validate checks the settings that have no default.
func (c Config) validate() error {
	if c.TokenFile == "" {
		return errors.New("protocol: the path of the token file is empty")
	}
	if c.DatabaseID == "" {
		return errors.New("protocol: the database ID is empty")
	}
	if c.Mode != ModeIncremental && c.Mode != ModeFull {
		return fmt.Errorf("protocol: the mode %d is not a mode of the protocol", uint8(c.Mode))
	}
	if c.MaxBatchBytes > c.MaxFrameBytes {
		return fmt.Errorf("protocol: the batch holds %d bytes, the frame holds %d bytes", c.MaxBatchBytes, c.MaxFrameBytes)
	}
	if c.SnapshotLanes < 1 || c.SnapshotLanes > MaxSnapshotLanes {
		return fmt.Errorf("protocol: the number of the snapshot lanes is %d, want between 1 and %d", c.SnapshotLanes, MaxSnapshotLanes)
	}
	if len(c.PeerID) > MaxPeerIDLen {
		return fmt.Errorf("protocol: the name of the peer is %d bytes long, the limit is %d bytes", len(c.PeerID), MaxPeerIDLen)
	}
	// The peer sends a heartbeat every heartbeat interval, the connection
	// has to survive a heartbeat that is late.
	if c.IdleTimeout < 2*c.HeartbeatInterval {
		return fmt.Errorf("protocol: the idle timeout of %s is shorter than twice the heartbeat interval of %s", c.IdleTimeout, c.HeartbeatInterval)
	}
	return nil
}

// SegmentSource provides the segments the source pushes.
//
// The sequence numbers and the epoch of the segments are the ones of the
// spool, the protocol does not number them again.
type SegmentSource interface {
	// Epoch returns the generation of the stream of the segments.
	Epoch() uint64
	// OldestSeq returns the lowest sequence number the source can still
	// provide. A source that holds no segment provides the sequence number
	// that follows the last transaction it holds: the increments below it
	// are gone.
	OldestSeq() (uint64, error)
	// SegmentsAfter returns the published segments that hold a transaction
	// after seq, ordered by the sequence number of their first
	// transaction.
	//
	// The segments hold at most limit bytes. A segment that does not fit
	// into the limit is returned anyway, the source sends it in a batch of
	// its own. The source asks for the segments it can send at the moment,
	// so that a segment is read once and not once per batch.
	SegmentsAfter(ctx context.Context, seq uint64, limit int64) ([]Segment, error)
}

// Segment is a segment the source pushes.
type Segment struct {
	// SeqStart is the sequence number of the first transaction of the
	// segment.
	SeqStart uint64
	// SeqEnd is the sequence number of the last transaction of the segment.
	SeqEnd uint64
	// Epoch is the generation of the stream the segment is part of.
	Epoch uint64
	// Bytes holds the segment file as it is written on the disk.
	Bytes []byte
}

// SegmentSink receives the segments the peer applies.
//
// The sink applies a transaction and not a segment: the boundary of a segment
// and the boundary of the applied sequence do not line up, a resumed
// connection may start in the middle of a segment.
type SegmentSink interface {
	// Apply applies a transaction. It returns nil when the transaction is
	// applied. The transactions of a segment are durable when the sink is
	// flushed, see Flusher.
	Apply(ctx context.Context, tx segment.Tx) error
	// AppliedSeq returns the highest sequence number that is applied and
	// persisted.
	AppliedSeq(ctx context.Context) (uint64, error)
	// Epoch returns the generation of the stream the peer is part of. The
	// epoch of the sink and the epoch of its applied sequence belong
	// together.
	Epoch() uint64
}

// Flusher is implemented by a sink that makes the applied transactions
// durable at the boundary of a segment.
//
// The protocol calls it before it acknowledges a segment: the acknowledgement
// means that the transactions up to the sequence number it names are applied
// and that the sequence number is persisted.
type Flusher interface {
	// Flush makes the applied transactions durable.
	Flush(ctx context.Context) error
}

// SnapshotSink is implemented by a sink that takes a snapshot to establish
// its baseline.
//
// A sink without a baseline asks for a snapshot in its hello. The source
// answers with the manifest of the snapshot and with its bytes, the sink
// installs it and the increments of the stream that follow the baseline
// sequence bring the peer up to date.
type SnapshotSink interface {
	// NeedsSnapshot reports whether the sink has no baseline yet.
	NeedsSnapshot() bool
	// ResumeSnapshot returns the snapshot that is partly on the disk and the
	// number of bytes every lane already holds. It reports false when there
	// is no partial snapshot to continue.
	ResumeSnapshot() (SnapshotResume, bool)
	// BeginSnapshot starts or continues the installation of a snapshot. The
	// returned writer receives the ranges of the snapshot at their offsets
	// and it is safe for concurrent use by the lanes.
	BeginSnapshot(ctx context.Context, meta SnapshotMeta, lanes int) (SnapshotWriter, error)
	// CommitSnapshot finishes the installation of the snapshot.
	CommitSnapshot(ctx context.Context) error
	// DiscardSnapshot throws the partial snapshot away: its bytes and its
	// resume record. The peer calls it when the identity or the number of
	// the lanes of the partial snapshot does not match the download.
	DiscardSnapshot() error
}

// SnapshotSealer is implemented by a snapshot sink that finishes the download
// of a snapshot without verifying and installing it at once.
//
// The protocol calls SealSnapshot after the snapshot was downloaded instead of
// CommitSnapshot: the sink verifies the snapshot and installs it while the
// session continues with the increments of the stream.
type SnapshotSealer interface {
	// SealSnapshot seals the downloaded snapshot and keeps the work of its
	// verification and installation going on its own.
	SealSnapshot(ctx context.Context) error
}

// Aborter is implemented by a sink that ends the current session because it
// needs a new baseline.
//
// The peer watches the channel the sink returns. Closing the channel ends the
// session with ErrResyncRequired: the peer asks the source for a new snapshot
// and opens the connection again.
type Aborter interface {
	// Abort returns the channel that signals that a new baseline is needed.
	Abort() <-chan struct{}
}

// SnapshotResume is the state of a snapshot that is partly on the disk.
type SnapshotResume struct {
	// Meta is the manifest of the snapshot that is partly on the disk.
	Meta SnapshotMeta
	// Lanes is the number of the lanes the snapshot was received with.
	Lanes int
	// Received is the number of bytes every lane holds. The slice has one
	// entry for every lane.
	Received []uint64
}

// SnapshotWriter receives the bytes of a snapshot at their offsets.
//
// The lanes write their ranges concurrently, the ranges do not overlap.
type SnapshotWriter interface {
	io.WriterAt
	// Received returns the number of bytes every lane holds.
	Received() []uint64
}

// SnapshotProgress describes the progress of a snapshot download.
type SnapshotProgress struct {
	// Active reports that a snapshot download is on its way.
	Active bool
	// Failed reports that the last download ended with a failure. The
	// progress is inactive then.
	Failed bool
	// Received is the number of bytes of the snapshot that are on the disk
	// of the peer.
	Received uint64
	// Total is the size of the file of the snapshot.
	Total uint64
	// Lanes is the number of the lanes of the download.
	Lanes int
	// Rate is the number of bytes per second of the sliding window of the
	// download. It is zero when no download is active.
	Rate float64
	// ETA is the time the download needs at the rate of the window. It is
	// zero when no download is active.
	ETA time.Duration
	// StartedAt is the time the download started.
	StartedAt time.Time
	// Resumed is the number of bytes of the snapshot that were on the disk
	// when the download started.
	Resumed uint64
}

// SnapshotProvider is implemented by the source of a deployment.
//
// The provider produces a consistent snapshot of the primary database and
// binds it to the sequence number of the last transaction the snapshot
// holds.
type SnapshotProvider interface {
	// Snapshot writes a consistent snapshot of the database and returns its
	// metadata and a reader of the snapshot. The reader removes the file
	// when it is closed. The source reads the ranges of the lanes at their
	// offsets, so the reader has to implement io.ReaderAt.
	Snapshot(ctx context.Context) (SnapshotMeta, io.ReadCloser, error)
}
