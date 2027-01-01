package protocol

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/segment"
)

// v4Data returns deterministic bytes of the requested size. Every page
// carries its offset, so a byte written at the wrong offset does not match.
func v4Data(size int) []byte {
	data := make([]byte, size)
	block := make([]byte, 4096)
	for i := range block {
		block[i] = byte(i*131 + 7)
	}
	for off := 0; off < size; off += len(block) {
		copy(data[off:], block)
		if size-off >= 8 {
			binary.BigEndian.PutUint64(data[off:], uint64(off))
		}
	}
	return data
}

// v4Meta returns the manifest of a test snapshot.
func v4Meta(cfg Config, epoch, baseline uint64) SnapshotMeta {
	return SnapshotMeta{
		FormatVersion: 1,
		DatabaseID:    segment.DatabaseID(cfg.DatabaseID),
		StreamID:      cfg.StreamID,
		Epoch:         epoch,
		BaselineSeq:   baseline,
		PageSize:      pageSize,
	}
}

// v4Read is one ReadAt call of the provider.
type v4Read struct {
	offset int64
	length int
}

// v4RecordingReader records the ranges the source reads and whether it was
// closed.
type v4RecordingReader struct {
	mu     sync.Mutex
	data   []byte
	reads  []v4Read
	closed bool
	delay  func(int64)
}

// ReadAt reads a range of the snapshot.
func (r *v4RecordingReader) ReadAt(p []byte, off int64) (int, error) {
	if r.delay != nil {
		r.delay(off)
	}
	if off < 0 {
		return 0, fmt.Errorf("protocol: negative offset %d", off)
	}
	if off >= int64(len(r.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.data[off:])
	r.mu.Lock()
	r.reads = append(r.reads, v4Read{offset: off, length: n})
	r.mu.Unlock()
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// Read is not used by the source: it reads the ranges with ReadAt.
func (r *v4RecordingReader) Read(p []byte) (int, error) { return 0, io.EOF }

// Close closes the reader of the snapshot.
func (r *v4RecordingReader) Close() error {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	return nil
}

// readsCopy returns the reads of the reader.
func (r *v4RecordingReader) readsCopy() []v4Read {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]v4Read(nil), r.reads...)
}

// isClosed reports whether the reader was closed.
func (r *v4RecordingReader) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

// v4RecordingProvider produces a test snapshot and records the calls of the
// source.
type v4RecordingProvider struct {
	mu      sync.Mutex
	meta    SnapshotMeta
	data    []byte
	calls   int
	readers []*v4RecordingReader
	delay   func(int64)
}

// Snapshot returns a new reader of the snapshot.
func (p *v4RecordingProvider) Snapshot(ctx context.Context) (SnapshotMeta, io.ReadCloser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	meta := p.meta
	meta.Bytes = uint64(len(p.data))
	meta.Checksum = sha256.Sum256(p.data)
	r := &v4RecordingReader{data: p.data, delay: p.delay}
	p.readers = append(p.readers, r)
	return meta, r, nil
}

// callCount returns the number of snapshots the provider produced.
func (p *v4RecordingProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// latestReader returns the reader of the last snapshot.
func (p *v4RecordingProvider) latestReader() *v4RecordingReader {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.readers) == 0 {
		return nil
	}
	return p.readers[len(p.readers)-1]
}

// v4FreshSnapshotHello returns the hello of a lane without a partial
// snapshot.
func v4FreshSnapshotHello(t *testing.T, cfg Config, lane, lanes int) Hello {
	t.Helper()
	h := testHello(t, cfg, testToken)
	h.NeedsSnapshot = true
	h.Lane = uint8(lane)
	h.Lanes = uint8(lanes)
	return signHello(h, testToken)
}

// v4ResumeSnapshotHello returns the hello of a lane that continues a partial
// snapshot.
func v4ResumeSnapshotHello(t *testing.T, cfg Config, meta SnapshotMeta, lane, lanes int, offset uint64) Hello {
	t.Helper()
	h := testHello(t, cfg, testToken)
	h.NeedsSnapshot = true
	h.Lane = uint8(lane)
	h.Lanes = uint8(lanes)
	h.SnapshotOffset = offset
	h.SnapshotEpoch = meta.Epoch
	h.SnapshotBaselineSeq = meta.BaselineSeq
	h.SnapshotBytes = meta.Bytes
	h.SnapshotChecksum = meta.Checksum
	return signHello(h, testToken)
}

// v4ReadMeta reads the manifest of a lane.
func v4ReadMeta(t *testing.T, cl *testClient) SnapshotMeta {
	t.Helper()
	for {
		typ, payload, err := cl.readWithin(10 * time.Second)
		if err != nil {
			t.Fatalf("the manifest did not arrive: %v", err)
		}
		switch typ {
		case MsgHelloAck, MsgHeartbeat:
			continue
		case MsgSnapshotMeta:
			m, err := decodeSnapshotMeta(payload)
			if err != nil {
				t.Fatalf("decodeSnapshotMeta: %v", err)
			}
			return m
		case MsgError:
			m, _ := decodeError(payload)
			t.Fatalf("the source refused the lane: %s", m.Message)
		default:
			t.Fatalf("the source sent %s, want the manifest", typ)
		}
	}
}

// v4ReadData reads the next frame of snapshot bytes of a lane.
func v4ReadData(t *testing.T, cl *testClient) SnapshotData {
	t.Helper()
	for {
		typ, payload, err := cl.readWithin(10 * time.Second)
		if err != nil {
			t.Fatalf("the snapshot data did not arrive: %v", err)
		}
		switch typ {
		case MsgHelloAck, MsgHeartbeat:
			continue
		case MsgSnapshotData:
			d, err := decodeSnapshotData(payload)
			if err != nil {
				t.Fatalf("decodeSnapshotData: %v", err)
			}
			return d
		case MsgError:
			m, _ := decodeError(payload)
			t.Fatalf("the source refused the lane: %s", m.Message)
		default:
			t.Fatalf("the source sent %s, want the snapshot data", typ)
		}
	}
}

// v4ExpectError checks that the source answers a hello with the error code.
func v4ExpectError(t *testing.T, cl *testClient, want ErrorCode) {
	t.Helper()
	typ, payload, err := cl.read()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != MsgError {
		t.Fatalf("the first message is %s, want ERROR", typ)
	}
	m, err := decodeError(payload)
	if err != nil {
		t.Fatalf("decodeError: %v", err)
	}
	if m.Code != want {
		t.Errorf("the error code is %s, want %s", m.Code, want)
	}
}

// TestTheProtocolVersionAndTheSnapshotFieldsOfTheHello checks the version of
// the protocol and the authentication of the snapshot fields of the hello.
func TestTheProtocolVersionAndTheSnapshotFieldsOfTheHello(t *testing.T) {
	if ProtocolVersion != 4 {
		t.Fatalf("the protocol version is %d, want 4", ProtocolVersion)
	}
	cfg := testConfig(t)
	src := &fakeSource{}
	addr, _, _ := startSource(t, cfg, src)

	snapshotHello := func() Hello {
		h := testHello(t, cfg, testToken)
		h.NeedsSnapshot = true
		h.Lane = 1
		h.Lanes = 8
		return signHello(h, testToken)
	}
	cases := []struct {
		name string
		edit func(*Hello)
		code ErrorCode
	}{
		{
			name: "a lane that was changed after the signing",
			edit: func(h *Hello) { h.Lane ^= 1 },
			code: CodeAuth,
		},
		{
			name: "a checksum that was changed after the signing",
			edit: func(h *Hello) { h.SnapshotChecksum[0] ^= 0xff },
			code: CodeAuth,
		},
		{
			name: "a snapshot offset that was changed after the signing",
			edit: func(h *Hello) { h.SnapshotOffset = 4096 },
			code: CodeAuth,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := snapshotHello()
			c.edit(&h)
			cl := dialClient(t, addr)
			cl.write(h)
			v4ExpectError(t, cl, c.code)
		})
	}

	t.Run("a peer of the version 3", func(t *testing.T) {
		h := testHello(t, cfg, testToken)
		h.ProtocolVersion = 3
		h.NeedsSnapshot = true
		h.Lanes = 1
		h = signHello(h, testToken)
		cl := dialClient(t, addr)
		cl.write(h)
		v4ExpectError(t, cl, CodeVersion)
	})

	invalid := []struct {
		name string
		edit func(*Hello)
	}{
		{
			name: "a hello without a snapshot that carries a lane",
			edit: func(h *Hello) { h.Lane = 1 },
		},
		{
			name: "a hello without a snapshot that carries lanes",
			edit: func(h *Hello) { h.Lanes = 4 },
		},
		{
			name: "a hello without a snapshot that carries a checksum",
			edit: func(h *Hello) { h.SnapshotChecksum[0] = 1 },
		},
		{
			name: "a snapshot without lanes",
			edit: func(h *Hello) { h.NeedsSnapshot = true; h.Lanes = 0 },
		},
		{
			name: "a lane that is not below the lanes",
			edit: func(h *Hello) { h.NeedsSnapshot = true; h.Lane = 4; h.Lanes = 4 },
		},
		{
			name: "more lanes than the protocol allows",
			edit: func(h *Hello) { h.NeedsSnapshot = true; h.Lanes = MaxSnapshotLanes + 1 },
		},
	}
	for _, c := range invalid {
		t.Run(c.name, func(t *testing.T) {
			h := testHello(t, cfg, testToken)
			c.edit(&h)
			h = signHello(h, testToken)
			cl := dialClient(t, addr)
			cl.write(h)
			v4ExpectError(t, cl, CodeProtocol)
		})
	}
}

// TestTheSnapshotDownloadUsesTheLanesAndOneProviderCall checks that a peer
// downloads a large snapshot over all its lanes with one call of the provider
// and installs the bytes of the source.
func TestTheSnapshotDownloadUsesTheLanesAndOneProviderCall(t *testing.T) {
	cfg := testConfig(t)
	cfg.BackoffMin = 10 * time.Millisecond
	const size = 64 << 20
	data := v4Data(size)
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)
	sink := &fakeSink{needsSnapshot: true}
	addr, source, _ := startSourceWithSnapshot(t, cfg, src, provider)
	startPeer(t, cfg, sink, addr)

	if !waitFor(t, 30*time.Second, sink.installed) {
		t.Fatalf("the sink did not install the snapshot, the events are %v", sink.eventList())
	}
	meta, got := sink.snapshot()
	if uint64(len(got)) != uint64(size) {
		t.Fatalf("the sink holds %d bytes, want %d", len(got), size)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("the sink does not hold the bytes of the snapshot")
	}
	if meta.Checksum != sha256.Sum256(data) {
		t.Error("the manifest does not hold the checksum of the snapshot")
	}
	applied, err := sink.AppliedSeq(context.Background())
	if err != nil {
		t.Fatalf("AppliedSeq: %v", err)
	}
	if applied != meta.BaselineSeq {
		t.Errorf("the sink applied %d, want the baseline %d", applied, meta.BaselineSeq)
	}

	if calls := provider.callCount(); calls != 1 {
		t.Errorf("the provider produced %d snapshots, want 1", calls)
	}
	reader := provider.latestReader()
	if reader == nil {
		t.Fatal("the provider produced no reader")
	}
	perLane := make([]uint64, cfg.SnapshotLanes)
	var total uint64
	for _, rd := range reader.readsCopy() {
		lane := -1
		for k := 0; k < cfg.SnapshotLanes; k++ {
			start, end := LaneRange(uint64(size), uint8(k), uint8(cfg.SnapshotLanes))
			if uint64(rd.offset) >= start && uint64(rd.offset)+uint64(rd.length) <= end {
				lane = k
				break
			}
		}
		if lane < 0 {
			t.Fatalf("the provider read [%d, %d), which is outside every lane range", rd.offset, rd.offset+int64(rd.length))
		}
		perLane[lane] += uint64(rd.length)
		total += uint64(rd.length)
	}
	for k := 0; k < cfg.SnapshotLanes; k++ {
		start, end := LaneRange(uint64(size), uint8(k), uint8(cfg.SnapshotLanes))
		if perLane[k] != end-start {
			t.Errorf("the provider read %d bytes for lane %d, want %d", perLane[k], k, end-start)
		}
	}
	if total != uint64(size) {
		t.Errorf("the provider read %d bytes, want %d", total, size)
	}

	var sessions []SnapshotSession
	if !waitFor(t, 5*time.Second, func() bool {
		sessions = source.SnapshotSessions()
		if len(sessions) != cfg.SnapshotLanes {
			return false
		}
		for k, s := range sessions {
			start, end := LaneRange(uint64(size), uint8(k), uint8(cfg.SnapshotLanes))
			if s.PeerID != cfg.PeerID || s.Lane != uint8(k) || s.Lanes != cfg.SnapshotLanes ||
				s.Bytes != uint64(size) || s.Transferred != end-start {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the source reports %+v, want %d complete lanes", sessions, cfg.SnapshotLanes)
	}

	// The ordinary session continues with the increments after the baseline.
	src.add(Segment{SeqStart: 8, SeqEnd: 9, Bytes: testSegment(t, cfg.DatabaseID, 3, 8, 2)})
	if !waitFor(t, 5*time.Second, func() bool { return len(sink.seqs()) == 2 }) {
		t.Fatalf("the sink applied %v, want the transactions 8 and 9", sink.seqs())
	}
	if seqs := sink.seqs(); !slices.Equal(seqs, []uint64{8, 9}) {
		t.Errorf("the sink applied %v, want the transactions 8 and 9", seqs)
	}
}

// TestTheSourceResumesALaneAtTheOffsetOfThePeer checks that a lane that
// connects again with the offset it holds receives the rest of its range from
// that offset and that the file is assembled.
func TestTheSourceResumesALaneAtTheOffsetOfThePeer(t *testing.T) {
	cfg := testConfig(t)
	const lanes = 2
	const size = 32 << 20
	data := v4Data(size)
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)
	addr, _, _ := startSourceWithSnapshot(t, cfg, src, provider)

	got := make([]byte, size)
	lane0Start, lane0End := LaneRange(uint64(size), 0, lanes)

	// The first connection of lane 0 receives 8 MiB and breaks.
	cl := dialClient(t, addr)
	cl.write(v4FreshSnapshotHello(t, cfg, 0, lanes))
	meta := v4ReadMeta(t, cl)
	if meta.Bytes != uint64(size) || meta.Checksum != sha256.Sum256(data) {
		t.Fatalf("the manifest is %+v, want the manifest of the snapshot", meta)
	}
	var received uint64
	for received < 8<<20 {
		part := v4ReadData(t, cl)
		if part.Offset != received {
			t.Fatalf("the data is at the offset %d, want %d", part.Offset, received)
		}
		copy(got[part.Offset:], part.Data)
		received += uint64(len(part.Data))
	}
	_ = cl.conn.Close()

	// The lane continues at the offset it holds.
	resume := dialClient(t, addr)
	resume.write(v4ResumeSnapshotHello(t, cfg, meta, 0, lanes, received))
	meta2 := v4ReadMeta(t, resume)
	if meta2 != meta {
		t.Fatalf("the resumed manifest is %+v, want %+v", meta2, meta)
	}
	resumeOffset := received
	var resumedBytes uint64
	first := true
	for received < lane0End {
		part := v4ReadData(t, resume)
		if first {
			if part.Offset != resumeOffset {
				t.Fatalf("the first data after the reconnect is at %d, want %d", part.Offset, resumeOffset)
			}
			first = false
		}
		if part.Offset != received {
			t.Fatalf("the data is at the offset %d, want %d", part.Offset, received)
		}
		copy(got[part.Offset:], part.Data)
		received += uint64(len(part.Data))
		resumedBytes += uint64(len(part.Data))
	}
	if first {
		t.Fatal("the lane received no data after the reconnect")
	}
	if resumedBytes > lane0End-resumeOffset {
		t.Errorf("the source sent %d bytes after the reconnect, want at most %d", resumedBytes, lane0End-resumeOffset)
	}
	if resumedBytes > lane0End-lane0Start {
		t.Errorf("the source sent %d bytes after the reconnect, want at most the lane range %d", resumedBytes, lane0End-lane0Start)
	}
	_ = resume.conn.Close()

	// The other lane downloads its range.
	lane1Start, lane1End := LaneRange(uint64(size), 1, lanes)
	other := dialClient(t, addr)
	other.write(v4FreshSnapshotHello(t, cfg, 1, lanes))
	meta1 := v4ReadMeta(t, other)
	if meta1 != meta {
		t.Fatalf("the manifest of the other lane is %+v, want %+v", meta1, meta)
	}
	pos := lane1Start
	for pos < lane1End {
		part := v4ReadData(t, other)
		if part.Offset != pos {
			t.Fatalf("the data is at the offset %d, want %d", part.Offset, pos)
		}
		copy(got[part.Offset:], part.Data)
		pos += uint64(len(part.Data))
	}
	_ = other.conn.Close()

	if !bytes.Equal(got, data) {
		t.Fatal("the lanes did not assemble the snapshot")
	}
	if calls := provider.callCount(); calls != 1 {
		t.Errorf("the provider produced %d snapshots, want 1", calls)
	}
}

// v4LaneSink records the writes of lane 0 and reports when the lane holds
// 8 MiB.
type v4LaneSink struct {
	*fakeSink
	mu       sync.Mutex
	lane0    uint64
	lane0End uint64
	once     sync.Once
	reached  chan struct{}
}

// BeginSnapshot starts the snapshot and wraps the writer.
func (s *v4LaneSink) BeginSnapshot(ctx context.Context, meta SnapshotMeta, lanes int) (SnapshotWriter, error) {
	w, err := s.fakeSink.BeginSnapshot(ctx, meta, lanes)
	if err != nil {
		return nil, err
	}
	return &v4LaneWriter{inner: w, sink: s}, nil
}

// signalReached tells the test that lane 0 holds 8 MiB.
func (s *v4LaneSink) signalReached() {
	s.once.Do(func() { close(s.reached) })
}

// v4LaneWriter counts the bytes of lane 0.
type v4LaneWriter struct {
	inner SnapshotWriter
	sink  *v4LaneSink
}

// WriteAt writes the bytes and counts lane 0.
func (w *v4LaneWriter) WriteAt(p []byte, off int64) (int, error) {
	n, err := w.inner.WriteAt(p, off)
	if err != nil {
		return n, err
	}
	if uint64(off) < w.sink.lane0End {
		w.sink.mu.Lock()
		w.sink.lane0 += uint64(n)
		reached := w.sink.lane0 >= 8<<20
		w.sink.mu.Unlock()
		if reached {
			w.sink.signalReached()
		}
	}
	return n, nil
}

// Received returns the bytes every lane holds.
func (w *v4LaneWriter) Received() []uint64 {
	return w.inner.Received()
}

// TestThePeerResumesALaneThatBreaks checks that a peer whose lane breaks
// during a download reconnects that lane at the offset it wrote and installs
// the snapshot of the source.
func TestThePeerResumesALaneThatBreaks(t *testing.T) {
	cfg := testConfig(t)
	cfg.SnapshotLanes = 2
	cfg.BackoffMin = 20 * time.Millisecond
	const size = 32 << 20
	_, lane0End := LaneRange(size, 0, uint8(cfg.SnapshotLanes))
	data := v4Data(size)
	provider := &v4RecordingProvider{
		meta: v4Meta(cfg, 3, 7),
		data: data,
		delay: func(off int64) {
			if off >= 8<<20 && off < int64(lane0End) {
				time.Sleep(300 * time.Millisecond)
			}
		},
	}
	src := &fakeSource{}
	src.setEpoch(3)
	sink := &v4LaneSink{fakeSink: &fakeSink{needsSnapshot: true}, lane0End: lane0End, reached: make(chan struct{})}
	addr, source, _ := startSourceWithSnapshot(t, cfg, src, provider)
	startPeer(t, cfg, sink, addr)

	select {
	case <-sink.reached:
	case <-time.After(10 * time.Second):
		t.Fatal("lane 0 did not receive 8 MiB")
	}
	var sessionID uint64
	if !waitFor(t, 2*time.Second, func() bool {
		for _, sess := range source.SnapshotSessions() {
			if sess.PeerID == cfg.PeerID && sess.Lane == 0 && sess.Transferring {
				sessionID = sess.ID
				return true
			}
		}
		return false
	}) {
		t.Fatalf("the source does not report lane 0 on the line: %+v", source.SnapshotSessions())
	}
	source.CloseSession(sessionID, "the test closes the lane")

	if !waitFor(t, 20*time.Second, sink.installed) {
		t.Fatalf("the sink did not install the snapshot, the events are %v", sink.eventList())
	}
	meta, got := sink.snapshot()
	if uint64(len(got)) != uint64(size) || !bytes.Equal(got, data) {
		t.Fatal("the sink does not hold the bytes of the snapshot")
	}
	if meta.Checksum != sha256.Sum256(data) {
		t.Error("the manifest does not hold the checksum of the snapshot")
	}
	if calls := provider.callCount(); calls != 1 {
		t.Errorf("the provider produced %d snapshots, want 1", calls)
	}
}

// TestThePeerThrowsAPartialSnapshotOfAnotherIdentityAway checks that a peer
// discards a partial snapshot whose identity does not match the manifest of
// the source and downloads the snapshot from the beginning.
func TestThePeerThrowsAPartialSnapshotOfAnotherIdentityAway(t *testing.T) {
	cfg := testConfig(t)
	cfg.BackoffMin = 20 * time.Millisecond
	const size = 256 << 10
	data := v4Data(size)
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)

	oldMeta := v4Meta(cfg, 2, 5)
	oldMeta.Bytes = uint64(size)
	oldMeta.Checksum = sha256.Sum256([]byte("the partial snapshot of another stream"))
	received := make([]uint64, cfg.SnapshotLanes)
	for k := range received {
		start, end := LaneRange(oldMeta.Bytes, uint8(k), uint8(cfg.SnapshotLanes))
		received[k] = (end - start) / 2
	}
	sink := &fakeSink{
		needsSnapshot: true,
		snapMeta:      oldMeta,
		snapData:      []byte("partial"),
		snapLanes:     cfg.SnapshotLanes,
		snapReceived:  received,
	}
	addr, _, _ := startSourceWithSnapshot(t, cfg, src, provider)
	startPeer(t, cfg, sink, addr)

	if !waitFor(t, 10*time.Second, sink.installed) {
		t.Fatalf("the sink did not install the snapshot, the events are %v", sink.eventList())
	}
	meta, got := sink.snapshot()
	if meta.Epoch != 3 || meta.BaselineSeq != 7 {
		t.Errorf("the sink installed the snapshot %+v, want the epoch 3 and the baseline 7", meta)
	}
	if uint64(len(got)) != uint64(size) || !bytes.Equal(got, data) {
		t.Fatal("the sink does not hold the bytes of the snapshot of the source")
	}
}

// TestTheSourceSendsOnlyTheManifestOfAnotherIdentity checks that the source
// answers a lane with the manifest of another identity and ends the session
// without any bytes.
func TestTheSourceSendsOnlyTheManifestOfAnotherIdentity(t *testing.T) {
	cfg := testConfig(t)
	data := []byte("the snapshot of the source")
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)
	addr, _, _ := startSourceWithSnapshot(t, cfg, src, provider)

	want := v4Meta(cfg, 3, 7)
	want.Bytes = uint64(len(data))
	want.Checksum = sha256.Sum256(data)
	old := want
	old.Epoch = 2
	old.BaselineSeq = 5
	old.Checksum[0] ^= 0xff

	cl := dialClient(t, addr)
	cl.write(v4ResumeSnapshotHello(t, cfg, old, 0, 1, 1))
	meta := v4ReadMeta(t, cl)
	if meta != want {
		t.Errorf("the source sent the manifest %+v, want %+v", meta, want)
	}
	if types := cl.readUntilClose(); len(types) != 0 {
		t.Errorf("the source sent %v after the manifest, want no data", types)
	}
}

// TestTheSourceKeepsTheReaderOfASnapshotForTheResumeWindow checks that the
// source keeps the reader after the last lane ended, resumes a lane from its
// offset within the window and releases the reader when the window is over.
func TestTheSourceKeepsTheReaderOfASnapshotForTheResumeWindow(t *testing.T) {
	oldWindow := snapshotResumeWindow
	snapshotResumeWindow = 600 * time.Millisecond
	t.Cleanup(func() { snapshotResumeWindow = oldWindow })

	cfg := testConfig(t)
	const size = 8 << 20
	data := v4Data(size)
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)
	addr, source, _ := startSourceWithSnapshot(t, cfg, src, provider)

	cl := dialClient(t, addr)
	cl.write(v4FreshSnapshotHello(t, cfg, 0, 1))
	meta := v4ReadMeta(t, cl)
	first := v4ReadData(t, cl)
	offset := first.Offset + uint64(len(first.Data))
	_ = cl.conn.Close()

	waitIdle := func() {
		t.Helper()
		if !waitFor(t, 2*time.Second, func() bool {
			for _, sess := range source.SnapshotSessions() {
				if sess.Lane == 0 {
					return !sess.Transferring
				}
			}
			return false
		}) {
			t.Fatalf("the lane did not end: %+v", source.SnapshotSessions())
		}
	}
	waitIdle()
	reader := provider.latestReader()
	if reader == nil {
		t.Fatal("the provider produced no reader")
	}
	time.Sleep(50 * time.Millisecond)
	if reader.isClosed() {
		t.Fatal("the reader was closed within the resume window")
	}

	resume := dialClient(t, addr)
	resume.write(v4ResumeSnapshotHello(t, cfg, meta, 0, 1, offset))
	if got := v4ReadMeta(t, resume); got != meta {
		t.Fatalf("the resumed manifest is %+v, want %+v", got, meta)
	}
	part := v4ReadData(t, resume)
	if part.Offset != offset {
		t.Fatalf("the first data after the resume is at %d, want %d", part.Offset, offset)
	}
	_ = resume.conn.Close()
	waitIdle()
	if calls := provider.callCount(); calls != 1 {
		t.Errorf("the provider produced %d snapshots within the window, want 1", calls)
	}

	if !waitFor(t, 3*time.Second, reader.isClosed) {
		t.Fatal("the reader was not closed when the resume window ended")
	}
	if calls := provider.callCount(); calls != 1 {
		t.Errorf("the provider produced %d snapshots after the window, want 1", calls)
	}

	fresh := dialClient(t, addr)
	fresh.write(v4FreshSnapshotHello(t, cfg, 0, 1))
	_ = v4ReadMeta(t, fresh)
	_ = fresh.conn.Close()
	if calls := provider.callCount(); calls != 2 {
		t.Errorf("the provider produced %d snapshots after the window, want 2", calls)
	}
}

// TestTheSourceDropsTheTransferOfAPeer checks that the source discards the
// transfer of the peer and closes its reader at once.
func TestTheSourceDropsTheTransferOfAPeer(t *testing.T) {
	cfg := testConfig(t)
	const size = 8 << 20
	data := v4Data(size)
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)
	addr, source, _ := startSourceWithSnapshot(t, cfg, src, provider)

	cl := dialClient(t, addr)
	cl.write(v4FreshSnapshotHello(t, cfg, 0, 1))
	_ = v4ReadMeta(t, cl)
	_ = v4ReadData(t, cl)
	_ = cl.conn.Close()
	if !waitFor(t, 2*time.Second, func() bool {
		for _, sess := range source.SnapshotSessions() {
			if sess.Lane == 0 {
				return !sess.Transferring
			}
		}
		return false
	}) {
		t.Fatalf("the lane did not end: %+v", source.SnapshotSessions())
	}
	reader := provider.latestReader()
	if reader == nil {
		t.Fatal("the provider produced no reader")
	}
	if reader.isClosed() {
		t.Fatal("the reader was closed before it was dropped")
	}

	source.DropTransfer(cfg.PeerID)
	if !reader.isClosed() {
		t.Fatal("the dropped transfer still holds the reader")
	}
	if progress := source.SnapshotProgress(cfg.PeerID); progress.Total != 0 || progress.Received != 0 || progress.Lanes != 0 {
		t.Errorf("the source still reports the dropped transfer: %+v", progress)
	}
	fresh := dialClient(t, addr)
	fresh.write(v4FreshSnapshotHello(t, cfg, 0, 1))
	_ = v4ReadMeta(t, fresh)
	_ = fresh.conn.Close()
	if calls := provider.callCount(); calls != 2 {
		t.Errorf("the provider produced %d snapshots after the drop, want 2", calls)
	}
}

// v4BarrierSink holds the second write of the snapshot until the test
// releases it.
type v4BarrierSink struct {
	*fakeSink
	mu        sync.Mutex
	writes    int
	release   chan struct{}
	releaseOp sync.Once
}

// newV4BarrierSink returns a sink that holds the second write.
func newV4BarrierSink() *v4BarrierSink {
	return &v4BarrierSink{fakeSink: &fakeSink{needsSnapshot: true}, release: make(chan struct{})}
}

// unblock releases the held write.
func (s *v4BarrierSink) unblock() {
	s.releaseOp.Do(func() { close(s.release) })
}

// BeginSnapshot starts the snapshot and wraps the writer.
func (s *v4BarrierSink) BeginSnapshot(ctx context.Context, meta SnapshotMeta, lanes int) (SnapshotWriter, error) {
	w, err := s.fakeSink.BeginSnapshot(ctx, meta, lanes)
	if err != nil {
		return nil, err
	}
	return &v4BarrierWriter{inner: w, sink: s}, nil
}

// v4BarrierWriter holds the second write.
type v4BarrierWriter struct {
	inner SnapshotWriter
	sink  *v4BarrierSink
}

// WriteAt writes the bytes and holds the second write.
func (w *v4BarrierWriter) WriteAt(p []byte, off int64) (int, error) {
	n, err := w.inner.WriteAt(p, off)
	if err != nil {
		return n, err
	}
	w.sink.mu.Lock()
	w.sink.writes++
	idx := w.sink.writes
	w.sink.mu.Unlock()
	if idx == 1 {
		time.Sleep(10 * time.Millisecond)
		return n, nil
	}
	if idx == 2 {
		<-w.sink.release
	}
	return n, nil
}

// Received returns the bytes every lane holds.
func (w *v4BarrierWriter) Received() []uint64 {
	return w.inner.Received()
}

// TestThePeerReportsTheProgressOfASnapshotDownload checks the progress, the
// rate, the ETA and the callback of a snapshot download.
func TestThePeerReportsTheProgressOfASnapshotDownload(t *testing.T) {
	cfg := testConfig(t)
	cfg.BackoffMin = 20 * time.Millisecond
	const size = 16 << 20
	data := v4Data(size)
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)
	sink := newV4BarrierSink()
	t.Cleanup(sink.unblock)

	var mu sync.Mutex
	var events []SnapshotProgress
	cfg.OnSnapshotProgress = func(p SnapshotProgress) {
		mu.Lock()
		events = append(events, p)
		mu.Unlock()
	}
	addr, _, _ := startSourceWithSnapshot(t, cfg, src, provider)
	peer := startPeer(t, cfg, sink, addr)

	var p SnapshotProgress
	if !waitFor(t, 10*time.Second, func() bool {
		p = peer.SnapshotProgress()
		return p.Active && p.Received > 0 && p.Rate > 0
	}) {
		t.Fatalf("the peer reports %+v, want an active download that moves", p)
	}
	if !p.Active || p.Total != uint64(size) || p.Lanes != cfg.SnapshotLanes {
		t.Errorf("the peer reports %+v, want %d bytes over %d lanes", p, size, cfg.SnapshotLanes)
	}
	if p.Received == 0 || p.Received >= p.Total {
		t.Errorf("the peer received %d of %d bytes while it is held", p.Received, p.Total)
	}
	if p.Rate <= 0 || p.ETA <= 0 {
		t.Errorf("the peer reports the rate %v and the ETA %s, want a moving download", p.Rate, p.ETA)
	}
	if p.StartedAt.IsZero() {
		t.Error("the progress does not name the start of the download")
	}

	sink.unblock()
	if !waitFor(t, 10*time.Second, sink.installed) {
		t.Fatalf("the sink did not install the snapshot, the events are %v", sink.eventList())
	}
	if !waitFor(t, 2*time.Second, func() bool {
		p = peer.SnapshotProgress()
		return !p.Active && p.Rate == 0 && p.ETA == 0
	}) {
		t.Fatalf("the progress after the download is %+v, want an inactive progress", p)
	}
	if p.Received != uint64(size) || p.Total != uint64(size) || p.Lanes != cfg.SnapshotLanes {
		t.Errorf("the progress after the download is %+v, want all %d bytes over %d lanes", p, size, cfg.SnapshotLanes)
	}

	mu.Lock()
	gotEvents := append([]SnapshotProgress(nil), events...)
	mu.Unlock()
	if len(gotEvents) < 2 || !gotEvents[0].Active || gotEvents[len(gotEvents)-1].Active {
		t.Errorf("the callback saw %d events, want an active start and an inactive end", len(gotEvents))
	}
}

// TestTheSourceReportsTheProgressOfASnapshotDownload checks the progress of
// the source of an active transfer and its idle state.
func TestTheSourceReportsTheProgressOfASnapshotDownload(t *testing.T) {
	cfg := testConfig(t)
	const size = 12 << 20
	data := v4Data(size)
	provider := &v4RecordingProvider{
		meta: v4Meta(cfg, 3, 7),
		data: data,
		delay: func(off int64) {
			if off >= 4<<20 {
				time.Sleep(200 * time.Millisecond)
			}
		},
	}
	src := &fakeSource{}
	src.setEpoch(3)
	addr, source, _ := startSourceWithSnapshot(t, cfg, src, provider)

	cl := dialClient(t, addr)
	cl.write(v4FreshSnapshotHello(t, cfg, 0, 1))
	meta := v4ReadMeta(t, cl)
	if meta.Bytes != uint64(size) {
		t.Fatalf("the manifest names %d bytes, want %d", meta.Bytes, size)
	}
	first := v4ReadData(t, cl)
	if first.Offset != 0 || len(first.Data) != 4<<20 {
		t.Fatalf("the first data is at %d with %d bytes, want the first 4 MiB", first.Offset, len(first.Data))
	}

	var p SnapshotProgress
	if !waitFor(t, 5*time.Second, func() bool {
		p = source.SnapshotProgress(cfg.PeerID)
		return p.Active && p.Received >= 4<<20 && p.Received < uint64(size) && p.Rate > 0 && p.ETA > 0
	}) {
		t.Fatalf("the source reports %+v, want an active download that moves", p)
	}
	if p.Total != uint64(size) || p.Lanes != 1 || p.StartedAt.IsZero() {
		t.Errorf("the source reports %+v, want %d bytes over 1 lane", p, size)
	}

	_ = cl.conn.Close()
	if !waitFor(t, 5*time.Second, func() bool {
		p = source.SnapshotProgress(cfg.PeerID)
		return !p.Active && p.Rate == 0 && p.ETA == 0
	}) {
		t.Fatalf("the source reports %+v, want an inactive download", p)
	}
	if got := source.SnapshotProgress("another-peer"); got != (SnapshotProgress{}) {
		t.Errorf("the source reports %+v for a peer without a transfer, want zero", got)
	}
}

// TestTheRateOfASnapshotDownloadIsASlidingWindow checks that the rate follows
// the last ten seconds and not the average of the whole download.
func TestTheRateOfASnapshotDownloadIsASlidingWindow(t *testing.T) {
	t0 := time.Now()
	var w rateWindow
	w.reset(t0, 0)
	var total uint64
	for i := 1; i <= 10; i++ {
		total += 100
		w.add(t0.Add(time.Duration(i)*time.Second), total)
	}
	slow := w.rate(t0.Add(10 * time.Second))
	if slow <= 50 || slow > 100.1 {
		t.Fatalf("the rate of the slow first ten seconds is %v, want about 100", slow)
	}
	for i := 11; i <= 20; i++ {
		total += 1000
		w.add(t0.Add(time.Duration(i)*time.Second), total)
	}
	fast := w.rate(t0.Add(20 * time.Second))
	if fast <= 800 || fast > 1100 {
		t.Fatalf("the rate after ten fast seconds is %v, want about 1000", fast)
	}
	if idle := w.rate(t0.Add(32 * time.Second)); idle != 0 {
		t.Errorf("the rate after a silent window is %v, want 0", idle)
	}
	if eta(0, fast) != 0 || eta(100, 0) != 0 {
		t.Error("the ETA of no remaining bytes or no rate is not zero")
	}
	if got := eta(1000, 100); got != 10*time.Second {
		t.Errorf("the ETA of 1000 bytes at 100 B/s is %s, want 10s", got)
	}
}

// v4PrefixWriter refuses a write that does not continue the prefix of its
// lane.
type v4PrefixWriter struct {
	inner SnapshotWriter
	meta  SnapshotMeta
	lanes int
}

// WriteAt writes the bytes of the lane when they continue its prefix.
func (w *v4PrefixWriter) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("protocol: the offset %d is negative", off)
	}
	pos := uint64(off)
	end := pos + uint64(len(p))
	for k := 0; k < w.lanes; k++ {
		start, laneEnd := LaneRange(w.meta.Bytes, uint8(k), uint8(w.lanes))
		if pos < start || pos >= laneEnd {
			continue
		}
		if end > laneEnd {
			return 0, fmt.Errorf("protocol: the write [%d, %d) crosses the lane %d", pos, end, k)
		}
		if want := start + w.inner.Received()[k]; pos != want {
			return 0, fmt.Errorf("protocol: the lane %d expects the offset %d, got %d", k, want, pos)
		}
		return w.inner.WriteAt(p, off)
	}
	return 0, fmt.Errorf("protocol: the write [%d, %d) fits no lane", pos, end)
}

// Received returns the number of bytes every lane holds.
func (w *v4PrefixWriter) Received() []uint64 {
	return w.inner.Received()
}

// v4StaleResumeSink reports a partial snapshot that its BeginSnapshot does not
// continue: the writer starts fresh.
type v4StaleResumeSink struct {
	*fakeSink
	mu     sync.Mutex
	resume SnapshotResume
	begun  bool
}

// ResumeSnapshot returns the stale partial snapshot before the download starts.
func (s *v4StaleResumeSink) ResumeSnapshot() (SnapshotResume, bool) {
	s.mu.Lock()
	begun := s.begun
	s.mu.Unlock()
	if !begun {
		return s.resume, true
	}
	return s.fakeSink.ResumeSnapshot()
}

// BeginSnapshot starts the snapshot from scratch.
func (s *v4StaleResumeSink) BeginSnapshot(ctx context.Context, meta SnapshotMeta, lanes int) (SnapshotWriter, error) {
	w, err := s.fakeSink.BeginSnapshot(ctx, meta, lanes)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.begun = true
	s.mu.Unlock()
	return &v4PrefixWriter{inner: w, meta: meta, lanes: lanes}, nil
}

// TestThePeerUsesTheBytesOfTheWriterWhenTheSinkStartsFresh checks that the
// lanes continue from the bytes the writer holds and not from the stale resume
// state of the sink.
func TestThePeerUsesTheBytesOfTheWriterWhenTheSinkStartsFresh(t *testing.T) {
	cfg := testConfig(t)
	cfg.BackoffMin = 10 * time.Millisecond
	const size = 1 << 20
	data := v4Data(size)
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)
	meta := v4Meta(cfg, 3, 7)
	meta.Bytes = uint64(size)
	meta.Checksum = sha256.Sum256(data)
	received := make([]uint64, cfg.SnapshotLanes)
	for k := range received {
		start, end := LaneRange(meta.Bytes, uint8(k), uint8(cfg.SnapshotLanes))
		received[k] = (end - start) / 2
	}
	sink := &v4StaleResumeSink{
		fakeSink: &fakeSink{needsSnapshot: true},
		resume:   SnapshotResume{Meta: meta, Lanes: cfg.SnapshotLanes, Received: received},
	}
	var mu sync.Mutex
	var events []SnapshotProgress
	cfg.OnSnapshotProgress = func(p SnapshotProgress) {
		mu.Lock()
		events = append(events, p)
		mu.Unlock()
	}
	addr, _, _ := startSourceWithSnapshot(t, cfg, src, provider)
	startPeer(t, cfg, sink, addr)

	if !waitFor(t, 10*time.Second, sink.installed) {
		t.Fatalf("the sink did not install the snapshot, the events are %v", sink.eventList())
	}
	gotMeta, got := sink.snapshot()
	if gotMeta != meta || !bytes.Equal(got, data) {
		t.Fatal("the sink does not hold the bytes of the snapshot of the source")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) == 0 {
		t.Fatal("the peer reported no progress of the download")
	}
	if first := events[0]; !first.Active || first.Resumed != 0 || first.Received != 0 {
		t.Errorf("the first progress is %+v, want a fresh download", first)
	}
}

// TestTheSourceRebuildsTheTransferWhenTheLanesChange checks that a fresh
// hello with another number of lanes ends the transfer of the peer and
// produces a new snapshot over the new lanes.
func TestTheSourceRebuildsTheTransferWhenTheLanesChange(t *testing.T) {
	cfg := testConfig(t)
	cfg.BackoffMin = 10 * time.Millisecond
	const size = 8 << 20
	data := v4Data(size)
	provider := &v4RecordingProvider{meta: v4Meta(cfg, 3, 7), data: data}
	src := &fakeSource{}
	src.setEpoch(3)
	addr, source, _ := startSourceWithSnapshot(t, cfg, src, provider)

	// The peer downloads a part of its range with two lanes and breaks.
	cl := dialClient(t, addr)
	cl.write(v4FreshSnapshotHello(t, cfg, 0, 2))
	meta := v4ReadMeta(t, cl)
	if meta.Bytes != uint64(size) {
		t.Fatalf("the manifest names %d bytes, want %d", meta.Bytes, size)
	}
	if part := v4ReadData(t, cl); part.Offset != 0 || len(part.Data) == 0 {
		t.Fatalf("the first data is at %d with %d bytes, want the start of the lane", part.Offset, len(part.Data))
	}
	_ = cl.conn.Close()
	oldReader := provider.latestReader()
	if oldReader == nil {
		t.Fatal("the provider produced no reader")
	}

	// The peer comes back with four lanes and no partial snapshot.
	cfg.SnapshotLanes = 4
	sink := &fakeSink{needsSnapshot: true}
	startPeer(t, cfg, sink, addr)
	if !waitFor(t, 10*time.Second, sink.installed) {
		t.Fatalf("the sink did not install the snapshot, the events are %v", sink.eventList())
	}
	gotMeta, got := sink.snapshot()
	if gotMeta.Epoch != meta.Epoch || gotMeta.BaselineSeq != meta.BaselineSeq {
		t.Errorf("the sink installed the snapshot %+v, want %+v", gotMeta, meta)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("the sink does not hold the bytes of the snapshot of the source")
	}
	if calls := provider.callCount(); calls != 2 {
		t.Errorf("the provider produced %d snapshots, want 2", calls)
	}
	if !oldReader.isClosed() {
		t.Error("the source kept the reader of the old transfer")
	}
	sessions := source.SnapshotSessions()
	if len(sessions) != 4 {
		t.Fatalf("the source reports %d sessions, want 4", len(sessions))
	}
	for _, sess := range sessions {
		if sess.Lanes != 4 {
			t.Errorf("the session of the lane %d names %d lanes, want 4", sess.Lane, sess.Lanes)
		}
	}
}
