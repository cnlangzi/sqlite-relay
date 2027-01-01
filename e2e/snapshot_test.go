//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/backup"
)

// snapshotResumePath returns the path of the resume record of the snapshot
// of the cold backup program.
func (r *relay) snapshotResumePath() string {
	return filepath.Join(r.dir, backupRoot, databaseID, "backup.db.new.resume")
}

// snapshotResumeFile is the part of the resume record the tests read.
type snapshotResumeFile struct {
	Lanes    int      `json:"lanes"`
	Received []uint64 `json:"received"`
}

// sum returns the number of bytes the record says every lane holds.
func (rec snapshotResumeFile) sum() uint64 {
	var total uint64
	for _, got := range rec.Received {
		total += got
	}
	return total
}

// readSnapshotResume reads the resume record of the snapshot of the cold
// backup program.
func readSnapshotResume(path string) (snapshotResumeFile, bool) {
	var rec snapshotResumeFile
	b, err := os.ReadFile(path)
	if err != nil {
		return rec, false
	}
	if err := json.Unmarshal(b, &rec); err != nil {
		return rec, false
	}
	return rec, true
}

// startBackupThrough starts the cold backup program against the given
// address instead of the address of the primary.
func (r *relay) startBackupThrough(addr, peerID string, flags ...string) *child {
	r.t.Helper()
	saved := r.remote
	r.remote = addr
	defer func() { r.remote = saved }()
	return r.startBackupProgram(peerID, flags...)
}

// insertBlobs writes rows of size bytes into the blobs table of the
// primary database.
func (p *primary) insertBlobs(rows, size int) error {
	if _, err := p.db.Exec("CREATE TABLE IF NOT EXISTS blobs(id INTEGER PRIMARY KEY, data BLOB NOT NULL)"); err != nil {
		return err
	}
	// The data is written in one transaction: the database grows without a
	// transaction per row.
	data := bytes.Repeat([]byte{'x'}, size)
	tx, err := p.db.Begin()
	if err != nil {
		return err
	}
	for range rows {
		if _, err := tx.Exec("INSERT INTO blobs(data) VALUES(?)", data); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

// growLargePrimary grows the primary database of a test over a few tens of
// megabytes: the snapshot takes long enough to be interrupted.
func (r *relay) growLargePrimary() {
	r.t.Helper()
	if _, err := r.primary.do("blob 32 %d", 2<<20); err != nil {
		r.t.Fatalf("grow the primary database: %v", err)
	}
}

// TestTheBackupProgramReportsTheProgressOfItsSnapshot checks that the
// backup program downloads its snapshot over the default lanes and that its
// status and log report the progress of the download.
func TestTheBackupProgramReportsTheProgressOfItsSnapshot(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)
	r.entries(100)

	r.startBackupProgram(backupPeerID)
	if !r.waitBackupStatus(func(st backup.Stats) bool {
		return st.Snapshots > 0 && !st.Snapshot.Active && st.Snapshot.Total > 0 && st.Snapshot.Received == st.Snapshot.Total
	}) {
		t.Fatalf("the backup program did not finish the snapshot: %+v", r.backupStatus())
	}
	st := r.backupStatus()
	snap := st.Snapshot
	if snap.Lanes != 8 {
		t.Errorf("the snapshot is downloaded over %d lanes, want 8", snap.Lanes)
	}
	if snap.Resumed != 0 {
		t.Errorf("a fresh snapshot resumed %d bytes, want none", snap.Resumed)
	}
	if snap.Rate != 0 || snap.ETA != 0 {
		t.Errorf("an idle snapshot reports the rate %v and the eta %s, want zero", snap.Rate, snap.ETA)
	}
	out := r.coldBackup.output()
	for _, want := range []string{
		"snapshot download started:",
		"snapshot download finished:",
		"lanes=8",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the log of the backup does not hold %q:\n%s", want, out)
		}
	}
	if !waitFor(catchUpTimeout, func() bool {
		for _, peer := range r.sourceStats().Peers {
			if peer.ID == backupPeerID {
				return peer.SnapshotLanes == 8 && peer.SnapshotTotal == snap.Total &&
					peer.SnapshotBytes == snap.Total && peer.SnapshotRate == 0 && peer.SnapshotETA == 0
			}
		}
		return false
	}) {
		t.Fatalf("the source does not report the progress of the snapshot: %+v", r.sourceStats().Peers)
	}

	r.insert(10)
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })
	r.compare()
}

// TestTheBackupResumesTheLaneThatBreaks checks that a lane that broke in the
// middle of the download continues from the bytes it wrote instead of
// downloading its range again.
func TestTheBackupResumesTheLaneThatBreaks(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)
	r.growLargePrimary()

	proxy := newSnapshotProxy(t, r.remote)
	proxy.breakFirstAfter(12 << 20)
	r.startBackupThrough(proxy.addr(), backupPeerID, "-snapshot-lanes", "4")
	if !r.waitBackupStatus(func(st backup.Stats) bool {
		return st.Snapshots > 0 && !st.Snapshot.Active && st.Snapshot.Total > 0 && st.Snapshot.Received == st.Snapshot.Total
	}) {
		t.Fatalf("the backup program did not finish the snapshot: %+v", r.backupStatus())
	}
	st := r.backupStatus()
	if st.Snapshot.Lanes != 4 {
		t.Errorf("the snapshot is downloaded over %d lanes, want 4", st.Snapshot.Lanes)
	}
	if st.Snapshot.Total < 50<<20 {
		t.Fatalf("the snapshot is %d bytes long, want the large database", st.Snapshot.Total)
	}
	if st.Snapshot.Resumed != 0 {
		t.Errorf("the snapshot resumed %d bytes after a lane broke, want none", st.Snapshot.Resumed)
	}
	if !proxy.wasBroken() {
		t.Fatal("the proxy did not break a lane connection")
	}
	if retry := proxy.retryBytes(); retry == 0 || retry >= 10<<20 {
		t.Errorf("the lane carried %d bytes after it broke, want the rest of its range", retry)
	}
	if total, carried := int64(st.Snapshot.Total), proxy.totalSent(); carried > total+8<<20 {
		t.Errorf("the lanes carried %d bytes for a snapshot of %d bytes: the broken lane started over", carried, total)
	}
	r.compare()
}

// TestTheBackupResumesItsSnapshotAfterARestart checks that the cold backup
// program continues a partial snapshot after it was killed.
func TestTheBackupResumesItsSnapshotAfterARestart(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)
	r.growLargePrimary()

	proxy := newSnapshotProxy(t, r.remote)
	proxy.stallAfter(16 << 20)
	first := r.startBackupThrough(proxy.addr(), backupPeerID, "-snapshot-lanes", "4")
	proxy.waitStalled(t, catchUpTimeout)
	resumePath := r.snapshotResumePath()
	if !waitFor(catchUpTimeout, func() bool {
		rec, ok := readSnapshotResume(resumePath)
		return ok && rec.sum() > 0
	}) {
		t.Fatalf("the resume record did not hold any bytes: %+v", r.backupStatus())
	}
	if err := first.crash(); err == nil {
		t.Fatal("the backup program survived the kill")
	}
	old, ok := readSnapshotResume(resumePath)
	if !ok || old.sum() == 0 {
		t.Fatalf("the resume record was not kept after the kill: %+v", old)
	}
	if old.Lanes != 4 {
		t.Errorf("the resume record names %d lanes, want 4", old.Lanes)
	}
	proxy.release()

	second := r.startBackupThrough(proxy.addr(), backupPeerID, "-snapshot-lanes", "4")
	if !r.waitBackupStatus(func(st backup.Stats) bool {
		return st.Snapshots > 0 && !st.Snapshot.Active && st.Snapshot.Total > 0 && st.Snapshot.Received == st.Snapshot.Total
	}) {
		t.Fatalf("the backup program did not finish the snapshot: %+v", r.backupStatus())
	}
	st := r.backupStatus()
	if st.Snapshot.Resumed != old.sum() {
		t.Errorf("the snapshot resumed %d bytes, want the %d of the resume record", st.Snapshot.Resumed, old.sum())
	}
	if st.Snapshot.Lanes != 4 {
		t.Errorf("the snapshot is downloaded over %d lanes, want 4", st.Snapshot.Lanes)
	}
	out := second.output()
	for _, want := range []string{
		"snapshot download resumed:",
		"resumed=" + strconv.FormatUint(old.sum(), 10),
		"snapshot download finished:",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the log of the backup does not hold %q:\n%s", want, out)
		}
	}
	if _, err := os.Stat(resumePath); !os.IsNotExist(err) {
		t.Errorf("the resume record stays after the snapshot was installed: %v", err)
	}
	r.insert(10)
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })
	r.compare()
}

// TestTheBackupStartsWithANewSnapshotWhenTheIdentityChanges checks that the
// cold backup program throws the partial snapshot of another identity away
// and downloads the snapshot of the source from the beginning.
func TestTheBackupStartsWithANewSnapshotWhenTheIdentityChanges(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)
	r.growLargePrimary()

	proxy := newSnapshotProxy(t, r.remote)
	proxy.stallAfter(16 << 20)
	first := r.startBackupThrough(proxy.addr(), backupPeerID, "-snapshot-lanes", "4")
	proxy.waitStalled(t, catchUpTimeout)
	resumePath := r.snapshotResumePath()
	if !waitFor(catchUpTimeout, func() bool {
		rec, ok := readSnapshotResume(resumePath)
		return ok && rec.sum() > 0
	}) {
		t.Fatalf("the resume record did not hold any bytes: %+v", r.backupStatus())
	}
	if err := first.crash(); err == nil {
		t.Fatal("the backup program survived the kill")
	}
	old, ok := readSnapshotResume(resumePath)
	if !ok || old.sum() == 0 {
		t.Fatalf("the resume record was not kept after the kill: %+v", old)
	}

	// The primary restarts with more rows: the source produces another
	// snapshot and the identity of the partial snapshot does not match.
	if err := r.primary.stop(); err != nil {
		t.Fatalf("stop the primary: %v", err)
	}
	r.startPrimary()
	r.insert(500)

	proxy.release()
	second := r.startBackupThrough(proxy.addr(), backupPeerID, "-snapshot-lanes", "4")
	if !r.waitBackupStatus(func(st backup.Stats) bool {
		return st.Snapshots > 0 && !st.Snapshot.Active && st.Snapshot.Total > 0 && st.Snapshot.Received == st.Snapshot.Total
	}) {
		t.Fatalf("the backup program did not finish the snapshot: %+v", r.backupStatus())
	}
	st := r.backupStatus()
	if st.Snapshot.Resumed != 0 {
		t.Errorf("the snapshot resumed %d bytes of the old identity, want a fresh download", st.Snapshot.Resumed)
	}
	if st.Snapshot.Lanes != 4 {
		t.Errorf("the snapshot is downloaded over %d lanes, want 4", st.Snapshot.Lanes)
	}
	out := second.output()
	for _, want := range []string{
		"snapshot download started:",
		"snapshot download finished:",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the log of the backup does not hold %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "snapshot download resumed:") {
		t.Errorf("the backup resumed the partial snapshot of the old identity:\n%s", out)
	}
	if _, err := os.Stat(resumePath); !os.IsNotExist(err) {
		t.Errorf("the resume record stays after the snapshot was installed: %v", err)
	}
	r.compare()
}

// snapshotProxy forwards the connections of a backup to the primary.
//
// The proxy may hold the bytes of the snapshot back after a number of them
// left the primary, or break the first connection that carried a number of
// them. The proxy tells the test which connections it saw and how many
// bytes every connection carried.
type snapshotProxy struct {
	ln     net.Listener
	target string

	mu     sync.Mutex
	nextID int
	bytes  map[int]int64
	closed bool
	done   chan struct{}
	conns  map[net.Conn]struct{}
	connWG sync.WaitGroup

	// budget is the number of the bytes that may leave the primary before
	// the proxy holds them back. A negative budget lets them pass.
	budget    int64
	stalled   bool
	stalledCh chan struct{}
	releaseCh chan struct{}
	released  bool

	// breakAfter breaks the first connection that carried this many bytes
	// from the primary. Zero breaks no connection.
	breakAfter int64
	broken     bool
	retryID    int
}

// newSnapshotProxy starts a proxy that forwards to the given address.
func newSnapshotProxy(t testing.TB, target string) *snapshotProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for the snapshot proxy: %v", err)
	}
	p := &snapshotProxy{
		ln:        ln,
		target:    target,
		bytes:     map[int]int64{},
		conns:     map[net.Conn]struct{}{},
		done:      make(chan struct{}),
		stalledCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
		budget:    -1,
	}
	go p.accept()
	t.Cleanup(p.close)
	return p
}

// addr returns the address the backup connects to.
func (p *snapshotProxy) addr() string { return p.ln.Addr().String() }

// stallAfter holds the bytes from the primary back after n bytes left it.
func (p *snapshotProxy) stallAfter(n int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.budget = n
}

// waitStalled waits until the proxy holds the bytes back.
func (p *snapshotProxy) waitStalled(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-p.stalledCh:
	case <-time.After(timeout):
		t.Fatalf("the snapshot proxy did not stall: %d bytes carried", p.totalSent())
	}
}

// release lets the bytes through again.
func (p *snapshotProxy) release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.released {
		return
	}
	p.released = true
	p.budget = -1
	close(p.releaseCh)
}

// breakFirstAfter breaks the first connection that carried n bytes from the
// primary.
func (p *snapshotProxy) breakFirstAfter(n int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.breakAfter = n
}

// wasBroken reports whether a connection of a lane was broken.
func (p *snapshotProxy) wasBroken() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.broken
}

// retryBytes returns the number of bytes the connecting lane carried after
// the broken connection.
func (p *snapshotProxy) retryBytes() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bytes[p.retryID]
}

// totalSent returns the number of bytes the proxy carried from the primary.
func (p *snapshotProxy) totalSent() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	var total int64
	for _, n := range p.bytes {
		total += n
	}
	return total
}

// close ends the proxy and its connections.
func (p *snapshotProxy) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.done)
	conns := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	_ = p.ln.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	p.connWG.Wait()
}

// accept accepts the connections of the backup.
func (p *snapshotProxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = c.Close()
			return
		}
		p.nextID++
		id := p.nextID
		if p.breakAfter > 0 && p.broken && p.retryID == 0 {
			p.retryID = id
		}
		p.mu.Unlock()
		p.connWG.Add(1)
		go func() {
			defer p.connWG.Done()
			p.serveConn(id, c)
		}()
	}
}

// serveConn forwards one connection of the backup.
func (p *snapshotProxy) serveConn(id int, client net.Conn) {
	upstream, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = client.Close()
		_ = upstream.Close()
		return
	}
	p.conns[client] = struct{}{}
	p.conns[upstream] = struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.conns, client)
		delete(p.conns, upstream)
		p.mu.Unlock()
		_ = client.Close()
		_ = upstream.Close()
	}()

	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(upstream, client)
		done <- struct{}{}
	}()
	go func() {
		_, _ = p.forward(id, client, upstream)
		done <- struct{}{}
	}()
	<-done
	_ = client.Close()
	_ = upstream.Close()
	<-done
}

// forward copies the bytes of the primary to the backup through the gate,
// break and accounting of the proxy.
func (p *snapshotProxy) forward(id int, dst, src net.Conn) (int64, error) {
	buf := make([]byte, 32<<10)
	var carried int64
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if !p.allow(int64(n)) {
				return carried, errors.New("the proxy is closed")
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return carried, werr
			}
			carried += int64(n)
			p.note(id, int64(n))
			if p.takeBreak(carried) {
				return carried, errors.New("the connection is broken")
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return carried, nil
			}
			return carried, err
		}
	}
}

// allow waits until the bytes of the snapshot may leave the primary.
func (p *snapshotProxy) allow(n int64) bool {
	p.mu.Lock()
	if p.released || p.budget < 0 {
		p.mu.Unlock()
		return true
	}
	if p.budget >= n {
		p.budget -= n
		p.mu.Unlock()
		return true
	}
	if !p.stalled {
		p.stalled = true
		close(p.stalledCh)
	}
	release := p.releaseCh
	done := p.done
	p.mu.Unlock()
	select {
	case <-release:
		return true
	case <-done:
		return false
	}
}

// note records the bytes of a connection.
func (p *snapshotProxy) note(id int, n int64) {
	p.mu.Lock()
	p.bytes[id] += n
	p.mu.Unlock()
}

// takeBreak reports whether the connection has to be broken now.
func (p *snapshotProxy) takeBreak(carried int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.breakAfter <= 0 || p.broken || carried < p.breakAfter {
		return false
	}
	p.broken = true
	return true
}
