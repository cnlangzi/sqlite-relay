package source

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// disabledPeersFile is the name of the file that holds the peers the operator
// disabled.
const disabledPeersFile = "disabled-peers.json"

// disabledPeersState is the content of the file that holds the peers the
// operator disabled.
type disabledPeersState struct {
	Disabled []string `json:"disabled"`
}

// disabledPeersPathOf returns the path of the file that holds the peers the
// operator disabled.
//
// The file lives in the directory of the database of the spool: the spool
// does not know it and the reset of the spool does not remove it.
func disabledPeersPathOf(cfg Config) string {
	return filepath.Join(cfg.Spool.Root, cfg.Protocol.DatabaseID, disabledPeersFile)
}

// disabledPeersPath returns the path of the file that holds the peers the
// operator disabled.
func (p *Peer) disabledPeersPath() string {
	return disabledPeersPathOf(p.cfg)
}

// validPeerID reports whether the name of a peer may be used.
func validPeerID(peerID string) bool {
	if peerID == "" || peerID == "." || peerID == ".." || len(peerID) > protocol.MaxPeerIDLen {
		return false
	}
	return !strings.ContainsAny(peerID, `/\`)
}

// readDisabledPeers reads the peers the operator disabled.
//
// A missing file means that every peer is enabled. A file that cannot be read
// or parsed is reported: the caller treats every peer as enabled and
// remembers the failure.
func readDisabledPeers(path string) (map[string]struct{}, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]struct{}{}, nil
		}
		return nil, fmt.Errorf("source: read the disabled peers: %w", err)
	}
	var state disabledPeersState
	if err := json.Unmarshal(b, &state); err != nil {
		return nil, fmt.Errorf("source: parse the disabled peers: %w", err)
	}
	out := make(map[string]struct{}, len(state.Disabled))
	for _, id := range state.Disabled {
		if !validPeerID(id) {
			return nil, fmt.Errorf("source: the disabled peers hold the invalid peer name %q", id)
		}
		out[id] = struct{}{}
	}
	return out, nil
}

// writeDisabledPeers writes the peers the operator disabled.
//
// The content is written to a temporary file, the file is synced and it is
// renamed over the target: a reader of the target never sees half a file.
func writeDisabledPeers(path string, ids []string) error {
	if ids == nil {
		ids = []string{}
	}
	b, err := json.MarshalIndent(disabledPeersState{Disabled: ids}, "", "  ")
	if err != nil {
		return fmt.Errorf("source: encode the disabled peers: %w", err)
	}
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return fmt.Errorf("source: create the temporary file of the disabled peers: %w", err)
	}
	tmp := file.Name()
	defer func() { _ = os.Remove(tmp) }()

	if _, err := file.Write(b); err != nil {
		_ = file.Close()
		return fmt.Errorf("source: write the disabled peers: %w", err)
	}
	if err := file.Chmod(0o644); err != nil {
		_ = file.Close()
		return fmt.Errorf("source: set the permissions of the disabled peers: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("source: sync the disabled peers: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("source: close the disabled peers: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("source: replace the disabled peers: %w", err)
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("source: open the directory of the disabled peers: %w", err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("source: sync the directory of the disabled peers: %w", err)
	}
	return nil
}

// DisablePeer disables the peer.
//
// The disabled peer is excluded from the stream: it is refused at the
// handshake, it holds neither the threshold of the collection nor the
// protection of the primary database any more, its acknowledgement is not
// written and its sessions and snapshot transfer are ended at once. The other
// peers are not touched.
//
// The state is persisted: the peer stays disabled across a restart of the
// application until the operator enables it again.
func (p *Peer) DisablePeer(ctx context.Context, peerID string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("source: the disable was cancelled: %w", err)
	}
	if err := p.ctx.Err(); err != nil {
		return fmt.Errorf("source: the runtime is closed: %w", err)
	}
	if !validPeerID(peerID) {
		return fmt.Errorf("source: the peer name %q is not a valid peer name", peerID)
	}
	// The operations of the operator do not interleave: the pause, the
	// resume, the disable and the enable wait for each other.
	p.pauseOpMu.Lock()
	defer p.pauseOpMu.Unlock()

	p.mu.Lock()
	if p.disabledLocked(peerID) {
		p.mu.Unlock()
		return nil
	}
	ids := append(p.disabledListLocked(), peerID)
	slices.Sort(ids)
	p.mu.Unlock()

	// The file is written before the state changes: a disable that could not
	// be persisted leaves the peer served as it was.
	if err := writeDisabledPeers(p.disabledPeersPath(), ids); err != nil {
		return err
	}
	// The file is valid again: a failure of an earlier read is over.
	p.heal(sourceDisabled)

	p.mu.Lock()
	p.disabled[peerID] = struct{}{}
	delete(p.states, peerID)
	delete(p.released, peerID)
	delete(p.increments, peerID)
	delete(p.ackSeq, peerID)
	p.mu.Unlock()

	// The peer does not exist any more: its sessions end and its snapshot
	// transfer is dropped.
	p.proto.ClosePeer(peerID, "the peer is disabled by the operator")
	p.proto.DropTransfer(peerID)

	// The collection runs at once: the segments the peer held back are free.
	p.collectMu.Lock()
	err := p.collect(ctx)
	p.collectMu.Unlock()
	if err != nil {
		p.failOperation(sourceCollect, err)
	}
	// The transactions that did not fit into the spool are written again.
	if _, err := p.moveCapture(ctx); err != nil {
		p.failOperation(sourceCapture, err)
	}
	return nil
}

// EnablePeer enables a peer the operator disabled.
//
// The peer is served again: it connects on its own and it takes a new
// baseline when the segments it needs are gone.
func (p *Peer) EnablePeer(ctx context.Context, peerID string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("source: the enable was cancelled: %w", err)
	}
	if err := p.ctx.Err(); err != nil {
		return fmt.Errorf("source: the runtime is closed: %w", err)
	}
	if !validPeerID(peerID) {
		return fmt.Errorf("source: the peer name %q is not a valid peer name", peerID)
	}
	// The operations of the operator do not interleave: the pause, the
	// resume, the disable and the enable wait for each other.
	p.pauseOpMu.Lock()
	defer p.pauseOpMu.Unlock()

	p.mu.Lock()
	if !p.disabledLocked(peerID) {
		p.mu.Unlock()
		return nil
	}
	ids := p.disabledListLocked()
	ids = slices.DeleteFunc(ids, func(id string) bool { return id == peerID })
	p.mu.Unlock()

	if err := writeDisabledPeers(p.disabledPeersPath(), ids); err != nil {
		return err
	}
	// The file is valid again: a failure of an earlier read is over.
	p.heal(sourceDisabled)

	p.mu.Lock()
	delete(p.disabled, peerID)
	delete(p.states, peerID)
	delete(p.released, peerID)
	delete(p.increments, peerID)
	delete(p.ackSeq, peerID)
	p.mu.Unlock()
	return nil
}

// isDisabled reports whether the operator disabled the peer.
func (p *Peer) isDisabled(peerID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.disabledLocked(peerID)
}

// disabledLocked reports whether the operator disabled the peer.
//
// The caller holds the lock of the runtime.
func (p *Peer) disabledLocked(peerID string) bool {
	_, ok := p.disabled[peerID]
	return ok
}

// disabledList returns the names of the disabled peers in order.
func (p *Peer) disabledList() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.disabledListLocked()
}

// disabledListLocked returns the names of the disabled peers in order.
//
// The caller holds the lock of the runtime.
func (p *Peer) disabledListLocked() []string {
	out := make([]string, 0, len(p.disabled))
	for id := range p.disabled {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// closeDisabledPeers ends the sessions and drops the snapshot transfer of the
// peers the operator disabled.
//
// The admission refuses a disabled peer: the watchdog closes the session
// whose handshake was already past the admission when the peer was disabled.
func (p *Peer) closeDisabledPeers() {
	disabled := p.disabledList()
	if len(disabled) == 0 {
		return
	}
	for _, id := range p.proto.ConnectedPeers() {
		if slices.Contains(disabled, id) {
			p.proto.ClosePeer(id, "the peer is disabled by the operator")
		}
	}
	for _, id := range disabled {
		p.proto.DropTransfer(id)
	}
}
