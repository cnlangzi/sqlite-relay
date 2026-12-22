package wal

import "math"

// Index is the state of the pages of a write-ahead log at a commit frame.
type Index struct {
	// CommitFrame is the index of the last valid commit frame.
	CommitFrame uint64
	// CommitPages is the size of the database after that commit.
	CommitPages uint32
	// Pages holds the offset of the page image of the frame that has the
	// last version of every page that changed.
	Pages map[uint32]int64
}

// pageOffset is the offset of the page image of a frame.
type pageOffset struct {
	pgno   uint32
	offset int64
}

// Index reads the WAL from the current position and returns the pages that
// changed after the given frame.
//
// The page images are not held: the index names the offset of the frame that
// has the last version of a page. The memory the index takes does not depend
// on the size of the log.
//
// The scan stops at the last commit frame: the frames that follow it belong
// to a transaction that did not commit.
func (r *Reader) Index(after uint64) (*Index, error) {
	idx := &Index{Pages: make(map[uint32]int64)}
	var pending []pageOffset

	_, err := r.scanFrames(math.MaxUint64, func(f *Frame) error {
		if f.Index > after {
			pending = append(pending, pageOffset{pgno: f.Pgno, offset: r.hdr.frameOffset(f.Index)})
		}
		if !f.IsCommit() {
			return nil
		}
		// The frames of the transaction are committed: the pages they hold
		// are the pages of the database at this commit.
		for _, p := range pending {
			idx.Pages[p.pgno] = p.offset
		}
		pending = pending[:0]
		idx.CommitFrame = f.Index
		idx.CommitPages = f.CommitPages
		return nil
	})
	if err != nil {
		return nil, err
	}
	return idx, nil
}
