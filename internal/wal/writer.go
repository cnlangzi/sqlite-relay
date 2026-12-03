package wal

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Errors of the writer.
var (
	// ErrInvalidPageSize reports a page size SQLite does not accept.
	ErrInvalidPageSize = errors.New("wal: invalid page size")
	// ErrPageImageSize reports a page image that is not one page long.
	ErrPageImageSize = errors.New("wal: page image has the wrong size")
)

// Writer appends frames to a WAL.
//
// A Writer writes the frames it is given in the order it is given them. It
// knows nothing about transactions: the caller marks the frame that ends a
// transaction with the number of pages the database has after the commit.
//
// A Writer is not safe for concurrent use, the caller serializes the writes.
// A write that fails ends the WAL: the writer keeps the failure and refuses
// the frames that would follow it, they would sit behind a frame that no
// reader reaches.
type Writer struct {
	w     io.Writer
	hdr   Header
	order wordOrder
	sum   Checksum
	buf   []byte
	err   error
}

// NewWriter writes a new WAL header to w and returns the writer that appends
// the frames to it.
//
// The page size must be a power of two between MinPageSize and MaxPageSize,
// the sizes SQLite accepts. The WAL starts a new generation: NewWriter picks
// a fresh pair of salts and sets the checkpoint sequence to zero.
//
// When w can seek, NewWriter positions it at the start of the WAL.
func NewWriter(w io.Writer, pageSize uint32) (*Writer, error) {
	if err := validPageSize(pageSize); err != nil {
		return nil, err
	}
	salt1, salt2, err := newSalt()
	if err != nil {
		return nil, err
	}
	hdr := Header{
		Magic:    nativeMagic(),
		Version:  FormatVersion,
		PageSize: pageSize,
		Salt1:    salt1,
		Salt2:    salt2,
	}
	buf := make([]byte, HeaderSize)
	binary.BigEndian.PutUint32(buf[0:], hdr.Magic)
	binary.BigEndian.PutUint32(buf[4:], hdr.Version)
	binary.BigEndian.PutUint32(buf[8:], hdr.PageSize)
	binary.BigEndian.PutUint32(buf[12:], hdr.CheckpointSeq)
	binary.BigEndian.PutUint32(buf[16:], hdr.Salt1)
	binary.BigEndian.PutUint32(buf[20:], hdr.Salt2)
	sum := Checksum{}.update(hdr.wordOrder(), buf[:HeaderSize-2*4])
	binary.BigEndian.PutUint32(buf[24:], sum.S1)
	binary.BigEndian.PutUint32(buf[28:], sum.S2)
	hdr.Checksum1 = sum.S1
	hdr.Checksum2 = sum.S2
	if s, ok := w.(io.Seeker); ok {
		if _, err := s.Seek(0, io.SeekStart); err != nil {
			return nil, fmt.Errorf("wal: seek to the start of the WAL: %w", err)
		}
	}
	if _, err := w.Write(buf); err != nil {
		return nil, fmt.Errorf("wal: write the header: %w", err)
	}
	return &Writer{
		w:     w,
		hdr:   hdr,
		order: hdr.wordOrder(),
		sum:   sum,
		buf:   make([]byte, FrameHeaderSize+int(pageSize)),
	}, nil
}

// OpenWriter continues the WAL that r holds.
//
// The WAL is size bytes long. OpenWriter reads its header and the frames that
// follow it, and continues the checksum chain from the last frame that is
// complete and valid: the frames that are written to w follow the frames of
// the WAL.
//
// The header has to describe a WAL with the given page size, otherwise
// OpenWriter fails. A frame that is cut short or that fails validation ends
// the WAL, the frames that are written to w overwrite it.
//
// When w can seek, OpenWriter positions it at the end of the last valid
// frame.
func OpenWriter(r io.ReaderAt, w io.Writer, size int64, pageSize uint32) (*Writer, error) {
	if err := validPageSize(pageSize); err != nil {
		return nil, err
	}
	if size < HeaderSize {
		return nil, ErrNoWAL
	}
	var head [HeaderSize]byte
	if _, err := r.ReadAt(head[:], 0); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, ErrNoWAL
		}
		return nil, err
	}
	hdr, err := ParseHeader(head[:])
	if err != nil {
		return nil, err
	}
	if hdr.PageSize != pageSize {
		return nil, fmt.Errorf("%w: the WAL has a page size of %d, want %d", ErrInvalidPageSize, hdr.PageSize, pageSize)
	}
	sum, off, err := scanFrames(r, hdr, size)
	if err != nil {
		return nil, err
	}
	if s, ok := w.(io.Seeker); ok {
		if _, err := s.Seek(off, io.SeekStart); err != nil {
			return nil, fmt.Errorf("wal: seek to the end of the WAL: %w", err)
		}
	}
	return &Writer{
		w:     w,
		hdr:   hdr,
		order: hdr.wordOrder(),
		sum:   sum,
		buf:   make([]byte, FrameHeaderSize+int(pageSize)),
	}, nil
}

// WriteFrame appends a frame to the WAL.
//
// The page image has to be exactly one page long and the page number has to
// be greater than zero, a frame that holds page zero is no frame of a WAL. A
// commitPages that is not zero marks the frame as the last frame of a
// transaction: it is the number of pages the database has after the commit.
func (wr *Writer) WriteFrame(pgno uint32, data []byte, commitPages uint32) error {
	if wr.err != nil {
		return wr.err
	}
	if len(data) != int(wr.hdr.PageSize) {
		return fmt.Errorf("%w: the page image is %d bytes, want %d", ErrPageImageSize, len(data), wr.hdr.PageSize)
	}
	if pgno == 0 {
		return fmt.Errorf("%w: page number 0", ErrInvalidFrame)
	}
	buf := wr.buf
	binary.BigEndian.PutUint32(buf[0:], pgno)
	binary.BigEndian.PutUint32(buf[4:], commitPages)
	binary.BigEndian.PutUint32(buf[8:], wr.hdr.Salt1)
	binary.BigEndian.PutUint32(buf[12:], wr.hdr.Salt2)
	copy(buf[FrameHeaderSize:], data)
	sum := wr.sum.update(wr.order, buf[:8])
	sum = sum.update(wr.order, data)
	binary.BigEndian.PutUint32(buf[16:], sum.S1)
	binary.BigEndian.PutUint32(buf[20:], sum.S2)
	if _, err := wr.w.Write(buf); err != nil {
		wr.err = fmt.Errorf("wal: write the frame of page %d: %w", pgno, err)
		return wr.err
	}
	wr.sum = sum
	return nil
}

// Checksum returns the value of the checksum chain of the WAL.
func (wr *Writer) Checksum() Checksum {
	return wr.sum
}

// Close finishes the WAL.
//
// The frames of a WAL need no footer, a transaction is complete as soon as
// its commit frame is written. Close reports the failure of a write that
// failed, if there was one.
func (wr *Writer) Close() error {
	return wr.err
}

// scanFrames returns the checksum and the offset of the end of the last frame
// of the WAL that is complete and valid.
//
// The frames that follow the first frame that fails validation are the ones
// SQLite ignores and overwrites when it writes the next frame. A read that
// fails for another reason than the end of the file is an error: the frames
// that follow it are not lost.
func scanFrames(r io.ReaderAt, hdr Header, size int64) (Checksum, int64, error) {
	sum := Checksum{S1: hdr.Checksum1, S2: hdr.Checksum2}
	off := int64(HeaderSize)
	frameSize := hdr.FrameSize()
	head := make([]byte, FrameHeaderSize)
	data := make([]byte, hdr.PageSize)
	for off+frameSize <= size {
		if _, err := r.ReadAt(head, off); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return sum, off, fmt.Errorf("wal: read the frame header at %d: %w", off, err)
		}
		if _, err := r.ReadAt(data, off+FrameHeaderSize); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return sum, off, fmt.Errorf("wal: read the page image at %d: %w", off+FrameHeaderSize, err)
		}
		_, next, err := checkFrame(hdr, hdr.wordOrder(), sum, head, data)
		if err != nil {
			break
		}
		sum = next
		off += frameSize
	}
	return sum, off, nil
}

// validPageSize reports whether the page size is one SQLite accepts.
func validPageSize(pageSize uint32) error {
	if pageSize < MinPageSize || pageSize > MaxPageSize || pageSize&(pageSize-1) != 0 {
		return fmt.Errorf("%w: %d", ErrInvalidPageSize, pageSize)
	}
	return nil
}

// newSalt returns a pair of salts for a new generation of a WAL.
//
// The two salts differ from each other.
func newSalt() (uint32, uint32, error) {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			return 0, 0, fmt.Errorf("wal: pick the salts: %w", err)
		}
		salt1 := binary.BigEndian.Uint32(b[0:4])
		salt2 := binary.BigEndian.Uint32(b[4:8])
		if salt1 != salt2 {
			return salt1, salt2, nil
		}
	}
}

// nativeBigEndian reports whether the host stores the most significant byte
// of a word first.
var nativeBigEndian = binary.NativeEndian.Uint32([]byte{1, 0, 0, 0}) == 0x01000000

// nativeMagic returns the magic of a WAL whose checksum words are in the byte
// order of the host.
//
// The magic tells the reader how to read the words of the checksum, so it has
// to match the order the checksum was computed in. The order of the words is
// a property of the file, not of the host: a reader on a host with the other
// byte order reads the words the other way round and finds the same
// checksum.
func nativeMagic() uint32 {
	if nativeBigEndian {
		return MagicBigEndian
	}
	return MagicLittleEndian
}
