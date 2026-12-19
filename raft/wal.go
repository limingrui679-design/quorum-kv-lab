package raft

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// A frame changes exactly one of term/vote, a suffix of the log, or the commit watermark.
type frame struct {
	Kind    string  `json:"kind"`
	Term    int     `json:"term,omitempty"`
	Vote    int     `json:"vote,omitempty"`
	From    int     `json:"from,omitempty"`
	Entries []Entry `json:"entries,omitempty"`
	Commit  int     `json:"commit,omitempty"`
}
type hardState struct {
	term, vote, commit int
	log                []Entry
}

func (s *hardState) validate(f frame) error {
	switch f.Kind {
	case "term":
		if f.Term < s.term || f.Term == s.term && s.vote != -1 && f.Vote != s.vote ||
			f.Vote < -1 || f.Vote > 2 {
			return fmt.Errorf("inconsistent vote in term %d", f.Term)
		}
	case "entries":
		if f.From < 1 || f.From <= s.commit || f.From > len(s.log) || len(f.Entries) == 0 {
			return fmt.Errorf("invalid suffix at %d", f.From)
		}
		lastTerm := s.log[f.From-1].Term
		for _, e := range f.Entries {
			if e.Term < lastTerm || e.Term > s.term {
				return fmt.Errorf("invalid log term %d", e.Term)
			}
			lastTerm = e.Term
		}
	case "commit":
		if f.Commit < s.commit || f.Commit >= len(s.log) {
			return fmt.Errorf("invalid commit index %d", f.Commit)
		}
	default:
		return fmt.Errorf("unrecognised journal frame %q", f.Kind)
	}
	return nil
}

func (s *hardState) install(f frame) {
	switch f.Kind {
	case "term":
		s.term, s.vote = f.Term, f.Vote
	case "entries":
		s.log = append(s.log[:f.From], f.Entries...)
	case "commit":
		s.commit = f.Commit
	}
}

func (s *hardState) apply(f frame) error {
	if err := s.validate(f); err != nil {
		return err
	}
	s.install(f)
	return nil
}

const maxFrame = 16 << 20

type journal struct {
	file  *os.File
	syncs uint64
}

// EOF means that the next frame never started. Once a byte has arrived,
// only ErrUnexpectedEOF permits truncation. Keep other I/O errors intact.
func readFrame(r io.Reader, pos int64) (frame, int64, error) {
	var head [8]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return frame{}, 0, err
	}
	length := binary.LittleEndian.Uint32(head[:4])
	if length == 0 || length > maxFrame {
		return frame{}, 0, fmt.Errorf("invalid frame at %d", pos)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return frame{}, 0, err
	}
	if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(head[4:]) {
		return frame{}, 0, fmt.Errorf("checksum mismatch at %d", pos)
	}
	var entry frame
	if err := json.Unmarshal(payload, &entry); err != nil {
		return frame{}, 0, err
	}
	return entry, int64(8 + length), nil
}

// A short final frame can result from process interruption. A complete frame
// with a bad checksum is reported rather than discarded.
func openJournal(dir string) (*journal, hardState, error) {
	s := hardState{vote: -1, log: []Entry{{}}}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, s, err
	}
	path := filepath.Join(dir, "journal.wal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, s, err
	}
	fail := func(e error) (*journal, hardState, error) { f.Close(); return nil, s, e }
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fail(fmt.Errorf("journal in use: %w", err))
	}
	// Persist the directory entry before acknowledging operations on a new journal.
	parent, err := os.Open(dir)
	if err != nil {
		return fail(err)
	}
	err = parent.Sync()
	parent.Close()
	if err != nil {
		return fail(err)
	}
	var pos int64
	for {
		entry, size, readErr := readFrame(f, pos)
		if readErr == io.EOF {
			break
		}
		if readErr == nil {
			if err = s.apply(entry); err != nil {
				return fail(err)
			}
			pos += size
			continue
		}
		if readErr != io.ErrUnexpectedEOF {
			return fail(readErr)
		}
		if err = f.Truncate(pos); err != nil {
			return fail(err)
		}
		if err = f.Sync(); err != nil {
			return fail(err)
		}
		break
	}
	if _, err = f.Seek(pos, io.SeekStart); err != nil {
		return fail(err)
	}
	return &journal{file: f}, s, nil
}

func (j *journal) persist(f frame) error {
	payload, err := json.Marshal(f)
	if err != nil {
		return err
	}
	if len(payload) > maxFrame {
		return fmt.Errorf("journal frame exceeds %d bytes", maxFrame)
	}
	buf := make([]byte, 8+len(payload))
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[4:8], crc32.ChecksumIEEE(payload))
	copy(buf[8:], payload)
	n, err := j.file.Write(buf)
	if err != nil {
		return err
	}
	if n != len(buf) {
		return io.ErrShortWrite
	}
	if err = j.file.Sync(); err != nil {
		return err
	}
	j.syncs++
	return nil
}
