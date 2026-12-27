package gateway

import (
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// spool keeps reading an HTTP/1 request body while the request is queued.
// net/http reports a client hanging up only through a read: of the body, or
// once that has been read to its end, of the connection. A body nobody reads
// hides it.
//
// What is read is kept in memory, then in a temporary file. Once the request
// is delivered, Read returns what was kept and then goes on to the client's
// connection, so an upload that never ends still streams.
type spool struct {
	src    io.Reader
	rc     *http.ResponseController
	cancel func()      // called when src fails
	refuse func() bool // see newSpool
	memMax int64
	disk   *diskBudget

	mu   sync.Mutex
	cond *sync.Cond
	// mem, file and tail hold the bytes read so far, in this order. tail is
	// the piece that found no room on disk.
	mem      []byte
	file     *os.File
	fileSize int64
	tail     []byte
	off      int64 // how much of them Read has returned
	err      error // how src ended
	stop     bool  // the wait is over: no more reading ahead
	full     bool  // no room to read ahead
	closed   bool
	// pumping and reading are set while the pump runs and while Read reads
	// from src. They are never both in src.
	pumping, reading bool
}

// diskBudget bounds the bytes all spools together keep on disk.
type diskBudget struct {
	max int64
	// grace is how often to try refusing a request without room for its body, and
	// how long it is first given to be delivered.
	grace time.Duration
	used  atomic.Int64
	log   *slog.Logger
	warn  sync.Once
}

func (b *diskBudget) reserve(n int64) bool {
	if b.used.Add(n) > b.max {
		b.used.Add(-n)
		return false
	}
	return true
}

func (b *diskBudget) failed(err error) {
	b.warn.Do(func() {
		b.log.Warn("cannot keep waiting request bodies on disk; waiting requests with large ones are refused", "err", err)
	})
}

// newSpool starts reading r's body. cancel is called if the client goes away
// before the end of it. With no room for more of the body that would go
// unnoticed, so refuse is called to turn the request away; as long as it
// returns false it is called again, until deliver. The caller must call finish
// before its handler returns, and before it answers the request itself.
func newSpool(w http.ResponseWriter, r *http.Request, memMax int64, disk *diskBudget, cancel func(), refuse func() bool) *spool {
	s := &spool{
		src: r.Body, rc: http.NewResponseController(w), cancel: cancel, refuse: refuse,
		memMax: memMax, disk: disk, pumping: true,
	}
	s.cond = sync.NewCond(&s.mu)
	go s.pump()
	return s
}

func (s *spool) pump() {
	buf := copyBuffers{}.Get()
	defer copyBuffers{}.Put(buf)
	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.stop && !s.full && s.err == nil {
		s.mu.Unlock()
		n, err := s.src.Read(buf)
		s.mu.Lock()
		if n > 0 {
			s.keepLocked(buf[:n])
		}
		if err != nil {
			s.err = err
			if err != io.EOF {
				s.cancel()
			}
		}
		s.cond.Broadcast()
	}
	s.pumping = false
	s.cond.Broadcast()
	// Once the body has been read to its end net/http watches the connection.
	for s.full && s.err == nil {
		s.mu.Unlock()
		time.Sleep(s.disk.grace)
		s.mu.Lock()
		if s.stop || s.refuse() {
			return
		}
	}
}

// keepLocked stores p. When there is no room for more it stops the pump.
func (s *spool) keepLocked(p []byte) {
	if s.file == nil && int64(len(s.mem)+len(p)) <= s.memMax {
		s.mem = append(s.mem, p...)
		return
	}
	if !s.writeLocked(p) {
		s.tail = append([]byte(nil), p...)
		s.full = true
	}
}

func (s *spool) writeLocked(p []byte) bool {
	n := int64(len(p))
	if !s.disk.reserve(n) {
		return false
	}
	if s.file == nil {
		f, err := os.CreateTemp("", "atequeue-body-*")
		if err != nil {
			s.disk.used.Add(-n)
			s.disk.failed(err)
			return false
		}
		// Unlinked at once, so that a crash leaves nothing behind.
		os.Remove(f.Name())
		s.file = f
	}
	if _, err := s.file.WriteAt(p, s.fileSize); err != nil {
		s.disk.used.Add(-n)
		s.disk.failed(err)
		return false
	}
	s.fileSize += n
	return true
}

// deliver ends the reading ahead: from here on the actor sets the pace.
func (s *spool) deliver() {
	s.mu.Lock()
	s.stop = true
	s.mu.Unlock()
}

func (s *spool) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.closed {
			return 0, http.ErrBodyReadAfterClose
		}
		if n, err := s.keptLocked(p); n > 0 || err != nil {
			s.off += int64(n)
			return n, err
		}
		if s.err != nil {
			return 0, s.err
		}
		if !s.pumping && !s.reading {
			s.reading = true
			s.mu.Unlock()
			n, err := s.src.Read(p)
			s.mu.Lock()
			s.reading = false
			s.err = err
			s.cond.Broadcast()
			return n, err
		}
		s.cond.Wait()
	}
}

// keptLocked copies the next kept bytes to p, if there are any left.
func (s *spool) keptLocked(p []byte) (int, error) {
	off, mem := s.off, int64(len(s.mem))
	if off < mem {
		return copy(p, s.mem[off:]), nil
	}
	off -= mem
	if off < s.fileSize {
		return s.file.ReadAt(p[:min(int64(len(p)), s.fileSize-off)], off)
	}
	off -= s.fileSize
	return copy(p, s.tail[min(off, int64(len(s.tail))):]), nil
}

// Close ends reading. The transport calls it when it is done with the body,
// which may be while the response is still streaming.
func (s *spool) Close() error {
	s.mu.Lock()
	s.closed, s.stop = true, true
	s.cond.Broadcast()
	s.mu.Unlock()
	return nil
}

// finish closes the spool, breaks off a read that is waiting for the client,
// and frees what was kept.
func (s *spool) finish() {
	s.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pumping || s.reading {
		// The connection is of no further use: it is mid-body.
		s.rc.SetReadDeadline(time.Unix(1, 0))
	}
	for s.pumping || s.reading {
		s.cond.Wait()
	}
	if s.file != nil {
		s.file.Close()
		s.file = nil
	}
	s.disk.used.Add(-s.fileSize)
	s.mem, s.tail, s.fileSize = nil, nil, 0
}
