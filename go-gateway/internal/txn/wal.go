package txn

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type OpType uint8

const (
	OpBegin    OpType = 0
	OpForward  OpType = 1
	OpResponse OpType = 2
	OpCommit   OpType = 3
	OpRollback OpType = 4
)

type WALEntry struct {
	Sequence      uint64
	TransactionID string
	OpType        OpType
	Data          []byte
	TimestampNs   int64
	Checksum      uint32
}

type WAL struct {
	mu        sync.Mutex
	file      *os.File
	dir       string
	sequence  uint64
	bufWriter *bufio.Writer
	syncCh    chan struct{}
	closed    chan struct{}
	wg        sync.WaitGroup
}

func NewWAL(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create WAL dir: %w", err)
	}

	path := filepath.Join(dir, "wal.log")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("open WAL file: %w", err)
	}

	w := &WAL{
		file:      file,
		dir:       dir,
		bufWriter: bufio.NewWriterSize(file, 64*1024),
		syncCh:    make(chan struct{}, 1),
		closed:    make(chan struct{}),
	}

	if err := w.recover(); err != nil {
		file.Close()
		return nil, fmt.Errorf("WAL recovery: %w", err)
	}

	w.wg.Add(1)
	go w.syncLoop()

	return w, nil
}

func (w *WAL) recover() error {
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	reader := bufio.NewReader(w.file)
	var maxSeq uint64

	for {
		entry, err := w.readEntry(reader)
		if err != nil {
			break
		}
		if entry.Sequence > maxSeq {
			maxSeq = entry.Sequence
		}
	}

	w.sequence = maxSeq
	_, err := w.file.Seek(0, io.SeekEnd)
	return err
}

func (w *WAL) Append(txnID string, opType OpType, data []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.sequence++
	entry := WALEntry{
		Sequence:      w.sequence,
		TransactionID: txnID,
		OpType:        opType,
		Data:          data,
		TimestampNs:   time.Now().UnixNano(),
	}

	if err := w.writeEntry(&entry); err != nil {
		w.sequence--
		return 0, err
	}

	select {
	case w.syncCh <- struct{}{}:
	default:
	}

	return entry.Sequence, nil
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.bufWriter.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *WAL) Replay(fromSeq uint64, handler func(WALEntry) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.bufWriter.Flush(); err != nil {
		return err
	}

	currentPos, err := w.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	defer w.file.Seek(currentPos, io.SeekStart)

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	reader := bufio.NewReader(w.file)
	for {
		entry, err := w.readEntry(reader)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			continue
		}
		if entry.Sequence >= fromSeq {
			if err := handler(*entry); err != nil {
				return err
			}
		}
	}
}

func (w *WAL) Truncate(upToSeq uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.bufWriter.Flush(); err != nil {
		return err
	}

	oldPath := filepath.Join(w.dir, "wal.log")
	newPath := filepath.Join(w.dir, "wal.log.new")

	newFile, err := os.Create(newPath)
	if err != nil {
		return err
	}
	newWriter := bufio.NewWriter(newFile)

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		newFile.Close()
		os.Remove(newPath)
		return err
	}

	reader := bufio.NewReader(w.file)
	for {
		entry, err := w.readEntry(reader)
		if err != nil {
			break
		}
		if entry.Sequence > upToSeq {
			w.writeEntryTo(newWriter, entry)
		}
	}

	if err := newWriter.Flush(); err != nil {
		newFile.Close()
		os.Remove(newPath)
		return err
	}
	newFile.Close()
	w.file.Close()

	if err := os.Rename(newPath, oldPath); err != nil {
		return err
	}

	file, err := os.OpenFile(oldPath, os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	w.file = file
	w.bufWriter = bufio.NewWriterSize(file, 64*1024)

	return nil
}

func (w *WAL) Close() error {
	close(w.closed)
	w.wg.Wait()

	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.bufWriter.Flush(); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	return w.file.Close()
}

func (w *WAL) syncLoop() {
	defer w.wg.Done()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-w.closed:
			return
		case <-ticker.C:
			w.Sync()
		case <-w.syncCh:
			w.Sync()
		}
	}
}

// Wire format: [4-byte total length][payload][4-byte CRC32]
// Payload: [8-byte sequence][1-byte opType][8-byte timestamp][2-byte txnIDLen][txnID][4-byte dataLen][data]
func (w *WAL) writeEntry(entry *WALEntry) error {
	return w.writeEntryTo(w.bufWriter, entry)
}

func (w *WAL) writeEntryTo(writer *bufio.Writer, entry *WALEntry) error {
	txnIDBytes := []byte(entry.TransactionID)
	payloadLen := 8 + 1 + 8 + 2 + len(txnIDBytes) + 4 + len(entry.Data)
	totalLen := payloadLen + 4

	payload := make([]byte, payloadLen)
	offset := 0

	binary.LittleEndian.PutUint64(payload[offset:], entry.Sequence)
	offset += 8

	payload[offset] = byte(entry.OpType)
	offset++

	binary.LittleEndian.PutUint64(payload[offset:], uint64(entry.TimestampNs))
	offset += 8

	binary.LittleEndian.PutUint16(payload[offset:], uint16(len(txnIDBytes)))
	offset += 2

	copy(payload[offset:], txnIDBytes)
	offset += len(txnIDBytes)

	binary.LittleEndian.PutUint32(payload[offset:], uint32(len(entry.Data)))
	offset += 4

	copy(payload[offset:], entry.Data)

	checksum := crc32.ChecksumIEEE(payload)

	lenBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(lenBuf, uint32(totalLen))
	if _, err := writer.Write(lenBuf); err != nil {
		return err
	}
	if _, err := writer.Write(payload); err != nil {
		return err
	}

	crcBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(crcBuf, checksum)
	_, err := writer.Write(crcBuf)
	return err
}

func (w *WAL) readEntry(reader *bufio.Reader) (*WALEntry, error) {
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(reader, lenBuf); err != nil {
		return nil, err
	}
	totalLen := binary.LittleEndian.Uint32(lenBuf)

	if totalLen < 4 || totalLen > 10*1024*1024 {
		return nil, fmt.Errorf("invalid entry length: %d", totalLen)
	}

	buf := make([]byte, totalLen)
	if _, err := io.ReadFull(reader, buf); err != nil {
		return nil, err
	}

	payloadLen := totalLen - 4
	payload := buf[:payloadLen]
	storedCRC := binary.LittleEndian.Uint32(buf[payloadLen:])

	computedCRC := crc32.ChecksumIEEE(payload)
	if storedCRC != computedCRC {
		return nil, fmt.Errorf("CRC mismatch: stored=%d computed=%d", storedCRC, computedCRC)
	}

	entry := &WALEntry{}
	offset := 0

	entry.Sequence = binary.LittleEndian.Uint64(payload[offset:])
	offset += 8

	entry.OpType = OpType(payload[offset])
	offset++

	entry.TimestampNs = int64(binary.LittleEndian.Uint64(payload[offset:]))
	offset += 8

	txnIDLen := binary.LittleEndian.Uint16(payload[offset:])
	offset += 2

	entry.TransactionID = string(payload[offset : offset+int(txnIDLen)])
	offset += int(txnIDLen)

	dataLen := binary.LittleEndian.Uint32(payload[offset:])
	offset += 4

	entry.Data = make([]byte, dataLen)
	copy(entry.Data, payload[offset:offset+int(dataLen)])

	entry.Checksum = storedCRC
	return entry, nil
}
