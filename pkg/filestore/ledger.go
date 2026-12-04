package filestore

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/tus/tusd/v2/pkg/handler"
)

const (
	// ledgerExtension is the suffix of the append-only chunk ledger. The ledger
	// is the accounting line of an upload: every fully written chunk is recorded
	// there with its offset, length and digest before the committed cursor moves.
	ledgerExtension = ".ledger"

	// infoBackupSuffix keeps one previous generation of the .info metadata so a
	// torn or corrupt main metadata file can fall back to the last good copy.
	infoBackupSuffix = ".bak"
	infoTempSuffix   = ".tmp"
)

// ledgerRecord is one durable accounting entry for a committed chunk.
type ledgerRecord struct {
	Seq    int64  `json:"seq"`
	Offset int64  `json:"offset"`
	Length int64  `json:"length"`
	SHA256 string `json:"sha256"`
}

// ledgerPathFor derives the ledger path from the .info path. Both files live in
// the same directory and only differ in their extension, so upload IDs with
// path segments (e.g. "projectA/upload1") keep working.
func ledgerPathFor(infoPath string) string {
	return strings.TrimSuffix(infoPath, infoExtension) + ledgerExtension
}

// readLedger returns the contiguous, valid prefix of an append-only ledger.
// A torn trailing line (a crash while appending) or a non-contiguous record
// stops parsing; only the confirmed prefix is trusted.
func readLedger(path string) ([]ledgerRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer file.Close()

	var records []ledgerRecord
	cursor := int64(0)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var record ledgerRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			// Torn or corrupt tail: everything after the last good record is untrusted.
			break
		}
		if record.Length < 0 || record.Offset != cursor {
			break
		}
		cursor = record.Offset + record.Length
		records = append(records, record)
	}
	if err := scanner.Err(); err != nil {
		return records, err
	}
	return records, nil
}

func ledgerCursor(records []ledgerRecord) int64 {
	if len(records) == 0 {
		return 0
	}
	last := records[len(records)-1]
	return last.Offset + last.Length
}

// recoverCommittedOffset reconciles the data file with the ledger and returns
// the durable committed offset. Bytes in the data file beyond the contiguous
// ledger cursor are unaccounted (a chunk interrupted by a crash before its
// record was appended, or a torn ledger tail) and are truncated so a resumed
// upload starts exactly at the last confirmed position.
func recoverCommittedOffset(binPath, infoPath string, filePerm fs.FileMode) (int64, error) {
	ledgerPath := ledgerPathFor(infoPath)
	records, err := readLedger(ledgerPath)
	if err != nil {
		return 0, fmt.Errorf("filestore: read ledger %s: %w", ledgerPath, err)
	}

	if len(records) == 0 {
		if _, statErr := os.Stat(ledgerPath); errors.Is(statErr, fs.ErrNotExist) {
			// Adopt uploads written by older tusd versions without a ledger:
			// the existing data file is treated as one confirmed segment.
			binInfo, statErr := os.Stat(binPath)
			if statErr != nil {
				return 0, statErr
			}
			if binInfo.Size() > 0 {
				record, hashErr := hashFileRecord(binPath, 0, binInfo.Size(), 1)
				if hashErr != nil {
					return 0, hashErr
				}
				if appendErr := appendLedgerRecord(ledgerPath, record, filePerm); appendErr != nil {
					return 0, appendErr
				}
				return binInfo.Size(), nil
			}
			if touchErr := touchFile(ledgerPath, filePerm); touchErr != nil {
				return 0, touchErr
			}
		}
	}

	cursor := ledgerCursor(records)
	binInfo, err := os.Stat(binPath)
	if err != nil {
		return 0, err
	}
	binSize := binInfo.Size()
	switch {
	case binSize > cursor:
		if err := truncateFileTo(binPath, cursor); err != nil {
			return 0, fmt.Errorf("filestore: remove unaccounted tail of %s: %w", binPath, err)
		}
	case binSize < cursor:
		return 0, fmt.Errorf("filestore: ledger for %s confirms offset %d but data file %s is only %d bytes", infoPath, cursor, binPath, binSize)
	}
	return cursor, nil
}

// appendLedgerRecord appends one accounting record and forces it to disk.
// The record is only written after the chunk bytes have been persisted and
// digested, so a ledger entry always refers to bytes that are on disk.
func appendLedgerRecord(path string, record ledgerRecord, filePerm fs.FileMode) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, filePerm)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

// hashFileRecord hashes an existing data file and builds a ledger record for
// the whole range [offset, offset+size). It is only used to adopt uploads
// created by older tusd versions that have no ledger yet.
func hashFileRecord(binPath string, offset, size, seq int64) (ledgerRecord, error) {
	file, err := os.Open(binPath)
	if err != nil {
		return ledgerRecord{}, err
	}
	defer file.Close()

	hasher := sha256.New()
	if _, err := io.Copy(hasher, file); err != nil {
		return ledgerRecord{}, err
	}
	return ledgerRecord{
		Seq:    seq,
		Offset: offset,
		Length: size,
		SHA256: hex.EncodeToString(hasher.Sum(nil)),
	}, nil
}

func touchFile(path string, perm fs.FileMode) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, perm)
	if err != nil {
		return err
	}
	return file.Close()
}

func truncateFileTo(path string, size int64) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := file.Truncate(size); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

// syncDir best-effort fsyncs a directory so rename/replace operations survive
// a power loss. Filesystems that do not support directory sync are ignored.
func syncDir(dir string) {
	if dirFile, err := os.Open(dir); err == nil {
		_ = dirFile.Sync()
		_ = dirFile.Close()
	}
}

// atomicWriteFile persists data via a temp file plus an atomic rename. If a
// previous target file exists, it is rotated to path+".bak" as the single
// previous generation before the new file is moved into place.
func atomicWriteFile(path string, dirPerm, filePerm fs.FileMode, data []byte) error {
	tempPath := path + infoTempSuffix

	tempFile, err := os.OpenFile(tempPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, filePerm)
	if err != nil && errors.Is(err, fs.ErrNotExist) {
		if mkdirErr := os.MkdirAll(filepath.Dir(path), dirPerm); mkdirErr != nil {
			return fmt.Errorf("failed to create directory for %s: %w", path, mkdirErr)
		}
		tempFile, err = os.OpenFile(tempPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, filePerm)
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}

	if _, err := tempFile.Write(data); err != nil {
		tempFile.Close()
		_ = os.Remove(tempPath)
		return err
	}
	if err := tempFile.Sync(); err != nil {
		tempFile.Close()
		_ = os.Remove(tempPath)
		return err
	}
	if err := tempFile.Close(); err != nil {
		_ = os.Remove(tempPath)
		return err
	}

	backupPath := path + infoBackupSuffix
	if _, statErr := os.Stat(path); statErr == nil {
		if err := os.Rename(path, backupPath); err != nil {
			return err
		}
	}

	if err := os.Rename(tempPath, path); err != nil {
		// Best-effort restore of the previous generation so the main path is
		// never left without metadata after a failed replacement.
		_ = os.Rename(backupPath, path)
		return err
	}
	syncDir(filepath.Dir(path))
	return nil
}

// readUploadInfo loads the JSON metadata, falling back to the previous
// generation (.bak) when the main .info is missing or corrupt.
func readUploadInfo(infoPath string) (handler.FileInfo, error) {
	data, readErr := os.ReadFile(infoPath)
	if readErr == nil {
		var info handler.FileInfo
		if err := json.Unmarshal(data, &info); err == nil {
			return info, nil
		}
	}

	if backupData, backupErr := os.ReadFile(infoPath + infoBackupSuffix); backupErr == nil {
		var backupInfo handler.FileInfo
		if err := json.Unmarshal(backupData, &backupInfo); err == nil {
			return backupInfo, nil
		}
	}

	if errors.Is(readErr, fs.ErrNotExist) {
		return handler.FileInfo{}, handler.ErrNotFound
	}
	if readErr != nil {
		return handler.FileInfo{}, readErr
	}
	return handler.FileInfo{}, fmt.Errorf("filestore: corrupt metadata in %s and no usable %s", infoPath, infoBackupSuffix)
}

// cappedReader passes at most limit bytes through and reports overflow when
// the underlying reader contains another byte. It lets WriteChunk reject a
// chunk that would grow the upload beyond its declared length instead of
// silently storing the extra tail.
type cappedReader struct {
	reader   io.Reader
	limit    int64
	read     int64
	overflow bool
	hasPeek  bool
	peeked   byte
}

func (r *cappedReader) Read(p []byte) (int, error) {
	if r.overflow {
		return 0, io.EOF
	}
	if r.hasPeek {
		p[0] = r.peeked
		r.hasPeek = false
		r.overflow = true
		return 1, nil
	}
	if r.read >= r.limit {
		var probe [1]byte
		n, err := r.reader.Read(probe[:])
		if n == 1 {
			r.peeked = probe[0]
			r.hasPeek = true
			return 0, nil
		}
		return 0, err
	}
	remaining := r.limit - r.read
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := r.reader.Read(p)
	r.read += int64(n)
	return n, err
}

// hashingWriter is a small helper to keep the digest wiring explicit.
