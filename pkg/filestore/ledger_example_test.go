package filestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	httptestrecorder "github.com/Acconut/go-httptest-recorder"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tus/tusd/v2/pkg/filelocker"
	"github.com/tus/tusd/v2/pkg/handler"
	"github.com/tus/tusd/v2/pkg/memorylocker"
)

// patternContent builds a deterministic payload of the given length so that
// any byte reordered or duplicated by a bad resume is caught by comparison.
func patternContent(length int) []byte {
	content := make([]byte, length)
	for i := range content {
		content[i] = byte(i*13 + 7)
	}
	return content
}

// TestExampleOne_InterruptedUploadRecovery is the first requested example.
//
// Story: the upload breaks halfway and the machine is restarted. Bytes that
// reached the data file but were never recorded in the ledger must not count.
// Recovery truncates that unaccounted tail, reports the ledger-confirmed
// offset, and the client resumes from exactly that position; the assembled
// file is byte-for-byte the original. The main .info is also corrupted to
// exercise the one-generation backup fallback.
func TestExampleOne_InterruptedUploadRecovery(t *testing.T) {
	a := assert.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	store := New(dir)

	original := patternContent(100_000)
	total := int64(len(original))

	upload, err := store.NewUpload(ctx, handler.FileInfo{Size: total})
	require.NoError(t, err)
	info, err := upload.GetInfo(ctx)
	require.NoError(t, err)
	id := info.ID
	binPath := info.Storage[StorageKeyPath]
	infoPath := info.Storage[StorageKeyInfoPath]
	ledgerPath := ledgerPathFor(infoPath)

	// First chunk is fully written and accounted.
	firstChunk := original[:40_000]
	n, err := upload.WriteChunk(ctx, 0, bytes.NewReader(firstChunk))
	require.NoError(t, err)
	a.EqualValues(len(firstChunk), n)

	// Declaring the length again rewrites the metadata atomically and keeps
	// the creation-time .info as the .bak generation.
	require.NoError(t, store.AsLengthDeclarableUpload(upload).DeclareLength(ctx, total))

	// Simulate a crash while the second chunk was being written: 12,345 bytes
	// landed in the main data file, but no ledger record was appended.
	strayTail := bytes.Repeat([]byte{0xEE}, 12_345)
	tailFile, err := os.OpenFile(binPath, os.O_WRONLY|os.O_APPEND, 0o664)
	require.NoError(t, err)
	_, err = tailFile.Write(strayTail)
	require.NoError(t, err)
	require.NoError(t, tailFile.Sync())
	require.NoError(t, tailFile.Close())

	// The main metadata file is damaged; recovery must fall back to .bak.
	require.NoError(t, os.WriteFile(infoPath, []byte("{this is not valid json"), 0o664))

	// A new FileStore over the same directory is the restarted process.
	restartedStore := New(dir)
	reloaded, err := restartedStore.GetUpload(ctx, id)
	require.NoError(t, err)
	reloadedInfo, err := reloaded.GetInfo(ctx)
	require.NoError(t, err)

	// The confirmed cursor is the ledger end (40,000), not the physical file
	// size (52,345); the unaccounted tail has been cut off.
	a.EqualValues(40_000, reloadedInfo.Offset)
	binStat, err := os.Stat(binPath)
	require.NoError(t, err)
	a.EqualValues(40_000, binStat.Size())

	records, err := readLedger(ledgerPath)
	require.NoError(t, err)
	require.Len(t, records, 1)
	firstSum := sha256.Sum256(firstChunk)
	a.Equal(hex.EncodeToString(firstSum[:]), records[0].SHA256)
	a.Equal(int64(0), records[0].Offset)
	a.Equal(int64(len(firstChunk)), records[0].Length)

	// Resume from the confirmed position with the missing remainder.
	secondChunk := original[40_000:]
	n, err = reloaded.WriteChunk(ctx, 40_000, bytes.NewReader(secondChunk))
	require.NoError(t, err)
	a.EqualValues(len(secondChunk), n)

	finalUpload, err := restartedStore.GetUpload(ctx, id)
	require.NoError(t, err)
	finalInfo, err := finalUpload.GetInfo(ctx)
	require.NoError(t, err)
	a.EqualValues(total, finalInfo.Offset)

	reader, err := finalUpload.GetReader(ctx)
	require.NoError(t, err)
	assembled, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	a.True(bytes.Equal(original, assembled), "resumed bytes must reconstruct the original file exactly")

	finalRecords, err := readLedger(ledgerPath)
	require.NoError(t, err)
	require.Len(t, finalRecords, 2)
	a.Equal(int64(40_000), finalRecords[1].Offset)
	secondSum := sha256.Sum256(secondChunk)
	a.Equal(hex.EncodeToString(secondSum[:]), finalRecords[1].SHA256)
}

// gatedChunkReader blocks in its first Read until release is closed, so a test
// can hold a patch inside the write path while a competitor acquires the lock.
type gatedChunkReader struct {
	data      []byte
	pos       int
	started   chan struct{}
	release   chan struct{}
	startOnce sync.Once
}

var errGatedWriteInterrupted = errors.New("gated chunk write interrupted")

func (g *gatedChunkReader) Read(p []byte) (int, error) {
	g.startOnce.Do(func() { close(g.started) })
	if g.pos == 0 {
		<-g.release
		return 0, errGatedWriteInterrupted
	}
	if g.pos >= len(g.data) {
		return 0, io.EOF
	}
	n := copy(p, g.data[g.pos:])
	g.pos += n
	return n, nil
}

// TestExampleTwo_ConcurrentPatchesSingleWriter is the second requested example.
//
// Story: two clients send patches to the same upload address at the same time.
// The real file lock serializes the critical section. The holder is asked to
// release by the contender, its interrupted chunk is rolled back and never
// enters the ledger; the contender then recovers to the confirmed cursor and
// its patch is the only one committed. Writes never interleave and an offset
// that would rewrite an already confirmed segment is rejected.
func TestExampleTwo_ConcurrentPatchesSingleWriter(t *testing.T) {
	a := assert.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	store := New(dir)
	locker := filelocker.New(dir)
	locker.HolderPollInterval = 5 * time.Millisecond
	locker.AcquirerPollInterval = 5 * time.Millisecond

	payload := bytes.Repeat([]byte("single-writer-"), 2) // 28 bytes
	upload, err := store.NewUpload(ctx, handler.FileInfo{Size: int64(len(payload))})
	require.NoError(t, err)
	info, err := upload.GetInfo(ctx)
	require.NoError(t, err)
	id := info.ID
	ledgerPath := upload.(*fileUpload).ledgerPath

	gate := &gatedChunkReader{
		data:    payload,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	var wg sync.WaitGroup
	var firstN int64
	var firstErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		lock, lockErr := locker.NewLock(id)
		if lockErr != nil {
			firstErr = lockErr
			return
		}
		lockCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		var releaseOnce sync.Once
		if lockErr = lock.Lock(lockCtx, func() {
			releaseOnce.Do(func() { close(gate.release) })
		}); lockErr != nil {
			firstErr = lockErr
			return
		}
		defer lock.Unlock()

		current, getErr := store.GetUpload(ctx, id)
		if getErr != nil {
			firstErr = getErr
			return
		}
		firstN, firstErr = current.WriteChunk(ctx, 0, gate)
	}()

	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("first patch never entered the write path")
	}
	// Give the first writer time to hold the lock and block inside the write.
	time.Sleep(50 * time.Millisecond)

	var secondN int64
	var secondErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		lock, lockErr := locker.NewLock(id)
		if lockErr != nil {
			secondErr = lockErr
			return
		}
		lockCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if lockErr = lock.Lock(lockCtx, func() {}); lockErr != nil {
			secondErr = lockErr
			return
		}
		defer lock.Unlock()

		current, getErr := store.GetUpload(ctx, id)
		if getErr != nil {
			secondErr = getErr
			return
		}
		// The contender still claims the original offset 0 with its patch.
		secondN, secondErr = current.WriteChunk(ctx, 0, bytes.NewReader(payload))
	}()

	select {
	case <-gate.release:
	case <-time.After(5 * time.Second):
		t.Fatal("lock holder was never asked to release by the contender")
	}
	wg.Wait()

	// The interrupted first patch committed nothing.
	a.ErrorIs(firstErr, errGatedWriteInterrupted)
	a.EqualValues(0, firstN)
	// The second patch is the single committed patch.
	require.NoError(t, secondErr)
	a.EqualValues(len(payload), secondN)

	reloaded, err := store.GetUpload(ctx, id)
	require.NoError(t, err)
	reloadedInfo, err := reloaded.GetInfo(ctx)
	require.NoError(t, err)
	a.EqualValues(len(payload), reloadedInfo.Offset)

	records, err := readLedger(ledgerPath)
	require.NoError(t, err)
	require.Len(t, records, 1, "exactly one patch may be accounted")
	digest := sha256.Sum256(payload)
	a.Equal(hex.EncodeToString(digest[:]), records[0].SHA256)
	a.Equal(int64(0), records[0].Offset)
	a.Equal(int64(len(payload)), records[0].Length)

	reader, err := reloaded.GetReader(ctx)
	require.NoError(t, err)
	content, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	a.Equal(payload, content, "concurrent writes must not interleave or overwrite")

	// Rewinding to an already confirmed segment is rejected at the store layer.
	_, err = reloaded.WriteChunk(ctx, 0, bytes.NewReader(payload))
	a.ErrorIs(err, handler.ErrMismatchOffset)
}

// TestStoreRejectsOverlengthTail proves the storage layer itself refuses bytes
// beyond the declared Upload-Length and leaves no ledger entry or tail behind.
func TestStoreRejectsOverlengthTail(t *testing.T) {
	a := assert.New(t)
	ctx := context.Background()
	store := New(t.TempDir())

	upload, err := store.NewUpload(ctx, handler.FileInfo{Size: 10})
	require.NoError(t, err)
	info, err := upload.GetInfo(ctx)
	require.NoError(t, err)

	_, err = upload.WriteChunk(ctx, 0, bytes.NewReader(bytes.Repeat([]byte("x"), 12)))
	a.ErrorIs(err, handler.ErrSizeExceeded)

	reloaded, err := store.GetUpload(ctx, info.ID)
	require.NoError(t, err)
	reloadedInfo, err := reloaded.GetInfo(ctx)
	require.NoError(t, err)
	a.EqualValues(0, reloadedInfo.Offset, "rejected chunk must not advance the cursor")

	binStat, err := os.Stat(info.Storage[StorageKeyPath])
	require.NoError(t, err)
	a.EqualValues(0, binStat.Size(), "the extra tail must not be stored")

	records, err := readLedger(ledgerPathFor(info.Storage[StorageKeyInfoPath]))
	require.NoError(t, err)
	a.Empty(records)
}

// TestLedgerTornTailIsIgnored checks that a crash while appending the last
// ledger line does not corrupt the confirmed cursor.
func TestLedgerTornTailIsIgnored(t *testing.T) {
	a := assert.New(t)
	ctx := context.Background()
	store := New(t.TempDir())

	upload, err := store.NewUpload(ctx, handler.FileInfo{Size: 100})
	require.NoError(t, err)
	info, err := upload.GetInfo(ctx)
	require.NoError(t, err)
	ledgerPath := ledgerPathFor(info.Storage[StorageKeyInfoPath])

	chunk := bytes.Repeat([]byte("a"), 30)
	_, err = upload.WriteChunk(ctx, 0, bytes.NewReader(chunk))
	require.NoError(t, err)

	// Append a half-written JSON line as a torn ledger tail and stray data
	// bytes beyond the confirmed cursor.
	tornLedger, err := os.OpenFile(ledgerPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o664)
	require.NoError(t, err)
	_, err = tornLedger.Write([]byte(`{"seq":2,"offset":30,"length":40,"sha256":"ab`))
	require.NoError(t, err)
	require.NoError(t, tornLedger.Close())
	binPath := info.Storage[StorageKeyPath]
	f, err := os.OpenFile(binPath, os.O_WRONLY|os.O_APPEND, 0o664)
	require.NoError(t, err)
	_, err = f.Write(bytes.Repeat([]byte("b"), 40))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	reloaded, err := store.GetUpload(ctx, info.ID)
	require.NoError(t, err)
	reloadedInfo, err := reloaded.GetInfo(ctx)
	require.NoError(t, err)
	a.EqualValues(30, reloadedInfo.Offset)

	binStat, err := os.Stat(binPath)
	require.NoError(t, err)
	a.EqualValues(30, binStat.Size())

	records, err := readLedger(ledgerPath)
	require.NoError(t, err)
	a.Len(records, 1)
}

// TestLedgerAdoptsLegacyDataFile ensures uploads created before the ledger
// existed keep their progress instead of being truncated to zero.
func TestLedgerAdoptsLegacyDataFile(t *testing.T) {
	a := assert.New(t)
	ctx := context.Background()
	dir := t.TempDir()
	store := New(dir)

	id := "legacy-upload"
	binPath := dir + "/" + id
	infoPath := dir + "/" + id + ".info"
	legacyContent := []byte("already-uploaded-bytes")
	require.NoError(t, os.WriteFile(binPath, legacyContent, 0o664))

	meta := handler.FileInfo{
		ID:   id,
		Size: int64(len(legacyContent) + 5),
		Storage: map[string]string{
			"Type":             "filestore",
			StorageKeyPath:     binPath,
			StorageKeyInfoPath: infoPath,
		},
	}
	metaJSON, err := json.Marshal(meta)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(infoPath, metaJSON, 0o664))

	upload, err := store.GetUpload(ctx, id)
	require.NoError(t, err)
	info, err := upload.GetInfo(ctx)
	require.NoError(t, err)
	a.EqualValues(len(legacyContent), info.Offset)

	records, err := readLedger(ledgerPathFor(infoPath))
	require.NoError(t, err)
	require.Len(t, records, 1)
	digest := sha256.Sum256(legacyContent)
	a.Equal(hex.EncodeToString(digest[:]), records[0].SHA256)

	// The adopted cursor allows a normal resume with the remaining bytes.
	remaining := []byte("-tail")
	_, err = upload.WriteChunk(ctx, int64(len(legacyContent)), bytes.NewReader(remaining))
	require.NoError(t, err)
}

// TestHTTPResumableConstraints drives the real tusd handler over filestore
// with the default file locker and verifies the four protocol-level
// guarantees end to end, including a process restart against the same directory.
func TestHTTPResumableConstraints(t *testing.T) {
	a := assert.New(t)
	dir := t.TempDir()
	handlerHTTP := newFilestoreHTTPHandler(t, dir, filelocker.New(dir))

	original := patternContent(5_000)
	total := int64(len(original))

	created := httpDo(t, handlerHTTP, http.MethodPost, "http://tus.io/", map[string]string{
		"Tus-Resumable": "1.0.0",
		"Upload-Length": strconv.FormatInt(total, 10),
	}, nil)
	require.Equal(t, http.StatusCreated, created.Code, created.Body.String())
	location := created.Header().Get("Location")
	require.NotEmpty(t, location)
	id := strings.TrimPrefix(location, "http://tus.io/")
	uploadURL := "http://tus.io/" + id

	patchHeaders := func(offset string) map[string]string {
		return map[string]string{
			"Tus-Resumable": "1.0.0",
			"Content-Type":  "application/offset+octet-stream",
			"Upload-Offset": offset,
		}
	}

	firstChunk := original[:2_000]
	patched := httpDo(t, handlerHTTP, http.MethodPatch, uploadURL, patchHeaders("0"), bytes.NewReader(firstChunk))
	require.Equal(t, http.StatusNoContent, patched.Code, patched.Body.String())
	// The client receives the new durable position immediately.
	a.Equal("2000", patched.Header().Get("Upload-Offset"))

	head := httpDo(t, handlerHTTP, http.MethodHead, uploadURL, map[string]string{"Tus-Resumable": "1.0.0"}, nil)
	require.Equal(t, http.StatusOK, head.Code, head.Body.String())
	a.Equal("2000", head.Header().Get("Upload-Offset"))
	a.Equal(strconv.FormatInt(total, 10), head.Header().Get("Upload-Length"))

	// A stale offset that would move the cursor backwards is a conflict.
	stale := httpDo(t, handlerHTTP, http.MethodPatch, uploadURL, patchHeaders("0"), bytes.NewReader(firstChunk))
	a.Equal(http.StatusConflict, stale.Code)
	a.Contains(stale.Body.String(), "ERR_MISMATCHED_OFFSET")

	// A body longer than the remaining declared size is rejected as too large
	// and never lands as a tail.
	oversized := bytes.Repeat([]byte("z"), 3_001)
	tooLarge := httpDo(t, handlerHTTP, http.MethodPatch, uploadURL, patchHeaders("2000"), bytes.NewReader(oversized))
	a.Equal(http.StatusRequestEntityTooLarge, tooLarge.Code)
	a.Contains(tooLarge.Body.String(), "ERR_UPLOAD_SIZE_EXCEEDED")

	headAfterReject := httpDo(t, handlerHTTP, http.MethodHead, uploadURL, map[string]string{"Tus-Resumable": "1.0.0"}, nil)
	a.Equal("2000", headAfterReject.Header().Get("Upload-Offset"))

	// Restart: a brand-new handler and locker over the same directory.
	restartedHandler := newFilestoreHTTPHandler(t, dir, memorylocker.New())
	headRestart := httpDo(t, restartedHandler, http.MethodHead, uploadURL, map[string]string{"Tus-Resumable": "1.0.0"}, nil)
	require.Equal(t, http.StatusOK, headRestart.Code, headRestart.Body.String())
	a.Equal("2000", headRestart.Header().Get("Upload-Offset"), "progress must survive a restart")

	remaining := original[2_000:]
	resumed := httpDo(t, restartedHandler, http.MethodPatch, uploadURL, patchHeaders("2000"), bytes.NewReader(remaining))
	require.Equal(t, http.StatusNoContent, resumed.Code, resumed.Body.String())
	a.Equal("5000", resumed.Header().Get("Upload-Offset"))

	download := httpDo(t, restartedHandler, http.MethodGet, uploadURL, nil, nil)
	require.Equal(t, http.StatusOK, download.Code, download.Body.String())
	a.True(bytes.Equal(original, download.Body.Bytes()), "downloaded file must match the original after resume")

	// Two simultaneous patches to a fresh upload: the lock and offset checks
	// allow exactly one commit; the loser gets a conflict and the file stays
	// coherent.
	racePayload := bytes.Repeat([]byte("race-"), 16) // 80 bytes
	raceCreate := httpDo(t, handlerHTTP, http.MethodPost, "http://tus.io/", map[string]string{
		"Tus-Resumable": "1.0.0",
		"Upload-Length": strconv.Itoa(len(racePayload)),
	}, nil)
	require.Equal(t, http.StatusCreated, raceCreate.Code, raceCreate.Body.String())
	raceID := strings.TrimPrefix(raceCreate.Header().Get("Location"), "http://tus.io/")
	raceURL := "http://tus.io/" + raceID

	var raceWG sync.WaitGroup
	codes := make(chan int, 2)
	for range 2 {
		raceWG.Add(1)
		go func() {
			defer raceWG.Done()
			rec := httpDo(t, handlerHTTP, http.MethodPatch, raceURL, patchHeaders("0"), bytes.NewReader(racePayload))
			codes <- rec.Code
		}()
	}
	raceWG.Wait()
	close(codes)
	statuses := map[int]int{}
	for code := range codes {
		statuses[code]++
	}
	a.Equal(map[int]int{http.StatusNoContent: 1, http.StatusConflict: 1}, statuses,
		"one patch must win and the stale contender must be rejected, got %v", statuses)

	raceHead := httpDo(t, handlerHTTP, http.MethodHead, raceURL, map[string]string{"Tus-Resumable": "1.0.0"}, nil)
	a.Equal("80", raceHead.Header().Get("Upload-Offset"))
	raceGet := httpDo(t, handlerHTTP, http.MethodGet, raceURL, nil, nil)
	a.Equal(http.StatusOK, raceGet.Code)
	a.Equal(racePayload, raceGet.Body.Bytes(), "concurrent patches must not produce a crossed or missing segment")
}

func newFilestoreHTTPHandler(t *testing.T, dir string, locker handler.Locker) http.Handler {
	t.Helper()
	store := New(dir)
	composer := handler.NewStoreComposer()
	store.UseIn(composer)
	if composerUser, ok := locker.(interface{ UseIn(*handler.StoreComposer) }); ok {
		composerUser.UseIn(composer)
	} else {
		t.Fatalf("locker %T does not support UseIn", locker)
	}
	h, err := handler.NewHandler(handler.Config{StoreComposer: composer, BasePath: "/"})
	require.NoError(t, err)
	return h
}

func httpDo(t *testing.T, h http.Handler, method, target string, headers map[string]string, body io.Reader) *httptestrecorder.ResponseRecorder {
	t.Helper()
	req, err := http.NewRequest(method, target, body)
	require.NoError(t, err)
	req.Host = "tus.io"
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptestrecorder.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}
