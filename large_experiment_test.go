package tiered

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const largeExperimentSeed = int64(0x16cace)

func TestLargeScalePureMemory(t *testing.T) {
	if os.Getenv("TIERED_LARGE_EXPERIMENT") == "" {
		t.Skip("set TIERED_LARGE_EXPERIMENT=1 to run the large pure-memory experiment")
	}
	config := largeExperimentConfigFromEnv(t)
	// Keep the soft Go heap limit below the 16 GiB process budget. The host may
	// have more memory, but the experiment deliberately does not rely on it.
	oldMemoryLimit := debug.SetMemoryLimit(12 << 30)
	defer debug.SetMemoryLimit(oldMemoryLimit)

	estimated := 2*config.objectSize +
		2*int64(config.readers)*int64(config.readerBuffer) +
		2*int64(config.maxUpstreams)*int64(config.bufferSize) + (1 << 30)
	if estimated > 12<<30 {
		t.Fatalf("estimated experiment footprint %.2f GiB exceeds the 12 GiB soft budget", float64(estimated)/(1<<30))
	}

	monitor := newMemoryMonitor()
	monitor.start()
	t.Cleanup(monitor.stop)
	runtime.GC()
	baselineHeap := currentHeapAlloc()

	cache := newExperimentCache(t, config.objectSize)
	store := newExperimentStore(t, config.objectSize)
	source := &generatedSource{size: config.objectSize, seed: largeExperimentSeed, maxRead: config.bufferSize}
	c, err := New(Config{
		BufferSize:        config.bufferSize,
		PredictableWindow: config.predictableWindow,
		Source:            source,
		Cache:             cache,
		Store:             store,
		MaxUpstreams:      config.maxUpstreams,
		MaxDownstreams:    config.readers,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close large experiment cache: %v", err)
		}
	})

	started := time.Now()
	start := make(chan struct{})
	errCh := make(chan error, config.readers)
	var logicalReadBytes atomic.Int64
	var readers sync.WaitGroup
	for i := 0; i < config.readers; i++ {
		readers.Add(1)
		go func(i int) {
			defer readers.Done()
			rng := rand.New(rand.NewSource(largeExperimentSeed + 1 + int64(i)))
			if !sleepWithContext(t.Context(), time.Duration(rng.Intn(2000))*time.Microsecond) {
				errCh <- t.Context().Err()
				return
			}
			<-start

			offset := int64(0)
			size := config.objectSize
			if i > 0 {
				offset = rng.Int63n(config.objectSize - 1)
				maxSize := min(int64(config.maxSection), config.objectSize-offset)
				size = 1 + rng.Int63n(maxSize)
			}
			logicalReadBytes.Add(size)
			errCh <- readGeneratedSection(t.Context(), c, offset, size, config.readerBuffer, rng)
		}(i)
	}
	close(start)
	readers.Wait()
	mainReadElapsed := time.Since(started)
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("large experiment failed with seed %d: %v", largeExperimentSeed, err)
		}
	}

	handoffWaitStarted := time.Now()
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	handoffWaitElapsed := time.Since(handoffWaitStarted)
	if cache.reclaimCount() != 1 || !store.isFinalized() || store.writtenBytes() != config.objectSize {
		t.Fatalf("invalid handoff: reclaims=%d finalized=%v store bytes=%d", cache.reclaimCount(), store.isFinalized(), store.writtenBytes())
	}

	callsAfterHandoff := source.callCount()
	storeVerifyStarted := time.Now()
	if err := verifyGeneratedReaderAt(store, config.objectSize, config.readerBuffer); err != nil {
		t.Fatal(err)
	}
	storeVerifyElapsed := time.Since(storeVerifyStarted)
	cooldownStarted := time.Now()
	for i := 0; i < 64; i++ {
		rng := rand.New(rand.NewSource(largeExperimentSeed + 100000 + int64(i)))
		offset := rng.Int63n(config.objectSize - 1)
		size := min(int64(config.maxSection), config.objectSize-offset)
		if err := readGeneratedSection(t.Context(), c, offset, size, config.readerBuffer, rng); err != nil {
			t.Fatalf("post-handoff reader %d: %v", i, err)
		}
	}
	cooldownElapsed := time.Since(cooldownStarted)
	if source.callCount() != callsAfterHandoff {
		t.Fatal("post-handoff reads opened an upstream")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	elapsed := time.Since(started)
	monitor.stop()
	runtime.GC()
	metrics := largeExperimentMetrics{
		ObjectBytes:           config.objectSize,
		Readers:               config.readers,
		MaxUpstreams:          config.maxUpstreams,
		BufferBytes:           config.bufferSize,
		ReaderBufferBytes:     config.readerBuffer,
		ElapsedSeconds:        elapsed.Seconds(),
		MainReadSeconds:       mainReadElapsed.Seconds(),
		HandoffWaitSeconds:    handoffWaitElapsed.Seconds(),
		StoreVerifySeconds:    storeVerifyElapsed.Seconds(),
		CooldownReadSeconds:   cooldownElapsed.Seconds(),
		BaselineHeapBytes:     baselineHeap,
		FinalHeapBytes:        currentHeapAlloc(),
		PeakHeapBytes:         monitor.peakHeap.Load(),
		PeakHeapInuseBytes:    monitor.peakHeapInuse.Load(),
		PeakRSSBytes:          monitor.peakRSS.Load(),
		UpstreamCalls:         source.callCount(),
		UpstreamOpened:        source.opened.Load(),
		UpstreamOpenCancelled: source.openCancelled.Load(),
		UpstreamZeroRead:      source.zeroRead.Load(),
		UpstreamBytes:         source.bytesRead.Load(),
	}
	metrics.ProcessPeakRSSBytes = processPeakRSS()
	metrics.LogicalReadBytes = logicalReadBytes.Load()
	metrics.ReadGiBPerSecond = float64(metrics.LogicalReadBytes) / (1 << 30) / elapsed.Seconds()
	if metrics.UpstreamBytes > 0 {
		metrics.UpstreamAmplification = float64(metrics.UpstreamBytes) / float64(config.objectSize)
	}
	encoded, err := json.Marshal(metrics)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("large experiment metrics: %s", encoded)
}

type largeExperimentConfig struct {
	objectSize        int64
	readers           int
	maxUpstreams      int
	bufferSize        int
	readerBuffer      int
	maxSection        int
	predictableWindow int64
}

func largeExperimentConfigFromEnv(t *testing.T) largeExperimentConfig {
	t.Helper()
	config := largeExperimentConfig{
		objectSize:        int64(largeExperimentEnvInt(t, "TIERED_LARGE_OBJECT_GIB", 1)) << 30,
		readers:           int(largeExperimentEnvInt(t, "TIERED_LARGE_READERS", 2048)),
		maxUpstreams:      int(largeExperimentEnvInt(t, "TIERED_LARGE_UPSTREAMS", 1024)),
		bufferSize:        int(largeExperimentEnvInt(t, "TIERED_LARGE_BUFFER_KIB", 128)) << 10,
		readerBuffer:      int(largeExperimentEnvInt(t, "TIERED_LARGE_READER_KIB", 32)) << 10,
		maxSection:        int(largeExperimentEnvInt(t, "TIERED_LARGE_MAX_SECTION_MIB", 8)) << 20,
		predictableWindow: int64(largeExperimentEnvInt(t, "TIERED_LARGE_PREDICTABLE_MIB", 8)) << 20,
	}
	if config.objectSize <= 2 || config.readers < 1 || config.maxUpstreams < 1 || config.bufferSize < 1 || config.readerBuffer < 1 || config.maxSection < 1 || config.predictableWindow < 1 {
		t.Fatalf("invalid large experiment configuration: %+v", config)
	}
	return config
}

func largeExperimentEnvInt(t *testing.T, name string, fallback int64) int64 {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed < 1 {
		t.Fatalf("invalid %s=%q", name, value)
	}
	return parsed
}

type largeExperimentMetrics struct {
	ObjectBytes           int64   `json:"object_bytes"`
	Readers               int     `json:"readers"`
	MaxUpstreams          int     `json:"max_upstreams"`
	BufferBytes           int     `json:"buffer_bytes"`
	ReaderBufferBytes     int     `json:"reader_buffer_bytes"`
	ElapsedSeconds        float64 `json:"elapsed_seconds"`
	MainReadSeconds       float64 `json:"main_read_seconds"`
	HandoffWaitSeconds    float64 `json:"handoff_wait_seconds"`
	StoreVerifySeconds    float64 `json:"store_verify_seconds"`
	CooldownReadSeconds   float64 `json:"cooldown_read_seconds"`
	LogicalReadBytes      int64   `json:"logical_read_bytes"`
	ReadGiBPerSecond      float64 `json:"logical_read_gib_per_second"`
	BaselineHeapBytes     uint64  `json:"baseline_heap_bytes"`
	FinalHeapBytes        uint64  `json:"final_heap_bytes"`
	PeakHeapBytes         uint64  `json:"peak_heap_alloc_bytes"`
	PeakHeapInuseBytes    uint64  `json:"peak_heap_inuse_bytes"`
	PeakRSSBytes          uint64  `json:"peak_rss_bytes"`
	ProcessPeakRSSBytes   uint64  `json:"process_peak_rss_bytes"`
	UpstreamCalls         int64   `json:"upstream_calls"`
	UpstreamOpened        int64   `json:"upstream_opened"`
	UpstreamOpenCancelled int64   `json:"upstream_open_cancelled"`
	UpstreamZeroRead      int64   `json:"upstream_zero_read"`
	UpstreamBytes         int64   `json:"upstream_bytes"`
	UpstreamAmplification float64 `json:"upstream_amplification"`
}

func readGeneratedSection(ctx context.Context, c *PassiveCache, offset, size int64, bufferSize int, rng *rand.Rand) error {
	reader, err := c.ReadSection(ctx, offset, size)
	if err != nil {
		return fmt.Errorf("open [%d,%d): %w", offset, offset+size, err)
	}

	actual := make([]byte, bufferSize)
	expected := make([]byte, bufferSize)
	position := offset
	remaining := size
	for remaining > 0 {
		width := min(int64(len(actual)), remaining)
		if width > 1 {
			width = 1 + rng.Int63n(width)
		}
		n, readErr := reader.Read(actual[:int(width)])
		if n > 0 {
			fillGenerated(expected[:n], position)
			if !bytes.Equal(actual[:n], expected[:n]) {
				closeErr := reader.Close()
				return errors.Join(fmt.Errorf("data mismatch at absolute offset %d", position), closeErr)
			}
			position += int64(n)
			remaining -= int64(n)
		}
		if readErr != nil {
			closeErr := reader.Close()
			if readErr == io.EOF && remaining == 0 {
				return closeErr
			}
			return errors.Join(fmt.Errorf("read [%d,%d) at %d: %w", offset, offset+size, position, readErr), closeErr)
		}
	}
	if err := reader.Close(); err != nil {
		return err
	}
	return nil
}

func verifyGeneratedReaderAt(reader io.ReaderAt, size int64, bufferSize int) error {
	actual := make([]byte, bufferSize)
	expected := make([]byte, bufferSize)
	for offset := int64(0); offset < size; {
		want := min(int64(len(actual)), size-offset)
		n, readErr := reader.ReadAt(actual[:int(want)], offset)
		if n > 0 {
			fillGenerated(expected[:n], offset)
			if !bytes.Equal(actual[:n], expected[:n]) {
				return fmt.Errorf("store data mismatch at absolute offset %d", offset)
			}
			offset += int64(n)
		}
		if readErr != nil && !(readErr == io.EOF && offset == size) {
			return fmt.Errorf("verify store at %d: %w", offset, readErr)
		}
		if n == 0 && readErr == nil {
			return io.ErrNoProgress
		}
	}
	return nil
}

func fillGenerated(buf []byte, offset int64) {
	var wordBytes [8]byte
	for len(buf) > 0 {
		wordOffset := offset &^ 7
		word := splitmix64(uint64(largeExperimentSeed) + uint64(wordOffset>>3))
		binary.LittleEndian.PutUint64(wordBytes[:], word)
		inWord := offset - wordOffset
		n := copy(buf, wordBytes[inWord:])
		buf = buf[n:]
		offset += int64(n)
	}
}

func splitmix64(value uint64) uint64 {
	value += 0x9e3779b97f4a7c15
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}

type experimentCache struct {
	mu        sync.RWMutex
	data      []byte
	reclaimed bool
	reclaims  int
}

func newExperimentCache(t *testing.T, size int64) *experimentCache {
	t.Helper()
	if int64(int(size)) != size {
		t.Fatalf("cache size %d overflows int", size)
	}
	return &experimentCache{data: make([]byte, int(size))}
}

func (c *experimentCache) ReadAt(buf []byte, offset int64) (int, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.reclaimed {
		return 0, errors.New("read reclaimed experiment cache")
	}
	if offset < 0 || offset >= int64(len(c.data)) {
		return 0, io.EOF
	}
	n := copy(buf, c.data[offset:])
	if n < len(buf) {
		return n, io.EOF
	}
	return n, nil
}

func (c *experimentCache) WriteAt(buf []byte, offset int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reclaimed {
		return 0, errors.New("write reclaimed experiment cache")
	}
	if offset < 0 || offset > int64(len(c.data)) {
		return 0, ErrOutOfRange
	}
	n := copy(c.data[offset:], buf)
	if n < len(buf) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func (c *experimentCache) Reclaim() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reclaims++
	c.reclaimed = true
	c.data = nil
	return nil
}

func (c *experimentCache) reclaimCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.reclaims
}

type experimentStore struct {
	mu        sync.RWMutex
	data      []byte
	offset    int64
	finalized bool
}

func newExperimentStore(t *testing.T, size int64) *experimentStore {
	t.Helper()
	if int64(int(size)) != size {
		t.Fatalf("store size %d overflows int", size)
	}
	return &experimentStore{data: make([]byte, int(size))}
}

func (s *experimentStore) Write(buf []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finalized {
		return 0, errors.New("write finalized experiment store")
	}
	if s.offset < 0 || s.offset > int64(len(s.data)) {
		return 0, ErrOutOfRange
	}
	n := copy(s.data[s.offset:], buf)
	s.offset += int64(n)
	if n < len(buf) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func (s *experimentStore) ReadAt(buf []byte, offset int64) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.finalized {
		return 0, errors.New("experiment store is not finalized")
	}
	if offset < 0 || offset >= int64(len(s.data)) {
		return 0, io.EOF
	}
	n := copy(buf, s.data[offset:])
	if n < len(buf) {
		return n, io.EOF
	}
	return n, nil
}

func (s *experimentStore) Finalize() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.offset != int64(len(s.data)) {
		return fmt.Errorf("experiment store finalized after %d of %d bytes", s.offset, len(s.data))
	}
	s.finalized = true
	return nil
}

func (s *experimentStore) isFinalized() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.finalized
}

func (s *experimentStore) writtenBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.offset
}

type generatedSource struct {
	size    int64
	seed    int64
	maxRead int

	calls         atomic.Int64
	opened        atomic.Int64
	openCancelled atomic.Int64
	zeroRead      atomic.Int64
	bytesRead     atomic.Int64
}

func (s *generatedSource) ReadSection(ctx context.Context, offset, size int64, extents chan<- Extent) (io.ReadCloser, error) {
	sequence := s.calls.Add(1)
	rng := rand.New(rand.NewSource(s.seed + sequence))
	if rng.Intn(4) == 0 && !sleepWithContext(ctx, time.Duration(rng.Intn(100))*time.Microsecond) {
		s.openCancelled.Add(1)
		return nil, ctx.Err()
	}
	select {
	case extents <- Extent{End: s.size}:
	case <-ctx.Done():
		s.openCancelled.Add(1)
		return nil, ctx.Err()
	}
	s.opened.Add(1)
	return &generatedReadCloser{
		ctx:    ctx,
		source: s,
		rng:    rng,
		start:  offset,
		offset: offset,
		end:    offset + size,
	}, nil
}

func (s *generatedSource) callCount() int64 {
	return s.calls.Load()
}

type generatedReadCloser struct {
	ctx       context.Context
	source    *generatedSource
	rng       *rand.Rand
	start     int64
	offset    int64
	end       int64
	closeOnce sync.Once
}

func (r *generatedReadCloser) Read(buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}
	if r.offset >= r.end {
		return 0, io.EOF
	}
	if r.rng.Intn(64) == 0 {
		return 0, nil
	}
	if r.rng.Intn(3) == 0 && !sleepWithContext(r.ctx, time.Duration(r.rng.Intn(40))*time.Microsecond) {
		return 0, r.ctx.Err()
	}
	want64 := min(int64(len(buf)), int64(1+r.rng.Intn(r.source.maxRead)), r.end-r.offset)
	want := int(want64)
	fillGenerated(buf[:want], r.offset)
	r.offset += int64(want)
	r.source.bytesRead.Add(int64(want))
	if r.offset == r.end && r.rng.Intn(2) == 0 {
		return want, io.EOF
	}
	return want, nil
}

func (r *generatedReadCloser) Close() error {
	r.closeOnce.Do(func() {
		if r.offset == r.start {
			r.source.zeroRead.Add(1)
		}
	})
	return nil
}

type memoryMonitor struct {
	done          chan struct{}
	wg            sync.WaitGroup
	peakHeap      atomic.Uint64
	peakHeapInuse atomic.Uint64
	peakRSS       atomic.Uint64
	stopOnce      sync.Once
}

func newMemoryMonitor() *memoryMonitor {
	return &memoryMonitor{done: make(chan struct{})}
}

func (m *memoryMonitor) start() {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			m.sample()
			select {
			case <-m.done:
				return
			case <-ticker.C:
			}
		}
	}()
}

func (m *memoryMonitor) sample() {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	m.peakHeap.Store(max(m.peakHeap.Load(), stats.HeapAlloc))
	m.peakHeapInuse.Store(max(m.peakHeapInuse.Load(), stats.HeapInuse))
	m.peakRSS.Store(max(m.peakRSS.Load(), processRSS()))
}

func (m *memoryMonitor) stop() {
	m.stopOnce.Do(func() {
		close(m.done)
		m.wg.Wait()
		m.sample()
	})
}

func currentHeapAlloc() uint64 {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

func processRSS() uint64 {
	rss, _ := readProcessMemory()
	return rss
}

func processPeakRSS() uint64 {
	_, peak := readProcessMemory()
	return peak
}

func readProcessMemory() (rss, peak uint64) {
	contents, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(contents), "\n") {
		var target *uint64
		switch {
		case strings.HasPrefix(line, "VmRSS:"):
			target = &rss
		case strings.HasPrefix(line, "VmHWM:"):
			target = &peak
		default:
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 {
			value, err := strconv.ParseUint(fields[1], 10, 64)
			if err == nil {
				*target = value * 1024
			}
		}
	}
	return rss, peak
}
