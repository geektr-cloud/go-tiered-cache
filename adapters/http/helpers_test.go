package http

import (
	"fmt"
	"io"
	nethttp "net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

type capturedRequest struct {
	method string
	header nethttp.Header
}

type requestLog struct {
	mu       sync.Mutex
	requests []capturedRequest
}

func (l *requestLog) add(req *nethttp.Request) {
	entry := capturedRequest{method: req.Method, header: req.Header.Clone()}
	l.mu.Lock()
	l.requests = append(l.requests, entry)
	l.mu.Unlock()
}

func (l *requestLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.requests)
}

func (l *requestLog) request(t *testing.T, index int) capturedRequest {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if index < 0 || index >= len(l.requests) {
		t.Fatalf("request %d out of range (have %d)", index, len(l.requests))
	}
	return l.requests[index]
}

func serveBytes(w nethttp.ResponseWriter, r *nethttp.Request, body string) {
	rangeHeader := r.Header.Get("Range")
	if rangeHeader == "" {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = io.WriteString(w, body)
		return
	}

	spec := strings.TrimPrefix(rangeHeader, "bytes=")
	startPart, endPart, ok := strings.Cut(spec, "-")
	if !ok {
		httpError(w, nethttp.StatusBadRequest)
		return
	}
	start, startErr := strconv.ParseInt(startPart, 10, 64)
	end, endErr := strconv.ParseInt(endPart, 10, 64)
	if startErr != nil || endErr != nil || start < 0 || end < start {
		httpError(w, nethttp.StatusBadRequest)
		return
	}
	if start >= int64(len(body)) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(body)))
		w.WriteHeader(nethttp.StatusRequestedRangeNotSatisfiable)
		return
	}
	if end >= int64(len(body)) {
		end = int64(len(body)) - 1
	}
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(body)))
	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	w.WriteHeader(nethttp.StatusPartialContent)
	_, _ = io.WriteString(w, body[start:end+1])
}

func httpError(w nethttp.ResponseWriter, status int) {
	nethttp.Error(w, nethttp.StatusText(status), status)
}

func readAll(t *testing.T, reader io.ReadCloser) string {
	t.Helper()
	defer func() {
		if err := reader.Close(); err != nil {
			t.Fatalf("close reader: %v", err)
		}
	}()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(data)
}

func wantExtent(t *testing.T, extents <-chan tiered.Extent) tiered.Extent {
	t.Helper()
	select {
	case extent := <-extents:
		return extent
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for extent")
		return tiered.Extent{}
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition was not satisfied before timeout")
		}
		time.Sleep(time.Millisecond)
	}
}

func wantNoExtent(t *testing.T, extents <-chan tiered.Extent) {
	t.Helper()
	select {
	case extent := <-extents:
		t.Fatalf("unexpected extent %+v", extent)
	case <-time.After(20 * time.Millisecond):
	}
}

type trackingBody struct {
	reader io.Reader

	mu     sync.Mutex
	closed bool
	closes int
}

func newTrackingBody(content string) *trackingBody {
	return &trackingBody{reader: strings.NewReader(content)}
}

func (b *trackingBody) Read(p []byte) (int, error) {
	return b.reader.Read(p)
}

func (b *trackingBody) Close() error {
	b.mu.Lock()
	b.closed = true
	b.closes++
	b.mu.Unlock()
	return nil
}

func (b *trackingBody) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

func (b *trackingBody) closeCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closes
}

type blockingBody struct {
	closed chan struct{}
	once   sync.Once
}

func newBlockingBody() *blockingBody {
	return &blockingBody{closed: make(chan struct{})}
}

func (b *blockingBody) Read([]byte) (int, error) {
	<-b.closed
	return 0, io.ErrClosedPipe
}

func (b *blockingBody) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}

type roundTripFunc func(*nethttp.Request) (*nethttp.Response, error)

func (f roundTripFunc) RoundTrip(req *nethttp.Request) (*nethttp.Response, error) {
	return f(req)
}

// fragmentTransport serves an object in capped 206 fragments. It can report a
// known total or Content-Range total "*", and can include or omit Content-Range
// on a follow-up 416.
type fragmentTransport struct {
	object                 string
	maxFragment            int64
	totalKnown             bool
	eof416WithContentRange bool

	mu     sync.Mutex
	ranges []string
}

func (t *fragmentTransport) RoundTrip(req *nethttp.Request) (*nethttp.Response, error) {
	rangeHeader := req.Header.Get("Range")
	t.mu.Lock()
	t.ranges = append(t.ranges, rangeHeader)
	t.mu.Unlock()

	start, end, err := parseTestRange(rangeHeader)
	if err != nil {
		return nil, err
	}
	total := int64(len(t.object))
	if start >= total {
		header := make(nethttp.Header)
		if t.eof416WithContentRange {
			header.Set("Content-Range", fmt.Sprintf("bytes */%d", total))
		}
		return testResponseWithRequest(req, nethttp.StatusRequestedRangeNotSatisfiable, header, newTrackingBody(""), 0), nil
	}

	actualEnd := min(end, total-1)
	if t.maxFragment > 0 {
		actualEnd = min(actualEnd, start+t.maxFragment-1)
	}
	totalPart := "*"
	if t.totalKnown {
		totalPart = strconv.FormatInt(total, 10)
	}
	header := make(nethttp.Header)
	header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%s", start, actualEnd, totalPart))
	fragment := t.object[start : actualEnd+1]
	return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody(fragment), int64(len(fragment))), nil
}

func (t *fragmentTransport) rangeHeaders() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.ranges...)
}

func parseTestRange(value string) (int64, int64, error) {
	spec := strings.TrimPrefix(value, "bytes=")
	startPart, endPart, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, fmt.Errorf("invalid range %q", value)
	}
	start, err := strconv.ParseInt(startPart, 10, 64)
	if err != nil {
		return 0, 0, err
	}
	end, err := strconv.ParseInt(endPart, 10, 64)
	if err != nil {
		return 0, 0, err
	}
	return start, end, nil
}

func testResponse(status int, target string, header nethttp.Header, body io.ReadCloser, contentLength int64) *nethttp.Response {
	req, err := nethttp.NewRequest(nethttp.MethodGet, target, nil)
	if err != nil {
		panic(err)
	}
	if header == nil {
		header = make(nethttp.Header)
	}
	return &nethttp.Response{
		StatusCode:    status,
		Status:        fmt.Sprintf("%d %s", status, nethttp.StatusText(status)),
		Header:        header,
		Body:          body,
		ContentLength: contentLength,
		Request:       req,
	}
}

func testResponseWithRequest(req *nethttp.Request, status int, header nethttp.Header, body io.ReadCloser, contentLength int64) *nethttp.Response {
	resp := testResponse(status, req.URL.String(), header, body, contentLength)
	resp.Request = req
	return resp
}
