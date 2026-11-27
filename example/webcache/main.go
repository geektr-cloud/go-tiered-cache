// Command webcache is a minimal caching proxy for versioned Debian CD images.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	tiered "github.com/geektr-cloud/go-tiered-cache"
	fsadapter "github.com/geektr-cloud/go-tiered-cache/adapters/fs"
	httpadapter "github.com/geektr-cloud/go-tiered-cache/adapters/http"
)

type server struct {
	origin *url.URL
	client *http.Client
	root   string

	mu      sync.Mutex
	objects map[string]*object
}

type object struct {
	source  *httpadapter.Upstream
	scratch *fsadapter.Cache
	store   *fsadapter.Store
	cache   *tiered.SequentialCache
}

// newObject owns construction and rolls back every resource it acquired on
// failure. A successfully returned Object transfers ownership to the caller.
func newObject(target url.URL, root string, client *http.Client) (_ *object, returnErr error) {
	object := &object{}
	defer func() {
		if returnErr != nil {
			returnErr = errors.Join(returnErr, object.Close())
		}
	}()

	var err error
	object.source, err = httpadapter.NewUpstreamFromURL(target.String(), httpadapter.WithClient(client))
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("%x", sha256.Sum256([]byte(target.String())))
	object.scratch, err = fsadapter.NewCache(filepath.Join(root, "scratch", name))
	if err != nil {
		return nil, err
	}
	object.store, err = fsadapter.NewStore(filepath.Join(root, "objects", name))
	if err != nil {
		return nil, err
	}
	object.cache, err = tiered.NewSequential(tiered.SequentialConfig{
		Source:     object.source,
		Cache:      object.scratch,
		Store:      object.store,
		BufferSize: 256 * 1024,
	})
	if err != nil {
		return nil, err
	}
	return object, nil
}

// Close releases resources in their existing dependency order. Nil fields make
// the same method safe for partial construction rollback; each resource owns
// its own idempotent Close behavior.
func (o *object) Close() error {
	if o == nil {
		return nil
	}
	var errs []error
	if o.cache != nil {
		errs = append(errs, o.cache.Close())
	}
	if o.source != nil {
		errs = append(errs, o.source.Close())
	}
	if o.store != nil {
		errs = append(errs, o.store.Close())
	}
	if o.scratch != nil {
		errs = append(errs, o.scratch.Close())
	}
	return errors.Join(errs...)
}

func newServer(root, origin string) (*server, error) {
	parsed, err := url.Parse(origin)
	if err != nil {
		return nil, fmt.Errorf("parse origin: %w", err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, errors.New("origin must be an absolute HTTP or HTTPS URL")
	}
	if err := os.MkdirAll(filepath.Join(root, "scratch"), 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "objects"), 0o755); err != nil {
		return nil, err
	}
	return &server{
		origin:  parsed,
		client:  &http.Client{},
		root:    root,
		objects: make(map[string]*object),
	}, nil
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	object, err := s.object(r.URL.Path)
	if err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	reader, err := object.cache.Read(r.Context())
	if err != nil {
		writeUpstreamError(w, err)
		return
	}
	defer func() {
		if err := reader.Close(); err != nil {
			log.Printf("close reader: %v", err)
		}
	}()

	// Read once before writing headers so origin errors can still become a 502.
	buffer := make([]byte, 32*1024)
	n, readErr := reader.Read(buffer)
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		writeUpstreamError(w, readErr)
		return
	}
	w.Header().Set("Accept-Ranges", "none")
	if contentType := mime.TypeByExtension(path.Ext(r.URL.Path)); contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	if n > 0 {
		if _, err := w.Write(buffer[:n]); err != nil {
			return
		}
	}
	if errors.Is(readErr, io.EOF) {
		return
	}
	if _, err := io.Copy(w, reader); err != nil && !errors.Is(err, context.Canceled) {
		log.Printf("copy response: %v", err)
	}
}

func (s *server) object(requestPath string) (*object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if object := s.objects[requestPath]; object != nil {
		return object, nil
	}

	target := *s.origin
	target.Path = path.Join(s.origin.Path, requestPath)
	target.RawQuery = ""
	target.Fragment = ""
	object, err := newObject(target, s.root, s.client)
	if err != nil {
		return nil, err
	}
	s.objects[requestPath] = object
	return object, nil
}

func (s *server) Close() error {
	s.mu.Lock()
	objects := make([]*object, 0, len(s.objects))
	for _, object := range s.objects {
		objects = append(objects, object)
	}
	s.mu.Unlock()

	var errs []error
	for _, object := range objects {
		errs = append(errs, object.Close())
	}
	return errors.Join(errs...)
}

func writeUpstreamError(w http.ResponseWriter, err error) {
	var statusErr *httpadapter.HTTPStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode >= 400 && statusErr.StatusCode <= 599 {
		http.Error(w, http.StatusText(statusErr.StatusCode), statusErr.StatusCode)
		return
	}
	http.Error(w, http.StatusText(http.StatusBadGateway), http.StatusBadGateway)
}

func main() {
	listen := flag.String("listen", ":8080", "downstream listen address")
	root := flag.String("root", "webcache-data", "cache and published object directory")
	origin := flag.String("origin", "https://cdimage.debian.org", "Debian CD origin")
	flag.Parse()

	proxy, err := newServer(*root, *origin)
	if err != nil {
		log.Fatal(err)
	}
	httpServer := &http.Server{
		Addr:              *listen,
		Handler:           proxy,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("shut down HTTP server: %v", err)
		}
	}()

	log.Printf("serving %s at %s", *origin, *listen)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("serve HTTP: %v", err)
	}
	if err := proxy.Close(); err != nil {
		log.Printf("close cached objects: %v", err)
	}
}
