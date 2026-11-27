package tiered

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

type testStoreHandoffHost struct {
	allowed       atomic.Bool
	commitAllowed bool
	commits       atomic.Int64
}

func newTestStoreHandoffHost() *testStoreHandoffHost {
	h := &testStoreHandoffHost{commitAllowed: true}
	h.allowed.Store(true)
	return h
}

func (h *testStoreHandoffHost) shouldContinueStoreHandoff() bool {
	return h.allowed.Load()
}

func (h *testStoreHandoffHost) commitStoreHandoff() bool {
	if !h.allowed.Load() || !h.commitAllowed {
		return false
	}
	h.commits.Add(1)
	return true
}

func TestStoreHandoffProtocol(t *testing.T) {
	data := []byte("shared store handoff protocol")
	for _, test := range []struct {
		name         string
		configure    func(*aferoCache, *aferoStore, error)
		wantStoreErr bool
		wantCacheErr bool
		wantReclaim  bool
		wantCommit   bool
	}{
		{
			name:        "copy success",
			wantCommit:  true,
			wantReclaim: true,
		},
		{
			name: "store write failure",
			configure: func(_ *aferoCache, store *aferoStore, err error) {
				store.writeErr = err
			},
			wantStoreErr: true,
		},
		{
			name: "store finalize failure",
			configure: func(_ *aferoCache, store *aferoStore, err error) {
				store.finalizeErr = err
			},
			wantStoreErr: true,
		},
		{
			name: "cache read failure",
			configure: func(cache *aferoCache, _ *aferoStore, err error) {
				cache.readErr = err
			},
			wantCacheErr: true,
		},
		{
			name: "reclaim failure",
			configure: func(cache *aferoCache, _ *aferoStore, err error) {
				cache.reclaimErr = err
			},
			wantCommit:  true,
			wantReclaim: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			sentinel := errors.New("protocol failure")
			cache := newAferoCache(t)
			store := newAferoStore(t)
			if test.configure != nil {
				test.configure(cache, store, sentinel)
			}
			if _, err := cache.WriteAt(data, 0); err != nil {
				t.Fatal(err)
			}
			host := newTestStoreHandoffHost()
			result := (storeHandoff{
				ctx: t.Context(), cache: cache, store: store,
				bufferSize: 4, host: host,
			}).run(int64(len(data)))

			if test.wantStoreErr && !errors.Is(result.storeErr, sentinel) {
				t.Fatalf("Store error = %v, want sentinel", result.storeErr)
			}
			if test.wantCacheErr && !errors.Is(result.cacheErr, sentinel) {
				t.Fatalf("Cache error = %v, want sentinel", result.cacheErr)
			}
			if test.name == "reclaim failure" && !errors.Is(result.reclaimErr, sentinel) {
				t.Fatalf("Reclaim error = %v, want sentinel", result.reclaimErr)
			}
			if result.committed != test.wantCommit || host.commits.Load() != boolInt64(test.wantCommit) {
				t.Fatalf("committed=%v host commits=%d, want %v", result.committed, host.commits.Load(), test.wantCommit)
			}
			if (cache.reclaimCount() == 1) != test.wantReclaim {
				t.Fatalf("reclaims=%d, want %v", cache.reclaimCount(), test.wantReclaim)
			}
			if test.wantCommit && test.name != "reclaim failure" {
				reader, err := store.ReadAt(make([]byte, len(data)), 0)
				if err != nil || reader != len(data) {
					t.Fatalf("Store ReadAt = %d, %v", reader, err)
				}
			}
		})
	}
}

func TestStoreHandoffDirectOutcomes(t *testing.T) {
	data := []byte("direct handoff")
	for _, test := range []struct {
		name        string
		handoffErr  error
		wantStore   bool
		wantCommit  bool
		wantReclaim bool
	}{
		{name: "success", wantCommit: true, wantReclaim: true},
		{name: "unsupported falls back", handoffErr: ErrHandoffUnsupported, wantCommit: true, wantReclaim: true},
		{name: "real failure", handoffErr: errors.New("handoff failed"), wantStore: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cache := newAferoCache(t)
			if _, err := cache.WriteAt(data, 0); err != nil {
				t.Fatal(err)
			}
			store := &handoffStore{aferoStore: newAferoStore(t)}
			store.handoff = func(_ context.Context, cache Cache, end int64) error {
				if test.handoffErr != nil {
					return test.handoffErr
				}
				return store.finalizeFromCache(cache, end)
			}
			host := newTestStoreHandoffHost()
			result := (storeHandoff{
				ctx: t.Context(), cache: cache, store: store,
				bufferSize: 5, host: host,
			}).run(int64(len(data)))
			if test.wantStore && !errors.Is(result.storeErr, test.handoffErr) {
				t.Fatalf("Store error = %v, want %v", result.storeErr, test.handoffErr)
			}
			if result.committed != test.wantCommit || (cache.reclaimCount() == 1) != test.wantReclaim {
				t.Fatalf("committed=%v reclaims=%d", result.committed, cache.reclaimCount())
			}
		})
	}
}

func TestStoreHandoffCancellationAndCommitCompetition(t *testing.T) {
	t.Run("canceled direct handoff", func(t *testing.T) {
		cache := newAferoCache(t)
		store := &handoffStore{aferoStore: newAferoStore(t)}
		host := newTestStoreHandoffHost()
		started := make(chan struct{})
		store.handoff = func(ctx context.Context, _ Cache, _ int64) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan storeHandoffResult, 1)
		go func() {
			done <- (storeHandoff{ctx: ctx, cache: cache, store: store, bufferSize: 4, host: host}).run(1)
		}()
		<-started
		host.allowed.Store(false)
		cancel()
		result := <-done
		if result.storeErr != nil || result.cacheErr != nil || result.reclaimErr != nil || result.committed {
			t.Fatalf("canceled result = %+v", result)
		}
		if cache.reclaimCount() != 0 {
			t.Fatal("Cache reclaimed after cancellation")
		}
	})

	t.Run("commit refused", func(t *testing.T) {
		cache := newAferoCache(t)
		store := newAferoStore(t)
		host := newTestStoreHandoffHost()
		host.commitAllowed = false
		result := (storeHandoff{ctx: t.Context(), cache: cache, store: store, bufferSize: 4, host: host}).run(0)
		if result.committed || cache.reclaimCount() != 0 {
			t.Fatalf("refused commit result = %+v reclaims=%d", result, cache.reclaimCount())
		}
	})
}

func boolInt64(value bool) int64 {
	if value {
		return 1
	}
	return 0
}
