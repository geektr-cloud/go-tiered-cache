package fs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/geektr-cloud/go-tiered-cache"
)

type publicationState uint8

const (
	publicationWriting publicationState = iota
	publicationRetryable
	// publicationDiscarded means direct handoff abandoned the old temporary
	// contents but failed to discard them. They must never be reopened or finalized.
	publicationDiscarded
	publicationPublished
	publicationFinalized
)

// storePublication owns the temporary write side, published read side, and
// their state transitions. Store.mu must exclude every call to this module.
type storePublication struct {
	state     publicationState
	writeFile *os.File
	readFile  *os.File
	tempPath  string
	written   int64
}

func (p *storePublication) createTemp(path string) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".store-*.tmp")
	if err != nil {
		p.state = publicationRetryable
		return fmt.Errorf("fs: create store temp for %q: %w", path, err)
	}
	p.state = publicationWriting
	p.writeFile = file
	p.tempPath = file.Name()
	p.written = 0
	return nil
}

// ensureWritable restores a temporary write side for Write or copy fallback.
// A missing temp may be recreated because the caller must write the full object.
func (p *storePublication) ensureWritable(path string) error {
	return p.restoreWritable(path, true)
}

// restoreFinalizingWriter may reopen a failed Rename's existing temp, but never
// creates an empty object after a direct-handoff reset failure.
func (p *storePublication) restoreFinalizingWriter(path string) error {
	return p.restoreWritable(path, false)
}

func (p *storePublication) restoreWritable(path string, allowCreate bool) error {
	if p.state != publicationWriting && p.state != publicationRetryable {
		return fmt.Errorf("fs: store write: %w", tiered.ErrClosed)
	}
	if p.writeFile != nil {
		p.state = publicationWriting
		return nil
	}
	if p.tempPath == "" {
		if allowCreate {
			return p.createTemp(path)
		}
		return fmt.Errorf("fs: finalize store: %w", tiered.ErrClosed)
	}
	file, err := os.OpenFile(p.tempPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		p.state = publicationRetryable
		if allowCreate && p.written == 0 && errors.Is(err, os.ErrNotExist) {
			p.tempPath = ""
			return p.createTemp(path)
		}
		return fmt.Errorf("fs: reopen store temp for %q: %w", path, err)
	}
	p.writeFile = file
	p.state = publicationWriting
	return nil
}

func (p *storePublication) finalize(path string, sync bool) error {
	if p.state == publicationFinalized {
		return nil
	}
	if p.state == publicationPublished {
		return p.openPublished(path)
	}
	if err := p.restoreFinalizingWriter(path); err != nil {
		return err
	}
	if sync {
		if err := p.writeFile.Sync(); err != nil {
			p.state = publicationRetryable
			return fmt.Errorf("fs: sync store %q: %w", path, err)
		}
	}
	if err := p.writeFile.Close(); err != nil {
		p.writeFile = nil
		p.state = publicationRetryable
		return fmt.Errorf("fs: close store temp for %q: %w", path, err)
	}
	p.writeFile = nil

	if err := os.Rename(p.tempPath, path); err != nil {
		// Keep the Store retryable for Finalize and the core copy fallback.
		p.state = publicationRetryable
		publishErr := fmt.Errorf("fs: publish store %q: %w", path, err)
		if recoverErr := p.restoreFinalizingWriter(path); recoverErr != nil {
			return errors.Join(publishErr, recoverErr)
		}
		return publishErr
	}
	p.tempPath = ""
	p.state = publicationPublished
	return p.openPublished(path)
}

func (p *storePublication) openPublished(path string) error {
	if p.state == publicationFinalized {
		return nil
	}
	file, err := os.Open(path)
	if err != nil {
		// Publication is irreversible even when opening the read side fails.
		p.state = publicationPublished
		return fmt.Errorf("fs: reopen published store %q: %w", path, err)
	}
	p.readFile = file
	p.state = publicationFinalized
	return nil
}

// discardTemp prepares an unpublished Store for direct hard-link publication.
func (p *storePublication) discardTemp(path string) error {
	var errs []error
	if p.writeFile != nil {
		if err := p.writeFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("fs: close store temp for %q: %w", path, err))
		}
		p.writeFile = nil
	}
	if p.tempPath != "" {
		if err := os.Remove(p.tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("fs: remove store temp %q: %w", p.tempPath, err))
		} else {
			p.tempPath = ""
		}
	}
	if len(errs) > 0 {
		p.state = publicationDiscarded
	} else {
		p.state = publicationRetryable
	}
	return errors.Join(errs...)
}

// commitLinked commits an already published hard link. Cancellation after this
// point must not roll back the publication.
func (p *storePublication) commitLinked(readFile *os.File, end int64) {
	p.readFile = readFile
	p.tempPath = ""
	p.written = end
	p.state = publicationFinalized
}

func (p *storePublication) close(path string) error {
	var errs []error
	if p.readFile != nil {
		if err := p.readFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("fs: close store read file %q: %w", path, err))
		}
		p.readFile = nil
	}
	if p.writeFile != nil {
		if err := p.writeFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("fs: close store temp for %q: %w", path, err))
		}
		p.writeFile = nil
	}
	if p.state != publicationPublished && p.state != publicationFinalized && p.tempPath != "" {
		if err := os.Remove(p.tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("fs: remove store temp %q: %w", p.tempPath, err))
		}
		p.tempPath = ""
	}
	return errors.Join(errs...)
}
