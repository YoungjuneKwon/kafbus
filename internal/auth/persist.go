package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// savedState is the file format. Tokens appear as SHA-256 hashes only, so the
// file cannot be used to connect. Authorization codes live for minutes and are
// not saved.
type savedState struct {
	Version int          `json:"version"`
	Clients []*Client    `json:"clients"`
	Access  []savedGrant `json:"access"`
	Refresh []savedGrant `json:"refresh"`
}

type savedGrant struct {
	Hash      string    `json:"hash"`
	ClientID  string    `json:"client_id"`
	Endpoint  string    `json:"endpoint"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Persist loads the state from path and keeps it there from now on. A file that
// cannot be read is an error, so it is never overwritten by an empty state.
// failed is told about later write failures.
func (o *OAuth) Persist(path string, failed func(error)) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return fmt.Errorf("OAuth state: %w", err)
	default:
		var s savedState
		if err := json.Unmarshal(b, &s); err != nil || s.Version != 1 {
			return fmt.Errorf("OAuth state: %s is not a version 1 state file; move it away to start empty", path)
		}
		for _, c := range s.Clients {
			o.clients[c.ID] = c
		}
		for _, l := range []struct {
			from []savedGrant
			to   map[string]*grant
		}{{s.Access, o.access}, {s.Refresh, o.refresh}} {
			for _, g := range l.from {
				l.to[g.Hash] = &grant{hash: g.Hash, clientID: g.ClientID, endpoint: g.Endpoint, expiresAt: g.ExpiresAt}
			}
		}
		o.cleanupLocked()
	}
	o.path, o.saveFailed = path, failed
	if err := o.writeLocked(); err != nil { // fail at start, not at the first login
		return fmt.Errorf("OAuth state: %w", err)
	}
	return nil
}

func (o *OAuth) saveLocked() {
	if o.path == "" {
		return
	}
	if err := o.writeLocked(); err != nil && o.saveFailed != nil {
		o.saveFailed(err)
	}
}

func (o *OAuth) writeLocked() error {
	s := savedState{Version: 1, Clients: []*Client{}, Access: []savedGrant{}, Refresh: []savedGrant{}}
	for _, c := range o.clients {
		s.Clients = append(s.Clients, c)
	}
	for _, g := range o.access {
		s.Access = append(s.Access, savedGrant{g.hash, g.clientID, g.endpoint, g.expiresAt})
	}
	for _, g := range o.refresh {
		s.Refresh = append(s.Refresh, savedGrant{g.hash, g.clientID, g.endpoint, g.expiresAt})
	}
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	// CreateTemp makes the file readable by its owner only.
	f, err := os.CreateTemp(filepath.Dir(o.path), ".oauth-*")
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	err = errors.Join(err, f.Sync(), f.Close())
	if err == nil {
		err = os.Rename(f.Name(), o.path)
	}
	if err != nil {
		os.Remove(f.Name())
	}
	return err
}
