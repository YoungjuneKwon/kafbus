package route

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite" // database driver
)

// Ledger remembers what was handled. It is the only authority on that: neither
// the Kafka position nor an acknowledgement by the receiver is consulted, so a
// receiver that never acknowledges cannot cause a second delivery.
type Ledger struct{ db *sql.DB }

const ledgerSchema = `
CREATE TABLE IF NOT EXISTS runs(key TEXT PRIMARY KEY, status TEXT NOT NULL, at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS steps(key TEXT NOT NULL, path TEXT NOT NULL, status TEXT NOT NULL, result TEXT NOT NULL DEFAULT '', at INTEGER NOT NULL, PRIMARY KEY(key,path));
CREATE TABLE IF NOT EXISTS once(rule TEXT NOT NULL, value TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY(rule,value));
CREATE TABLE IF NOT EXISTS usage(name TEXT NOT NULL, run TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY(name,run));
CREATE TABLE IF NOT EXISTS titles(remote TEXT PRIMARY KEY, title TEXT NOT NULL, at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS scanned(path TEXT PRIMARY KEY, pos INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY, remote TEXT NOT NULL DEFAULT '', name TEXT NOT NULL DEFAULT '', named_at INTEGER NOT NULL DEFAULT 0, own INTEGER NOT NULL DEFAULT 0);
`

// Step states. A step that is "started" without an outcome was interrupted; it
// may have taken effect and is therefore never repeated.
const (
	stStarted = "started"
	stOK      = "ok"
	stFailed  = "failed"
	stUnknown = "unknown"
)

// OpenLedger opens or creates the ledger; ":memory:" is accepted.
func OpenLedger(path string) (*Ledger, error) {
	if path != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return nil, err
		}
		f.Close()
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	for _, q := range []string{"PRAGMA busy_timeout=5000", "PRAGMA journal_mode=WAL", "PRAGMA synchronous=FULL", ledgerSchema} {
		if _, err := db.Exec(q); err != nil {
			db.Close()
			return nil, err
		}
	}
	return &Ledger{db}, nil
}

// Close closes the ledger.
func (l *Ledger) Close() error { return l.db.Close() }

func (l *Ledger) runDone(key string) (bool, error) {
	var s string
	err := l.db.QueryRow("SELECT status FROM runs WHERE key=?", key).Scan(&s)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// finishRun marks a run as handled for good and drops its step details.
func (l *Ledger) finishRun(key, status string) error {
	tx, err := l.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT OR REPLACE INTO runs VALUES(?,?,?)", key, status, time.Now().Unix()); err != nil {
		return err
	}
	if _, err := tx.Exec("DELETE FROM steps WHERE key=?", key); err != nil {
		return err
	}
	return tx.Commit()
}

func (l *Ledger) step(key, path string) (status, result string, err error) {
	err = l.db.QueryRow("SELECT status,result FROM steps WHERE key=? AND path=?", key, path).Scan(&status, &result)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

func (l *Ledger) setStep(key, path, status, result string) error {
	_, err := l.db.Exec("INSERT OR REPLACE INTO steps VALUES(?,?,?,?,?)", key, path, status, result, time.Now().Unix())
	return err
}

func (l *Ledger) onceSeen(rule, value string) (bool, error) {
	var n int
	err := l.db.QueryRow("SELECT count(*) FROM once WHERE rule=? AND value=?", rule, value).Scan(&n)
	return n > 0, err
}

func (l *Ledger) setOnce(rule, value string) error {
	_, err := l.db.Exec("INSERT OR IGNORE INTO once VALUES(?,?,?)", rule, value, time.Now().Unix())
	return err
}

// delivered lists the sub-steps under a prefix that must not run again.
func (l *Ledger) delivered(key, prefix string) (map[string]bool, error) {
	rows, err := l.db.Query("SELECT path FROM steps WHERE key=? AND substr(path,1,?)=? AND status<>?", key, len(prefix), prefix, stFailed)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, err
		}
		out[p] = true
	}
	return out, rows.Err()
}

// allow counts a run against a limit. A run that is picked up again after a
// restart is counted once.
func (l *Ledger) allow(name, run string, max int, per time.Duration, count bool) (bool, error) {
	now := time.Now()
	if count {
		if _, err := l.db.Exec("DELETE FROM usage WHERE name=? AND at<=?", name, now.Add(-per).UnixMilli()); err != nil {
			return false, err
		}
	}
	var others, own int
	if err := l.db.QueryRow("SELECT count(*), coalesce(sum(run=?),0) FROM usage WHERE name=? AND at>?", run, name, now.Add(-per).UnixMilli()).Scan(&others, &own); err != nil {
		return false, err
	}
	if own > 0 || !count {
		return own > 0 || others < max, nil
	}
	if others >= max {
		return false, nil
	}
	_, err := l.db.Exec("INSERT INTO usage VALUES(?,?,?)", name, run, now.UnixMilli())
	return err == nil, err
}
