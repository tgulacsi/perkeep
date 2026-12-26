/*
Copyright 2026 The Perkeep Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"perkeep.org/pkg/sorted"
)

const (
	reindexMaxMutations = 1024
	reindexMaxBytes     = 4 << 20

	// reindexBulkSize is how many consecutive sets are written by one
	// multi-row SQLite statement when flushing buffered writes.
	reindexBulkSize = 64

	reindexGetSQL    = "SELECT v FROM rows WHERE k=?"
	reindexSetSQL    = "REPLACE INTO rows (k, v) VALUES (?, ?)"
	reindexDeleteSQL = "DELETE FROM rows WHERE k=?"
)

var reindexSetMultiSQL = func() string {
	var b strings.Builder
	b.WriteString("REPLACE INTO rows (k, v) VALUES ")
	for i := range reindexBulkSize {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString("(?, ?)")
	}
	return b.String()
}()

var (
	_ sorted.Reindexer      = (*keyValue)(nil)
	_ sorted.ReindexSession = (*reindexSession)(nil)
	_ sorted.BatchMutation  = (*reindexBatch)(nil)
	_ sorted.Iterator       = (*reindexIterator)(nil)
)

// BeginReindex reserves the store until Finish or Close. The initial wipe and
// incomplete-reindex marker are committed together, durably, before any bulk
// writes. The bulk writes are then committed without syncing them to disk
// (PRAGMA synchronous=OFF on the session's connection): until Finish
// removes the marker, the index is incomplete anyway, and an interrupted
// rebuild must start over, so there's no point waiting for each group of
// writes to reach the disk. Finish restores the setting and makes the
// rebuild durable before it removes the marker. (If the operating system
// crashes or loses power while syncing is off, SQLite may also leave the
// file corrupt, so a rebuild might then need it deleted rather than wiped.)
// The journal mode isn't changed.
func (kv *keyValue) BeginReindex() (sorted.ReindexSession, error) {
	kv.Gate.Start()
	conn, err := kv.db.Conn(context.Background())
	if err != nil {
		kv.Gate.Done()
		return nil, err
	}
	s := &reindexSession{
		owner:        kv,
		conn:         conn,
		maxMutations: reindexMaxMutations,
		maxBytes:     reindexMaxBytes,
	}
	s.cond = sync.NewCond(&s.mu)
	s.currentTx, err = conn.BeginTx(context.Background(), nil)
	if err == nil {
		err = clearRows(s.currentTx)
	}
	if err == nil {
		_, err = s.currentTx.Exec("REPLACE INTO meta (metakey, value) VALUES ('reindexing', '1')")
	}
	if err == nil {
		err = s.commitTx()
	}
	if err == nil {
		err = s.conn.QueryRowContext(context.Background(), "PRAGMA synchronous").Scan(&s.origSynchronous)
	}
	if err == nil {
		_, err = s.conn.ExecContext(context.Background(), "PRAGMA synchronous=OFF")
		s.syncOff = err == nil
	}
	if err != nil {
		s.failLocked(err)
		s.Finish(false)
		return nil, fmt.Errorf("sqlite: beginning reindex: %w", err)
	}
	return s, nil
}

// reindexSession deliberately does not embed keyValue: all reads and writes
// must use the current transaction without trying to acquire the parent's gate.
// In particular, it does not implement sorted.TransactionalReader.
type reindexSession struct {
	mu    sync.Mutex
	cond  *sync.Cond
	owner *keyValue
	conn  *sql.Conn

	// The SQL fields below are owned by the writer: the single goroutine that
	// has writing set. Readers and Finish wait for writing to clear, so they
	// can use the connection in turn.
	currentTx                                  *sql.Tx
	getStmt, setStmt, deleteStmt, multiSetStmt *sql.Stmt // closed by currentTx
	bulkArgs                                   []any

	// Group state, guarded by mu, for writes already applied to currentTx.
	mutations, bytes int
	// pending holds complete logical batches not yet applied to SQLite.
	pending          []pendingBatch
	pendingMutations int
	pendingBytes     int
	writing          bool
	finishing        bool

	maxMutations, maxBytes int

	// origSynchronous is the connection's synchronous setting before
	// BeginReindex turned syncing off (syncOff), to restore in Finish.
	origSynchronous int
	syncOff         bool

	err             error // first SQL error, even if the caller ignores it
	done            bool
	finishedSuccess bool
	finishErr       error
}

type pendingBatch struct {
	mutations []reindexMutation
	bytes     int
}

type writerSnapshot struct {
	mutations, bytes       int
	maxMutations, maxBytes int
	batches                []pendingBatch
}

func (s *reindexSession) activeLocked() error {
	if s.err != nil {
		return s.err
	}
	if s.done {
		return sql.ErrTxDone
	}
	return nil
}

func (s *reindexSession) failLocked(err error) error {
	if err != nil && s.err == nil {
		s.err = err
	}
	return s.err
}

// ensureTxLocked starts the session's transaction if needed. It must be
// called by the writer or while holding mu with no writer active.
func (s *reindexSession) ensureTxLocked() error {
	if err := s.activeLocked(); err != nil {
		return err
	}
	if s.currentTx != nil {
		return nil
	}
	tx, err := s.conn.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	s.currentTx = tx
	for _, q := range []struct {
		dst **sql.Stmt
		sql string
	}{
		{&s.getStmt, reindexGetSQL},
		{&s.setStmt, reindexSetSQL},
		{&s.deleteStmt, reindexDeleteSQL},
	} {
		stmt, err := tx.Prepare(q.sql)
		if err != nil {
			return err
		}
		*q.dst = stmt
	}
	return nil
}

// discardSQLiteConn is necessary after a failed COMMIT: database/sql marks the
// Tx done even when SQLite's native transaction is still active. A Rollback on
// that Tx can no longer abort it, and returning the connection to the pool would
// allow unrelated work to run inside the failed transaction.
func discardSQLiteConn(conn *sql.Conn) {
	conn.Raw(func(any) error { return driver.ErrBadConn })
	conn.Close()
}

func (s *reindexSession) clearTxLocked() {
	s.currentTx = nil
	s.getStmt, s.setStmt, s.deleteStmt, s.multiSetStmt = nil, nil, nil, nil
}

func (s *reindexSession) commitTx() error {
	tx := s.currentTx
	if tx == nil {
		return nil
	}
	err := tx.Commit()
	s.clearTxLocked()
	if err != nil {
		tx.Rollback() // best effort; Commit normally already marked the Tx done
		discardSQLiteConn(s.conn)
		s.conn = nil
		return err
	}
	return nil
}

func (s *reindexSession) rollbackLocked() {
	if s.currentTx != nil {
		err := s.currentTx.Rollback()
		s.clearTxLocked()
		if err != nil {
			s.failLocked(err)
			discardSQLiteConn(s.conn)
			s.conn = nil
		}
	}
	s.mutations, s.bytes = 0, 0
	clear(s.pending)
	s.pending = nil
	s.pendingMutations = 0
	s.pendingBytes = 0
	clear(s.bulkArgs)
	s.bulkArgs = s.bulkArgs[:0]
}

// takeWriterLocked takes the writer role and removes the pending batches from
// the queue. The caller must hold mu.
func (s *reindexSession) takeWriterLocked() writerSnapshot {
	s.writing = true
	snap := writerSnapshot{
		mutations:    s.mutations,
		bytes:        s.bytes,
		maxMutations: s.maxMutations,
		maxBytes:     s.maxBytes,
		batches:      s.pending,
	}
	s.pending = nil
	s.pendingMutations = 0
	s.pendingBytes = 0
	return snap
}

// updateWriterLocked stores the writer's group state and records any error.
// The caller must hold mu.
func (s *reindexSession) updateWriterLocked(snap *writerSnapshot, err error) {
	s.mutations = snap.mutations
	s.bytes = snap.bytes
	if err != nil {
		s.failLocked(err)
		clear(s.pending)
		s.pending = nil
		s.pendingMutations = 0
		s.pendingBytes = 0
		clear(s.bulkArgs)
		s.bulkArgs = s.bulkArgs[:0]
	}
}

// finishWriterLocked releases the writer role and wakes anyone waiting for it.
// The caller must hold mu.
func (s *reindexSession) finishWriterLocked(snap *writerSnapshot, err error) {
	s.updateWriterLocked(snap, err)
	s.writing = false
	s.cond.Broadcast()
}

func (s *reindexSession) Get(key string) (string, error) {
	s.mu.Lock()
	for s.writing {
		s.cond.Wait()
	}
	if err := s.activeLocked(); err != nil {
		s.mu.Unlock()
		return "", err
	}
	if s.finishing {
		s.mu.Unlock()
		return "", sql.ErrTxDone
	}
	snap := s.takeWriterLocked()
	s.mu.Unlock()

	var value string
	var retErr error
	writeErr := s.writeSnapshot(&snap)
	if writeErr == nil {
		writeErr = s.ensureTxLocked()
	}
	if writeErr == nil {
		err := s.getStmt.QueryRow(key).Scan(&value)
		if errors.Is(err, sql.ErrNoRows) {
			retErr = sorted.ErrNotFound
		} else if err != nil {
			writeErr = err
		}
	}

	s.mu.Lock()
	s.finishWriterLocked(&snap, writeErr)
	s.mu.Unlock()
	if writeErr != nil {
		return "", writeErr
	}
	return value, retErr
}

func (s *reindexSession) Set(key, value string) error {
	s.mu.Lock()
	if err := s.activeLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.finishing {
		s.mu.Unlock()
		return sql.ErrTxDone
	}
	// Match sqlkv's behavior: oversize plain and batched sets are skipped.
	oversize := sorted.CheckSizes(key, value) != nil
	s.mu.Unlock()
	if oversize {
		return nil
	}
	return s.enqueueBatch([]reindexMutation{{key: key, value: value}}, len(key)+len(value))
}

func (s *reindexSession) Delete(key string) error {
	return s.enqueueBatch([]reindexMutation{{key: key, delete: true}}, len(key))
}

type reindexMutation struct {
	key, value string
	delete     bool
}

// enqueueBatch queues a complete logical batch. Writes under the group budget
// return without waiting for SQLite, so other workers keep preparing blobs
// while one writer flushes and commits a group. A batch that reaches the group
// budget waits until its group has been written and committed.
func (s *reindexSession) enqueueBatch(mutations []reindexMutation, bytes int) error {
	s.mu.Lock()
	if err := s.activeLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.finishing {
		s.mu.Unlock()
		return sql.ErrTxDone
	}
	if len(mutations) == 0 {
		s.mu.Unlock()
		return nil
	}
	for {
		if err := s.activeLocked(); err != nil {
			s.mu.Unlock()
			return err
		}
		if s.finishing {
			s.mu.Unlock()
			return sql.ErrTxDone
		}
		if s.writing &&
			(s.pendingMutations+len(mutations) > 4*s.maxMutations ||
				s.pendingBytes+bytes > 4*s.maxBytes) {
			s.cond.Wait()
			continue
		}
		s.pending = append(s.pending, pendingBatch{mutations: mutations, bytes: bytes})
		s.pendingMutations += len(mutations)
		s.pendingBytes += bytes
		if s.writing ||
			(s.mutations+s.pendingMutations < s.maxMutations &&
				s.bytes+s.pendingBytes < s.maxBytes) {
			s.mu.Unlock()
			return nil
		}
		snap := s.takeWriterLocked()
		for {
			s.mu.Unlock()
			err := s.writeSnapshot(&snap)
			s.mu.Lock()
			s.updateWriterLocked(&snap, err)
			if err != nil {
				s.writing = false
				s.cond.Broadcast()
				s.mu.Unlock()
				return err
			}
			if s.pendingMutations == 0 ||
				(s.mutations+s.pendingMutations < s.maxMutations &&
					s.bytes+s.pendingBytes < s.maxBytes) ||
				s.finishing || s.err != nil {
				break
			}
			snap = s.takeWriterLocked()
		}
		s.writing = false
		s.cond.Broadcast()
		s.mu.Unlock()
		return nil
	}
}

// writeSnapshot applies the snapshot's complete logical batches, committing
// only between batches and never within one, and writes any remaining group
// to the current transaction. It runs only in the writer role.
func (s *reindexSession) writeSnapshot(snap *writerSnapshot) error {
	var pending []reindexMutation
	var pendingBytes int
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := s.flushMutations(pending); err != nil {
			return err
		}
		snap.mutations += len(pending)
		snap.bytes += pendingBytes
		clear(pending)
		pending = pending[:0]
		pendingBytes = 0
		return nil
	}
	for _, b := range snap.batches {
		total := snap.mutations + len(pending)
		totalBytes := snap.bytes + pendingBytes
		if total != 0 &&
			(total+len(b.mutations) > snap.maxMutations || totalBytes+b.bytes > snap.maxBytes) {
			if err := flush(); err != nil {
				return err
			}
			if err := s.commitTx(); err != nil {
				return err
			}
			snap.mutations, snap.bytes = 0, 0
		}
		pending = append(pending, b.mutations...)
		pendingBytes += b.bytes
		total = snap.mutations + len(pending)
		totalBytes = snap.bytes + pendingBytes
		if total >= snap.maxMutations || totalBytes >= snap.maxBytes {
			if err := flush(); err != nil {
				return err
			}
			if err := s.commitTx(); err != nil {
				return err
			}
			snap.mutations, snap.bytes = 0, 0
		}
	}
	return flush()
}

// flushMutations writes mutations to the current transaction. Consecutive
// sets are combined into multi-row statements so fewer SQLite executions are
// needed per group. It runs only in the writer role.
func (s *reindexSession) flushMutations(mutations []reindexMutation) error {
	if len(mutations) == 0 {
		return nil
	}
	if err := s.ensureTxLocked(); err != nil {
		return err
	}
	drop := func(err error) error {
		clear(s.bulkArgs)
		s.bulkArgs = s.bulkArgs[:0]
		return err
	}
	for i := 0; i < len(mutations); {
		if mutations[i].delete {
			if _, err := s.deleteStmt.Exec(mutations[i].key); err != nil {
				return drop(err)
			}
			i++
			continue
		}
		j := i
		for j < len(mutations) && !mutations[j].delete && j-i < reindexBulkSize {
			j++
		}
		if j-i == reindexBulkSize {
			if s.multiSetStmt == nil {
				stmt, err := s.currentTx.Prepare(reindexSetMultiSQL)
				if err != nil {
					return drop(err)
				}
				s.multiSetStmt = stmt
			}
			s.bulkArgs = s.bulkArgs[:0]
			for k := i; k < j; k++ {
				s.bulkArgs = append(s.bulkArgs, mutations[k].key, mutations[k].value)
			}
			_, err := s.multiSetStmt.Exec(s.bulkArgs...)
			clear(s.bulkArgs)
			s.bulkArgs = s.bulkArgs[:0]
			if err != nil {
				return drop(err)
			}
		} else {
			for k := i; k < j; k++ {
				if _, err := s.setStmt.Exec(mutations[k].key, mutations[k].value); err != nil {
					return drop(err)
				}
			}
		}
		i = j
	}
	return nil
}

// reindexBatch is an in-memory logical batch. Its state is protected by its
// own mutex so workers can build batches without the session's lock.
type reindexBatch struct {
	owner     *reindexSession
	mu        sync.Mutex
	mutations []reindexMutation
	bytes     int
	err       error
	done      bool
}

func (s *reindexSession) BeginBatch() sorted.BatchMutation {
	// The session's state is checked when the batch is committed. Batching
	// itself only needs the batch's own lock.
	return &reindexBatch{owner: s}
}

func (b *reindexBatch) activeLocked() bool {
	if b.done {
		b.err = sql.ErrTxDone
	}
	return b.err == nil
}

func (b *reindexBatch) Set(key, value string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.activeLocked() || sorted.CheckSizes(key, value) != nil {
		return
	}
	b.mutations = append(b.mutations, reindexMutation{key: key, value: value})
	b.bytes += len(key) + len(value)
}

func (b *reindexBatch) Delete(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.activeLocked() {
		return
	}
	b.mutations = append(b.mutations, reindexMutation{key: key, delete: true})
	b.bytes += len(key)
}

func (s *reindexSession) CommitBatch(batch sorted.BatchMutation) error {
	b, ok := batch.(*reindexBatch)
	if !ok || b == nil || b.owner != s {
		return fmt.Errorf("BatchMutation %T does not belong to this reindex session", batch)
	}
	b.mu.Lock()
	if b.done {
		b.mu.Unlock()
		return sql.ErrTxDone
	}
	b.done = true
	mutations, bytes, batchErr := b.mutations, b.bytes, b.err
	b.mutations = nil
	b.mu.Unlock()
	if err := s.enqueueBatch(mutations, bytes); err != nil {
		return err
	}
	return batchErr
}

// Find copies its complete result set while in the writer role and closes the
// SQL cursor before returning. Its memory usage is proportional to the result
// set (not bounded by the write-group budgets). This allows nested and
// overlapping iterators, and transaction rollover with an iterator open,
// without holding the session mutex.
func (s *reindexSession) Find(start, end string) sorted.Iterator {
	s.mu.Lock()
	for s.writing {
		s.cond.Wait()
	}
	if err := s.activeLocked(); err != nil {
		s.mu.Unlock()
		return &reindexIterator{err: err}
	}
	if s.finishing {
		s.mu.Unlock()
		return &reindexIterator{err: sql.ErrTxDone}
	}
	snap := s.takeWriterLocked()
	s.mu.Unlock()

	var result []reindexRow
	writeErr := s.writeSnapshot(&snap)
	if writeErr == nil {
		writeErr = s.ensureTxLocked()
	}
	if writeErr == nil {
		var rows *sql.Rows
		var err error
		if end == "" {
			rows, err = s.currentTx.Query("SELECT k, v FROM rows WHERE k >= ? ORDER BY k", start)
		} else {
			rows, err = s.currentTx.Query("SELECT k, v FROM rows WHERE k >= ? AND k < ? ORDER BY k", start, end)
		}
		if err != nil {
			writeErr = err
		} else {
			for rows.Next() {
				var r reindexRow
				if err = rows.Scan(&r.key, &r.value); err != nil {
					break
				}
				result = append(result, r) // Scan into strings copies driver-owned data
			}
			if err == nil {
				err = rows.Err()
			}
			if closeErr := rows.Close(); err == nil {
				err = closeErr
			}
			if err != nil {
				writeErr = err
			}
		}
	}

	s.mu.Lock()
	s.finishWriterLocked(&snap, writeErr)
	s.mu.Unlock()
	if writeErr != nil {
		return &reindexIterator{err: writeErr}
	}
	return &reindexIterator{rows: result, pos: -1}
}

// Finish is idempotent; the first call determines the outcome. An aborted
// session cannot subsequently be promoted to success. Failed or aborted
// sessions leave the durable marker and require a fresh rebuild.
func (s *reindexSession) Finish(success bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		if success && !s.finishedSuccess && s.finishErr == nil {
			return sql.ErrTxDone
		}
		return s.finishErr
	}
	s.finishing = true
	s.cond.Broadcast()
	for s.writing {
		s.cond.Wait()
	}
	if s.done {
		if success && !s.finishedSuccess && s.finishErr == nil {
			return sql.ErrTxDone
		}
		return s.finishErr
	}
	if success && s.err == nil && len(s.pending) > 0 {
		snap := s.takeWriterLocked()
		err := s.writeSnapshot(&snap)
		s.finishWriterLocked(&snap, err)
	}
	if success && s.err == nil && s.currentTx != nil {
		if err := s.commitTx(); err != nil {
			s.failLocked(err)
		}
	}
	s.rollbackLocked()
	if success && s.err == nil && s.conn != nil {
		s.vacuumLocked()
	}
	// Restore syncing (also on failure, as the connection goes back to
	// the pool), and make everything written so far durable before
	// removing the marker. Checkpoints while syncing was off may have
	// copied WAL pages into the database file without syncing it, and
	// then reused the WAL, so a synced commit alone isn't enough: a
	// full checkpoint syncs the WAL and then the database file.
	s.restoreSynchronousLocked()
	if success && s.err == nil && s.conn != nil {
		var busy, walFrames, checkpointed int
		err := s.conn.QueryRowContext(context.Background(), "PRAGMA wal_checkpoint(FULL)").Scan(&busy, &walFrames, &checkpointed)
		if err == nil && busy != 0 {
			err = errors.New("checkpoint couldn't complete")
		}
		if err != nil {
			s.failLocked(fmt.Errorf("making rebuilt index durable: %w", err))
		}
	}
	if success && s.err == nil && s.conn != nil {
		// Even an empty reindex needs a final transaction to remove the marker.
		if err := s.ensureTxLocked(); err != nil {
			s.failLocked(err)
		} else {
			_, err := s.currentTx.Exec("DELETE FROM meta WHERE metakey='reindexing'")
			if err != nil {
				s.failLocked(err)
			} else if err := s.commitTx(); err != nil {
				s.failLocked(err)
			}
		}
		s.rollbackLocked()
	}
	if success && s.err == nil && s.conn != nil {
		// VACUUM wrote the whole database to the WAL; don't leave it
		// that big.
		if _, err := s.conn.ExecContext(context.Background(), "PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			log.Printf("sqlite: checkpointing %s after reindex: %v", s.owner.file, err)
		}
	}
	if s.conn != nil {
		s.failLocked(s.conn.Close())
		s.conn = nil
	}
	s.done = true
	s.finishedSuccess = success && s.err == nil
	s.finishErr = s.err
	s.owner.Gate.Done()
	s.cond.Broadcast()
	return s.finishErr
}

// vacuumLocked rewrites the database in key order after a successful
// rebuild. A rebuild inserts keys in blob order, not key order, which
// scatters the pages of key ranges across the file; once the file is no
// longer cached, scanning them (as loading the corpus does) then costs a
// random read per page. The rebuild is already committed and complete, so
// a failure (such as running out of disk space for the copy VACUUM makes)
// is only logged.
func (s *reindexSession) vacuumLocked() {
	ctx := context.Background()
	t0 := time.Now()
	if _, err := s.conn.ExecContext(ctx, "VACUUM"); err != nil {
		log.Printf("sqlite: VACUUM of rebuilt %s failed; the index is complete, but scanning it may be slower: %v", s.owner.file, err)
		return
	}
	log.Printf("sqlite: compacted rebuilt %s in %v", s.owner.file, time.Since(t0).Round(time.Millisecond))
}

// restoreSynchronousLocked restores the connection's synchronous setting,
// if BeginReindex turned it off. If it can't, the connection is discarded,
// so it isn't reused without syncing.
func (s *reindexSession) restoreSynchronousLocked() {
	if !s.syncOff || s.conn == nil {
		return
	}
	s.syncOff = false
	if _, err := s.conn.ExecContext(context.Background(), fmt.Sprintf("PRAGMA synchronous=%d", s.origSynchronous)); err != nil {
		s.failLocked(fmt.Errorf("restoring synchronous setting: %w", err))
		discardSQLiteConn(s.conn)
		s.conn = nil
	}
}

// Close aborts only this session, not the parent database.
func (s *reindexSession) Close() error { return s.Finish(false) }

type reindexRow struct{ key, value string }

type reindexIterator struct {
	rows   []reindexRow
	pos    int
	err    error
	closed bool
}

func (it *reindexIterator) Next() bool {
	if it.closed || it.err != nil || it.pos+1 >= len(it.rows) {
		return false
	}
	it.pos++
	return true
}

func (it *reindexIterator) Key() string        { return it.rows[it.pos].key }
func (it *reindexIterator) Value() string      { return it.rows[it.pos].value }
func (it *reindexIterator) KeyBytes() []byte   { return []byte(it.Key()) }
func (it *reindexIterator) ValueBytes() []byte { return []byte(it.Value()) }
func (it *reindexIterator) Close() error {
	it.closed = true
	it.rows = nil
	return it.err
}
