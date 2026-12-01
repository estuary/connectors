package main

import (
	"bytes"
	"container/heap"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/estuary/connectors/sqlcapture"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

// Rows per CD table query. A cdTableReader fetches its next batch only when
// the last one is used up, so a poll holds at most this many rows per table
// it reads, however large the backlog.
const replicationBatchSize = 1000

// If ASN Capture stops, or stops capturing the watermarks table, a watermark
// never reaches its CD table and StreamToFence would poll until cancelled.
// After this long, fail with an error that names asncap. watermarkExpired
// says how polls still draining a backlog are treated.
const watermarkPublishTimeout = 5 * time.Minute

// pollChanges calls PeriodicChecks on every poll (1s by default); once a
// check fails, every later poll fails before the cursor moves. Each check
// runs two queries per active table, so run them at most this often. A
// registration that goes bad can go unnoticed for up to this long.
const registrationCheckInterval = time.Minute

// With this many tables or more, one EXISTS probe per chunk of CD tables finds
// the tables with changes in the poll's range, and only those are read.
const (
	probeMinTables = 4
	probeChunkSize = 100
)

func (db *db2Database) ReplicationStream(ctx context.Context, startCursor json.RawMessage) (sqlcapture.ReplicationStream, error) {
	var cursor string
	if len(startCursor) > 0 {
		if err := json.Unmarshal(startCursor, &cursor); err != nil {
			return nil, fmt.Errorf("invalid replication cursor: %w", err)
		}
	}
	var fromSeq []byte
	var err error
	if cursor == "" {
		fromSeq, err = db.readFrontier(ctx)
	} else {
		fromSeq, err = hex.DecodeString(cursor)
	}
	if err != nil {
		return nil, fmt.Errorf("error establishing replication cursor: %w", err)
	}
	db.activeTables = make(map[sqlcapture.StreamID]*tableReplicationInfo)
	db.replication = &db2ReplicationStream{
		db: db, fromSeq: fromSeq, tables: db.activeTables,
		batchSize: replicationBatchSize, watermarkTimeout: watermarkPublishTimeout,
		frontier: bytes.Clone(fromSeq), frontierChanged: db.now(),
	}
	return db.replication, nil
}

// db2ReplicationStream reads SQL Replication CD (change-data) tables, which
// ASN Capture fills with committed changes. IBMSNAP_COMMITSEQ identifies a
// transaction and IBMSNAP_INTENTSEQ orders the rows inside it. The global
// SYNCHPOINT in IBMSNAP_REGISTER is the frontier: every CD table has been
// published up to it, so a poll never reads past it.
//
// One poll (pollChanges), in order:
//  1. PeriodicChecks re-checks registrations, at most once a minute.
//  2. readFrontier reads the SYNCHPOINT; stop if it is not past fromSeq.
//  3. With probeMinTables or more tables, tablesWithChanges drops CD
//     tables that have no rows in (fromSeq, frontier].
//  4. mergeChanges reads each CD table in batches (cdTableReader.fetch)
//     and merges rows in (COMMITSEQ, INTENTSEQ) order with changeHeap.
//  5. As each row comes out, updatePairer builds updates. On tables
//     registered with UPDATE AS DELETE INSERT, a delete and the insert with
//     the next INTENTSEQ in the same transaction become one update; a U row
//     uses its before-image columns. Either becomes a delete and an insert
//     if the key changed. emitCommit ends each transaction and moves fromSeq.
//  6. A last emitCommit at the frontier moves fromSeq up to it, even when
//     nothing committed at the frontier itself.
type db2ReplicationStream struct {
	db *db2Database
	// Saved position: polls read CD rows with a later COMMITSEQ, up to the
	// frontier. Starts at the current SYNCHPOINT when there is no saved
	// cursor, and may hold a SYNCHPOINT that no CD row has. sqlcapture keeps
	// each committed value as its cursor, so a restart resumes from the last
	// one it checkpointed, which can be older.
	fromSeq []byte
	tables  map[sqlcapture.StreamID]*tableReplicationInfo
	// Rows per CD table query (replicationBatchSize). A field so tests can
	// shrink it to force several batches per table.
	batchSize int
	// Deadline for a pending watermark to show up, and for an idle frontier
	// while one is pending; see watermarkExpired.
	watermarkTimeout time.Duration
	// Last global SYNCHPOINT read from IBMSNAP_REGISTER (a copy of fromSeq
	// until the first poll). Polls read CD rows only up to it. Kept between
	// polls to see when it moves, which sets frontierChanged.
	frontier []byte
	// When the frontier last moved (or the stream started) and when the
	// pending watermark was written. watermarkExpired uses both to fail a
	// fence whose watermark does not show up in time; diagnostics report
	// both ages.
	frontierChanged  time.Time
	watermarkWritten time.Time
	mu               sync.Mutex // Protect progress snapshots read by concurrent diagnostics.
}

var _ sqlcapture.ReplicationStream = (*db2ReplicationStream)(nil)

type tableReplicationInfo struct {
	StreamID       sqlcapture.StreamID
	Discovery      *sqlcapture.DiscoveryInfo
	Registration   *captureRegistration
	KeyColumns     []string
	CDColumns      []string
	CatalogColumns []string
	CDProjection   string
	OmittedColumns []string
	LOBColumns     []db2LOBColumn
}

func (rs *db2ReplicationStream) ActivateTable(ctx context.Context, streamID sqlcapture.StreamID, keyColumns []string, info *sqlcapture.DiscoveryInfo, metadata json.RawMessage) error {
	if info == nil {
		return fmt.Errorf("table %s is missing from discovery", streamID)
	}
	var table, err = rs.db.inspectTable(ctx, info, keyColumns)
	if err != nil {
		return err
	}
	if len(table.OmittedColumns) > 0 && rs.tables[streamID] == nil {
		log.WithFields(log.Fields{"table": streamID, "columns": table.OmittedColumns}).Warn("source columns missing from CD table or stored as LOB/XML change flags will be omitted from replicated changes")
	}

	rs.tables[streamID] = table
	return nil
}

func (rs *db2ReplicationStream) StartReplication(ctx context.Context, discovery map[sqlcapture.StreamID]*sqlcapture.DiscoveryInfo) error {
	var streamID = rs.db.WatermarksTable()
	var info = discovery[streamID]
	if info == nil {
		return fmt.Errorf("watermarks table %s is missing from discovery", streamID)
	}
	return rs.ActivateTable(ctx, streamID, info.PrimaryKey, info, nil)
}

// StreamToFence polls synchronously so newly activated tables start at the
// last delivered cursor, after all rows through the preceding fence were emitted.
func (rs *db2ReplicationStream) StreamToFence(ctx context.Context, fenceAfter time.Duration, callback func(sqlcapture.DatabaseEvent) error) (err error) {
	defer func() {
		if err != nil && ctx.Err() != nil {
			err = ctx.Err()
		}
	}()
	var poll = time.NewTicker(rs.db.ReplicationPollingInterval())
	defer poll.Stop()

	// Keep emitting changes until fenceAfter passes. sqlcapture asks for this
	// wait so streaming on an idle database does not busy-loop.
	if fenceAfter > 0 {
		var deadline = time.NewTimer(fenceAfter)
		defer deadline.Stop()
	timed:
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-deadline.C:
				break timed
			case <-poll.C:
				if err := rs.pollChanges(ctx, callback); err != nil {
					return err
				}
			}
		}
	}

	// Write a watermark and poll until its transaction commits. Changes come
	// out in COMMITSEQ order, so by then every change committed before the
	// watermark write has been emitted.
	var watermark = uuid.NewString()
	if err := rs.db.WriteWatermark(ctx, watermark); err != nil {
		return err
	}
	rs.mu.Lock()
	rs.watermarkWritten = rs.db.now()
	rs.mu.Unlock()
	var observed, committed bool
	var handleEvent = func(event sqlcapture.DatabaseEvent) error {
		if change, ok := event.(*sqlcapture.OldChangeEvent); ok &&
			change.StreamID() == rs.db.WatermarksTable() && change.Operation != sqlcapture.DeleteOp &&
			change.After["SLOT"] == rs.db.name && change.After["WATERMARK"] == watermark {
			observed = true
		}
		if err := callback(event); err != nil {
			return err
		}
		if _, ok := event.(sqlcapture.CommitEvent); ok && observed {
			committed = true
		}
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
			var started = rs.db.now()
			// watermarkExpired can fail sooner after a poll that left fromSeq
			// where it was.
			var seqBeforePoll = rs.fromSeq
			if err := rs.pollChanges(ctx, handleEvent); err != nil {
				return err
			}
			if committed {
				return nil
			}
			if rs.watermarkExpired(started, bytes.Equal(seqBeforePoll, rs.fromSeq)) {
				return rs.watermarkError(ctx)
			}
		}
	}
}

// A poll begun after the publication deadline must see the watermark. Let an
// earlier poll finish draining its backlog; fail sooner only if it made no
// progress and the frontier has been idle for the entire timeout.
func (rs *db2ReplicationStream) watermarkExpired(pollStarted time.Time, idle bool) bool {
	var idleSince = rs.frontierChanged
	if idleSince.Before(rs.watermarkWritten) {
		idleSince = rs.watermarkWritten
	}
	return pollStarted.Sub(rs.watermarkWritten) >= rs.watermarkTimeout ||
		(idle && rs.db.now().Sub(idleSince) >= rs.watermarkTimeout)
}

// Acknowledgements do not prune CD tables; their retention is managed by ASN Capture.
func (rs *db2ReplicationStream) Acknowledge(ctx context.Context, cursor json.RawMessage) error {
	return nil
}

func (rs *db2ReplicationStream) Close(ctx context.Context) error { return nil }

func (db *db2Database) readFrontier(ctx context.Context) ([]byte, error) {
	var frontier []byte
	var register = quoteTableName(db.config.Advanced.CaptureSchema, "IBMSNAP_REGISTER")
	if err := db.conn.QueryRowContext(ctx, "SELECT SYNCHPOINT FROM "+register+" WHERE GLOBAL_RECORD = 'Y'").Scan(&frontier); err != nil {
		return nil, fmt.Errorf("error reading global SQL Replication SYNCHPOINT from %s: %w", register, err)
	}
	return frontier, nil
}

// emitCommit hands seq to sqlcapture, which keeps it as the checkpoint
// cursor. fromSeq moves only after that succeeds, so it never gets ahead of
// the cursor sqlcapture holds.
func (rs *db2ReplicationStream) emitCommit(seq []byte, callback func(sqlcapture.DatabaseEvent) error) error {
	if err := callback(&db2CommitEvent{CommitSeq: seq}); err != nil {
		return err
	}
	rs.mu.Lock()
	rs.fromSeq = bytes.Clone(seq)
	rs.mu.Unlock()
	return nil
}

func (rs *db2ReplicationStream) pollChanges(ctx context.Context, callback func(sqlcapture.DatabaseEvent) error) error {
	if err := rs.db.PeriodicChecks(ctx); err != nil {
		return err
	}
	var frontier, err = rs.db.readFrontier(ctx)
	if err != nil {
		return err
	}
	if !bytes.Equal(frontier, rs.frontier) {
		rs.mu.Lock()
		rs.frontier, rs.frontierChanged = bytes.Clone(frontier), rs.db.now()
		rs.mu.Unlock()
	}
	if bytes.Compare(frontier, rs.fromSeq) <= 0 {
		return nil
	}

	var commit []byte
	var pair = updatePairer{stream: rs}
	var emit = func(row *db2ChangeRow) error {
		var events, err = pair.pairUpdates(row)
		if err != nil {
			return err
		}
		for _, event := range events {
			if err := callback(event); err != nil {
				return err
			}
		}
		return nil
	}
	if err := rs.mergeChanges(ctx, frontier, func(row *db2ChangeRow) error {
		if commit != nil && !bytes.Equal(commit, row.CommitSeq) {
			if err := emit(nil); err != nil {
				return err
			}
			if err := rs.emitCommit(commit, callback); err != nil {
				return err
			}
		}
		commit = row.CommitSeq
		return emit(row)
	}); err != nil {
		return err
	}
	if err := emit(nil); err != nil {
		return err
	}
	if commit != nil {
		if err := rs.emitCommit(commit, callback); err != nil {
			return err
		}
	}
	// This poll read every CD row up to the frontier, so move the saved
	// position there even when no transaction committed at it. Otherwise the
	// next poll would query the empty range above the last commit again, and
	// a restart would resume below the frontier.
	if !bytes.Equal(commit, frontier) {
		return rs.emitCommit(frontier, callback)
	}
	return nil
}

func (rs *db2ReplicationStream) mergeChanges(ctx context.Context, frontier []byte, emit func(*db2ChangeRow) error) error {
	var tables = sortedTables(rs.tables)
	if len(tables) >= probeMinTables {
		var err error
		if tables, err = rs.tablesWithChanges(ctx, tables, frontier); err != nil {
			return err
		}
	}
	var queue changeHeap
	for _, table := range tables {
		var reader = &cdTableReader{stream: rs, table: table, fromSeq: bytes.Clone(rs.fromSeq), toSeq: frontier}
		if err := reader.advance(ctx); err != nil {
			return err
		}
		if reader.row != nil {
			heap.Push(&queue, reader)
		}
	}
	for queue.Len() > 0 {
		var reader = heap.Pop(&queue).(*cdTableReader)
		if err := emit(reader.row); err != nil {
			return err
		}
		if err := reader.advance(ctx); err != nil {
			return err
		}
		if reader.row != nil {
			heap.Push(&queue, reader)
		}
	}
	return nil
}

// tablesWithChanges returns the tables whose CD table has a row committed in
// (fromSeq, frontier]. It reads the CD tables themselves, so it never depends
// on when ASN Capture updates IBMSNAP_REGISTER.
func (rs *db2ReplicationStream) tablesWithChanges(ctx context.Context, tables []*tableReplicationInfo, frontier []byte) ([]*tableReplicationInfo, error) {
	var changed []*tableReplicationInfo
	for chunk := range slices.Chunk(tables, probeChunkSize) {
		var parts []string
		var args []any
		for i, table := range chunk {
			parts = append(parts, fmt.Sprintf("SELECT %d AS K FROM SYSIBM.SYSDUMMY1 WHERE EXISTS (SELECT 1 FROM %s WHERE IBMSNAP_COMMITSEQ > ? AND IBMSNAP_COMMITSEQ <= ?)",
				i, quoteTableName(table.Registration.CDSchema, table.Registration.CDTable)))
			args = append(args, rs.fromSeq, frontier)
		}
		var rows, err = rs.db.conn.QueryContext(ctx, strings.Join(parts, " UNION ALL "), args...)
		if err != nil {
			return nil, fmt.Errorf("error probing CD tables for changes: %w", err)
		}
		var found = make([]bool, len(chunk))
		for rows.Next() {
			var index int
			if err := rows.Scan(&index); err != nil {
				rows.Close()
				return nil, err
			}
			if index < 0 || index >= len(chunk) {
				rows.Close()
				return nil, fmt.Errorf("CD table probe returned unexpected index %d", index)
			}
			found[index] = true
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
		for i, table := range chunk {
			if found[i] {
				changed = append(changed, table)
			}
		}
	}
	return changed, nil
}

type cdTableReader struct {
	stream         *db2ReplicationStream
	table          *tableReplicationInfo
	fromSeq, toSeq []byte
	commit, intent []byte
	batch          []*db2ChangeRow
	row            *db2ChangeRow
	done           bool
}

func (c *cdTableReader) advance(ctx context.Context) error {
	if len(c.batch) == 0 && !c.done {
		if err := c.fetch(ctx); err != nil {
			return err
		}
	}
	c.row = nil
	if len(c.batch) > 0 {
		c.row, c.batch = c.batch[0], c.batch[1:]
	}
	return nil
}

func (c *cdTableReader) fetch(ctx context.Context) error {
	var registration = c.table.Registration
	var query = "SELECT " + c.table.CDProjection + " FROM " + quoteTableName(registration.CDSchema, registration.CDTable)
	var args []any
	if c.commit != nil {
		query += " WHERE IBMSNAP_COMMITSEQ >= ? AND IBMSNAP_COMMITSEQ <= ? AND (IBMSNAP_COMMITSEQ > ? OR IBMSNAP_INTENTSEQ > ?)"
		args = []any{c.commit, c.toSeq, c.commit, c.intent}
	} else {
		query += " WHERE IBMSNAP_COMMITSEQ > ? AND IBMSNAP_COMMITSEQ <= ?"
		args = []any{c.fromSeq, c.toSeq}
	}
	query += fmt.Sprintf(" ORDER BY IBMSNAP_COMMITSEQ, IBMSNAP_INTENTSEQ FETCH FIRST %d ROWS ONLY", c.stream.batchSize)
	var rows, err = c.stream.db.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("error polling CD table for %s: %w", c.table.StreamID, err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	var expected = slices.Clone(c.table.CDColumns)
	for _, column := range c.table.LOBColumns {
		expected = append(expected, column.lengthAlias())
	}
	if !slices.Equal(columns, expected) {
		return fmt.Errorf("CD table columns changed for %s; restart the capture to rediscover its registration", c.table.StreamID)
	}
	var values = make([]any, len(c.table.CDColumns))
	var pointers = make([]any, len(values))
	for i := range values {
		pointers[i] = &values[i]
	}
	var lengths = make([]sql.NullInt64, len(c.table.LOBColumns))
	for i := range lengths {
		pointers = append(pointers, &lengths[i])
	}
	for rows.Next() {
		if err := rows.Scan(pointers...); err != nil {
			return err
		}
		if len(c.table.LOBColumns) > 0 {
			var key = []any{values[slices.Index(c.table.CDColumns, "IBMSNAP_COMMITSEQ")], values[slices.Index(c.table.CDColumns, "IBMSNAP_INTENTSEQ")]}
			// Backfill tolerates a source row changing between reads. A CD row
			// should not change, and this connector never prunes CD tables, so a
			// missing row or short piece is an error, not a partial value.
			if err := recoverLOBs(ctx, c.stream.db.conn, quoteTableName(registration.CDSchema, registration.CDTable)+" WHERE IBMSNAP_COMMITSEQ = ? AND IBMSNAP_INTENTSEQ = ?", key, c.table.LOBColumns, lengths, values, false); err != nil {
				return err
			}
		}
		row, err := c.decodeRow(values)
		if err != nil {
			return err
		}
		c.batch = append(c.batch, row)
		c.commit, c.intent = row.CommitSeq, row.IntentSeq
	}
	if err := rows.Err(); err != nil {
		return err
	}
	c.done = len(c.batch) < c.stream.batchSize
	return nil
}

// decodeRow turns one scanned CD row into a change: the IBMSNAP_ columns fill the
// sequences, operation and log marker. Other columns are kept when they name a
// source column or, through the before-image prefix, its before image.
func (c *cdTableReader) decodeRow(values []any) (*db2ChangeRow, error) {
	var registration = c.table.Registration
	var row = &db2ChangeRow{Table: c.table, Fields: make(map[string]any), Before: make(map[string]any)}
	for i, name := range c.table.CDColumns {
		var value = values[i]
		switch name {
		case "IBMSNAP_COMMITSEQ":
			row.CommitSeq, _ = value.([]byte)
		case "IBMSNAP_INTENTSEQ":
			row.IntentSeq, _ = value.([]byte)
		case "IBMSNAP_OPERATION":
			if bs, ok := value.([]byte); ok {
				value = string(bs)
			}
			row.Operation, _ = value.(string)
			row.Operation = strings.TrimSpace(row.Operation)
		case "IBMSNAP_LOGMARKER":
			row.LogMarker, _ = value.(time.Time)
		default:
			if _, ok := c.table.Discovery.Columns[name]; ok {
				row.Fields[name] = value
			}
			if prefix := registration.BeforeImagePrefix; prefix != "" && strings.HasPrefix(name, prefix) {
				var sourceName = strings.TrimPrefix(name, prefix)
				if _, ok := c.table.Discovery.Columns[sourceName]; ok {
					row.Before[sourceName] = value
				}
			}
		}
	}
	if len(row.CommitSeq) == 0 || len(row.IntentSeq) == 0 {
		return nil, fmt.Errorf("missing binary commit or intent sequence in CD table for %s", c.table.StreamID)
	}
	return row, nil
}

// sortedTables lists the active tables in stream ID order, so every poll and
// check visits them in the same order.
func sortedTables(active map[sqlcapture.StreamID]*tableReplicationInfo) []*tableReplicationInfo {
	var tables []*tableReplicationInfo
	for _, table := range active {
		tables = append(tables, table)
	}
	slices.SortFunc(tables, func(a, b *tableReplicationInfo) int { return a.StreamID.Compare(b.StreamID) })
	return tables
}

type changeHeap []*cdTableReader

func (h changeHeap) Len() int { return len(h) }
func (h changeHeap) Less(i, j int) bool {
	var a, b = h[i].row, h[j].row
	if cmp := bytes.Compare(a.CommitSeq, b.CommitSeq); cmp != 0 {
		return cmp < 0
	}
	if cmp := bytes.Compare(a.IntentSeq, b.IntentSeq); cmp != 0 {
		return cmp < 0
	}
	return a.Table.StreamID.Compare(b.Table.StreamID) < 0
}
func (h changeHeap) Swap(i, j int)   { h[i], h[j] = h[j], h[i] }
func (h *changeHeap) Push(value any) { *h = append(*h, value.(*cdTableReader)) }
func (h *changeHeap) Pop() any {
	var last = len(*h) - 1
	var value = (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return value
}
