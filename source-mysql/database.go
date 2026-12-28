package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/estuary/connectors/sqlcapture"
	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/sirupsen/logrus"
)

const (
	// Ordinary queries which aren't backfills should generally complete in seconds,
	// so if they take longer than one minute it's probably time to start erroring out.
	DefaultQueryTimeout = 60 * time.Second

	// Backfill queries can have very significant startup costs and may run for a while,
	// but in the common case we expect them to take less than a minute, so if a query
	// is still running after 6 hours it's probably time to kill it and retry anyway.
	BackfillQueryTimeout = 6 * time.Hour
)

type mysqlClient interface {
	// Returns a modified mysqlClient which applies the specified timeout to all queries.
	WithTimeout(timeout time.Duration) mysqlClient

	// Execute the given command with the provided arguments, returning the result.
	Execute(command string, args ...any) (*mysql.Result, error)

	// Execute a streaming SELECT query, invoking the provided callback once for each result row.
	QueryStreaming(query string, args []any, result *mysql.Result, perRowCallback func(row []mysql.FieldValue) error) error

	// TryLock acquires exclusive use of the connection if nobody else is using it.
	// On success it returns a client which must only be used until the returned
	// release function is called. It returns ok=false if the connection is busy.
	TryLock() (locked mysqlClient, release func(), ok bool)

	Close() error
}

// sharedConn is the state shared by every mysqlConnection handle onto the same
// underlying go-mysql client. The go-mysql client is not safe for concurrent use,
// and a query which fails partway through can leave unread packets behind which
// would then be misread as the response to the next query. So access goes through
// a mutex, and a connection which may be out of sync is marked broken and replaced
// before its next use.
type sharedConn struct {
	mu     sync.Mutex
	inner  *client.Conn
	broken error // When non-nil, the reason the connection must be replaced before reuse.

	// redial opens and initializes a replacement connection. It may be nil, in
	// which case a broken connection is not replaced and further queries fail.
	redial func(ctx context.Context) (*client.Conn, error)
}

// ReconnectTimeout bounds how long replacing a broken connection may take.
const ReconnectTimeout = 60 * time.Second

func newMysqlConnection(inner *client.Conn, redial func(ctx context.Context) (*client.Conn, error)) *mysqlConnection {
	return &mysqlConnection{
		shared:       &sharedConn{inner: inner, redial: redial},
		queryTimeout: DefaultQueryTimeout,
	}
}

type mysqlConnection struct {
	shared       *sharedConn
	queryTimeout time.Duration // If unset, the default timeout will be used.
	held         bool          // True if this handle was returned by TryLock and the caller already holds the lock.
}

func (conn *mysqlConnection) WithTimeout(timeout time.Duration) mysqlClient {
	return &mysqlConnection{
		shared:       conn.shared,
		queryTimeout: timeout,
		held:         conn.held,
	}
}

func (conn *mysqlConnection) TryLock() (mysqlClient, func(), bool) {
	if conn.held {
		return conn, func() {}, true
	}
	if !conn.shared.mu.TryLock() {
		return nil, nil, false
	}
	var locked = &mysqlConnection{shared: conn.shared, queryTimeout: conn.queryTimeout, held: true}
	return locked, conn.shared.mu.Unlock, true
}

func (conn *mysqlConnection) lock() func() {
	if conn.held {
		return func() {}
	}
	conn.shared.mu.Lock()
	return conn.shared.mu.Unlock
}

// ready returns a usable client connection, replacing it first if it was marked
// broken by an earlier query. Must be called with the lock held.
func (s *sharedConn) ready() (*client.Conn, error) {
	if s.broken == nil {
		return s.inner, nil
	}
	if s.redial == nil {
		return nil, fmt.Errorf("database connection is broken: %w", s.broken)
	}
	logrus.WithField("reason", s.broken.Error()).Warn("replacing broken database connection")
	if s.inner != nil {
		_ = s.inner.Close()
		s.inner = nil
	}
	var ctx, cancel = context.WithTimeout(context.Background(), ReconnectTimeout)
	defer cancel()
	var replacement, err = s.redial(ctx)
	if err != nil {
		return nil, fmt.Errorf("error reconnecting to database after broken connection (%v): %w", s.broken, err)
	}
	s.inner = replacement
	s.broken = nil
	logrus.Info("reconnected to database")
	return s.inner, nil
}

// noteResult marks the connection broken if err means it may be out of sync.
// Must be called with the lock held.
func (s *sharedConn) noteResult(err error) {
	if connectionNeedsReset(err) {
		s.broken = err
	}
}

// connectionNeedsReset reports whether an error from a query means the connection
// can no longer be trusted. An error packet sent by the server (*mysql.MyError)
// leaves the connection in sync and ready for the next query. Anything else, such
// as a network error, a deadline hit partway through reading results, an "invalid
// sequence" protocol error, or an EOF, may leave unread packets on the connection
// or mean it is gone entirely.
func connectionNeedsReset(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := errors.AsType[*mysql.MyError](err); ok {
		return false
	}
	return true
}

func (conn *mysqlConnection) setDeadline(inner *client.Conn) {
	// Ensure that the entire operation must complete within the timeout, if set.
	if conn.queryTimeout > 0 {
		inner.SetDeadline(time.Now().Add(conn.queryTimeout))
	} else {
		inner.SetDeadline(time.Time{})
	}
}

func (conn *mysqlConnection) Execute(command string, args ...any) (*mysql.Result, error) {
	defer conn.lock()()

	var inner, err = conn.shared.ready()
	if err != nil {
		return nil, err
	}
	conn.setDeadline(inner)
	defer inner.SetDeadline(time.Time{})

	result, err := inner.Execute(command, args...)
	conn.shared.noteResult(err)
	return result, err
}

func (conn *mysqlConnection) QueryStreaming(query string, args []any, result *mysql.Result, perRowCallback func(row []mysql.FieldValue) error) error {
	defer conn.lock()()

	var inner, err = conn.shared.ready()
	if err != nil {
		return err
	}
	conn.setDeadline(inner)
	defer inner.SetDeadline(time.Time{})

	// There is no helper function in the go-mysql client for a streaming select query
	// _with arguments_ so we have to handle preparing the statement ourselves here.
	stmt, err := inner.Prepare(query)
	if err != nil {
		conn.shared.noteResult(err)
		return fmt.Errorf("error preparing query %q: %w", query, err)
	}

	// If the callback returns an error the client stops reading partway through the
	// result set, so the connection must be replaced no matter what the error was.
	//
	// A streaming query which fails partway through is never retried here, since its
	// rows have already been handed to the callback and a retry would repeat them.
	var callbackFailed bool
	err = stmt.ExecuteSelectStreaming(result, func(row []mysql.FieldValue) error {
		if err := perRowCallback(row); err != nil {
			callbackFailed = true
			return err
		}
		return nil
	}, nil, args...)
	if callbackFailed {
		conn.shared.broken = err
	} else {
		conn.shared.noteResult(err)
	}
	if conn.shared.broken == nil {
		if closeErr := stmt.Close(); closeErr != nil {
			conn.shared.noteResult(closeErr)
		}
	}
	return err
}

func (conn *mysqlConnection) Close() error {
	defer conn.lock()()
	if conn.shared.inner == nil {
		return nil
	}
	var err = conn.shared.inner.Close()
	conn.shared.inner = nil
	conn.shared.broken = fmt.Errorf("connection closed")
	conn.shared.redial = nil
	return err
}

type mysqlDatabase struct {
	versionString              string // The raw contents of the 'version' system variable
	versionProduct             string // Usually either "MySQL" or "MariaDB"
	versionMajor, versionMinor int    // The major/minor version the server is running

	config *Config
	conn   mysqlClient

	explained        map[sqlcapture.StreamID]struct{} // Tracks tables which have had an `EXPLAIN` run on them during this connector invocation.
	datetimeLocation *time.Location                   // The location in which to interpret DATETIME column values as timestamps.
	includeTxIDs     map[sqlcapture.StreamID]bool     // Tracks which tables should have XID properties in their replication metadata.

	tableStatistics map[sqlcapture.StreamID]*mysqlTableStatistics // Cached table statistics for backfill progress tracking.

	featureFlags          map[string]bool // Parsed feature flag settings with defaults applied
	initialBackfillCursor string          // When set, this cursor will be used instead of the current WAL end when a backfill resets the cursor
	forceResetCursor      string          // When set, this cursor will be used instead of the checkpointed one regardless of backfilling. DO NOT USE unless you know exactly what you're doing.
}

func (db *mysqlDatabase) HistoryMode() bool {
	return db.config.HistoryMode
}

func (db *mysqlDatabase) ActivateStreamsBeforeCatchup() bool {
	return db.featureFlags["activate_streams_before_catchup"]
}

// queryDatabaseVersion examines the server version string to figure out what product
// and release version we're talking to, and saves the results for later use.
func (db *mysqlDatabase) queryDatabaseVersion() error {
	var results, err = db.conn.Execute(`SELECT @@GLOBAL.version;`)
	if err != nil {
		return fmt.Errorf("unable to query database version: %w", err)
	} else if len(results.Values) != 1 || len(results.Values[0]) != 1 {
		return fmt.Errorf("unable to query database version: malformed response")
	}
	defer results.Close()

	db.versionString = string(results.Values[0][0].AsString())
	db.versionProduct = "MySQL"
	if strings.Contains(strings.ToLower(db.versionString), "mariadb") {
		db.versionProduct = "MariaDB"
	}
	major, minor, err := sqlcapture.ParseVersion(db.versionString)
	if err != nil {
		return fmt.Errorf("unable to parse database version from %q: %w", db.versionString, err)
	}
	db.versionMajor = major
	db.versionMinor = minor

	logrus.WithFields(logrus.Fields{
		"version": db.versionString,
		"product": db.versionProduct,
		"major":   db.versionMajor,
		"minor":   db.versionMinor,
	}).Info("queried database version")
	return nil
}

type binlogStatus struct {
	Position mysql.Position // The current binlog filename and offset
	Extra    map[string]any // Any other result columns from `SHOW MASTER STATUS`
}

// queryBinlogStatus fetches the current binary logging position and configuration using
// the SHOW MASTER STATUS / SHOW BINARY LOG STATUS query (depending on the server version).
func (db *mysqlDatabase) queryBinlogStatus() (*binlogStatus, error) {
	// The 'SHOW MASTER STATUS' query is the only form that works on MySQL <8.0.22, but
	// support was dropped in MySQL 8.4.0 so we have to select the appropriate query for
	// the server version we're connected to.
	var statusQuery = "SHOW MASTER STATUS;"
	if db.versionProduct == "MySQL" && ((db.versionMajor == 8 && db.versionMinor >= 4) || db.versionMajor > 8) {
		statusQuery = "SHOW BINARY LOG STATUS;"
	}

	var results, err = db.conn.Execute(statusQuery)
	if connectionNeedsReset(err) {
		// The status query is read-only and any later position is still a valid
		// fence, so it's safe to retry once. The connection was marked broken by
		// the failed query and will be replaced before the retry runs.
		logrus.WithField("err", err).Warn("binlog status query failed, retrying on a new connection")
		results, err = db.conn.Execute(statusQuery)
	}
	if err != nil {
		return nil, fmt.Errorf("error querying binlog status: %w", err)
	}
	if len(results.Values) == 0 {
		return nil, fmt.Errorf("error querying binlog status: empty result set (is binary logging enabled?)")
	}
	defer results.Close()

	// Extract the binlog filename and offset
	var row = results.Values[0]
	var filename = string(row[0].AsString())
	var offset = uint32(row[1].AsInt64())

	// Copy any/all additional result columns into the 'extra' map
	var extra = make(map[string]any)
	for idx := 2; idx < len(row); idx++ {
		var key = string(results.Fields[idx].Name)
		var val = row[idx].Value()
		if bs, ok := val.([]byte); ok {
			val = string(bs)
		}
		extra[key] = val
	}

	return &binlogStatus{
		Position: mysql.Position{
			Name: filename,
			Pos:  offset,
		},
		Extra: extra,
	}, nil
}

func (db *mysqlDatabase) queryBinlogPosition() (mysql.Position, error) {
	var status, err = db.queryBinlogStatus()
	if err != nil {
		return mysql.Position{}, err
	}
	return status.Position, nil
}
