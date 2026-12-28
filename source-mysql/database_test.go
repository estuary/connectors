package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"

	mysqltls "github.com/estuary/connectors/go/mysql/tls"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	pkgerrors "github.com/pingcap/errors"
	"github.com/stretchr/testify/require"
)

func TestConnectionNeedsReset(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"server error packet", mysql.NewError(mysql.ER_NO_SUCH_TABLE, "no such table"), false},
		{"wrapped server error packet", fmt.Errorf("querying: %w", pkgerrors.Trace(mysql.NewError(3024, "statement timeout"))), false},
		{"bad connection", pkgerrors.Wrapf(mysql.ErrBadConn, "Write failed. err %v", "connection reset by peer"), true},
		{"invalid sequence", pkgerrors.Errorf("invalid sequence %d != %d", 3, 1), true},
		{"eof", io.EOF, true},
		{"unexpected eof", fmt.Errorf("reading: %w", io.ErrUnexpectedEOF), true},
		{"deadline exceeded", &net.OpError{Op: "read", Err: errors.New("i/o timeout")}, true},
		{"malformed packet", mysql.ErrMalformPacket, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, connectionNeedsReset(tc.err))
		})
	}
}

// fakeServer is a minimal MySQL server which answers the handful of queries the
// connection tests need, and can drop every open connection on demand.
type fakeServer struct {
	listener net.Listener

	mu      sync.Mutex
	conns   []net.Conn
	dials   int
	queries []string
}

const fakeServerUser, fakeServerPassword = "flow", "secret"

func newFakeServer(t *testing.T) *fakeServer {
	var listener, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var fs = &fakeServer{listener: listener}
	t.Cleanup(func() { listener.Close(); fs.dropConnections() })
	go fs.serve()
	return fs
}

func (fs *fakeServer) serve() {
	for {
		var raw, err = fs.listener.Accept()
		if err != nil {
			return
		}
		fs.mu.Lock()
		fs.conns = append(fs.conns, raw)
		fs.dials++
		fs.mu.Unlock()
		go func() {
			// Each connection gets its own server config: with a shared one, the fake
			// server's caching_sha2_password cache rejected the second login.
			var conn, err = server.NewDefaultServer().NewConn(raw, fakeServerUser, fakeServerPassword, &fakeHandler{fs: fs})
			if err != nil {
				raw.Close()
				return
			}
			for !conn.Closed() {
				if err := conn.HandleCommand(); err != nil {
					return
				}
			}
		}()
	}
}

func (fs *fakeServer) dropConnections() {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for _, c := range fs.conns {
		c.Close()
	}
	fs.conns = nil
}

func (fs *fakeServer) stats() (int, []string) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.dials, append([]string(nil), fs.queries...)
}

type fakeHandler struct {
	server.EmptyHandler
	fs *fakeServer
}

func (h *fakeHandler) UseDB(string) error { return nil }

func (h *fakeHandler) HandleQuery(query string) (*mysql.Result, error) {
	h.fs.mu.Lock()
	h.fs.queries = append(h.fs.queries, query)
	h.fs.mu.Unlock()

	switch {
	case strings.HasPrefix(query, "SET "):
		return nil, nil
	case query == "SHOW MASTER STATUS;":
		var rs, err = mysql.BuildSimpleTextResultset([]string{"File", "Position"}, [][]any{{"binlog.000123", 4567}})
		if err != nil {
			return nil, err
		}
		return mysql.NewResult(rs), nil
	}
	return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, "unsupported query "+query)
}

func (h *fakeHandler) HandleStmtPrepare(query string) (int, int, any, error) {
	return 0, 1, nil, nil
}

func (h *fakeHandler) HandleStmtExecute(_ any, query string, _ []any) (*mysql.Result, error) {
	var rows [][]any
	for i := range 100 {
		rows = append(rows, []any{int64(i)})
	}
	var rs, err = mysql.BuildSimpleBinaryResultset([]string{"id"}, rows)
	if err != nil {
		return nil, err
	}
	return mysql.NewResult(rs), nil
}

func (h *fakeHandler) HandleStmtClose(any) error { return nil }

func newFakeDatabase(t *testing.T, fs *fakeServer) *mysqlDatabase {
	var cfg = &Config{
		Address:  fs.listener.Addr().String(),
		User:     fakeServerUser,
		Password: fakeServerPassword,
		Advanced: advancedConfig{SSLMode: mysqltls.ModeDisabled, StatementTimeout: "30s"},
	}
	require.NoError(t, cfg.Validate())
	cfg.normalizeCredentials()
	var db = &mysqlDatabase{config: cfg, versionProduct: "MySQL", versionMajor: 8, versionMinor: 0}
	var conn, err = db.openConnection(context.Background())
	require.NoError(t, err)
	db.conn = newMysqlConnection(conn, db.reconnect)
	t.Cleanup(func() { db.conn.Close() })
	return db
}

func TestBinlogStatusReconnectsBrokenConnection(t *testing.T) {
	var fs = newFakeServer(t)
	var db = newFakeDatabase(t, fs)

	var pos, err = db.queryBinlogPosition()
	require.NoError(t, err)
	require.Equal(t, mysql.Position{Name: "binlog.000123", Pos: 4567}, pos)

	// The server drops the connection between fence queries. The next fence query
	// fails on the dead connection, reconnects, replays session setup and retries.
	fs.dropConnections()
	pos, err = db.queryBinlogPosition()
	require.NoError(t, err)
	require.Equal(t, mysql.Position{Name: "binlog.000123", Pos: 4567}, pos)

	var dials, queries = fs.stats()
	require.Equal(t, 2, dials)
	require.Equal(t, []string{
		"SHOW MASTER STATUS;",
		"SET NAMES utf8mb4",
		"SET SESSION time_zone = '+00:00';",
		"SET SESSION max_execution_time = 30000;",
		"SHOW MASTER STATUS;",
	}, queries)
}

func TestStreamingQueryIsNotRetried(t *testing.T) {
	var fs = newFakeServer(t)
	var db = newFakeDatabase(t, fs)

	// A streaming query whose callback fails partway through leaves unread rows on
	// the connection. The error must be returned as-is, without replaying any rows.
	var seen int
	var result mysql.Result
	defer result.Close()
	var errStop = errors.New("stop")
	var err = db.conn.QueryStreaming("SELECT id FROM t", nil, &result, func(row []mysql.FieldValue) error {
		seen++
		if seen == 10 {
			return errStop
		}
		return nil
	})
	require.ErrorIs(t, err, errStop)
	require.Equal(t, 10, seen)

	// The connection can't be trusted after that, so the next query gets a new one
	// rather than reading the leftover rows and failing with "invalid sequence".
	pos, err := db.queryBinlogPosition()
	require.NoError(t, err)
	require.Equal(t, uint32(4567), pos.Pos)
	var dials, _ = fs.stats()
	require.Equal(t, 2, dials)
}

func TestStreamingQueryFailureOnDeadConnection(t *testing.T) {
	var fs = newFakeServer(t)
	var db = newFakeDatabase(t, fs)

	// A streaming query on a connection which has died fails rather than being
	// retried on a new connection, and the connection is replaced afterwards.
	fs.dropConnections()
	var result mysql.Result
	defer result.Close()
	var err = db.conn.QueryStreaming("SELECT id FROM t", nil, &result, func(row []mysql.FieldValue) error { return nil })
	require.Error(t, err)
	var dials, _ = fs.stats()
	require.Equal(t, 1, dials)

	_, err = db.queryBinlogPosition()
	require.NoError(t, err)
	dials, _ = fs.stats()
	require.Equal(t, 2, dials)
}

func TestDiagnosticsSkipBusyConnection(t *testing.T) {
	var fs = newFakeServer(t)
	var db = newFakeDatabase(t, fs)

	var _, release, ok = db.conn.TryLock()
	require.True(t, ok)
	_, _, ok = db.conn.TryLock()
	require.False(t, ok, "a second TryLock must fail while the connection is held")
	require.NoError(t, db.ReplicationDiagnostics(context.Background()))
	var _, queries = fs.stats()
	require.Empty(t, queries, "diagnostics must not query a busy connection")
	release()

	locked, release, ok := db.conn.TryLock()
	require.True(t, ok)
	_, err := locked.Execute("SHOW MASTER STATUS;")
	require.NoError(t, err)
	release()
}
