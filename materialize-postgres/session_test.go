package connector

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// resetProxy forwards TCP connections to a target and can reset every
// client-facing connection it holds.
type resetProxy struct {
	ln      net.Listener
	mu      sync.Mutex
	clients []*net.TCPConn
}

func newResetProxy(t *testing.T, target string) *resetProxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var p = &resetProxy{ln: ln}
	t.Cleanup(func() { ln.Close() })

	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			upstream, err := net.Dial("tcp", target)
			if err != nil {
				client.Close()
				continue
			}
			p.mu.Lock()
			p.clients = append(p.clients, client.(*net.TCPConn))
			p.mu.Unlock()
			go func() { io.Copy(upstream, client); upstream.Close() }()
			go func() { io.Copy(client, upstream); client.Close() }()
		}
	}()
	return p
}

// reset closes every client-facing connection with a TCP RST.
func (p *resetProxy) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.clients {
		c.SetLinger(0)
		c.Close()
	}
	p.clients = nil
	// The RST must reach the client's socket before its next write.
	time.Sleep(500 * time.Millisecond)
}

// TestSessionBeginAfterConnectionLoss verifies that a session whose
// connection was lost between transactions begins the next transaction with
// its settings and temporary tables in place.
func TestSessionBeginAfterConnectionLoss(t *testing.T) {
	startDatabase(t)

	var ctx = context.Background()

	// transact stages one row in the temporary table and reads it back, as one
	// transaction that leaves the table empty.
	var setup = []string{
		noStatementTimeout,
		"CREATE TEMPORARY TABLE flow_temp_session_test (id BIGINT NOT NULL) ON COMMIT DELETE ROWS;",
	}
	var transact = func(t *testing.T, s *session) {
		txn, err := s.begin(ctx, setup)
		require.NoError(t, err)
		defer txn.Rollback(ctx)

		_, err = txn.Exec(ctx, "INSERT INTO flow_temp_session_test (id) VALUES (1);")
		require.NoError(t, err)

		var count int
		require.NoError(t, txn.QueryRow(ctx, "SELECT COUNT(*) FROM flow_temp_session_test;").Scan(&count))
		require.Equal(t, 1, count)

		var timeout string
		require.NoError(t, txn.QueryRow(ctx, "SHOW statement_timeout;").Scan(&timeout))
		require.Equal(t, "0", timeout)

		require.NoError(t, txn.Commit(ctx))
	}

	for name, lose := range map[string]func(*testing.T, *session, *resetProxy){
		// The network path drops the connection.
		"reset": func(_ *testing.T, _ *session, proxy *resetProxy) {
			proxy.reset()
		},
		// The server closes the connection.
		"terminate": func(t *testing.T, s *session, _ *resetProxy) {
			var pid uint32
			require.NoError(t, s.conn.QueryRow(ctx, "SELECT pg_backend_pid();").Scan(&pid))

			uri, err := testConfig().ToURI(ctx)
			require.NoError(t, err)
			admin, err := pgx.Connect(ctx, uri)
			require.NoError(t, err)
			defer admin.Close(ctx)

			var terminated bool
			require.NoError(t, admin.QueryRow(ctx, "SELECT pg_terminate_backend($1);", pid).Scan(&terminated))
			require.True(t, terminated)
		},
	} {
		t.Run(name, func(t *testing.T) {
			var cfg = testConfig()
			var proxy = newResetProxy(t, cfg.Address)
			cfg.Address = proxy.ln.Addr().String()

			var s = &session{cfg: cfg}
			require.NoError(t, s.connect(ctx, setup))
			defer s.close()

			transact(t, s)
			lose(t, s, proxy)
			transact(t, s)
			transact(t, s)
		})
	}
}

// TestSessionCommitAfterConnectionLoss verifies that a connection lost during a
// transaction still fails it.
func TestSessionCommitAfterConnectionLoss(t *testing.T) {
	startDatabase(t)

	var ctx = context.Background()
	var cfg = testConfig()
	var proxy = newResetProxy(t, cfg.Address)
	cfg.Address = proxy.ln.Addr().String()

	var s = &session{cfg: cfg}
	require.NoError(t, s.connect(ctx, []string{noStatementTimeout}))
	defer s.close()

	txn, err := s.begin(ctx, []string{noStatementTimeout})
	require.NoError(t, err)
	_, err = txn.Exec(ctx, "SELECT 1;")
	require.NoError(t, err)

	proxy.reset()
	require.Error(t, txn.Commit(ctx))
}
