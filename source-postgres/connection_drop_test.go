package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/require"
)

// TestReplicationConnectionDropped closes the replication connection out from under
// a capture which is idly streaming between transactions, the way a database
// failover or a proxy does. The capture should exit cleanly with everything it
// captured checkpointed, and the next run should resume without duplicates.
func TestReplicationConnectionDropped(t *testing.T) {
	var db, tc = blackboxTestSetup(t)
	db.CreateTable(t, `<NAME>`, `(id INTEGER PRIMARY KEY, data TEXT)`)
	db.Exec(t, `INSERT INTO <NAME> VALUES (1, 'one'), (2, 'two')`)
	tc.Discover("Discover Tables")
	tc.Run("Initial Backfill", transactionCountBaseline+1)

	// Run the capture indefinitely through a proxy which can drop its connections.
	var proxy = startDropProxy(t, *dbCaptureAddress, false)
	require.NoError(t, tc.Capture.EditConfig("address", proxy.Addr()))
	require.NoError(t, tc.Capture.EditConfig("advanced.sslmode", "disable"))
	os.Unsetenv("SHUTDOWN_AFTER_POLLING")

	db.Exec(t, `INSERT INTO <NAME> VALUES (3, 'three')`)
	var lastInsertLSN pglogrepl.LSN
	db.QueryRow(t, `INSERT INTO <NAME> VALUES (4, 'four') RETURNING pg_current_wal_lsn()`, &lastInsertLSN)

	// Once the slot's confirmed position passes the inserts, the capture has
	// reached a fence, checkpointed both rows, and is idle between transactions.
	var dropped = make(chan struct{})
	go func() {
		defer close(dropped)
		var deadline = time.Now().Add(90 * time.Second)
		for time.Now().Before(deadline) {
			var confirmed pglogrepl.LSN
			if err := db.conn.QueryRow(context.Background(), `SELECT confirmed_flush_lsn FROM pg_catalog.pg_replication_slots WHERE slot_name = 'flow_slot'`).Scan(&confirmed); err == nil && confirmed >= lastInsertLSN {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
		proxy.DropAll()
	}()
	tc.Run("Streaming Until The Connection Drops", -1)
	<-dropped

	// Resume normally. Only the new row should be captured.
	os.Setenv("SHUTDOWN_AFTER_POLLING", "yes")
	require.NoError(t, tc.Capture.EditConfig("address", *dbCaptureAddress))
	db.Exec(t, `INSERT INTO <NAME> VALUES (5, 'five')`)
	tc.Run("Resume After The Drop", transactionCountBaseline)
	cupaloy.SnapshotT(t, tc.Transcript.String())
}

// TestReplicationConnectionDroppedBeforeFence closes the replication connection
// right after replication starts, before the capture can reach its first fence.
// A capture which never makes progress must still fail rather than exit cleanly.
func TestReplicationConnectionDroppedBeforeFence(t *testing.T) {
	var db, tc = blackboxTestSetup(t)
	db.CreateTable(t, `<NAME>`, `(id INTEGER PRIMARY KEY, data TEXT)`)
	db.Exec(t, `INSERT INTO <NAME> VALUES (1, 'one'), (2, 'two')`)
	tc.Discover("Discover Tables")
	tc.Run("Initial Backfill", transactionCountBaseline+1)

	var proxy = startDropProxy(t, *dbCaptureAddress, true)
	require.NoError(t, tc.Capture.EditConfig("address", proxy.Addr()))
	require.NoError(t, tc.Capture.EditConfig("advanced.sslmode", "disable"))
	db.Exec(t, `INSERT INTO <NAME> VALUES (3, 'three')`)
	tc.Run("Connection Dropped Before First Fence", -1)
	require.True(t, proxy.droppedReplication.Load(), "the proxy should have dropped the replication connection")

	require.NoError(t, tc.Capture.EditConfig("address", *dbCaptureAddress))
	tc.Run("Resume After The Drop", transactionCountBaseline)
	cupaloy.SnapshotT(t, tc.Transcript.String())
}

// dropProxy is a TCP proxy to the test database which can close the connections
// passing through it, so that the connector sees them closed by the other end.
type dropProxy struct {
	listener net.Listener
	upstream string

	// When dropAfterStart is set, a connection which issues START_REPLICATION is
	// closed as soon as the server's CopyBothResponse has been relayed, so that
	// replication starts but no replication data ever arrives.
	dropAfterStart     bool
	droppedReplication atomic.Bool

	mu    sync.Mutex
	conns []net.Conn
}

func startDropProxy(t *testing.T, upstream string, dropAfterStart bool) *dropProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var p = &dropProxy{listener: listener, upstream: upstream, dropAfterStart: dropAfterStart}
	t.Cleanup(func() {
		listener.Close()
		p.DropAll()
	})
	go p.serve()
	return p
}

func (p *dropProxy) Addr() string { return p.listener.Addr().String() }

func (p *dropProxy) DropAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		conn.Close()
	}
	p.conns = nil
}

func (p *dropProxy) serve() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.upstream)
		if err != nil {
			client.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, client, server)
		p.mu.Unlock()

		var closeBoth = func() { client.Close(); server.Close() }
		var replicationStarted atomic.Bool
		go func() {
			defer closeBoth()
			var buf = make([]byte, 64*1024)
			for {
				n, err := client.Read(buf)
				if n > 0 {
					if p.dropAfterStart && bytes.Contains(buf[:n], []byte("START_REPLICATION")) {
						replicationStarted.Store(true)
					}
					if _, err := server.Write(buf[:n]); err != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()
		go func() {
			defer closeBoth()
			if !p.dropAfterStart {
				io.Copy(client, server)
				return
			}
			var buf = make([]byte, 64*1024)
			for {
				n, err := server.Read(buf)
				if n > 0 {
					var chunk = buf[:n]
					if replicationStarted.Load() && len(chunk) >= 5 && chunk[0] == MessageTypeCopyBothResponse {
						var msgLen = int(binary.BigEndian.Uint32(chunk[1:5]))
						if len(chunk) >= msgLen+1 {
							client.Write(chunk[:msgLen+1])
							p.droppedReplication.Store(true)
							return
						}
					}
					if _, err := client.Write(chunk); err != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()
	}
}
