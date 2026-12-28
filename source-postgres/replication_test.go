package main

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/estuary/connectors/sqlcapture"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

// TestDecodeStrayStreamAbort verifies that a STREAM ABORT message is ignored
// rather than treated as a fatal decoding error. PostgreSQL 18 can send one
// for a subtransaction of a large, already rolled back transaction even when
// the client never enabled streaming.
func TestDecodeStrayStreamAbort(t *testing.T) {
	var s = &replicationStream{}

	// Byte1('A'), Int32 top-level XID, Int32 subtransaction XID.
	var msg = []byte{'A', 0x00, 0xa8, 0x73, 0x99, 0x00, 0xa8, 0x73, 0x9a}
	event, err := s.decodeMessage(0, msg)
	require.NoError(t, err)
	require.Nil(t, event)

	// A truncated message is still an error.
	_, err = s.decodeMessage(0, msg[:5])
	require.Error(t, err)

	// Other unknown message types are still rejected.
	_, err = s.decodeMessage(0, []byte{'S', 0x00, 0xa8, 0x73, 0x99})
	require.ErrorContains(t, err, "unsupported replication message type 'S'")
}

// TestReceiveMessageEOF verifies that a replication connection closed by the
// server is only treated as a clean restart once a fence has been reached on
// that connection and no transaction is partway through being received.
func TestReceiveMessageEOF(t *testing.T) {
	for _, tc := range []struct {
		name         string
		reachedFence bool
		inTxn        bool
		clean        bool
	}{
		{name: "before first fence", reachedFence: false, inTxn: false, clean: false},
		{name: "before first fence mid-transaction", reachedFence: false, inTxn: true, clean: false},
		{name: "after fence between transactions", reachedFence: true, inTxn: false, clean: true},
		{name: "after fence mid-transaction", reachedFence: true, inTxn: true, clean: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var client = closedByPeerConn(t)

			var s = &replicationStream{
				conn:         &pgconn.HijackedConn{Conn: client},
				rxbuf:        make([]byte, 0, 1024),
				reachedFence: tc.reachedFence,
			}
			if tc.inTxn {
				s.nextTxnFinalLSN = 12345
			}

			var _, err = s.receiveMessage(context.Background())
			require.ErrorIs(t, err, io.EOF)
			require.ErrorContains(t, err, "connection closed while reading messages")
			require.Equal(t, tc.clean, errors.Is(err, sqlcapture.ErrFenceNotReached))
			require.Equal(t, tc.clean, errors.Is(err, sqlcapture.ErrReplicationConnectionLost))
		})
	}
}

// closedByPeerConn returns a loopback TCP connection whose peer has already
// closed its end, so reads from it return io.EOF just like a connection that
// the database server or a proxy has closed.
func closedByPeerConn(t *testing.T) net.Conn {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	client, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	server, err := listener.Accept()
	require.NoError(t, err)
	require.NoError(t, server.Close())
	return client
}
