package connector

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	log "github.com/sirupsen/logrus"
)

// session is a connection that can be replaced, because temporary tables and
// session settings exist only on the connection that created them.
type session struct {
	cfg  config
	conn *pgx.Conn
}

// connect opens a new connection in place of the current one and executes
// setup on it. The URI is built anew because IAM credentials expire.
func (s *session) connect(ctx context.Context, setup []string) error {
	uri, err := s.cfg.ToURI(ctx)
	if err != nil {
		return fmt.Errorf("building connection URI: %w", err)
	}
	conn, err := pgx.Connect(ctx, uri)
	if err != nil {
		return fmt.Errorf("pgx.Connect: %w", err)
	}
	for _, stmt := range setup {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			conn.Close(ctx)
			return fmt.Errorf("Exec(%s): %w", stmt, err)
		}
	}
	if s.conn != nil {
		s.conn.Close(ctx)
	}
	s.conn = conn
	return nil
}

// begin starts a transaction, first replacing a connection that the server
// no longer answers on. Pass as setup the statements that establish the
// session's settings and temporary tables. The replacement loses nothing
// because the temporary tables are empty between transactions.
func (s *session) begin(ctx context.Context, setup []string) (pgx.Tx, error) {
	if pingErr := s.conn.Ping(ctx); pingErr != nil {
		log.WithError(pingErr).Info("reconnecting because the connection to the database was lost")
		if err := s.connect(ctx, setup); err != nil {
			return nil, fmt.Errorf("reconnecting after %q: %w", pingErr, err)
		}
	}
	return s.conn.BeginTx(ctx, pgx.TxOptions{})
}

func (s *session) close() {
	s.conn.Close(context.Background())
}
