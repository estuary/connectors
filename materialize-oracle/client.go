package connector

import (
	"context"
	"crypto/tls"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/sijms/go-ora/v2/network"
)

const (
	// minimumMajorVersion is Oracle Database 19c.
	minimumMajorVersion = 19
	// nativeMajorVersion is Oracle Database 23ai, which has the BOOLEAN type
	// and CREATE TABLE IF NOT EXISTS.
	nativeMajorVersion = 23
)

// parseMajor returns the first number of a dotted version, such as 19 of
// 19.0.0.0.0.
func parseMajor(version string) (int, error) {
	return strconv.Atoi(strings.Split(version, ".")[0])
}

// queryMajorVersion returns the database's release. Releases before 18c have
// the version column, but not version_full.
func queryMajorVersion(ctx context.Context, db *stdsql.DB) (string, int, error) {
	var version string
	if err := db.QueryRowContext(ctx,
		"SELECT version FROM SYS.PRODUCT_COMPONENT_VERSION",
	).Scan(&version); err != nil {
		return "", 0, fmt.Errorf("querying the database version: %w", err)
	}
	major, err := parseMajor(version)
	if err != nil {
		return version, 0, fmt.Errorf("parsing the database version %q: %w", version, err)
	}
	return version, major, nil
}

// queryCompatibleVersion returns the database's COMPATIBLE setting and its
// major version. An upgraded database accepts the SQL of that version, not of
// its release, until the setting is raised.
func queryCompatibleVersion(ctx context.Context, db *stdsql.DB) (string, int, error) {
	var level string
	if err := db.QueryRowContext(ctx,
		"SELECT value FROM SYS.DATABASE_COMPATIBLE_LEVEL",
	).Scan(&level); err != nil {
		return "", 0, fmt.Errorf("querying the database compatibility level: %w", err)
	}
	major, err := parseMajor(level)
	if err != nil {
		return level, 0, fmt.Errorf("parsing the database compatibility level %q: %w", level, err)
	}
	return level, major, nil
}

type client struct {
	db        *stdsql.DB
	ep        *sql.Endpoint[config]
	templates templates
}

var _ sql.Client = (*client)(nil)

func prepareNewClient(compatibleMajor int) func(context.Context, string, *sql.Endpoint[config]) (sql.Client, error) {
	return func(_ context.Context, _ string, ep *sql.Endpoint[config]) (sql.Client, error) {
		return &client{db: ep.Config.openDB(), ep: ep, templates: renderTemplates(ep.Dialect, defaultTempTablePrefix, compatibleMajor)}, nil
	}
}

func preReqs(ctx context.Context, cfg config, _ map[string]bool) *cerrors.PrereqErr {
	var errs = &cerrors.PrereqErr{}

	var db = cfg.openDB()
	defer db.Close()

	// A misconfigured address can hang for minutes before failing.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		errs.Err(connectError(err, cfg))
		return errs
	}

	if version, major, err := queryMajorVersion(ctx, db); err != nil {
		errs.Err(err)
	} else if major < minimumMajorVersion {
		errs.Err(fmt.Errorf("database version %s is not supported: Oracle Database 19c or later is required", version))
	} else if level, major, err := queryCompatibleVersion(ctx, db); err != nil {
		errs.Err(err)
	} else if major < minimumMajorVersion {
		errs.Err(fmt.Errorf("the database's COMPATIBLE setting %s is not supported: a database administrator must raise it to 19.0.0 or higher", level))
	}

	var charset string
	if err := db.QueryRowContext(ctx,
		"SELECT value FROM SYS.NLS_DATABASE_PARAMETERS WHERE parameter = 'NLS_CHARACTERSET'",
	).Scan(&charset); err != nil {
		errs.Err(fmt.Errorf("querying the database character set: %w", err))
	} else if charset != "AL32UTF8" {
		errs.Err(fmt.Errorf("database character set %s is not supported: the AL32UTF8 character set is required to store all Unicode text", charset))
	}

	var canCreate int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM SYS.SESSION_PRIVS WHERE privilege IN ('CREATE TABLE', 'CREATE ANY TABLE')",
	).Scan(&canCreate); err != nil {
		errs.Err(fmt.Errorf("querying privileges: %w", err))
	} else if canCreate == 0 {
		errs.Err(fmt.Errorf("user %q can't create tables: grant it the CREATE TABLE privilege", cfg.User))
	}

	// Tables in the user's own schema go to its default tablespace, where it
	// needs a quota (ORA-01950).
	if cfg.Schema == "" || strings.EqualFold(translateIdentifier(cfg.Schema), translateIdentifier(cfg.User)) {
		var tablespace string
		var quotas int
		if err := db.QueryRowContext(ctx, `
			SELECT u.default_tablespace,
				(SELECT COUNT(*) FROM SYS.SESSION_PRIVS WHERE privilege = 'UNLIMITED TABLESPACE') +
				(SELECT COUNT(*) FROM SYS.USER_TS_QUOTAS q WHERE q.tablespace_name = u.default_tablespace AND q.max_bytes != 0)
			FROM SYS.USER_USERS u`,
		).Scan(&tablespace, &quotas); err != nil {
			errs.Err(fmt.Errorf("querying tablespace quotas: %w", err))
		} else if quotas == 0 {
			errs.Err(fmt.Errorf("user %q has no quota on its default tablespace %s: grant one with ALTER USER %s QUOTA UNLIMITED ON %s", cfg.User, tablespace, cfg.User, tablespace))
		}
	}

	return errs
}

// connectError maps a connection failure to a readable error.
func connectError(err error, cfg config) error {
	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok {
		if dnsErr.IsNotFound {
			return fmt.Errorf("host at address %q cannot be found", cfg.Address)
		}
	} else if opErr, ok := errors.AsType[*net.OpError](err); ok {
		if opErr.Timeout() {
			return fmt.Errorf("connection to host at address %q timed out (incorrect host or port?)", cfg.Address)
		}
	} else if _, ok := errors.AsType[tls.RecordHeaderError](err); (ok || errors.Is(err, io.EOF)) && cfg.SSLMode != sslDisable {
		// A plain TCP listener closes the connection or answers garbage when
		// the connector starts TLS.
		return fmt.Errorf("%w: the TLS handshake failed, so the port of address %q may serve plain TCP. Use the server's TLS port (often 2484), or set SSL Mode to 'disable'", err, cfg.Address)
	}
	return err
}

// oracleErrorCode returns the number of err's ORA- error, or 0 if it has none.
func oracleErrorCode(err error) int {
	if oraErr, ok := errors.AsType[*network.OracleError](err); ok {
		return oraErr.ErrCode
	}
	return 0
}

func (c *client) PopulateInfoSchema(ctx context.Context, is *boilerplate.InfoSchema, resourcePaths [][]string) error {
	if len(resourcePaths) == 0 {
		return nil
	}

	var schemas []string
	for _, p := range resourcePaths {
		schemas = append(schemas, c.ep.Dialect.Literal(c.ep.Dialect.TableLocator(p).TableSchema))
	}
	slices.Sort(schemas)
	schemas = slices.Compact(schemas)
	var owners = strings.Join(schemas, ", ")

	tables, err := c.db.QueryContext(ctx, fmt.Sprintf(
		"SELECT owner, table_name FROM SYS.ALL_TABLES WHERE owner IN (%s) AND dropped = 'NO'", owners))
	if err != nil {
		return fmt.Errorf("querying tables: %w", err)
	}
	defer tables.Close()
	for tables.Next() {
		var owner, name string
		if err := tables.Scan(&owner, &name); err != nil {
			return fmt.Errorf("scanning table: %w", err)
		}
		is.PushResource(owner, name)
	}
	if err := tables.Err(); err != nil {
		return fmt.Errorf("querying tables: %w", err)
	}

	columns, err := c.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT c.owner, c.table_name, c.column_name, c.nullable, c.data_type,
			c.data_precision, c.data_scale, c.data_length, c.char_length, c.char_used, c.default_length
		FROM SYS.ALL_TAB_COLUMNS c
		JOIN SYS.ALL_TABLES t ON t.owner = c.owner AND t.table_name = c.table_name
		WHERE c.owner IN (%s) AND t.dropped = 'NO'`, owners))
	if err != nil {
		return fmt.Errorf("querying columns: %w", err)
	}
	defer columns.Close()
	for columns.Next() {
		var owner, table, name, nullable, dataType string
		var precision, scale, dataLength, charLength, defaultLength stdsql.NullInt64
		var charUsed stdsql.NullString
		if err := columns.Scan(&owner, &table, &name, &nullable, &dataType,
			&precision, &scale, &dataLength, &charLength, &charUsed, &defaultLength); err != nil {
			return fmt.Errorf("scanning column: %w", err)
		}

		var field = boilerplate.ExistingField{
			Name:       name,
			Nullable:   nullable == "Y",
			Type:       existingType(dataType, precision, scale),
			HasDefault: defaultLength.Valid && defaultLength.Int64 > 0,
		}
		if dataType == "VARCHAR2" || dataType == "NVARCHAR2" || dataType == "CHAR" {
			// A BYTE semantics column holds a quarter as many characters
			field.CharacterMaxLength = int(charLength.Int64)
			if charUsed.String == "B" {
				field.CharacterMaxLength = int(dataLength.Int64) / 4
			}
		}
		is.PushResource(owner, table).PushField(field)
	}
	return columns.Err()
}

// existingType renders a column's type as it's written in DDL, so that it
// compares to mapped types.
func existingType(dataType string, precision, scale stdsql.NullInt64) string {
	if dataType != "NUMBER" || (!precision.Valid && !scale.Valid) {
		return dataType
	} else if !precision.Valid {
		return fmt.Sprintf("NUMBER(*,%d)", scale.Int64)
	}
	return fmt.Sprintf("NUMBER(%d,%d)", precision.Int64, scale.Int64)
}

func (c *client) CreateTable(ctx context.Context, tc sql.TableCreate) error {
	_, err := c.db.ExecContext(ctx, tc.TableCreateSql)
	if oracleErrorCode(err) == 1450 {
		return cerrors.NewUserError(err, fmt.Sprintf(
			"the key of table %s is longer than an index entry of this database holds: set the DDL field configuration of its string, date and date-time keys to a shorter type, such as VARCHAR2(500 CHAR)",
			tc.Identifier))
	}
	if oracleErrorCode(err) == 955 {
		// Without CREATE TABLE IF NOT EXISTS, a table that already exists is
		// ORA-00955, which is also raised by any other object of the name.
		var exists int
		if qerr := c.db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM SYS.ALL_TABLES WHERE owner = :1 AND table_name = :2",
			tc.InfoLocation.TableSchema, tc.InfoLocation.TableName,
		).Scan(&exists); qerr != nil {
			return fmt.Errorf("%w (and checking whether the table exists: %w)", err, qerr)
		} else if exists != 0 {
			return nil
		}
	}
	return err
}

func (c *client) DeleteTable(ctx context.Context, path []string) (string, boilerplate.ActionApplyFn, error) {
	var stmt = fmt.Sprintf("DROP TABLE %s", c.ep.Dialect.Identifier(path...))
	return stmt, func(ctx context.Context) error {
		_, err := c.db.ExecContext(ctx, stmt)
		return err
	}, nil
}

func (c *client) TruncateTable(ctx context.Context, path []string) (string, boilerplate.ActionApplyFn, error) {
	var stmt = fmt.Sprintf("TRUNCATE TABLE %s", c.ep.Dialect.Identifier(path...))
	return stmt, func(ctx context.Context) error {
		_, err := c.db.ExecContext(ctx, stmt)
		return err
	}, nil
}

// Each DDL statement commits, so every step of a column migration is durable
// on its own, and an interrupted migration resumes from the step it reached.
var columnMigrationSteps = []sql.ColumnMigrationStep{
	func(dialect sql.Dialect, table sql.Table, instructions []sql.MigrationInstruction) ([]string, error) {
		var cols []string
		for _, ins := range instructions {
			cols = append(cols, fmt.Sprintf("%s %s", ins.TempColumnIdentifier, ins.TypeMigration.NullableDDL))
		}
		return []string{fmt.Sprintf("ALTER TABLE %s ADD (%s)", table.Identifier, strings.Join(cols, ", "))}, nil
	},
	func(dialect sql.Dialect, table sql.Table, instructions []sql.MigrationInstruction) ([]string, error) {
		var sets []string
		for _, ins := range instructions {
			sets = append(sets, fmt.Sprintf("%s = %s", ins.TempColumnIdentifier, ins.TypeMigration.CastSQL(ins.TypeMigration)))
		}
		return []string{fmt.Sprintf("UPDATE %s SET %s", table.Identifier, strings.Join(sets, ", "))}, nil
	},
	// One statement, since a DROP rewrites every row of the table.
	func(dialect sql.Dialect, table sql.Table, instructions []sql.MigrationInstruction) ([]string, error) {
		var cols []string
		for _, ins := range instructions {
			cols = append(cols, ins.TypeMigration.Identifier)
		}
		return []string{fmt.Sprintf("ALTER TABLE %s DROP (%s)", table.Identifier, strings.Join(cols, ", "))}, nil
	},
	sql.StdMigrationSteps[3],
	func(dialect sql.Dialect, table sql.Table, instructions []sql.MigrationInstruction) ([]string, error) {
		var mods []string
		for _, ins := range instructions {
			if ins.TypeMigration.NullableDDL != ins.TypeMigration.DDL {
				mods = append(mods, fmt.Sprintf("%s NOT NULL", ins.TypeMigration.Identifier))
			}
		}
		if len(mods) == 0 {
			return nil, nil
		}
		return []string{fmt.Sprintf("ALTER TABLE %s MODIFY (%s)", table.Identifier, strings.Join(mods, ", "))}, nil
	},
}

func (c *client) AlterTable(ctx context.Context, ta sql.TableAlter) (string, boilerplate.ActionApplyFn, error) {
	var stmts []string

	if len(ta.AddColumns) > 0 || len(ta.DropNotNulls) > 0 {
		var alterColumns strings.Builder
		if err := c.templates.alterTableColumns.Execute(&alterColumns, ta); err != nil {
			return "", nil, fmt.Errorf("rendering alter table columns statement: %w", err)
		}
		stmts = append(stmts, strings.TrimSpace(alterColumns.String()))
	}

	if len(ta.ColumnTypeChanges) > 0 {
		steps, err := sql.StdColumnTypeMigrations(ctx, c.ep.Dialect, ta.Table, ta.ColumnTypeChanges, columnMigrationSteps...)
		if err != nil {
			return "", nil, fmt.Errorf("rendering column migration steps: %w", err)
		}
		stmts = append(stmts, steps...)
	}

	return strings.Join(stmts, "\n"), func(ctx context.Context) error {
		for _, stmt := range stmts {
			if _, err := c.db.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("executing %q: %w", stmt, err)
			}
		}
		return nil
	}, nil
}

func (c *client) InstallFence(ctx context.Context, checkpoints sql.Table, fence sql.Fence) (sql.Fence, error) {
	return installFence(ctx, c.ep.Dialect, c.db, checkpoints, fence)
}

func (c *client) ExecStatements(ctx context.Context, statements []string) error {
	return sql.StdSQLExecStatements(ctx, c.db, statements)
}

func (c *client) MustRecreateResource(req *pm.Request_Apply, lastBinding, newBinding *pf.MaterializationSpec_Binding) (bool, error) {
	return false, nil
}

func (c *client) checkpointsIdentifier() string {
	return c.ep.Dialect.Identifier(c.ep.MetaCheckpoints.Path...)
}

func (c *client) ListCheckpointsEntries(ctx context.Context) ([]string, error) {
	return sql.ListCheckpointsEntries(ctx, c.db, c.checkpointsIdentifier())
}

func (c *client) DeleteCheckpointsEntry(ctx context.Context, taskName string) error {
	return sql.DeleteCheckpointsEntry(ctx, c.db, c.checkpointsIdentifier(), taskName)
}

// SnapshotTestTable names the columns of unquoted identifiers in lower case
// and reads integers as numbers rather than the driver's text, so that
// snapshots shared with other connectors compare equal.
func (c *client) SnapshotTestTable(ctx context.Context, path []string) ([]string, [][]any, error) {
	cols, rows, err := sql.SnapshotTestTable(ctx, c.db, c.ep.Dialect.Identifier(path...))
	if err != nil {
		return nil, nil, err
	}
	for i, col := range cols {
		if isSimpleIdentifier(col) && strings.ToUpper(col) == col {
			cols[i] = strings.ToLower(col)
		}
	}
	for _, row := range rows {
		for i, v := range row {
			if raw, ok := v.(json.RawMessage); ok {
				if n, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
					row[i] = n
				}
			}
		}
	}
	sql.SortRows(rows)
	return cols, rows, nil
}

func (c *client) Close() {
	c.db.Close()
}
