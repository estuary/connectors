package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

// Lineage is read back with SNOWFLAKE.CORE.GET_LINEAGE, through the SQL API.
// The lineage REST API has a read endpoint, but it answers with a server error
// for a table and refuses a namespace without a name. The SQL API takes the
// same key-pair token as the lineage endpoint, on the same host, and runs as
// the user's default role, as the lineage endpoint does.
//
// GET_LINEAGE needs a warehouse, and resumes one that is suspended. Its
// arguments must be constants or bind variables, so several tables are read in
// one statement by joining a call for each with UNION ALL.

// snowflakePublished lists what the task's node feeds: every dataset this task
// has published lineage into, with the run ID of its last accepted event. An
// external node's namespace is only in the DETAILS column.
const snowflakePublished = `SELECT TARGET_DETAILS:namespace::STRING, TARGET_OBJECT_DATABASE, TARGET_OBJECT_SCHEMA, TARGET_OBJECT_NAME, PROCESS:query_id::STRING
FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE(OBJECT_NAME => ?, OBJECT_DOMAIN => 'EXTERNAL', DIRECTION => 'DOWNSTREAM', MAX_DISTANCE => 1, NAMESPACE => ?))`

// snowflakeHeld lists every edge into one dataset: one of the account's
// tables, or an external node, which takes its namespace as well.
const (
	snowflakeHeldColumns = `SELECT SOURCE_DETAILS:namespace::STRING, SOURCE_OBJECT_DATABASE, SOURCE_OBJECT_SCHEMA, SOURCE_OBJECT_NAME, TARGET_DETAILS:namespace::STRING, TARGET_OBJECT_DATABASE, TARGET_OBJECT_SCHEMA, TARGET_OBJECT_NAME, PROCESS:query_id::STRING
FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE(OBJECT_NAME => ?, `
	snowflakeHeldTable    = snowflakeHeldColumns + `OBJECT_DOMAIN => 'TABLE', DIRECTION => 'UPSTREAM', MAX_DISTANCE => 1))`
	snowflakeHeldExternal = snowflakeHeldColumns + `OBJECT_DOMAIN => 'EXTERNAL', DIRECTION => 'UPSTREAM', MAX_DISTANCE => 1, NAMESPACE => ?))`
)

// node names one end of an edge from a row of GET_LINEAGE: one of the
// account's own objects by the names Snowflake stores, or an external node by
// its namespace and name. It reports false for anything else.
func (s *snowflakeSink) node(namespace, database, schema, name *string) (datasetID, bool) {
	switch {
	case name == nil:
		return datasetID{}, false
	case database != nil && schema != nil:
		return datasetID{Namespace: s.namespace, Name: snowflakeStoredFQN(*database, *schema, *name)}, true
	case namespace != nil:
		return datasetID{Namespace: *namespace, Name: *name}, true
	}
	return datasetID{}, false
}

func (s *snowflakeSink) published(ctx context.Context) (map[string]publishedTarget, error) {
	rows, err := s.query(ctx, snowflakePublished, []string{s.owner.Name, s.owner.Namespace})
	var privilege privilegeError
	if errors.Is(err, errNoSuchNode) {
		// The task's node exists only while something is published from it.
		return map[string]publishedTarget{}, nil
	} else if errors.As(err, &privilege) {
		// This read names nothing but the task's own node, so a refusal is of
		// the role, and no later attempt will pass.
		return nil, accountError{err}
	} else if err != nil {
		return nil, err
	}
	out := make(map[string]publishedTarget, len(rows))
	for _, r := range rows {
		if len(r) != 5 {
			return nil, fmt.Errorf("asked Snowflake for 5 columns of the lineage this task has published and got %d", len(r))
		}
		target, ok := s.node(r[0], r[1], r[2], r[3])
		if !ok || r[4] == nil {
			// Nothing else is expected downstream of the task's node. Whatever
			// this is, the task cannot name it to do anything about it.
			log.WithField("row", describeRow(r)).
				Warn("Snowflake listed lineage this task published without naming the table it is for, so that entry is skipped. The role may have lost sight of the table.")
			continue
		}
		out[s.key(target)] = publishedTarget{target: target, stamp: strings.ToLower(*r[4])}
	}
	return out, nil
}

func (s *snowflakeSink) held(ctx context.Context, targets []datasetID) (map[string][]heldEdge, error) {
	out := make(map[string][]heldEdge, len(targets))
	if len(targets) == 0 {
		return out, nil
	}

	var statements, binds []string
	for _, t := range targets {
		if _, here := s.locate(t); here {
			statements = append(statements, snowflakeHeldTable)
			binds = append(binds, snowflakeStoredFQN(snowflakeStoredNames(t.Name)...))
		} else {
			statements = append(statements, snowflakeHeldExternal)
			binds = append(binds, t.Name, t.Namespace)
		}
	}
	rows, err := s.query(ctx, strings.Join(statements, "\nUNION ALL\n"), binds)
	var rejected rejectedError
	var privilege privilegeError
	if errors.As(err, &privilege) {
		// Possibly about one table and not the role, so it is these targets'
		// problem, and the rest of the catalog carries on.
		return nil, rejectedError{err: err}
	} else if errors.As(err, &rejected) && rejected.unresolved && len(targets) > 1 {
		// One dataset that cannot be found fails the whole statement. Reading
		// them one at a time finds which.
		for _, t := range targets {
			one, err := s.held(ctx, []datasetID{t})
			if err != nil {
				return nil, err
			}
			for k, v := range one {
				out[k] = v
			}
		}
		return out, nil
	} else if errors.As(err, &rejected) && rejected.unresolved {
		return out, nil
	} else if err != nil {
		return nil, err
	}

	for _, t := range targets {
		out[s.key(t)] = []heldEdge{}
	}
	for _, r := range rows {
		if len(r) != 9 {
			return nil, fmt.Errorf("asked Snowflake for 9 columns of the lineage it holds and got %d", len(r))
		}
		source, ok := s.node(r[0], r[1], r[2], r[3])
		target, found := s.node(r[4], r[5], r[6], r[7])
		if !ok || !found {
			// Neither one of the account's objects nor an external node, so not
			// something this connector publishes.
			continue
		}
		var runID string
		if r[8] != nil {
			runID = *r[8]
		}
		anchor := source == s.owner
		out[s.key(target)] = append(out[s.key(target)], heldEdge{
			edge: edge{Source: source, Target: target},
			// The edge from the task's own node is the task's whoever sent it.
			owned:  anchor || s.owns(runID),
			anchor: anchor,
		})
	}
	return out, nil
}

func describeRow(r []*string) string {
	parts := make([]string, len(r))
	for i, v := range r {
		if v != nil {
			parts[i] = *v
		}
	}
	return strings.Join(parts, " ")
}

// statementResult is one page of a SQL API result. Every value is a string or
// null.
type statementResult struct {
	Handle   string      `json:"statementHandle"`
	Data     [][]*string `json:"data"`
	Metadata struct {
		Partitions []json.RawMessage `json:"partitionInfo"`
	} `json:"resultSetMetaData"`
}

// query runs one statement and returns its rows. Every bind is text.
func (s *snowflakeSink) query(ctx context.Context, statement string, binds []string) ([][]*string, error) {
	request := map[string]any{"statement": statement, "timeout": 60}
	if s.warehouse != "" {
		request["warehouse"] = s.warehouse
	}
	if len(binds) > 0 {
		bindings := make(map[string]any, len(binds))
		for i, v := range binds {
			bindings[strconv.Itoa(i+1)] = map[string]string{"type": "TEXT", "value": v}
		}
		request["bindings"] = bindings
	}
	body, err := json.Marshal(request)
	if err != nil {
		return nil, rejectedError{err: fmt.Errorf("marshalling statement: %w", err)}
	}

	var first statementResult
	res, err := s.do(ctx, http.MethodPost, s.statements, body, &first)
	for err == nil && res.status == http.StatusAccepted {
		// Still running. The answer names the statement, whose result is
		// fetched once it is ready.
		handle := first.Handle
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
		first = statementResult{}
		res, err = s.do(ctx, http.MethodGet, s.statements+"/"+handle, nil, &first)
	}
	if err != nil {
		return nil, err
	} else if !res.ok() {
		return nil, s.statementError(res)
	}

	rows := first.Data
	for i := 1; i < len(first.Metadata.Partitions); i++ {
		var page statementResult
		res, err := s.do(ctx, http.MethodGet, fmt.Sprintf("%s/%s?partition=%d", s.statements, first.Handle, i), nil, &page)
		if err != nil {
			return nil, err
		} else if !res.ok() {
			return nil, s.statementError(res)
		}
		rows = append(rows, page.Data...)
	}
	return rows, nil
}

// errNoSuchNode is what a statement fails with when it reads the lineage of
// an external node nothing has been published from or into.
var errNoSuchNode = errors.New("no such external node")

// privilegeError is a statement Snowflake would not let the role run. Whether
// that is the role's standing or one object's grants depends on what the
// statement named, so the caller decides what it means.
type privilegeError struct{ err error }

func (e privilegeError) Error() string { return e.err.Error() }
func (e privilegeError) Unwrap() error { return e.err }

// statementError classifies what the SQL API answered to a statement it did
// not run.
func (s *snowflakeSink) statementError(res snowflakeResponse) error {
	message := strings.ToLower(res.message)
	switch {
	case res.code == snowflakeNoWarehouse:
		return accountError{s.noWarehouse(res)}
	case strings.Contains(message, "external node not found"):
		return rejectedError{err: fmt.Errorf("%w: %w", errNoSuchNode, res), unresolved: true}
	case res.code == snowflakeNoSuchObject:
		return rejectedError{err: res, unresolved: true}
	case res.sqlState == "42501", strings.Contains(message, "insufficient privileges"):
		return privilegeError{fmt.Errorf("Snowflake would not let the user's default role read lineage: check that it holds VIEW LINEAGE on the account, which every role has through PUBLIC unless it was revoked: %w", res)}
	}
	if err := s.refusal(res, "VIEW LINEAGE"); err != nil {
		return err
	}
	return res
}

func (s *snowflakeSink) noWarehouse(cause error) error {
	fix := "give the Snowflake user a default warehouse or set the destination's warehouse"
	if s.warehouse != "" {
		fix = fmt.Sprintf("check that warehouse %q exists", s.warehouse)
	}
	err := fmt.Errorf("Snowflake has no warehouse to read lineage back with: %s, and check that the user's default role has USAGE on it", fix)
	if cause != nil {
		return fmt.Errorf("%w: %w", err, cause)
	}
	return err
}
