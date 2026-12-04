package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	boilerplate "github.com/estuary/connectors/source-boilerplate"
	st "github.com/estuary/connectors/source-boilerplate/testing"
	"github.com/stretchr/testify/require"
)

// TestBinaryCursorRejected verifies that binary columns cannot be used as cursor columns.
// Binary types don't survive JSON serialization round-trip correctly - []byte becomes
// a base64 string which DB2 won't accept as a binary parameter.
func TestBinaryCursorRejected(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY NOT NULL,
        cursor_col VARBINARY(10),
        data VARCHAR(100)
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	// Use the VARBINARY column as the cursor instead of ID
	setResourceCursor(t, cs.Bindings[0], "CURSOR_COL")

	// Insert rows
	for _, row := range [][]any{
		{1, []byte{0x00, 0x01}, "first"},
		{2, []byte{0x00, 0x02}, "second"},
		{3, []byte{0x00, 0x03}, "third"},
	} {
		executeControlQuery(t, control, fmt.Sprintf(`INSERT INTO %s (id, cursor_col, data) VALUES (?, ?, ?)`, tableName), row...)
	}

	// Capture should fail with an error about binary cursor columns
	setShutdownAfterQuery(t, true)
	cs.Capture(ctx, t, nil)

	// Check that we got an error about binary cursor columns
	if len(cs.Errors) == 0 {
		t.Fatalf("expected error when using binary cursor column, got success")
	}
	var foundExpectedError bool
	for _, err := range cs.Errors {
		if strings.Contains(err.Error(), "binary column types") && strings.Contains(err.Error(), "cannot be used as cursor columns") {
			foundExpectedError = true
			t.Logf("correctly rejected binary cursor column with error: %v", err)
			break
		}
	}
	if !foundExpectedError {
		t.Fatalf("expected error about binary cursor columns, got: %v", cs.Errors)
	}
}

// TestCaptureWithTwoColumnCursor exercises the use-case of a capture using
// a multiple-column compound cursor.
func TestCaptureWithTwoColumnCursor(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY NOT NULL,
        major INTEGER,
        minor INTEGER,
        data VARCHAR(100)
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "MAJOR", "MINOR")

	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)

		// First batch with lower version numbers
		for _, row := range [][]any{
			{0, 1, 1, "v1.1"}, {1, 1, 2, "v1.2"}, {2, 1, 3, "v1.3"},
			{3, 2, 1, "v2.1"}, {4, 2, 2, "v2.2"}, {5, 2, 3, "v2.3"},
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?, ?)", tableName), row...)
		}
		cs.Capture(ctx, t, nil)

		// Second batch with higher version numbers
		for _, row := range [][]any{
			{6, 0, 9, "Value ignored because major is too small"},
			{7, 2, 0, "Value ignored because minor is too small"},
			{8, 3, 1, "v3.1"}, {9, 3, 2, "v3.2"}, {10, 3, 3, "v3.3"},
			{11, 4, 1, "v4.1"}, {12, 4, 2, "v4.2"}, {13, 4, 3, "v4.3"},
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?, ?)", tableName), row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestCaptureWithNullCursor exercises the handling of NULL values in cursor columns.
func TestCaptureWithNullCursor(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY NOT NULL, data VARCHAR(100), sort_col INTEGER)")

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "SORT_COL")
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		// First batch with mix of NULL and non-NULL cursor values
		for _, row := range []string{
			"(0, 'Value with NULL cursor', NULL)",
			"(1, 'Value with cursor 10', 10)",
			"(2, 'Another NULL cursor', NULL)",
			"(3, 'Value with cursor 20', 20)",
			"(4, 'Third NULL cursor', NULL)",
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data, sort_col) VALUES %s", tableName, row))
		}
		cs.Capture(ctx, t, nil)

		// Second batch testing NULL handling after initial cursor
		for _, row := range []string{
			"(5, 'Late NULL cursor', NULL)",   // Will not be captured
			"(6, 'Value with cursor 15', 15)", // Will not be captured (cursor 20 is already seen)
			"(7, 'Value with cursor 25', 25)",
			"(8, 'Another late NULL', NULL)", // Will not be captured
			"(9, 'Final value cursor 30', 30)",
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data, sort_col) VALUES %s", tableName, row))
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestNonexistentCursor exercises the situation of a capture whose configured
// cursor column doesn't actually exist.
func TestNonexistentCursor(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(id INTEGER PRIMARY KEY NOT NULL, data CLOB)`)
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data) VALUES (1, 'hello'), (2, 'world')", tableName))

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "UPDATED_AT") // Nonexistent column

	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestTimestampCursorRoundTrip tests that TIMESTAMP column values used as cursors
// are correctly round-tripped back to the database for incremental queries.
func TestTimestampCursorRoundTrip(t *testing.T) {
	var ctx, control = context.Background(), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(id INTEGER PRIMARY KEY NOT NULL, data VARCHAR(100), updated_at TIMESTAMP)`)

	for _, tc := range []struct {
		name     string
		timezone string
	}{
		{"UTC", "UTC"},
		{"Chicago", "America/Chicago"},
		{"PositiveOffset", "+04:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cs = testCaptureSpec(t)
			cs.EndpointSpec.(*Config).Advanced.Timezone = tc.timezone
			cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
			setResourceCursor(t, cs.Bindings[0], "UPDATED_AT")

			setShutdownAfterQuery(t, true)
			baseTime := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

			// Clear the table before each timezone test
			control.Exec(fmt.Sprintf("DELETE FROM %s", tableName))

			// Initial batch of rows
			for i := range 5 {
				executeControlQuery(t, control, fmt.Sprintf(
					"INSERT INTO %s (id, data, updated_at) VALUES (?, ?, ?)", tableName),
					i, fmt.Sprintf("Initial row %d", i), baseTime.Add(time.Duration(i)*time.Minute))
			}
			cs.Capture(ctx, t, nil)

			// Second batch to be captured using cursor
			for i := 5; i < 10; i++ {
				executeControlQuery(t, control, fmt.Sprintf(
					"INSERT INTO %s (id, data, updated_at) VALUES (?, ?, ?)", tableName),
					i, fmt.Sprintf("Second batch row %d", i), baseTime.Add(time.Duration(i)*time.Minute))
			}
			cs.Capture(ctx, t, nil)

			cupaloy.SnapshotT(t, cs.Summary())
		})
	}
}

// TestDecimalCursorRoundTrip tests that DECIMAL column values used as cursors
// are correctly round-tripped back to the database for incremental queries.
func TestDecimalCursorRoundTrip(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
		id INTEGER PRIMARY KEY NOT NULL,
		data VARCHAR(100),
		sequence DECIMAL(18,2)
	)`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "SEQUENCE")
	setShutdownAfterQuery(t, true)

	for i := range 5 {
		executeControlQuery(t, control, fmt.Sprintf(
			"INSERT INTO %s (id, data, sequence) VALUES (?, ?, ?)", tableName),
			i, fmt.Sprintf("Initial row %d", i), float64(100+i*10)+0.50)
	}
	cs.Capture(ctx, t, nil)
	for i := 5; i < 10; i++ {
		executeControlQuery(t, control, fmt.Sprintf(
			"INSERT INTO %s (id, data, sequence) VALUES (?, ?, ?)", tableName),
			i, fmt.Sprintf("Second batch row %d", i), float64(100+i*10)+0.50)
	}
	cs.Capture(ctx, t, nil)
	cupaloy.SnapshotT(t, cs.Summary())
}

// TestIntegerCursorRoundTrip tests that INTEGER column values used as cursors
// are correctly round-tripped back to the database for incremental queries.
func TestIntegerCursorRoundTrip(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
		id INTEGER PRIMARY KEY NOT NULL,
		data VARCHAR(100),
		sequence INTEGER
	)`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "SEQUENCE")
	setShutdownAfterQuery(t, true)

	for i := range 5 {
		executeControlQuery(t, control, fmt.Sprintf(
			"INSERT INTO %s (id, data, sequence) VALUES (?, ?, ?)", tableName),
			i, fmt.Sprintf("Initial row %d", i), 100+i*10)
	}
	cs.Capture(ctx, t, nil)
	for i := 5; i < 10; i++ {
		executeControlQuery(t, control, fmt.Sprintf(
			"INSERT INTO %s (id, data, sequence) VALUES (?, ?, ?)", tableName),
			i, fmt.Sprintf("Second batch row %d", i), 100+i*10)
	}
	cs.Capture(ctx, t, nil)
	cupaloy.SnapshotT(t, cs.Summary())
}

// TestStringCursorRoundTrip tests that VARCHAR column values used as cursors
// are correctly round-tripped back to the database for incremental queries.
func TestStringCursorRoundTrip(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
		id INTEGER PRIMARY KEY NOT NULL,
		data VARCHAR(100),
		version VARCHAR(20)
	)`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "VERSION")
	setShutdownAfterQuery(t, true)

	// Use lexicographically ordered version strings
	versions := []string{"v1.0.0", "v1.0.1", "v1.0.2", "v1.1.0", "v1.1.1", "v2.0.0", "v2.0.1", "v2.1.0", "v2.1.1", "v3.0.0"}

	for i := range 5 {
		executeControlQuery(t, control, fmt.Sprintf(
			"INSERT INTO %s (id, data, version) VALUES (?, ?, ?)", tableName),
			i, fmt.Sprintf("Initial row %d", i), versions[i])
	}
	cs.Capture(ctx, t, nil)
	for i := 5; i < 10; i++ {
		executeControlQuery(t, control, fmt.Sprintf(
			"INSERT INTO %s (id, data, version) VALUES (?, ?, ?)", tableName),
			i, fmt.Sprintf("Second batch row %d", i), versions[i])
	}
	cs.Capture(ctx, t, nil)
	cupaloy.SnapshotT(t, cs.Summary())
}

// captureStreamCheckpoints runs a capture and returns the state of its first
// binding as of each checkpoint which has cursor values.
func captureStreamCheckpoints(ctx context.Context, t *testing.T, cs *st.CaptureSpec) []streamState {
	t.Helper()
	var checkpoints []streamState
	cs.Capture(ctx, t, func(data json.RawMessage) {
		var state captureState
		if err := json.Unmarshal(data, &state); err != nil || state.Streams == nil {
			return // Not a checkpoint
		}
		var stream = state.Streams[boilerplate.StateKey(cs.Bindings[0].StateKey)]
		if stream != nil && len(stream.CursorValues) > 0 {
			checkpoints = append(checkpoints, *stream)
		}
	})
	require.Empty(t, cs.Errors)
	return checkpoints
}

// insertTestRows inserts rows of integer values in multi-row statements.
func insertTestRows(t *testing.T, control *sql.DB, tableName string, rows []string) {
	t.Helper()
	for chunk := range slices.Chunk(rows, 500) {
		executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES %s", tableName, strings.Join(chunk, ", ")))
	}
}

// TestCheckpointBetweenCursorValues verifies that a partial-progress checkpoint is
// only taken between two distinct cursor values. A query resumed from a checkpoint
// taken inside a run of equal cursor values would skip the rest of that run.
func TestCheckpointBetweenCursorValues(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY NOT NULL, sort_col INTEGER)")
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "SORT_COL")
	setShutdownAfterQuery(t, true)

	// Rows come in runs which share a cursor value. A checkpoint comes due in the
	// middle of the second run, so it has to wait for that run to end.
	var runLengths = []int{documentsPerCheckpoint / 2, documentsPerCheckpoint, documentsPerCheckpoint / 2}
	var rows []string
	var rowsThroughCursor []int64 // The number of rows whose cursor is at most the index
	for cursor, runLength := range runLengths {
		for range runLength {
			rows = append(rows, fmt.Sprintf("(%d, %d)", len(rows), cursor))
		}
		rowsThroughCursor = append(rowsThroughCursor, int64(len(rows)))
	}
	insertTestRows(t, control, tableName, rows)

	var partialCheckpoints int
	for _, checkpoint := range captureStreamCheckpoints(ctx, t, cs) {
		// The resume query reads rows whose cursor is greater than the checkpointed
		// one, so every row up to and including that cursor must be counted already.
		var cursor = int(checkpoint.CursorValues[0].(float64))
		require.Equal(t, rowsThroughCursor[cursor], checkpoint.DocumentCount, "checkpoint at cursor %d", cursor)
		if checkpoint.DocumentCount < int64(len(rows)) {
			partialCheckpoints++
		}
	}
	require.NotZero(t, partialCheckpoints, "expected a partial-progress checkpoint as well as the final one")
}

// TestNullCursorNotCheckpointedMidQuery verifies that a partial-progress checkpoint
// never persists a NULL cursor value, and that a capture resumed from one captures
// every row the checkpoint doesn't count.
func TestNullCursorNotCheckpointedMidQuery(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY NOT NULL, major INTEGER, minor INTEGER)")
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "MAJOR", "MINOR")
	setShutdownAfterQuery(t, true)

	// The default template sorts NULL first, so the rows with a NULL major are read
	// before the others. Each of them has a distinct minor, so every one is a boundary
	// between cursor values and a partial-progress checkpoint comes due among them.
	// Without the check, that checkpoint would save a NULL major.
	var nullRows, nonNullRows = documentsPerCheckpoint + 500, documentsPerCheckpoint + 500
	var rows []string
	for i := range nullRows {
		rows = append(rows, fmt.Sprintf("(%d, NULL, %d)", len(rows), i))
	}
	for i := range nonNullRows {
		rows = append(rows, fmt.Sprintf("(%d, %d, 0)", len(rows), i))
	}
	insertTestRows(t, control, tableName, rows)

	var partialCheckpoints []streamState
	for _, checkpoint := range captureStreamCheckpoints(ctx, t, cs) {
		if checkpoint.DocumentCount == int64(len(rows)) {
			continue // The end of the query, which no query resumes from
		}
		require.NotContains(t, checkpoint.CursorValues, nil, "persisted a NULL cursor value partway through the query")
		partialCheckpoints = append(partialCheckpoints, checkpoint)
	}
	require.NotEmpty(t, partialCheckpoints, "expected a partial-progress checkpoint as well as the final one")

	// Restart the capture from the first partial-progress checkpoint. The resume
	// query must reach every row which that checkpoint doesn't count.
	var resumeFrom = partialCheckpoints[0]
	var checkpointJSON, err = marshalStreamState(boilerplate.StateKey(cs.Bindings[0].StateKey), &resumeFrom)
	require.NoError(t, err)
	cs.Checkpoint = checkpointJSON
	var resumedDocuments int64
	cs.Capture(ctx, t, func(data json.RawMessage) {
		var document struct {
			Meta json.RawMessage `json:"_meta"`
		}
		if err := json.Unmarshal(data, &document); err == nil && document.Meta != nil {
			resumedDocuments++
		}
	})
	require.Empty(t, cs.Errors)
	require.Equal(t, int64(len(rows))-resumeFrom.DocumentCount, resumedDocuments, "rows captured after resuming from cursor %v", resumeFrom.CursorValues)
}
