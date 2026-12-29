package sql

import (
	"bytes"
	"cmp"
	"context"
	stdsql "database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"text/template"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	testutil "github.com/estuary/connectors/materialize-boilerplate/testutil"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

//go:generate ../materialize-boilerplate/testdata/generate-spec-proto.sh testdata/flow.yaml

// snapshotPath is a common set of test snapshots that may be used by SQL materialization connectors
// that produce standard snapshots.
var snapshotPath = "../materialize-sql/.snapshots"

// RuntimeConfig configures how a materialization integration test drives the
// runtime, notably its shard count. See the testutil type of the same name.
type RuntimeConfig = testutil.RuntimeConfig

// SanitizeCheckpointHashes returns a sanitizer for connector values derived by
// hashing the runtime checkpoint. See the testutil function of the same name.
func SanitizeCheckpointHashes(pattern, placeholder string) func(string) string {
	return testutil.SanitizeCheckpointHashes(pattern, placeholder)
}

func RunMaterializationTest[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	source string,
	makeResourceFn func(string, bool) RC,
	actionDescSanitizers []func(string) string,
	runtime RuntimeConfig,
) {
	testutil.RunMaterializationTest(t, driver.NewMaterializer, source, makeResourceFn, actionDescSanitizers, runtime)
}

// PrepareTestTask renames a task and its resources for one test run. See the
// testutil function of the same name.
func PrepareTestTask[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	bundled []byte,
	taskName string,
	cfg EC,
	makeResourceFn func(string, bool) RC,
	runtime RuntimeConfig,
) testutil.TestTask {
	t.Helper()
	return testutil.PrepareTestTask(t, driver.NewMaterializer, bundled, taskName, cfg, makeResourceFn, runtime)
}

func RunApplyTest[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	sourcePath string,
	makeResourceFn func(string, bool) RC,
) {
	testutil.RunApplyTest(t, driver, driver.NewMaterializer, sourcePath, makeResourceFn, testutil.RuntimeConfig{})
}

// RunApplyDrainTest verifies the two-iteration Apply drain of a post-commit
// apply connector. See the testutil function of the same name.
func RunApplyDrainTest[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	cfg EC,
	res RC,
	seedPending func(t *testing.T, appliedSpec *pf.MaterializationSpec) json.RawMessage,
	verifyDrained func(t *testing.T, appliedSpec *pf.MaterializationSpec, colNames []string, rows [][]any),
) {
	testutil.RunApplyDrainTest(t, driver, driver.NewMaterializer, cfg, res, seedPending, verifyDrained)
}

// DrainSeedInsertQuery builds an INSERT statement adding a single row to the
// applied base specification's resource, covering every selected field. It
// serves as the staged work of a committed-but-unacknowledged transaction
// when seeding connector state for RunApplyDrainTest: post-commit apply SQL
// connectors persist the queries of a staged transaction in their state and
// execute them during Acknowledge. Identifiers are quoted and fields
// translated by the connector's own dialect; jsonLiteral is the dialect's
// expression for a JSON/object value.
func DrainSeedInsertQuery[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	cfg EC,
	appliedSpec *pf.MaterializationSpec,
	jsonLiteral string,
) string {
	t.Helper()
	ctx := context.Background()

	flags, err := boilerplate.ResolveFlags(cfg, appliedSpec)
	require.NoError(t, err)

	m, err := driver.NewMaterializer(ctx, "apply-drain-seed", cfg, flags)
	require.NoError(t, err)
	defer m.Close(ctx)
	s, ok := m.(*sqlMaterialization[EC, RC])
	require.True(t, ok)
	dialect := s.endpoint.Dialect

	// Literals for the fields of the testutil drain fixture specs
	// (validate_apply_test_cases base.flow.proto).
	literals := map[string]string{
		"key":                  "'k1'",
		"flow_published_at":    "CURRENT_TIMESTAMP",
		"_meta/flow_truncated": "false",
		"optionalBoolean":      "true",
		"requiredBoolean":      "true",
		"optionalInteger":      "2",
		"requiredInteger":      "1",
		"optionalString":       "'opt'",
		"requiredString":       "'req'",
		"optionalObject":       jsonLiteral,
		"requiredObject":       jsonLiteral,
		"second_root":          jsonLiteral,
		"flow_document":        jsonLiteral,
	}

	b := appliedSpec.Bindings[0]
	fields := append(append([]string{}, b.FieldSelection.Keys...), b.FieldSelection.Values...)
	if b.FieldSelection.Document != "" {
		fields = append(fields, b.FieldSelection.Document)
	}

	var cols, vals []string
	for _, f := range fields {
		lit, ok := literals[f]
		require.True(t, ok, "no seed literal for selected field %q", f)
		cols = append(cols, dialect.Identifier(dialect.ColumnLocator(f)))
		vals = append(vals, lit)
	}

	return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s",
		dialect.Identifier(b.ResourcePath...),
		strings.Join(cols, ", "),
		strings.Join(vals, ", "))
}

func RunMigrationTest[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	sourcePath string,
	makeResourceFn func(string, bool) RC,
	actionDescSanitizers []func(string) string,
) {
	testutil.RunMigrationTest(t, driver.NewMaterializer, sourcePath, makeResourceFn, actionDescSanitizers, testutil.RuntimeConfig{})
}

// RunKeyChangeMigrationTest verifies that a KeyChangeInPlace endpoint keeps
// its table and data through a group-by changing backfill.
func RunKeyChangeMigrationTest[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	sourcePath string,
	makeResourceFn func(string, bool) RC,
	actionDescSanitizers []func(string) string,
) {
	testutil.RunKeyChangeMigrationTest(t, driver, driver.NewMaterializer, sourcePath, makeResourceFn, actionDescSanitizers)
}

// FeatureFlagMigrationPhase is one apply of a RunFeatureFlagMigrationTest.
type FeatureFlagMigrationPhase = testutil.FeatureFlagMigrationPhase

// RunFeatureFlagMigrationTest applies a binding repeatedly against the same
// resource, changing the endpoint's feature flags between phases, to verify
// migrations driven by a feature flag change (e.g. flow_document migrating
// between JSON and text as objects_and_arrays_as_json is toggled).
func RunFeatureFlagMigrationTest[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	sourcePath string,
	makeResourceFn func(string, bool) RC,
	phases []FeatureFlagMigrationPhase,
	actionDescSanitizers []func(string) string,
) {
	testutil.RunFeatureFlagMigrationTest(t, driver.NewMaterializer, sourcePath, makeResourceFn, phases, actionDescSanitizers)
}

// RunFencingTest is a generalized form of test cases over fencing behavior,
// which ought to function with any Client implementation.
func RunFencingTest[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]](
	t *testing.T,
	driver *Driver[EC, RC],
	sourcePath string,
	makeResourceFn func(string, bool) RC,
	createTableTpl *template.Template,
	updateFence func(context.Context, Client, Fence) error,
) {
	testutil.SkipRuntimeV1(t)

	// runTest takes zero or more key range fixtures, followed by a final pair
	// which is the key range under test.
	var runTest = func(t *testing.T, taskName string, cfg EC, ranges ...uint32) {
		var ctx = context.Background()
		tsSuffix := fmt.Sprintf("_flow_test_%d", time.Now().Unix())
		rngSuffix := "_" + uuid.NewString()[:8] + tsSuffix

		checkpointsTable := "temp_test_fencing_checkpoints" + rngSuffix

		// The fencing harness has no runtime spec to take a creation date from,
		// so date-gated flags resolve as they do for a brand-new task.
		parsedFlags, err := boilerplate.ResolveFlags(cfg, &pf.MaterializationSpec{})
		require.NoError(t, err)

		ep, err := driver.NewEndpoint(ctx, cfg, parsedFlags)
		require.NoError(t, err)

		m, err := driver.NewMaterializer(ctx, taskName, cfg, parsedFlags)
		require.NoError(t, err)

		dialect := ep.Dialect
		checkpointsRes := makeResourceFn(checkpointsTable, false).WithDefaults(cfg)
		checkpointsPath, _, err := checkpointsRes.Parameters()
		require.NoError(t, err)

		client, err := ep.NewClient(ctx, taskName, ep)
		require.NoError(t, err)

		var metaShape = FlowCheckpointsTable(checkpointsPath)
		metaShape.Path = checkpointsPath
		metaTable, err := ResolveTable(*metaShape, dialect)
		require.NoError(t, err)

		defer func() {
			testutil.CleanupTestResources(t, ctx, m, [][]string{checkpointsPath}, tsSuffix)
		}()

		createSQL, err := RenderTableTemplate(metaTable, createTableTpl)
		require.NoError(t, err)
		err = client.ExecStatements(ctx, []string{createSQL})
		require.NoError(t, err)

		var fixtures = ranges[:len(ranges)-2]
		var testCase = ranges[len(ranges)-2:]

		for i := 0; i*2 < len(fixtures); i++ {
			var _, err = client.InstallFence(ctx, metaTable, Fence{
				TablePath:       metaShape.Path,
				Materialization: "the/materialization",
				KeyBegin:        ranges[i*2],
				KeyEnd:          ranges[i*2+1],
				Fence:           5,
				Checkpoint:      bytes.Repeat([]byte{byte(i + 1)}, 10),
			})
			require.NoError(t, err)
		}

		// Add an extra fixture from a different materialization.
		_, err = client.InstallFence(ctx, metaTable, Fence{
			TablePath:       metaShape.Path,
			Materialization: "other/one",
			KeyBegin:        0,
			KeyEnd:          math.MaxUint32,
			Fence:           99,
			Checkpoint:      []byte("other-checkpoint"),
		})
		require.NoError(t, err)

		dump1, err := testutil.SnapshotResource(ctx, m, checkpointsPath)
		require.NoError(t, err)

		// Install the fence under test
		fence, err := client.InstallFence(ctx, metaTable, Fence{
			TablePath:       metaShape.Path,
			Materialization: "the/materialization",
			KeyBegin:        testCase[0],
			KeyEnd:          testCase[1],
			Fence:           0,
			Checkpoint:      nil,
		})
		require.NoError(t, err)

		dump2, err := testutil.SnapshotResource(ctx, m, checkpointsPath)
		require.NoError(t, err)

		// Update it once.
		fence.Checkpoint = append(fence.Checkpoint, []byte{0, 0, 0, 0, 0, 0, 0, 0}...)
		require.NoError(t, updateFence(ctx, client, fence))

		dump3, err := testutil.SnapshotResource(ctx, m, checkpointsPath)
		require.NoError(t, err)

		snapshotter := cupaloy.New(cupaloy.SnapshotSubdirectory(snapshotPath))

		snapshotter.SnapshotT(t,
			"After installing fixtures:\n"+dump1+
				"\nAfter install fence under test:\n"+dump2+
				"\nAfter update:\n"+dump3)
	}

	testutil.RunTestAllTasks(t, sourcePath, func(t *testing.T, _ []byte, taskName string, cfg EC) {
		// If a fence exactly matches a checkpoint, we'll fence that checkpoint and its parent
		// but not siblings. The used checkpoint is that of the exact match.
		t.Run("exact match", func(t *testing.T) {
			runTest(t, taskName, cfg,
				0, 99, // Unrelated sibling.
				100, 199, // Exactly matched.
				200, 299, // Unrelated sibling.
				0, 1000, // Old parent.
				100, 199)
		})
		// If a fence sub-divides a parent, we'll fence the parent and grand parent
		// but not siblings of the parent. The checkpoint is the younger parent.
		t.Run("split from parent", func(t *testing.T) {
			runTest(t, taskName, cfg,
				0, 499, // Younger uncle.
				500, 799, // Younger parent.
				800, 1000, // Other uncle.
				0, 1000, // Grand parent.
				500, 599)
		})
		// If a new range straddles existing ranges (this shouldn't ever happen),
		// we'll fence the straddled ranges while taking the checkpoint of the parent.
		t.Run("straddle", func(t *testing.T) {
			runTest(t, taskName, cfg,
				0, 499,
				500, 1000,
				0, 1000,
				400, 599)
		})
		// If a new range covers another (this also shouldn't ever happen),
		// it takes the checkpoint of its parent while also fencing the covered sub-range.
		t.Run("covered child", func(t *testing.T) {
			runTest(t, taskName, cfg,
				100, 199,
				0, 1000,
				100, 800)
		})
	})
}

//go:embed testdata/generated_specs
var testFS embed.FS

// TestTemplates is the set of templates that may be rendered for testing.
// TableTemplates is required but the rest are optional.
type TestTemplates struct {
	// TableTemplates are all templates that take a Table as input for
	// rendering.
	TableTemplates []*template.Template
	// TplAddColumns is a template that adds one or more columns to a table.
	TplAddColumns *template.Template
	// TplDropNotNulls is a template that drops one or more NOT NULL
	// constraints.
	TplDropNotNulls *template.Template
	// TplCombinedAlter is a template that combines adding columns and dropping
	// NOT NULL constraints.
	TplCombinedAlter *template.Template
	// TplInstallFence is a template that installs a fence.
	TplInstallFence *template.Template
	// TplUpdateFence is a template that updates a fence.
	TplUpdateFence *template.Template
}

// RunSqlGenTests runs a standardized materialization spec against the provided
// templates. The snapshot builder and generated tables are returned so that
// callers can run additional tests if needed.
func RunSqlGenTests(
	t *testing.T,
	dialect Dialect,
	newPath func(table string) []string,
	templates TestTemplates,
) (*strings.Builder, []Table) {
	specBytes, err := testFS.ReadFile("testdata/generated_specs/flow.proto")
	require.NoError(t, err)
	var spec pf.MaterializationSpec
	require.NoError(t, spec.Unmarshal(specBytes))

	tables := []Table{}
	for idx, delta := range []bool{false, true} {
		shape := BuildTableShape(
			spec.Name.String(),
			spec.Bindings[idx],
			idx,
			newPath(spec.Bindings[idx].ResourcePath[0]),
			delta,
		)
		if idx == 1 {
			// The delta updates case.
			shape.Document = nil
		}

		table, err := ResolveTable(shape, dialect)
		require.NoError(t, err)
		tables = append(tables, table)
	}

	var snap strings.Builder

	for _, tpl := range templates.TableTemplates {
		for _, tbl := range tables {
			var testcase = tbl.Identifier + " " + tpl.Name()
			snap.WriteString("--- Begin " + testcase + " ---\n")
			require.NoError(t, tpl.Execute(&snap, &tbl))
			snap.WriteString("--- End " + testcase + " ---\n\n")
		}
	}

	addCols := []Column{
		{Identifier: "first_new_column", MappedType: MappedType{BareDDL: "STRING", NullableDDL: "STRING"}},
		{Identifier: "second_new_column", MappedType: MappedType{BareDDL: "BOOL", NullableDDL: "BOOL"}},
	}
	dropNotNulls := []boilerplate.ExistingField{
		{
			Name:               "first_required_column",
			Nullable:           true,
			Type:               "string",
			CharacterMaxLength: 0,
		},
		{
			Name:               "second_required_column",
			Nullable:           true,
			Type:               "bool",
			CharacterMaxLength: 0,
		},
	}

	for _, testcase := range []struct {
		name         string
		addColumns   []Column
		dropNotNulls []boilerplate.ExistingField
		tpl          *template.Template
	}{
		{
			name:         "alter table add columns and drop not nulls",
			addColumns:   addCols,
			dropNotNulls: dropNotNulls,
			tpl:          templates.TplCombinedAlter,
		},
		{
			name:       "alter table add columns",
			addColumns: addCols,
			tpl:        templates.TplAddColumns,
		},
		{
			name:         "alter table drop not nulls",
			dropNotNulls: dropNotNulls,
			tpl:          templates.TplDropNotNulls,
		},
	} {
		if testcase.tpl == nil {
			continue
		}

		snap.WriteString("--- Begin " + testcase.name + " ---\n")
		require.NoError(t, testcase.tpl.Execute(&snap, TableAlter{
			Table:        tables[0],
			AddColumns:   testcase.addColumns,
			DropNotNulls: testcase.dropNotNulls,
		}))
		snap.WriteString("--- End " + testcase.name + " ---\n\n")
	}

	var fence = Fence{
		TablePath:       TablePath{"path", "to", "checkpoints"},
		Checkpoint:      []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
		Fence:           123,
		Materialization: pf.Materialization("some/Materialization"),
		KeyBegin:        0x00112233,
		KeyEnd:          0xffeeddcc,
	}

	if tpl := templates.TplInstallFence; tpl != nil {
		snap.WriteString("--- Begin Fence Install ---\n")
		require.NoError(t, tpl.Execute(&snap, fence))
		snap.WriteString("--- End Fence Install ---\n\n")
	}

	if tpl := templates.TplUpdateFence; tpl != nil {
		snap.WriteString("--- Begin Fence Update ---")
		require.NoError(t, tpl.Execute(&snap, fence))
		snap.WriteString("--- End Fence Update ---\n\n")
	}

	return &snap, tables
}

func ListCheckpointsEntries(ctx context.Context, db *stdsql.DB, tableIdentifier string) ([]string, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("select materialization from %s", tableIdentifier))
	if err != nil {
		return nil, fmt.Errorf("querying materializations from checkpoints table: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var taskName string
		if err := rows.Scan(&taskName); err != nil {
			return nil, fmt.Errorf("scanning row: %w", err)
		}
		out = append(out, taskName)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return out, nil
}

func DeleteCheckpointsEntry(ctx context.Context, db *stdsql.DB, tableIdentifier, taskName string) error {
	_, err := db.ExecContext(ctx, fmt.Sprintf(
		"delete from %s where materialization='%s'",
		tableIdentifier,
		taskName,
	))

	return err
}

func SnapshotTestTable(ctx context.Context, db *stdsql.DB, tableIdentifier string) ([]string, [][]any, error) {
	return SnapshotTestTableQuery(ctx, db, tableIdentifier, fmt.Sprintf("select * from %s", tableIdentifier))
}

// SnapshotTestTableQuery runs an arbitrary SELECT query and formats its rows
// using the same normalization as SnapshotTestTable. Useful when a connector
// needs to apply dialect-specific casts (e.g. decoding VARBYTE values) in the
// query itself. tableIdentifier is used for error messages only.
func SnapshotTestTableQuery(ctx context.Context, db *stdsql.DB, tableIdentifier, query string) ([]string, [][]any, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to query table %s: %w", tableIdentifier, err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get columns for table %s: %w", tableIdentifier, err)
	}

	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get column types for table %s: %w", tableIdentifier, err)
	}

	var out [][]any
	for rows.Next() {
		var data = make([]any, len(cols))
		var ptrs = make([]any, len(cols))
		for i := range data {
			ptrs[i] = &data[i]
		}
		if err = rows.Scan(ptrs...); err != nil {
			return nil, nil, err
		}

		for i, v := range data {
			switch b := v.(type) {
			case []byte:
				if json.Valid(b) {
					// Better test snapshots, so we can see the actual JSON
					// rather the base64 encoded bytes.
					data[i] = json.RawMessage(b)
				} else if strings.EqualFold("UUID", types[i].DatabaseTypeName()) {
					// If the database has a specific UUID column type, format
					// it as a string. Currently this only applies to
					// MotherDuck.
					u, err := uuid.FromBytes(b)
					if err != nil {
						return nil, nil, fmt.Errorf("parsing UUID from bytes in column %q: %w", cols[i], err)
					}

					data[i] = u.String()
				} else {
					data[i] = string(b)
				}
			case string:
				if json.Valid([]byte(b)) {
					data[i] = json.RawMessage(b)
				}
			}
		}

		out = append(out, data)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	SortRows(out)

	return cols, out, nil
}

func SortRows(rows [][]any) {
	slices.SortFunc(rows, func(a, b []any) int {
		// Compare each column in order
		for col := 0; col < len(a) && col < len(b); col++ {
			cmp := compareValues(a[col], b[col])
			if cmp == 0 {
				continue
			}

			return cmp
		}

		return 0 // all columns equal
	})
}

func compareValues(a, b any) int {
	if a == nil && b == nil {
		return 0
	} else if a == nil {
		return -1
	} else if b == nil {
		return 1
	}

	normalizeValue := func(v any) any {
		switch val := v.(type) {
		case int:
			return int64(val)
		case int32:
			return int64(val)
		case int64:
			return val
		case float32:
			return float64(val)
		case float64:
			return val
		case string:
			return val
		case []byte:
			return string(val)
		default:
			return fmt.Sprintf("%v", val)
		}
	}

	aVal := normalizeValue(a)
	bVal := normalizeValue(b)

	switch av := aVal.(type) {
	case int64:
		if bv, ok := bVal.(int64); ok {
			return cmp.Compare(av, bv)
		}
	case float64:
		if bv, ok := bVal.(float64); ok {
			return cmp.Compare(av, bv)
		}
	}

	// A json.RawMessage is compared by its byte slice formatting, which is how
	// fmt printed it before Go 1.27 made it a fmt.Stringer. This keeps the row
	// order of existing snapshots.
	fmtValue := func(v any) string {
		if raw, ok := v.(json.RawMessage); ok {
			return fmt.Sprintf("%v", []byte(raw))
		}
		return fmt.Sprintf("%v", v)
	}

	return cmp.Compare(fmtValue(a), fmtValue(b))
}

// InferredDeletesTest checks the inferred deletes of a SQL materialization. Each
// binding of its spec's tasks materializes a table named
// inferred_deletes_standard, inferred_deletes_delta for a delta updates binding,
// or inferred_deletes_no_published_at for a binding that excludes
// flow_published_at.
type InferredDeletesTest[EC boilerplate.EndpointConfiger, RC boilerplate.Resourcer[RC, EC]] struct {
	Driver       *Driver[EC, RC]
	MakeResource func(table string, delta bool) RC
	// ReadRows returns the rows of table ordered by id and formatted with
	// InferredDeletesRow.
	ReadRows func(t *testing.T, cfg EC, task testutil.TestTask, table string, hardDelete bool) []string
	// Source is the spec, defaulting to testdata/inferred-deletes.flow.yaml.
	Source string
	// Shards is the number of shards, defaulting to 1. With more than one, the
	// primary applies inferred deletes after applying a peer's staged stores.
	Shards int
	// Timeout is the timeout of the preview, defaulting to 5m.
	Timeout string
	// Network is the docker network of the connector containers, if any.
	Network string
}

// Run materializes testutil.InferredDeletesFixture with each task of Source,
// once with hard deletes and once with soft deletes.
//
// The fixture stores ids 1-3, then re-stores only id 1 during a backfill, so
// ids 2 and 3 are inferred deleted when the backfill completes.
//
// Only the standard table, which has a flow_published_at column and doesn't use
// delta updates, applies them: with hard deletes it keeps only id 1, and with
// soft deletes it keeps every id with 2 and 3 marked deleted ("d").
//
// The delta table holds every store, and the table without flow_published_at
// keeps ids 1-3 as stored.
func (it InferredDeletesTest[EC, RC]) Run(t *testing.T) {
	if testutil.RuntimeV1() {
		t.Skip("backfill signals require runtime-next")
	}
	var source = cmp.Or(it.Source, "testdata/inferred-deletes.flow.yaml")
	var shards, timeout = cmp.Or(it.Shards, 1), cmp.Or(it.Timeout, "5m")

	testutil.RunTestAllTasks(t, source, func(t *testing.T, bundled []byte, taskName string, cfg EC) {
		for _, hardDelete := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/hardDelete=%t", taskName, hardDelete), func(t *testing.T) {
				var task = PrepareTestTask(t, it.Driver, bundled, taskName, cfg, it.MakeResource,
					RuntimeConfig{ConfigOverrides: map[string]any{"hardDelete": hardDelete}})
				// Only the standard table applies inferred deletes.
				require.Contains(t, task.Names(), "inferred_deletes_standard")

				var args = []string{"raw", "preview-next",
					"--name", task.Name,
					"--source", task.SourcePath,
					"--fixture", testutil.InferredDeletesFixture,
					"--shards", fmt.Sprint(shards),
					"--timeout", timeout,
				}
				if it.Network != "" {
					args = append(args, "--network", it.Network)
				}
				testutil.RunFlowctl(t, args...)

				var want = map[string][]string{
					"inferred_deletes_standard":        {"1"},
					"inferred_deletes_delta":           {"1", "1", "2", "3"},
					"inferred_deletes_no_published_at": {"1", "2", "3"},
				}
				if !hardDelete {
					want["inferred_deletes_standard"] = []string{"1", "2d", "3d"}
				}
				for _, table := range task.Names() {
					require.Contains(t, want, table)
					require.Equal(t, want[table], it.ReadRows(t, cfg, task, table, hardDelete), table)
				}
			})
		}
	})
}

// InferredDeletesRow formats a row of an inferred deletes test as its id,
// suffixed with "d" when its _meta/op marks it deleted.
func InferredDeletesRow(id int64, op *string) string {
	if op != nil && *op == "d" {
		return fmt.Sprintf("%dd", id)
	}
	return fmt.Sprint(id)
}

// ScanInferredDeletesRows reads rows that select an id and _meta/op, formats
// each with InferredDeletesRow, and closes rows.
func ScanInferredDeletesRows(t *testing.T, rows *stdsql.Rows) []string {
	t.Helper()
	defer rows.Close()

	var got []string
	for rows.Next() {
		var id int64
		var op *string
		require.NoError(t, rows.Scan(&id, &op))
		got = append(got, InferredDeletesRow(id, op))
	}
	require.NoError(t, rows.Err())
	return got
}
