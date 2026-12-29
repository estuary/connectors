package main

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/connectors/go/common"
	"github.com/stretchr/testify/require"
)

// TestOversizedFields verifies that fields exceeding truncateColumnThreshold are truncated.
func TestOversizedFields(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	// Test captures resolve as created today, so pin the 1 MiB threshold past the cutoff.
	cs.EndpointSpec.(*Config).Advanced.FeatureFlags = "no_8mb_field_truncation_threshold"
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(id INTEGER PRIMARY KEY, v_text TEXT, v_bytea BYTEA, v_json JSON, v_jsonb JSONB)`)
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

	setShutdownAfterQuery(t, true)

	var largeText = strings.Repeat("data", (truncateColumnThreshold/4)+1) // One more repeat than we'll accept
	var largeJSON = fmt.Sprintf(`{"text":"%s"}`, largeText)

	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_text ) VALUES (101, '%s')", tableName, largeText))
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_bytea) VALUES (102, '%s')", tableName, largeText))
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_json ) VALUES (103, '%s')", tableName, largeJSON))
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_jsonb) VALUES (104, '%s')", tableName, largeJSON))
	cs.Capture(ctx, t, nil)

	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_text ) VALUES (201, '%s')", tableName, largeText))
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_bytea) VALUES (202, '%s')", tableName, largeText))
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_json ) VALUES (203, '%s')", tableName, largeJSON))
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_jsonb) VALUES (204, '%s')", tableName, largeJSON))
	cs.Capture(ctx, t, nil)

	cupaloy.SnapshotT(t, cs.Summary())
}

// TestOversizedFieldsExtendedThreshold verifies that the 8mb_field_truncation_threshold
// feature flag captures a JSONB value just over 1 MiB intact, while a value over 8 MiB is
// still replaced by the truncation placeholder.
func TestOversizedFieldsExtendedThreshold(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	cs.EndpointSpec.(*Config).Advanced.FeatureFlags = "8mb_field_truncation_threshold"
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(id INTEGER PRIMARY KEY, v_jsonb JSONB)`)
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

	setShutdownAfterQuery(t, true)

	var overDefault = fmt.Sprintf(`{"text":"%s"}`, strings.Repeat("data", (1*1024*1024/4)+1))
	var overExtended = fmt.Sprintf(`{"text":"%s"}`, strings.Repeat("data", (8*1024*1024/4)+1))

	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_jsonb) VALUES (101, '%s')", tableName, overDefault))
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, v_jsonb) VALUES (102, '%s')", tableName, overExtended))
	cs.Capture(ctx, t, nil)

	cupaloy.SnapshotT(t, cs.Summary())
}

func TestFieldTruncationThreshold(t *testing.T) {
	// Creation dates on either side of the 8mb_field_truncation_threshold cutoff.
	const beforeCutoff, afterCutoff = "2026-01-01", "2099-01-01"
	for _, tt := range []struct {
		name      string
		createdAt string
		flags     string
		want      int
	}{
		{"task created after the cutoff", afterCutoff, "", extendedTruncateColumnThreshold},
		{"task created before the cutoff", beforeCutoff, "", truncateColumnThreshold},
		{"task created before the cutoff with the flag", beforeCutoff, "8mb_field_truncation_threshold", extendedTruncateColumnThreshold},
		{"task created after the cutoff with no_ flag", afterCutoff, "no_8mb_field_truncation_threshold", truncateColumnThreshold},
		{"task created before the cutoff with the extended flag", beforeCutoff, "extended_field_truncation_threshold", maxTruncateColumnThreshold},
		{"task created after the cutoff with the extended flag", afterCutoff, "extended_field_truncation_threshold", maxTruncateColumnThreshold},
		{"extended flag with 8mb disabled", afterCutoff, "extended_field_truncation_threshold,no_8mb_field_truncation_threshold", maxTruncateColumnThreshold},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var createdAt, err = common.ParseCreatedAt(tt.createdAt)
			require.NoError(t, err)
			var cfg = &Config{Advanced: advancedConfig{FeatureFlags: tt.flags}}
			cfg.resolveFeatureFlags(createdAt)
			require.Equal(t, tt.want, fieldTruncationThreshold(cfg))
		})
	}
}
