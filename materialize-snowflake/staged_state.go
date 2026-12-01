package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	sql "github.com/estuary/connectors/materialize-sql"
)

// mergeBoundLiterals is the serialized form of a key column's sql.MergeBound.
// Empty literals mean the column carries no bound.
type mergeBoundLiterals struct {
	Lower string `json:",omitempty"`
	Upper string `json:",omitempty"`
	// Ranges are the lower and upper literals of the bound's ranges.
	Ranges [][2]string `json:",omitempty"`
}

func boundsLiterals(bounds []sql.MergeBound) []mergeBoundLiterals {
	var out = make([]mergeBoundLiterals, len(bounds))
	for i, b := range bounds {
		out[i] = mergeBoundLiterals{Lower: b.LiteralLower, Upper: b.LiteralUpper}
		for _, r := range b.Ranges {
			out[i].Ranges = append(out[i].Ranges, [2]string{r.LiteralLower, r.LiteralUpper})
		}
	}
	return out
}

// stage records a staged-file entry of this shard's transaction in patch. The
// primary also holds it as pending.
func (d *transactor) stage(patch *connectorState, stateKey string, e *stateStagedFile) {
	patch.StagedFile.put(stateKey, d.rangeKey, e)
	if d.primary {
		d.state.StagedFile.put(stateKey, d.rangeKey, e)
	}
}

// mergePeerStatePatches adds the staged-file entries that the other shards
// recorded in their StartedCommit state patches to the primary's pending
// entries.
func (d *transactor) mergePeerStatePatches(patches []json.RawMessage) error {
	if !d.primary {
		return nil
	}
	for _, patch := range patches {
		if bytes.Equal(bytes.TrimSpace(patch), []byte("null")) {
			return fmt.Errorf("unexpected state reset patch in aggregated shard state")
		}
		var entries, err = decodePatchStagedFile(patch)
		if err != nil {
			return fmt.Errorf("parsing aggregated state patch: %w", err)
		}
		for stateKey, byRange := range entries {
			for rangeKey, e := range byRange {
				if e != nil && rangeKey != d.rangeKey {
					d.state.StagedFile.put(stateKey, rangeKey, e)
				}
			}
		}
	}
	return nil
}

// commitStaged applies the staged entries of binding idx in range-key order
// and deletes their staged files.
//
// A recovered entry may already have been applied before its clearing was
// committed. Re-applying it is safe, because its MERGE INTO converges on the
// same rows, and COPY INTO skips files it has already loaded.
func (d *transactor) commitStaged(ctx context.Context, idx int, entries map[string]*stateStagedFile) error {
	var b = d.bindings[idx]
	var path = b.target.Path

	var items []*stateStagedFile
	for _, rk := range slices.Sorted(maps.Keys(entries)) {
		items = append(items, entries[rk])
	}

	d.be.StartedResourceCommit(path)
	for _, item := range items {
		if len(item.Query) == 0 {
			continue
		}
		if err := d.runStoreQuery(ctx, item, item.Query, item.Rows, idx, path); err != nil {
			return err
		}
	}
	// The COPYs run after the MERGEs so that a MERGE doesn't scan the rows a
	// COPY appends.
	for _, item := range items {
		if len(item.CopyQuery) == 0 {
			continue
		} else if err := d.runStoreQuery(ctx, item, item.CopyQuery, 0, idx, path); err != nil {
			return err
		}
	}

	// The inferred deletes run once, after every entry's stores, so that they
	// keep the rows the stores just wrote, which were published after the
	// boundary.
	var deletes *stateStagedFile
	var dirs []string
	for _, item := range items {
		if before := item.InferredDeletesBefore; before != nil && (deletes == nil || before.After(*deletes.InferredDeletesBefore)) {
			deletes = item
		}
		for _, dir := range []string{item.StagedDir, item.CopyStagedDir} {
			if dir != "" {
				dirs = append(dirs, dir)
			}
		}
	}
	if deletes != nil {
		if err := d.applyInferredDeletes(ctx, deletes, idx, path); err != nil {
			return err
		}
	}
	d.be.FinishedResourceCommit(path)

	if err := d.deleteFiles(ctx, dirs); err != nil {
		return fmt.Errorf("cleaning up files: %w", err)
	}
	return nil
}
