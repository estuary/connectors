package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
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

func isMergeQuery(query string) bool {
	return strings.HasPrefix(query, "\nMERGE INTO")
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
// and deletes their staged files. Entries of MERGE INTO that the binding's
// current spec staged coalesce into one MERGE INTO over all of their files,
// because each MERGE INTO scans the target table. The COPY INTO of new rows
// that the current spec staged coalesce likewise, so that one COPY INTO loads
// every shard's files in parallel. Every other query is the entry's own
// pre-rendered one, since only that query matches the columns its files were
// staged with.
//
// A recovered entry may already have been applied before its clearing was
// committed. Re-applying it is safe, because its MERGE INTO converges on the
// same rows, and COPY INTO skips files it has already loaded.
func (d *transactor) commitStaged(ctx context.Context, idx int, entries map[string]*stateStagedFile) error {
	var b = d.bindings[idx]
	var path = b.target.Path

	var items, merges, copies []*stateStagedFile
	for _, rk := range slices.Sorted(maps.Keys(entries)) {
		var item = entries[rk]
		items = append(items, item)
		if item.Version != d.version {
			continue
		}
		if isMergeQuery(item.Query) && len(item.Bounds) == len(b.target.Keys) {
			merges = append(merges, item)
		}
		if len(item.CopyQuery) > 0 || (len(item.Query) > 0 && !isMergeQuery(item.Query)) {
			copies = append(copies, item)
		}
	}
	if len(merges) < 2 {
		merges = nil
	}
	if len(copies) < 2 {
		copies = nil
	}

	d.be.StartedResourceCommit(path)
	for _, item := range items {
		if !isMergeQuery(item.Query) || slices.Contains(merges, item) {
			continue
		}
		if err := d.runOwnQuery(ctx, item, idx, path); err != nil {
			return err
		}
	}
	if len(merges) > 0 {
		var dirs []string
		var rows int64
		for _, item := range merges {
			dirs, rows = append(dirs, item.StagedDir), rows+item.Rows
		}
		var bounds = combineBounds(b.target.Keys, merges)
		var files = fmt.Sprintf("%s (PATTERN => '%s')", stagedDirsPath(dirs), stagedDirsPattern(dirs))
		query, err := renderBoundedQueryTemplate(d.templates.mergeInto, b.target, files, bounds)
		if err != nil {
			return fmt.Errorf("mergeInto template: %w", err)
		}
		d.commitProfile.SetBounds(idx, sql.MergeBounds(bounds))
		if err := d.runStoreQuery(ctx, merges[0], query, rows, idx, path); err != nil {
			return err
		}
	}
	// The COPYs run after the MERGEs so that a MERGE doesn't scan the rows a
	// COPY appends.
	for _, item := range items {
		if slices.Contains(copies, item) {
			continue
		}
		if len(item.Query) > 0 && !isMergeQuery(item.Query) {
			if err := d.runOwnQuery(ctx, item, idx, path); err != nil {
				return err
			}
		}
		if len(item.CopyQuery) > 0 {
			if err := d.runStoreQuery(ctx, item, item.CopyQuery, 0, idx, path); err != nil {
				return err
			}
		}
	}
	if len(copies) > 0 {
		var dirs []string
		var rows int64
		for _, item := range copies {
			if len(item.CopyQuery) > 0 {
				dirs = append(dirs, item.CopyStagedDir)
			} else {
				dirs, rows = append(dirs, item.StagedDir), rows+item.Rows
			}
		}
		var query strings.Builder
		if err := d.templates.copyInto.Execute(&query, &tableAndFile{Table: b.target, File: stagedDirsPath(dirs), Pattern: stagedDirsPattern(dirs)}); err != nil {
			return fmt.Errorf("copyInto template: %w", err)
		} else if err := d.runStoreQuery(ctx, copies[0], query.String(), rows, idx, path); err != nil {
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

// runOwnQuery runs item's pre-rendered Query of binding idx.
func (d *transactor) runOwnQuery(ctx context.Context, item *stateStagedFile, idx int, path []string) error {
	if bounds := profileBounds(d.bindings[idx].target.Keys, item); bounds != nil {
		d.commitProfile.SetBounds(idx, bounds)
	}
	return d.runStoreQuery(ctx, item, item.Query, item.Rows, idx, path)
}

// combineBounds bounds each key column by the extremes of the items' bounds.
// A column is unbounded if any item leaves it unbounded. If any item's bound
// has ranges, the column's bound has the union of every item's ranges, where
// an item without ranges adds its whole bound as one.
func combineBounds(keys []sql.Column, items []*stateStagedFile) []sql.MergeBound {
	var out = make([]sql.MergeBound, len(keys))
	for i, key := range keys {
		out[i] = sql.MergeBound{Column: key}

		var lowers, uppers []string
		var ranges []sql.MergeRange
		var split bool
		var bounded = true
		for _, item := range items {
			var lit = item.Bounds[i]
			if lit.Lower == "" || lit.Upper == "" {
				bounded = false
				break
			}
			if !slices.Contains(lowers, lit.Lower) {
				lowers = append(lowers, lit.Lower)
			}
			if !slices.Contains(uppers, lit.Upper) {
				uppers = append(uppers, lit.Upper)
			}

			var itemRanges = [][2]string{{lit.Lower, lit.Upper}}
			if len(lit.Ranges) > 0 {
				itemRanges, split = lit.Ranges, true
			}
			for _, r := range itemRanges {
				ranges = append(ranges, sql.MergeRange{LiteralLower: r[0], LiteralUpper: r[1]})
			}
		}
		if bounded {
			out[i].LiteralLower = extremumExpr("LEAST", lowers, key)
			out[i].LiteralUpper = extremumExpr("GREATEST", uppers, key)
			if split {
				out[i].Ranges = sql.UnionStringRanges(ranges, unquoteLiteral)
			}
		}
	}
	return out
}

// literalUnescaper undoes the escaping within the dialect's string literals.
var literalUnescaper = strings.NewReplacer(`\\`, `\`, `''`, `'`)

// unquoteLiteral is the string that literal renders in the dialect, if literal
// is a string literal.
func unquoteLiteral(literal string) (string, bool) {
	if len(literal) < 2 || literal[0] != '\'' || literal[len(literal)-1] != '\'' {
		return "", false
	}
	return literalUnescaper.Replace(literal[1 : len(literal)-1]), true
}

// profileBounds are the bounds an entry's own query is restricted to, or nil
// for an entry that doesn't record them.
func profileBounds(keys []sql.Column, item *stateStagedFile) boilerplate.ProfileBounds {
	if len(item.Bounds) != len(keys) {
		return nil
	}
	return sql.MergeBounds(combineBounds(keys, []*stateStagedFile{item}))
}

// extremumExpr selects the least or greatest of literals. Each literal is cast
// to the column's type, so that they compare as the column's values do.
func extremumExpr(fn string, literals []string, key sql.Column) string {
	if len(literals) == 1 {
		return literals[0]
	}
	var cast = make([]string, len(literals))
	for i, l := range literals {
		cast[i] = fmt.Sprintf("%s::%s", l, key.BareDDL)
	}
	return fmt.Sprintf("%s(%s)", fn, strings.Join(cast, ", "))
}
