package filesource

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"time"
)

// The persisted index holds one version per path. During a sweep, unseen
// holds the prior entries and Versions holds only the next merge patch.
type fileIndex struct {
	Ready    bool               `json:"ready"` // False while seeding from a timestamp-only checkpoint.
	Versions map[string]*string `json:"versions,omitempty"`

	unseen      map[string]*string
	fullListing bool
}

func (p *State) startIndex() {
	if p.FileIndex == nil {
		// Finish a pre-upgrade partial sweep with its original cursor.
		if p.Path != "" {
			return
		}
		p.FileIndex = &fileIndex{Ready: p.MinBound.IsZero()}
	}
	idx := p.FileIndex
	idx.fullListing = p.Path == ""
	idx.unseen = idx.Versions
	if idx.unseen == nil {
		idx.unseen = make(map[string]*string)
	}
	idx.Versions = make(map[string]*string)
}

func (idx *fileIndex) active() bool {
	return idx != nil && idx.unseen != nil
}

// Use a fixed-size digest of the listing metadata. Calculating a version
// doesn't require downloading the file, even if the store omits its hash.
func fileVersion(obj ObjectInfo) string {
	metadata := fmt.Sprintf("%s/%d/%s", obj.ModTime.UTC().Format(time.RFC3339Nano), obj.Size, obj.ContentSum)
	sum := sha256.Sum256([]byte(metadata))
	return base64.RawStdEncoding.EncodeToString(sum[:16])
}

func (idx *fileIndex) shouldSkip(obj ObjectInfo, minBound time.Time) (bool, string) {
	previous := idx.unseen[obj.Path]
	delete(idx.unseen, obj.Path)
	if previous != nil && *previous == fileVersion(obj) {
		return true, "unchanged file version"
	}
	// Existing captures have no inventory. Seed the first listing using
	// the old cutoff so an upgrade doesn't replay the entire folder.
	if !idx.Ready && !obj.ModTime.After(minBound) {
		idx.record(obj)
		return true, "initializing file index from previous cutoff"
	}
	return false, ""
}

func (idx *fileIndex) record(obj ObjectInfo) {
	idx.Versions[obj.Path] = new(fileVersion(obj))
}

// A resumed sweep lists only a suffix and cannot infer deletions.
func (idx *fileIndex) finish() {
	if !idx.fullListing {
		return
	}
	for path := range idx.unseen {
		idx.Versions[path] = nil // JSON merge patch deletion
	}
	idx.Ready = true
}
