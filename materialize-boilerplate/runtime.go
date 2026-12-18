package boilerplate

import (
	"fmt"
	"math"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	pm "github.com/estuary/flow/go/protocols/materialize"
)

// RequireSingleShard returns an error when the opened shard covers less than
// the full key range, which means the task has been split into multiple
// shards. It exists for connectors whose transactors are correct only when a
// single shard writes each binding.
func RequireSingleShard(open pm.Request_Open) error {
	if r := open.Range; r != nil && (r.KeyBegin != 0 || r.KeyEnd != math.MaxUint32) {
		var err = fmt.Errorf("shard covers key range [%08x, %08x] of a task split into multiple shards", r.KeyBegin, r.KeyEnd)
		return cerrors.NewUserError(err, "This connector does not support tasks split into multiple shards. Merge the task's shards back into one.")
	}
	return nil
}
