package connector

import (
	"fmt"
	"math"
	"strings"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
)

// requireMultiShardCapable refuses a shard of a multi-shard task when any
// binding writes through a path that cannot run on more than one shard.
// Snowpipe and snowpipe_streaming keep their state in one shard. Staged files
// can, but only on the v2 materialization runtime, because the shard at key
// zero applies them from every shard's state patches. A shard is one of
// several when its range spans less than the full key space.
func requireMultiShardCapable(r *pf.RangeSpec, runtimeV2 bool, bindings []*binding) error {
	if r.KeyBegin == 0 && r.KeyEnd == math.MaxUint32 {
		return nil
	}

	var oneShard, staged []string
	for _, b := range bindings {
		switch {
		case b.streaming || b.pipeName != "":
			oneShard = append(oneShard, b.target.Identifier)
		case !b.streamingV2 && !runtimeV2:
			staged = append(staged, b.target.Identifier)
		}
	}

	if len(oneShard) > 0 {
		var err = fmt.Errorf("bindings %s write through Snowpipe or Snowpipe Streaming v1, which support only one shard", strings.Join(oneShard, ", "))
		return cerrors.NewUserError(err, fmt.Sprintf(
			"This task runs on more than one shard, but its delta updates bindings for tables %s write through Snowpipe or Snowpipe Streaming v1, which support only one shard. Run the task on one shard, disable delta updates on those bindings, or use JWT authentication with the %q and %q feature flags enabled.",
			strings.Join(oneShard, ", "), flagSnowpipeStreaming, flagSnowpipeStreamingV2))
	}
	if len(staged) > 0 {
		var err = fmt.Errorf("bindings %s stage files, which support more than one shard only on the v2 materialization runtime", strings.Join(staged, ", "))
		return cerrors.NewUserError(err, fmt.Sprintf(
			"This task runs on more than one shard, but its bindings for tables %s stage files, which support more than one shard only on the v2 materialization runtime. Run the task on one shard, or add %q to the task's shards.flags.",
			strings.Join(staged, ", "), boilerplate.RuntimeV2FlagName))
	}
	return nil
}
