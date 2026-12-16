package connector

import (
	"fmt"
	"math"
	"strings"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	pf "github.com/estuary/flow/go/protocols/flow"
)

// requireMultiShardCapable refuses a shard of a multi-shard task when any
// binding writes through a path that cannot run on more than one shard.
// Snowpipe and snowpipe_streaming keep their state in one shard. A shard is one
// of several when its range spans less than the full key space.
func requireMultiShardCapable(r *pf.RangeSpec, bindings []*binding) error {
	if r.KeyBegin == 0 && r.KeyEnd == math.MaxUint32 {
		return nil
	}

	var oneShard []string
	for _, b := range bindings {
		if b.streaming || b.pipeName != "" {
			oneShard = append(oneShard, b.target.Identifier)
		}
	}

	if len(oneShard) > 0 {
		var err = fmt.Errorf("bindings %s write through Snowpipe or Snowpipe Streaming v1, which support only one shard", strings.Join(oneShard, ", "))
		return cerrors.NewUserError(err, fmt.Sprintf(
			"This task runs on more than one shard, but its delta updates bindings for tables %s write through Snowpipe or Snowpipe Streaming v1, which support only one shard. Run the task on one shard, disable delta updates on those bindings, or use JWT authentication with the %q and %q feature flags enabled.",
			strings.Join(oneShard, ", "), flagSnowpipeStreaming, flagSnowpipeStreamingV2))
	}
	return nil
}
