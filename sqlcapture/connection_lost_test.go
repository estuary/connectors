package sqlcapture

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	boilerplate "github.com/estuary/connectors/source-boilerplate"
	"github.com/segmentio/encoding/json"
	"github.com/stretchr/testify/require"
)

// TestReplicationConnectionLost checks how a capture exits when its replication
// stream reports ErrReplicationConnectionLost: cleanly when every emitted document
// has been checkpointed, even if closing the dead stream fails, and with an error
// when documents are pending since the last checkpoint.
func TestReplicationConnectionLost(t *testing.T) {
	var lostErr = fmt.Errorf("connection closed while reading messages: %w: %w", io.EOF, ErrReplicationConnectionLost)
	var change = &mockChangeEvent{ID: signalsTestStreamID, RowKey: []byte{1}, Doc: json.RawMessage(`{"id":1}`)}
	var commit = &mockCommitEvent{Cursor: json.RawMessage(`"1"`)}

	for _, tc := range []struct {
		name     string
		events   []DatabaseEvent // Events streamed before the connection drops.
		closeErr error
		clean    bool
	}{
		{name: "idle", events: nil, closeErr: errors.New("close failed"), clean: true},
		{name: "after a checkpointed commit", events: []DatabaseEvent{change, commit}, closeErr: errors.New("close failed"), clean: true},
		{name: "documents pending", events: []DatabaseEvent{change}, closeErr: nil, clean: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fenceCalls int
			var db = &mockDatabase{
				DiscoverTableDetailsFunc: func(ctx context.Context, tables []TableID) (map[StreamID]*DiscoveryInfo, error) {
					return map[StreamID]*DiscoveryInfo{
						signalsTestStreamID: {Name: "a", Schema: "test", BaseTable: true, PrimaryKey: []string{"id"}},
					}, nil
				},
				Stream: &mockReplicationStream{
					CloseErr: tc.closeErr,
					StreamToFenceFunc: func(ctx context.Context, fenceAfter time.Duration, callback func(event DatabaseEvent) error) error {
						fenceCalls++
						if fenceCalls == 1 {
							return callback(commit) // The catch-up fence completes normally.
						}
						for _, event := range tc.events {
							if err := callback(event); err != nil {
								return err
							}
						}
						return lostErr
					},
				},
			}
			var resource Resource
			resource.Namespace, resource.Stream = "test", "a"
			var out = &recordingOutputStream{}
			var c = &Capture{
				Name: "test/capture",
				Bindings: map[StreamID]*Binding{signalsTestStreamID: {
					StreamID:      signalsTestStreamID,
					StateKey:      signalsTestStateKey,
					Resource:      resource,
					CollectionKey: []string{"/id"},
				}},
				State: &PersistentState{Streams: map[boilerplate.StateKey]*TableState{
					signalsTestStateKey: {Mode: TableStateActive, KeyColumns: []string{"id"}},
				}},
				Output:   &boilerplate.PullOutput{Connector_CaptureServer: out},
				Database: db,
			}

			var err = c.Run(context.Background())
			require.Equal(t, 2, fenceCalls)
			if tc.clean {
				require.ErrorIs(t, err, ErrReplicationConnectionLost)
				require.ErrorIs(t, err, ErrFenceNotReached)
			} else {
				require.ErrorContains(t, err, "pending documents were checkpointed")
				require.NotErrorIs(t, err, ErrFenceNotReached)
			}
		})
	}
}
