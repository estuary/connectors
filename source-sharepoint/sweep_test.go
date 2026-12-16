package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/estuary/connectors/filesource"
	boilerplate "github.com/estuary/connectors/source-boilerplate"
	pc "github.com/estuary/flow/go/protocols/capture"
	pf "github.com/estuary/flow/go/protocols/flow"
	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/microsoftgraph/msgraph-sdk-go/models"
	"github.com/stretchr/testify/require"
)

// Exercise the SharePoint listing and real filesource checkpoints across polls,
// substituting only the Graph requests and external parser.
type testCapture struct {
	pc.Connector_CaptureServer
	items     []models.DriveItemable
	reads     []string
	state     json.RawMessage
	partial   json.RawMessage
	ascending bool
	docs      int
}

func (c *testCapture) Context() context.Context { return context.Background() }

func (c *testCapture) Send(resp *pc.Response) error {
	if resp.Captured != nil {
		c.docs++
	}
	if cp := resp.Checkpoint; cp != nil {
		var err error
		c.state, err = jsonpatch.MergePatch(c.state, cp.State.UpdatedJson)
		if err != nil {
			return err
		}
		var state filesource.CaptureState
		if err := pf.UnmarshalStrict(c.state, &state); err != nil {
			return err
		}
		if state.States["reports"].Records > 0 {
			c.partial = c.state
		}
	}
	return nil
}

func (c *testCapture) List(_ context.Context, q filesource.Query) (filesource.Listing, error) {
	sortByPath(c.items)
	return &sharePointListing{stack: []folderEntry{{path: q.Prefix, items: c.items}}, startAt: q.StartAt, recursive: q.Recursive}, nil
}

func (c *testCapture) Read(_ context.Context, obj filesource.ObjectInfo) (io.ReadCloser, filesource.ObjectInfo, error) {
	c.reads = append(c.reads, obj.Path)
	return io.NopCloser(strings.NewReader("{}\n")), obj, nil
}

func (c *testCapture) poll(t *testing.T, want ...string) {
	t.Helper()
	c.reads = nil
	c.docs = 0
	src := sharePointSource()
	src.Connect = func(context.Context, filesource.Config) (filesource.Store, error) { return c, nil }
	cfg, err := json.Marshal(config{
		SiteConfiguration: &siteConfiguration{Method: "components", SiteID: "site"},
		Credentials:       credentials{ClientID: "test", ClientSecret: "test", RefreshToken: "test"},
		Advanced:          advancedConfig{AscendingKeys: c.ascending},
	})
	require.NoError(t, err)
	open := &pc.Request_Open{
		Capture: &pf.CaptureSpec{
			ConfigJson: cfg,
			Bindings:   []*pf.CaptureSpec_Binding{{ResourceConfigJson: json.RawMessage(`{"stream":"/reports"}`), StateKey: "reports"}},
		},
		StateJson: c.state,
		Range:     &pf.RangeSpec{KeyEnd: ^uint32(0)},
	}
	require.NoError(t, src.Pull(open, &boilerplate.PullOutput{Connector_CaptureServer: c, NumBindings: 1}))
	require.Equal(t, want, c.reads)
}

func report(name string, modified int64) models.DriveItemable {
	item := models.NewDriveItem()
	item.SetName(&name)
	item.SetSize(new(int64(3)))
	item.SetLastModifiedDateTime(new(time.Unix(modified, 0).UTC()))
	return item
}

func TestMovedFiles(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "flow-parser"), []byte("#!/bin/sh\ncat\n"), 0755))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))

	t.Run("split batch", func(t *testing.T) {
		c := testCapture{state: json.RawMessage(`{}`), items: []models.DriveItemable{report("b", 8), report("d", 7), report("g", 5)}}
		c.poll(t, "/reports/b", "/reports/d", "/reports/g")
		c.items = append(c.items, report("a", 7), report("c", 6), report("e", 5), report("f", 4), report("h", 3))
		c.poll(t, "/reports/a", "/reports/c", "/reports/e", "/reports/f", "/reports/h")
		require.Equal(t, 5, c.docs)
		c.poll(t)
	})

	t.Run("upgrade and resume", func(t *testing.T) {
		// The old checkpoint has no per-file information.
		c := testCapture{
			state: json.RawMessage(`{"bindingStateV1":{"reports":{"minBound":"1970-01-01T00:00:08Z"}}}`),
			items: []models.DriveItemable{report("a", 8), report("b", 5)},
		}
		c.poll(t)
		c.items = append(c.items, report("c", 7), report("d", 8))
		c.poll(t, "/reports/c", "/reports/d")
		// Restart from the last document of d, before the file checkpoint.
		require.NotEmpty(t, c.partial)
		c.state = c.partial
		c.poll(t, "/reports/d")
		require.Zero(t, c.docs)
		c.poll(t)
	})

	t.Run("changed or removed files", func(t *testing.T) {
		item := report("a", 8)
		file := models.NewFile()
		hashes := models.NewHashes()
		hashes.SetQuickXorHash(new("first"))
		file.SetHashes(hashes)
		item.SetFile(file)
		c := testCapture{state: json.RawMessage(`{}`), items: []models.DriveItemable{item}}
		c.poll(t, "/reports/a")
		c.poll(t)
		hashes.SetQuickXorHash(new("second"))
		c.poll(t, "/reports/a")
		c.items = nil
		c.poll(t)
		require.NotContains(t, string(c.state), "/reports/a")
		c.items = []models.DriveItemable{item}
		c.poll(t, "/reports/a")
	})

	t.Run("modification time and horizon", func(t *testing.T) {
		c := testCapture{state: json.RawMessage(`{}`), items: []models.DriveItemable{report("a", 8)}}
		c.poll(t, "/reports/a")
		c.items = []models.DriveItemable{report("a", 9), report("b", time.Now().Add(time.Hour).Unix())}
		c.poll(t, "/reports/a")
		require.NotContains(t, string(c.state), "/reports/b")
		c.items[1] = report("b", 6)
		c.poll(t, "/reports/b")
	})

	t.Run("ascending keys", func(t *testing.T) {
		c := testCapture{state: json.RawMessage(`{}`), ascending: true, items: []models.DriveItemable{report("b", 8)}}
		c.poll(t, "/reports/b")
		c.items = append(c.items, report("a", 7))
		c.poll(t)
		require.NotContains(t, string(c.state), "fileIndex")
	})
}
