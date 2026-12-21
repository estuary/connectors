package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestPostgresConfig(t *testing.T) {
	var validConfig = config{
		Address:  "post.toast:1234",
		User:     "youser",
		Password: "shmassword",
		Database: "namegame",
	}
	require.NoError(t, validConfig.Validate())
	uri, err := validConfig.ToURI(context.Background())
	require.NoError(t, err)
	require.Equal(t, "postgres://youser:shmassword@post.toast:1234/namegame?jit=off&tcp_keepalives_count=6&tcp_keepalives_idle=120&tcp_keepalives_interval=30", uri)

	var minimal = validConfig
	minimal.Database = ""
	require.NoError(t, minimal.Validate())
	uri, err = minimal.ToURI(context.Background())
	require.NoError(t, err)
	require.Equal(t, "postgres://youser:shmassword@post.toast:1234?jit=off&tcp_keepalives_count=6&tcp_keepalives_idle=120&tcp_keepalives_interval=30", uri)

	var noPort = validConfig
	noPort.Address = "post.toast"
	require.NoError(t, noPort.Validate())
	uri, err = noPort.ToURI(context.Background())
	require.NoError(t, err)
	require.Equal(t, "postgres://youser:shmassword@post.toast:5432/namegame?jit=off&tcp_keepalives_count=6&tcp_keepalives_idle=120&tcp_keepalives_interval=30", uri)

	var noAddress = validConfig
	noAddress.Address = ""
	require.Error(t, noAddress.Validate(), "expected validation error")

	var noUser = validConfig
	noUser.User = ""
	require.Error(t, noUser.Validate(), "expected validation error")

	var noPass = validConfig
	noPass.Password = ""
	require.Error(t, noPass.Validate(), "expected validation error")
}

func TestSpecification(t *testing.T) {
	var resp, err = NewDriver().
		Spec(context.Background(), &pm.Request_Spec{})
	require.NoError(t, err)

	formatted, err := json.MarshalIndent(resp, "", "  ")
	require.NoError(t, err)

	cupaloy.SnapshotT(t, formatted)
}

func TestConfigURI(t *testing.T) {
	for name, cfg := range map[string]config{
		"Basic": {
			Address:  "example.com",
			User:     "will",
			Password: "secret1234",
			Database: "somedb",
		},
		"RequireSSL": {
			Address:  "example.com",
			User:     "will",
			Password: "secret1234",
			Database: "somedb",
			Advanced: advancedConfig{
				SSLMode: "verify-full",
			},
		},
		"IncorrectSSL": {
			Address:  "example.com",
			User:     "will",
			Password: "secret1234",
			Database: "somedb",
			Advanced: advancedConfig{
				SSLMode: "whoops-this-isnt-right",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var valid = "config valid"
			if err := cfg.Validate(); err != nil {
				valid = err.Error()
			}
			uri, err := cfg.ToURI(context.Background())
			require.NoError(t, err)
			cupaloy.SnapshotT(t, fmt.Sprintf("%s\n%s", uri, valid))
		})
	}
}
