package connector

import (
	"context"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

var (
	dockerOnce sync.Once
	dockerUp   bool
)

// testServers are the ClickHouse releases docker-compose.yaml starts. 26.5
// changed how the server renders sorting and partition keys, so the tests that
// depend on it run against a release from each side. Other tests use the first.
var testServers = []struct{ version, address string }{
	{"25.8", "localhost:9900"},
	{"26.6", "localhost:9901"},
}

// forEachServer runs a database test against each of testServers.
func forEachServer(t *testing.T, test func(t *testing.T, cfg config)) {
	if testing.Short() {
		t.Skip()
	}
	ensureDockerUp(t)

	for _, server := range testServers {
		t.Run(server.version, func(t *testing.T) {
			var cfg = testConfig()
			cfg.Address = server.address
			test(t, cfg)
		})
	}
}

// ensureDockerUp starts the ClickHouse docker-compose services and waits until
// each server accepts Go client connections. Tests that need a running database
// must call this after their testing.Short() check. The docker-compose
// healthcheck uses clickhouse-client, which can succeed before the native TCP
// endpoint is ready to handshake with ch-go, so we poll with the real client
// before returning.
func ensureDockerUp(t *testing.T) {
	t.Helper()
	dockerOnce.Do(func() {
		out, err := exec.Command("docker", "compose", "-f", "docker-compose.yaml", "up", "--wait").CombinedOutput()
		if err != nil {
			t.Fatalf("docker compose up failed: %s\n%s", err, out)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		for _, server := range testServers {
			var cfg = testConfig()
			cfg.Address = server.address

			var lastErr error
			for {
				if ctx.Err() != nil {
					t.Fatalf("clickhouse %s not accepting connections: %s", server.version, lastErr)
				}
				conn, err := clickhouse.Open(cfg.newClickhouseOptions())
				if err == nil {
					err = conn.Ping(ctx)
					conn.Close()
				}
				if err == nil {
					break
				}
				lastErr = err
				time.Sleep(250 * time.Millisecond)
			}
		}
		dockerUp = true
	})
	if !dockerUp {
		t.Fatal("docker compose setup previously failed")
	}
}

func TestMain(m *testing.M) {
	code := m.Run()
	if dockerUp {
		exec.Command("docker", "compose", "-f", "docker-compose.yaml", "down", "-v").Run()
	}
	os.Exit(code)
}
