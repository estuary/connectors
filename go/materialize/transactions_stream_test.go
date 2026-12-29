package materialize

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/estuary/connectors/go/dbt"
	"github.com/estuary/connectors/go/schedule"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

func TestAckDelayLogs(t *testing.T) {
	var recent = time.Now().Add(-time.Minute)
	var future = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)

	for _, tt := range []struct {
		name          string
		storedHistory []int
		lastAckTime   time.Time
		want          string
	}{
		{
			"backlog",
			[]int{1, storeBackfillThreshold, 1, 1, 1},
			recent,
			"Not waiting for the sync schedule while catching up on a backlog. The schedule applies again once the last 5 transactions have each stored fewer than 1M documents.",
		},
		{
			"started recently",
			[]int{1, 1},
			recent,
			"Not waiting for the sync schedule because the task started recently. The schedule applies once 5 transactions have stored data since it started (2 so far).",
		},
		{
			"sync time passed",
			[]int{1, 1, 1, 1, 1},
			time.Date(2026, 10, 31, 14, 0, 0, 0, time.UTC),
			"Not waiting for the sync schedule because the scheduled sync time 2026-10-31 14:30:00 UTC has already passed.",
		},
		{
			"waiting",
			[]int{1, 1, 1, 1, 1},
			future,
			"Waiting for the next scheduled sync at 2100-01-01 00:30:00 UTC (every 30m). Disable and re-enable the task to sync and apply config changes now.",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var hook = logtest.NewGlobal()
			defer hook.Reset()

			// Cancelled, so a delay returns right away.
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			var be = NewBindingEvents()
			be.status = newStatusTracker(&pm.Request_Open{})
			var s = &transactionsStream{
				ctx:               ctx,
				be:                be,
				handler:           func(transactionsEvent) {},
				ackSchedule:       schedule.NewPeriodicSchedule(30 * time.Minute),
				lastAckTime:       tt.lastAckTime,
				storedHistory:     tt.storedHistory,
				backfillThreshold: storeBackfillThreshold,
			}
			_ = s.maybeDelayAcknowledgement()

			var entry = hook.LastEntry()
			require.Equal(t, tt.want, entry.Message)
			require.Equal(t, tt.lastAckTime.Add(30*time.Minute).UTC().Truncate(time.Second).String(), entry.Data["nextScheduledAck"])
		})
	}
}

func TestAckDelayExtendedLog(t *testing.T) {
	var hook = logtest.NewGlobal()
	defer hook.Reset()

	var be = NewBindingEvents()
	be.status = newStatusTracker(&pm.Request_Open{})
	be.status.syncWait(time.Date(2026, 10, 31, 14, 30, 0, 0, time.UTC), 30*time.Minute)

	newExtendedLogger(loggerAtLevel{lvl: log.InfoLevel}, be).waitingForAckDelayLogFn(3)()

	var entry = hook.LastEntry()
	require.Equal(t, "Waiting for the next scheduled sync at 2026-10-31 14:30:00 UTC (every 30m). Disable and re-enable the task to sync and apply config changes now.", entry.Message)
	require.Equal(t, log.Fields{"round": 3}, entry.Data)
}

// dbtTransactor is a scriptedTransactor configured to trigger a dbt job.
type dbtTransactor struct {
	scriptedTransactor
	dbt *dbt.JobConfig
}

func (t *dbtTransactor) NewTransactor(_ context.Context, _ pm.Request_Open, be *BindingEvents) (Transactor, *pm.Response_Opened, *MaterializeOptions, error) {
	t.be = be
	return t, &pm.Response_Opened{}, &MaterializeOptions{DBTJobTrigger: t.dbt}, nil
}

func TestDBTJobTriggerOnlyFromPrimaryShard(t *testing.T) {
	for _, tt := range []struct {
		name  string
		rng   *pf.RangeSpec
		calls int32
	}{
		{"primary", &pf.RangeSpec{KeyBegin: 0, KeyEnd: math.MaxUint32 / 2, RClockEnd: math.MaxUint32}, 1},
		{"non-primary", &pf.RangeSpec{KeyBegin: math.MaxUint32/2 + 1, KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			var server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				_, _ = w.Write([]byte(`{"status":{"code":200,"is_success":true}}`))
			}))
			defer server.Close()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var tr = &dbtTransactor{
				scriptedTransactor: scriptedTransactor{bindings: twoBindings},
				dbt: &dbt.JobConfig{
					JobID:     "1",
					AccountID: "1",
					AccessURL: server.URL,
					APIKey:    "key",
					Mode:      dbt.ModeIgnore,
				},
			}
			var stream = &scriptedStream{requests: scriptRequests([]txn{{}})}
			require.NoError(t, RunTransactions(ctx, tr, stream, openRequest(twoBindings, tt.rng), log.InfoLevel))

			if tt.calls > 0 {
				require.Eventually(t, func() bool { return calls.Load() == tt.calls }, 5*time.Second, 10*time.Millisecond)
			}
			// The trigger runs asynchronously, so give a stray call time to land.
			time.Sleep(500 * time.Millisecond)
			require.Equal(t, tt.calls, calls.Load())
		})
	}
}

// scheduledTransactor is a scriptedTransactor configured with a sync schedule.
type scheduledTransactor struct {
	scriptedTransactor
}

func (t *scheduledTransactor) NewTransactor(_ context.Context, _ pm.Request_Open, be *BindingEvents) (Transactor, *pm.Response_Opened, *MaterializeOptions, error) {
	t.be = be
	return t, &pm.Response_Opened{}, &MaterializeOptions{
		AckSchedule: &AckScheduleOption{Config: ScheduleConfig{SyncFrequency: "30m"}},
	}, nil
}

// bigTransactionStream serves one transaction of `stores` Store requests,
// generated as they are read rather than held in memory.
type bigTransactionStream struct {
	stores int
	read   int
}

func (s *bigTransactionStream) Send(*pm.Response) error { return nil }

func (s *bigTransactionStream) RecvMsg(m *pm.Request) error {
	var i = s.read
	s.read++
	switch {
	case i == 0:
		*m = pm.Request{Acknowledge: &pm.Request_Acknowledge{}}
	case i == 1:
		*m = pm.Request{Flush: &pm.Request_Flush{}}
	case i < 2+s.stores:
		*m = storeReq(0, fmt.Sprintf("%09d", i), false, false)
	case i == 2+s.stores:
		*m = pm.Request{StartCommit: &pm.Request_StartCommit{RuntimeCheckpoint: &pc.Checkpoint{}}}
	case i == 3+s.stores:
		*m = pm.Request{Acknowledge: &pm.Request_Acknowledge{}}
	default:
		return io.EOF
	}
	return nil
}

func TestBacklogThresholdIsPerTask(t *testing.T) {
	// Each shard stores about its share of the task's documents, so this
	// many on half the key range means the whole task stored a backlog.
	const stores = storeBackfillThreshold * 3 / 5

	for _, tt := range []struct {
		name    string
		rng     *pf.RangeSpec
		backlog bool
	}{
		{"whole key range", &pf.RangeSpec{KeyBegin: 0, KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}, false},
		{"half the key range", &pf.RangeSpec{KeyBegin: math.MaxUint32/2 + 1, KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var hook = logtest.NewGlobal()
			defer hook.Reset()

			var tr = &scheduledTransactor{scriptedTransactor{bindings: twoBindings}}
			var stream = &bigTransactionStream{stores: stores}
			require.NoError(t, RunTransactions(context.Background(), tr, stream, openRequest(twoBindings, tt.rng), log.InfoLevel))

			var backlog bool
			for _, e := range hook.AllEntries() {
				if strings.HasPrefix(e.Message, "Not waiting for the sync schedule while catching up on a backlog.") {
					backlog = true
					require.True(t, strings.HasSuffix(e.Message, " fewer than 500,000 documents on this shard."), e.Message)
				}
			}
			require.Equal(t, tt.backlog, backlog)
		})
	}
}
