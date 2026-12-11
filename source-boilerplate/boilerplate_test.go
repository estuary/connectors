package boilerplate

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"

	pc "github.com/estuary/flow/go/protocols/capture"
	pf "github.com/estuary/flow/go/protocols/flow"
	protoio "github.com/gogo/protobuf/io"
	"github.com/stretchr/testify/require"
)

func openRequest(i int, numBindings int, configSize int) *pc.Request {
	var bindings []*pf.CaptureSpec_Binding
	for b := range numBindings {
		bindings = append(bindings, &pf.CaptureSpec_Binding{
			ResourceConfigJson: json.RawMessage(fmt.Sprintf(`{"stream":"stream-%d-%d"}`, i, b)),
			ResourcePath:       []string{fmt.Sprintf("stream-%d-%d", i, b)},
			Collection: pf.CollectionSpec{
				Name:            pf.Collection(fmt.Sprintf("acmeCo/collection-%d-%d", i, b)),
				WriteSchemaJson: json.RawMessage(fmt.Sprintf(`{"type":"object","title":"schema-%d-%d"}`, i, b)),
				Key:             []string{"/id"},
			},
			StateKey: fmt.Sprintf("stream-%d-%d", i, b),
		})
	}

	var config, err = json.Marshal(map[string]any{
		"id":      i,
		"payload": strings.Repeat(fmt.Sprintf("%d", i%10), configSize),
	})
	if err != nil {
		panic(err)
	}

	return &pc.Request{
		Open: &pc.Request_Open{
			Capture: &pf.CaptureSpec{
				Name:       pf.Capture(fmt.Sprintf("acmeCo/capture-%d", i)),
				ConfigJson: config,
				Bindings:   bindings,
			},
			Version:   fmt.Sprintf("version-%d", i),
			StateJson: json.RawMessage(fmt.Sprintf(`{"cursor":"cursor-%d"}`, i)),
		},
	}
}

func acknowledgeRequest(i int) *pc.Request {
	return &pc.Request{Acknowledge: &pc.Request_Acknowledge{Checkpoints: uint32(i + 1)}}
}

func encodeRequests(t testing.TB, reqs []*pc.Request) []byte {
	t.Helper()

	var buf bytes.Buffer
	var w = protoio.NewUint32DelimitedWriter(&buf, binary.LittleEndian)
	for _, req := range reqs {
		require.NoError(t, w.WriteMsg(req))
	}
	return buf.Bytes()
}

// TestProtoCodecRetainedFields reads many requests through a small input
// buffer, so that later reads overwrite the buffer regions that earlier
// messages were decoded from. Connectors retain fields of the Open request,
// such as its config and state, while reading further requests, so every
// decoded field must remain intact after subsequent reads.
func TestProtoCodecRetainedFields(t *testing.T) {
	const bufferSize = 1024

	var expect []*pc.Request
	for i := range 100 {
		expect = append(expect, openRequest(i, 2, i%50))
		for j := range 5 {
			expect = append(expect, acknowledgeRequest(j))
		}
	}
	// Messages larger than the input buffer are read into their own allocation.
	expect = append(expect, openRequest(100, 2, 4*bufferSize))
	expect = append(expect, openRequest(101, 1, 10))

	var codec = &protoCodec{
		r: bufio.NewReaderSize(bytes.NewReader(encodeRequests(t, expect)), bufferSize),
	}

	var got []*pc.Request
	for range expect {
		var req, err = codec.Recv()
		require.NoError(t, err)
		got = append(got, req)
	}
	var _, err = codec.Recv()
	require.ErrorIs(t, err, io.EOF)

	for i := range expect {
		require.Equal(t, expect[i], got[i], "request %d", i)
	}
}

func TestProtoCodecTruncatedMessage(t *testing.T) {
	var encoded = encodeRequests(t, []*pc.Request{openRequest(0, 1, 100)})

	var codec = &protoCodec{
		r: bufio.NewReaderSize(bytes.NewReader(encoded[:len(encoded)-10]), 1024),
	}
	var _, err = codec.Recv()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

// cycleReader endlessly repeats a stream of encoded messages.
type cycleReader struct {
	b   []byte
	off int
}

func (r *cycleReader) Read(p []byte) (int, error) {
	if r.off == len(r.b) {
		r.off = 0
	}
	var n = copy(p, r.b[r.off:])
	r.off += n
	return n, nil
}

func BenchmarkProtoCodecRecv(b *testing.B) {
	for _, tc := range []struct {
		name string
		req  func(i int) *pc.Request
	}{
		{"acknowledge", acknowledgeRequest},
		{"open/bindings=10", func(i int) *pc.Request { return openRequest(i, 10, 1024) }},
		{"open/bindings=100", func(i int) *pc.Request { return openRequest(i, 100, 1024) }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var reqs []*pc.Request
			for i := range 100 {
				reqs = append(reqs, tc.req(i))
			}
			var encoded = encodeRequests(b, reqs)

			var codec = newProtoCodec(context.Background(), &cycleReader{b: encoded}, io.Discard)

			b.SetBytes(int64(len(encoded) / len(reqs)))
			b.ReportAllocs()

			for b.Loop() {
				if _, err := codec.Recv(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// recordingCaptureServer is a pc.Connector_CaptureServer which records a
// description of each response sent to it.
type recordingCaptureServer struct {
	pc.Connector_CaptureServer
	sent []string
}

func (s *recordingCaptureServer) Send(m *pc.Response) error {
	switch {
	case m.Captured != nil:
		s.sent = append(s.sent, fmt.Sprintf("captured for binding %d", m.Captured.Binding))
	case m.BackfillBegin != nil:
		s.sent = append(s.sent, fmt.Sprintf("backfillBegin for binding %d", m.BackfillBegin.Binding))
	case m.BackfillComplete != nil:
		s.sent = append(s.sent, fmt.Sprintf("backfillComplete for binding %d", m.BackfillComplete.Binding))
	case m.Checkpoint != nil:
		s.sent = append(s.sent, fmt.Sprintf("checkpoint %s, merge patch: %t", m.Checkpoint.State.UpdatedJson, m.Checkpoint.State.MergePatch))
	default:
		s.sent = append(s.sent, m.String())
	}
	return nil
}

// TestFlushAndBackfillSignals verifies that a marker sent with a Flush variant is
// the only output in its checkpoint when another goroutine's document is waiting
// on one.
func TestFlushAndBackfillSignals(t *testing.T) {
	var checkpoint = json.RawMessage(`{"cursor":1}`)
	for _, tt := range []struct {
		name string
		send func(out *PullOutput) error
	}{
		{"backfillBegin", func(out *PullOutput) error { return out.FlushAndBackfillBegin(0, checkpoint, true) }},
		{"backfillComplete", func(out *PullOutput) error { return out.FlushAndBackfillComplete(0, checkpoint, true) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var server = &recordingCaptureServer{}
			var out = &PullOutput{Connector_CaptureServer: server}

			require.NoError(t, out.Documents(1, json.RawMessage(`{"id":1}`)))
			require.NoError(t, tt.send(out))
			require.Equal(t, []string{
				"captured for binding 1",
				"checkpoint {}, merge patch: true",
				tt.name + " for binding 0",
				`checkpoint {"cursor":1}, merge patch: true`,
			}, server.sent)
		})
	}
}
