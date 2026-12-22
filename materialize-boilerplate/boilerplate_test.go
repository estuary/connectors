package boilerplate

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"

	pm "github.com/estuary/flow/go/protocols/materialize"
	protoio "github.com/gogo/protobuf/io"
	"github.com/stretchr/testify/require"
)

func storeRequest(i int, docSize int) *pm.Request {
	var doc, err = json.Marshal(map[string]any{
		"id":      i,
		"payload": strings.Repeat(fmt.Sprintf("%d", i%10), docSize),
	})
	if err != nil {
		panic(err)
	}

	return &pm.Request{
		Store: &pm.Request_Store{
			Binding:      uint32(i % 3),
			KeyPacked:    fmt.Appendf(nil, "key-packed-%d", i),
			KeyJson:      json.RawMessage(fmt.Sprintf(`[%d]`, i)),
			ValuesPacked: fmt.Appendf(nil, "values-packed-%d", i),
			ValuesJson:   json.RawMessage(fmt.Sprintf(`["value-%d"]`, i)),
			DocJson:      doc,
			Exists:       i%2 == 0,
		},
	}
}

func encodeRequests(t testing.TB, reqs []*pm.Request) []byte {
	t.Helper()

	var buf bytes.Buffer
	var w = protoio.NewUint32DelimitedWriter(&buf, binary.LittleEndian)
	for _, req := range reqs {
		require.NoError(t, w.WriteMsg(req))
	}
	return buf.Bytes()
}

// TestProtoCodecRetainedFields reads many Store requests through a small input
// buffer, so that later reads overwrite the buffer regions that earlier
// messages were decoded from. Transactors retain fields of prior requests,
// such as Store.DocJson, so every decoded field must remain intact after
// subsequent reads.
func TestProtoCodecRetainedFields(t *testing.T) {
	const bufferSize = 512

	var expect []*pm.Request
	for i := range 200 {
		expect = append(expect, storeRequest(i, i%50))
	}
	// Messages larger than the input buffer are read into their own allocation.
	expect = append(expect, storeRequest(200, 4*bufferSize))
	expect = append(expect, storeRequest(201, 10))

	var codec = &protoCodec{
		r: bufio.NewReaderSize(bytes.NewReader(encodeRequests(t, expect)), bufferSize),
	}

	var got []*pm.Request_Store
	var req pm.Request
	for range expect {
		req = pm.Request{}
		require.NoError(t, codec.RecvMsg(&req))
		got = append(got, req.Store)
	}
	require.ErrorIs(t, codec.RecvMsg(&req), io.EOF)

	for i := range expect {
		require.Equal(t, expect[i].Store, got[i], "request %d", i)
	}
}

func TestProtoCodecTruncatedMessage(t *testing.T) {
	var encoded = encodeRequests(t, []*pm.Request{storeRequest(0, 100)})

	var codec = &protoCodec{
		r: bufio.NewReaderSize(bytes.NewReader(encoded[:len(encoded)-10]), 512),
	}
	var req pm.Request
	require.ErrorIs(t, codec.RecvMsg(&req), io.ErrUnexpectedEOF)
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

func BenchmarkProtoCodecRecvMsg(b *testing.B) {
	for _, docSize := range []int{256, 1024, 16 * 1024} {
		b.Run(fmt.Sprintf("doc=%d", docSize), func(b *testing.B) {
			var reqs []*pm.Request
			for i := range 1000 {
				reqs = append(reqs, storeRequest(i, docSize))
			}
			var encoded = encodeRequests(b, reqs)

			var codec = &protoCodec{
				r: bufio.NewReaderSize(&cycleReader{b: encoded}, protoInputBufferSize),
			}

			b.SetBytes(int64(len(encoded) / len(reqs)))
			b.ReportAllocs()

			var req pm.Request
			for b.Loop() {
				req = pm.Request{}
				if err := codec.RecvMsg(&req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
