package boilerplate

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"net/http"
	_ "net/http/pprof"

	"github.com/estuary/connectors/go/common"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	pc "github.com/estuary/flow/go/protocols/capture"
	pf "github.com/estuary/flow/go/protocols/flow"
	protoio "github.com/gogo/protobuf/io"
	"github.com/gogo/protobuf/jsonpb"
	"github.com/gogo/protobuf/proto"
	"github.com/minio/highwayhash"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/metadata"
)

const (
	// requestedOutputPipeSize is the kernel pipe capacity we ask for on stdout.
	requestedOutputPipeSize = 1 * 1024 * 1024

	// outputWriteBuffer amortizes the cost of a write syscall across multiple documents.
	// It needs to be smaller than the output pipe so that flushes only block due to
	// runtime backpressure.
	outputWriteBuffer = 64 * 1024
)

// StateKey is used to key binding-specific state a connector's driver checkpoint. It's just a type
// alias for a string to help differentiate any old string from where a specific state key from the
// runtime should be used.
type StateKey string

type Connector interface {
	Spec(context.Context, *pc.Request_Spec) (*pc.Response_Spec, error)
	Discover(context.Context, *pc.Request_Discover) (*pc.Response_Discovered, error)
	Validate(context.Context, *pc.Request_Validate) (*pc.Response_Validated, error)
	Apply(context.Context, *pc.Request_Apply) (*pc.Response_Applied, error)
	Pull(open *pc.Request_Open, stream *PullOutput) error
}

// ConnectorServer wraps a Connector to implement the pc.ConnectorServer gRPC service interface.
type ConnectorServer struct {
	Connector
}

// RunMain is the boilerplate main function of a capture connector.
func RunMain(connector Connector) {
	switch format := getEnvDefault("LOG_FORMAT", "color"); format {
	case "json":
		log.SetFormatter(&log.JSONFormatter{})
	case "text":
		log.SetFormatter(&log.TextFormatter{})
	case "color":
		log.SetFormatter(&log.TextFormatter{ForceColors: true})
	default:
		log.WithField("format", format).Fatal("invalid LOG_FORMAT (expected 'json', 'text', or 'color')")
	}

	if lvl, err := log.ParseLevel(getEnvDefault("LOG_LEVEL", "info")); err != nil {
		log.WithFields(log.Fields{"level": lvl, "error": err}).Fatal("unrecognized log level")
	} else {
		log.SetLevel(lvl)
	}

	common.ConfigureMemoryLimit()

	var ctx, _ = signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)

	go func() {
		log.WithField("port", 6060).Debug("starting pprof server")
		if err := http.ListenAndServe("localhost:6060", nil); err != nil {
			log.WithField("err", err).Info("pprof server shut down unexpectedly")
		}
	}()

	var err = InnerMain(ctx, connector, os.Stdin, os.Stdout)
	if err != nil {
		cerrors.HandleFinalError(err)
	}
	os.Exit(0)
}

// InnerMain is the portion of the main() function that can be run in a test context.
// It omits portions of setup which are only appropriate for a standalone binary.
func InnerMain(ctx context.Context, connector Connector, r io.Reader, w io.Writer) error {
	log.WithField("eventType", "connectorStatus").Info("Initializing connector")

	if f, ok := w.(*os.File); ok {
		enlargeOutputPipe(f, requestedOutputPipeSize)
	}

	var stream streamCodec
	switch codec := getEnvDefault("FLOW_RUNTIME_CODEC", "proto"); codec {
	case "proto":
		log.Debug("using protobuf codec")
		stream = newProtoCodec(ctx, r, w)
	case "json":
		log.Debug("using json codec")
		stream = newJsonCodec(ctx, r, w)
	default:
		log.WithField("codec", codec).Fatal("invalid FLOW_RUNTIME_CODEC (expected 'json', or 'proto')")
	}

	var server = ConnectorServer{connector}
	var err = server.Capture(stream)
	stream.Flush() // Ensure we flush any buffered output before exiting.
	return err
}

func getEnvDefault(name, def string) string {
	var s = os.Getenv(name)
	if s == "" {
		return def
	}
	return s
}

var _ pc.ConnectorServer = &ConnectorServer{}

func (s *ConnectorServer) Capture(stream pc.Connector_CaptureServer) error {
	var ctx = stream.Context()
	for {
		var request, err = stream.Recv()
		if err == io.EOF {
			return nil
		} else if err != nil {
			return err
		} else if err = request.Validate_(); err != nil {
			return fmt.Errorf("validating request: %w", err)
		}

		switch {
		case request.Spec != nil:
			var response, err = s.Connector.Spec(ctx, request.Spec)
			if err != nil {
				return err
			}
			response.Protocol = 3032023

			if err := stream.Send(&pc.Response{Spec: response}); err != nil {
				return err
			}
		case request.Discover != nil:
			// No connectorStatus logging here, Discover RPC logging doesn't go into the ops log collection.
			if response, err := s.Connector.Discover(ctx, request.Discover); err != nil {
				return err
			} else if err := stream.Send(&pc.Response{Discovered: response}); err != nil {
				return err
			}
		case request.Validate != nil:
			log.WithField("eventType", "connectorStatus").Info("Validating capture configuration")
			if response, err := s.Connector.Validate(ctx, request.Validate); err != nil {
				return err
			} else if err := stream.Send(&pc.Response{Validated: response}); err != nil {
				return err
			}
		case request.Apply != nil:
			log.WithField("eventType", "connectorStatus").Info("Applying capture configuration")
			if response, err := s.Connector.Apply(ctx, request.Apply); err != nil {
				return err
			} else if err := stream.Send(&pc.Response{Applied: response}); err != nil {
				return err
			}
		case request.Open != nil:
			log.WithField("eventType", "connectorStatus").Info("Starting capture")
			networkTunnel.RecordSkipHostKeyVerification(request.Open.Capture.ConfigJson, request.Open.SealedConfigJson)
			return s.Connector.Pull(request.Open, &PullOutput{
				Connector_CaptureServer: stream,
				NumBindings:             len(request.Open.Capture.Bindings),
			})
		default:
			return fmt.Errorf("unexpected request %#v", request)
		}
	}
}

// PullOutput is a convenience wrapper around a pc.Connector_CaptureServer
// which makes it simpler to emit documents and state checkpoints.
// TODO(johnny): A better name would be PullStream, but I'm refraining right now to avoid churn.
type PullOutput struct {
	sync.Mutex
	pc.Connector_CaptureServer

	// NumBindings is the number of enabled bindings the capture was opened
	// with. A capture with zero bindings will sit idle without producing any
	// documents, which is worth mentioning in the startup status message.
	NumBindings int

	reused struct {
		msg pc.Response          // Preallocated message to avoid allocations in Document()
		doc pc.Response_Captured // Preallocated captured document to avoid allocations in Document()
	}

	// Map from binding index to SHA-256 hash of the latest schema JSON we output,
	// used to avoid outputting identical SourcedSchemas multiple times.
	schemaHashes map[int][32]byte
}

// Ready sends a PullResponse_Opened message to indicate that the capture has started.
func (out *PullOutput) Ready(explicitAcknowledgements bool) error {
	if out.NumBindings == 0 {
		log.WithField("eventType", "connectorStatus").Info("Capture started, no bindings are enabled")
	} else {
		log.WithFields(log.Fields{
			"eventType": "connectorStatus",
			"bindings":  out.NumBindings,
		}).Info("Capture started")
	}
	out.Lock()
	defer out.Unlock()
	if err := out.Send(&pc.Response{
		Opened: &pc.Response_Opened{
			ExplicitAcknowledgements: explicitAcknowledgements,
		},
	}); err != nil {
		return fmt.Errorf("error sending PullResponse.Opened: %w", err)
	}
	return nil
}

// Documents emits one or more documents to the specified binding index.
//
// TODO(wgd): We should change binding to be a uint32 since that's what they are in the protocol.
func (out *PullOutput) Documents(binding int, docs ...json.RawMessage) error {
	// Emit all the messages with a single mutex acquisition so that a single Documents()
	// call is atomic (no Checkpoint outputs can be interleaved with it) even when handling
	// multiple documents at once.
	out.Lock()
	for _, doc := range docs {
		// Reset the preallocated message and then set it up for the current document.
		out.reused.msg.Reset()
		out.reused.msg.Captured = &out.reused.doc
		out.reused.doc.Binding = uint32(binding)
		out.reused.doc.DocJson = doc
		if err := out.Send(&out.reused.msg); err != nil {
			out.Unlock()
			return fmt.Errorf("writing captured documents: %w", err)
		}
	}
	out.Unlock()
	return nil
}

// Checkpoint emits a state checkpoint, with or without RFC 7396 patch-merge semantics.
func (out *PullOutput) Checkpoint(checkpoint json.RawMessage, merge bool) error {
	out.Lock()
	defer out.Unlock()
	return out.sendCheckpoint(checkpoint, merge)
}

// sendCheckpoint sends a state checkpoint. The caller must hold the lock.
func (out *PullOutput) sendCheckpoint(checkpoint json.RawMessage, merge bool) error {
	var msg = &pc.Response{
		Checkpoint: &pc.Response_Checkpoint{
			State: &pf.ConnectorState{
				UpdatedJson: checkpoint,
				MergePatch:  merge,
			},
		},
	}
	if err := out.Send(msg); err != nil {
		return fmt.Errorf("writing checkpoint: %w", err)
	}
	return nil
}

// Emit documents and checkpoints with a common lock, this is useful if there
// are multiple threads (goroutines) processing documents and emitting
// checkpoints. In those instances using this method can allow each thread to
// ensure that they only checkpoint their own documents
func (out *PullOutput) DocumentsAndCheckpoint(checkpoint json.RawMessage, merge bool, binding int, docs ...json.RawMessage) error {
	log.WithField("count", len(docs)).Trace("emitting documents")

	var messages []*pc.Response
	for _, doc := range docs {
		messages = append(messages, &pc.Response{
			Captured: &pc.Response_Captured{
				Binding: uint32(binding),
				DocJson: doc,
			},
		})
	}

	log.WithFields(log.Fields{
		"checkpoint": checkpoint,
		"merge":      merge,
	}).Trace("emitting checkpoint")

	var cp = &pc.Response{
		Checkpoint: &pc.Response_Checkpoint{
			State: &pf.ConnectorState{
				UpdatedJson: checkpoint,
				MergePatch:  merge,
			},
		},
	}

	out.Lock()
	defer out.Unlock()
	for _, msg := range messages {
		if err := out.Send(msg); err != nil {
			return fmt.Errorf("writing captured documents: %w", err)
		}
	}
	if err := out.Send(cp); err != nil {
		return fmt.Errorf("writing checkpoint: %w", err)
	}
	return nil
}

func (out *PullOutput) SourcedSchema(binding int, schema json.RawMessage) error {
	out.Lock()
	defer out.Unlock()

	// Compute SHA-256 hash of the schema JSON. If it matches the last hash we output
	// for this schema, suppress actually sending the update since it's unchanged.
	var hash = sha256.Sum256(schema)
	if out.schemaHashes == nil {
		out.schemaHashes = make(map[int][32]byte)
	}
	if prevHash, ok := out.schemaHashes[binding]; ok && prevHash == hash {
		return nil
	}

	// Send the schema update.
	if err := out.Send(&pc.Response{
		SourcedSchema: &pc.Response_SourcedSchema{
			Binding:    uint32(binding),
			SchemaJson: schema,
		},
	}); err != nil {
		return fmt.Errorf("error sending PullResponse.SourcedSchema: %w", err)
	}

	// Update the last-hash tracking.
	out.schemaHashes[binding] = hash
	return nil
}

// BackfillBegin signals that the binding is about to restate all of its source
// data, followed by the given state checkpoint. Everything the binding captured
// before this point is considered stale once the backfill completes.
//
// The runtime requires that the marker is sent alone in its own checkpoint. The
// caller must checkpoint any output it has sent first.
func (out *PullOutput) BackfillBegin(binding int, checkpoint json.RawMessage, merge bool) error {
	out.Lock()
	defer out.Unlock()
	return out.sendBackfillBegin(binding, checkpoint, merge)
}

// BackfillComplete signals that the binding has finished restating all of its
// source data, followed by the given state checkpoint. The caller has the same
// requirements as for BackfillBegin.
func (out *PullOutput) BackfillComplete(binding int, checkpoint json.RawMessage, merge bool) error {
	out.Lock()
	defer out.Unlock()
	return out.sendBackfillComplete(binding, checkpoint, merge)
}

// FlushAndBackfillBegin is BackfillBegin for a connector that sends output from
// several goroutines at once. It first sends an empty checkpoint, which commits
// any documents other goroutines haven't checkpointed yet, so the marker is still
// alone in its checkpoint.
func (out *PullOutput) FlushAndBackfillBegin(binding int, checkpoint json.RawMessage, merge bool) error {
	out.Lock()
	defer out.Unlock()
	if err := out.sendCheckpoint(json.RawMessage("{}"), true); err != nil {
		return err
	}
	return out.sendBackfillBegin(binding, checkpoint, merge)
}

// FlushAndBackfillComplete is BackfillComplete with the same empty checkpoint
// first as FlushAndBackfillBegin.
func (out *PullOutput) FlushAndBackfillComplete(binding int, checkpoint json.RawMessage, merge bool) error {
	out.Lock()
	defer out.Unlock()
	if err := out.sendCheckpoint(json.RawMessage("{}"), true); err != nil {
		return err
	}
	return out.sendBackfillComplete(binding, checkpoint, merge)
}

// sendBackfillBegin sends a BackfillBegin and its checkpoint. The caller must hold
// the lock.
func (out *PullOutput) sendBackfillBegin(binding int, checkpoint json.RawMessage, merge bool) error {
	if err := out.Send(&pc.Response{
		BackfillBegin: &pc.Response_BackfillBegin{Binding: uint32(binding)},
	}); err != nil {
		return fmt.Errorf("writing backfill begin: %w", err)
	}
	return out.sendCheckpoint(checkpoint, merge)
}

// sendBackfillComplete sends a BackfillComplete and its checkpoint. The caller
// must hold the lock.
func (out *PullOutput) sendBackfillComplete(binding int, checkpoint json.RawMessage, merge bool) error {
	if err := out.Send(&pc.Response{
		BackfillComplete: &pc.Response_BackfillComplete{Binding: uint32(binding)},
	}); err != nil {
		return fmt.Errorf("writing backfill complete: %w", err)
	}
	return out.sendCheckpoint(checkpoint, merge)
}

type streamCodec interface {
	pc.Connector_CaptureServer

	// Since we buffer writes internally, we need to guarantee that the buffer is flushed during shutdown.
	Flush() error
}

func newProtoCodec(ctx context.Context, r io.Reader, w io.Writer) streamCodec {
	var bw = bufio.NewWriterSize(w, outputWriteBuffer)
	return &protoCodec{
		ctx: ctx,
		r:   bufio.NewReaderSize(r, 1<<21),
		bw:  bw,
		pw:  protoio.NewUint32DelimitedWriter(bw, binary.LittleEndian),
	}
}

type protoCodec struct {
	ctx context.Context
	r   *bufio.Reader
	bw  *bufio.Writer
	pw  protoio.Writer
}

func (c *protoCodec) Flush() error {
	return c.bw.Flush()
}

func (c *protoCodec) Context() context.Context {
	return c.ctx
}

func (c *protoCodec) Send(m *pc.Response) error {
	if err := c.SendMsg(m); err != nil {
		return err
	}

	// Flush the buffered output writer after anything *other* than a captured document.
	// This logic assumes that either a captured document is present or this is some
	// other sort of message, which is always true in practice.
	if m.Captured == nil {
		return c.bw.Flush()
	}
	return nil
}
func (c *protoCodec) Recv() (*pc.Request, error) {
	var m = new(pc.Request)
	if err := c.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}
func (c *protoCodec) SendMsg(m interface{}) error {
	return c.pw.WriteMsg(m.(proto.Message))
}
func (c *protoCodec) RecvMsg(m interface{}) error {
	var lengthBytes [4]byte

	if _, err := io.ReadFull(c.r, lengthBytes[:]); err == io.EOF {
		return err
	} else if err != nil {
		return fmt.Errorf("reading message length: %w", err)
	}

	var len = int(binary.LittleEndian.Uint32(lengthBytes[:]))

	var b, err = c.peekMessage(len)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return err
	}

	// Unmarshal copies every field it decodes, including the bytes fields cast
	// to json.RawMessage. After this call it is safe to read another message.
	if err := proto.Unmarshal(b, m.(proto.Message)); err != nil {
		return fmt.Errorf("decoding message: %w", err)
	}
	return nil
}
func (c *protoCodec) SendHeader(metadata.MD) error {
	panic("SendHeader is not supported")
}
func (c *protoCodec) SetHeader(metadata.MD) error {
	panic("SetHeader is not supported")
}
func (c *protoCodec) SetTrailer(metadata.MD) {
	panic("SetTrailer is not supported")
}

// peekMessage returns the next `size` bytes of input. The returned slice is
// valid only until the next read of `c.r`.
func (c *protoCodec) peekMessage(size int) ([]byte, error) {
	// When the message fits within the bufio.Reader buffer, return a slice of
	// that buffer without copying.
	var bs, err = c.r.Peek(size)
	if err == nil {
		// Discard of buffered bytes cannot fail.
		if _, err = c.r.Discard(size); err != nil {
			panic(err)
		}
		return bs, nil
	}

	// The message is larger than the bufio.Reader buffer, so read it into its
	// own allocation.
	if errors.Is(err, bufio.ErrBufferFull) {
		bs = make([]byte, size)
		if _, err = io.ReadFull(c.r, bs); err != nil {
			return nil, fmt.Errorf("reading message: %w", err)
		}
		return bs, nil
	}

	return nil, fmt.Errorf("reading message: %w", err)
}

func newJsonCodec(ctx context.Context, r io.Reader, w io.Writer) streamCodec {
	var bw = bufio.NewWriterSize(w, outputWriteBuffer)
	return &jsonCodec{
		ctx: ctx,
		marshaler: jsonpb.Marshaler{
			EnumsAsInts:  false,
			EmitDefaults: false,
			Indent:       "", // Compact.
			OrigName:     false,
			AnyResolver:  nil,
		},
		unmarshaler: jsonpb.Unmarshaler{
			AllowUnknownFields: true,
			AnyResolver:        nil,
		},
		decoder: json.NewDecoder(bufio.NewReaderSize(r, 1<<21)),
		bw:      bw,
	}
}

type jsonCodec struct {
	ctx         context.Context
	marshaler   jsonpb.Marshaler
	unmarshaler jsonpb.Unmarshaler
	decoder     *json.Decoder
	bw          *bufio.Writer
}

func (c *jsonCodec) Flush() error {
	return c.bw.Flush()
}

func (c *jsonCodec) Context() context.Context {
	return c.ctx
}
func (c *jsonCodec) Send(m *pc.Response) error {
	if err := c.SendMsg(m); err != nil {
		return err
	}

	// Flush the buffered output writer after anything *other* than a captured document.
	// This logic assumes that either a captured document is present or this is some
	// other sort of message, which is always true in practice.
	if m.Captured == nil {
		return c.bw.Flush()
	}
	return nil
}
func (c *jsonCodec) Recv() (*pc.Request, error) {
	var m = new(pc.Request)
	if err := c.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}
func (c *jsonCodec) SendMsg(m interface{}) error {
	var w bytes.Buffer

	if err := c.marshaler.Marshal(&w, m.(proto.Message)); err != nil {
		return fmt.Errorf("marshal response to json: %w", err)
	}
	_ = w.WriteByte('\n')

	var _, err = c.bw.Write(w.Bytes())
	return err
}
func (c *jsonCodec) RecvMsg(m interface{}) error {
	m.(proto.Message).Reset()
	return c.unmarshaler.UnmarshalNext(c.decoder, m.(proto.Message))
}
func (c *jsonCodec) SendHeader(metadata.MD) error {
	panic("SendHeader is not supported")
}
func (c *jsonCodec) SetHeader(metadata.MD) error {
	panic("SetHeader is not supported")
}
func (c *jsonCodec) SetTrailer(metadata.MD) {
	panic("SetTrailer is not supported")
}

// highwayHashKey is a fixed 32 bytes (as required by HighwayHash) read from /dev/random.
// DO NOT MODIFY this value, as it is required to have consistent hash results.
var highwayHashKey, _ = hex.DecodeString("332757d16f0fb1cf2d4f676f85e34c6a8b85aa58f42bb081449d8eb2e4ed529f")

func hwHashPartition(partitionId []byte) uint32 {
	return uint32(highwayhash.Sum64(partitionId, highwayHashKey) >> 32)
}

func RangeIncludesHwHash(r *pf.RangeSpec, partitionID []byte) bool {
	var hashed = hwHashPartition(partitionID)
	return RangeIncludes(r, hashed)
}

func RangeIncludes(r *pf.RangeSpec, hash uint32) bool {
	return hash >= r.KeyBegin && hash <= r.KeyEnd
}

// RangeContain is the result of checking whether one Range contains another.
type RangeContain int

const (
	NoRangeContain      RangeContain = 0
	PartialRangeContain RangeContain = 1
	FullRangeContain    RangeContain = 2
)

func RangeContained(rangeOne *pf.RangeSpec, rangeTwo *pf.RangeSpec) RangeContain {
	var includesBegin = RangeIncludes(rangeOne, rangeTwo.KeyBegin)
	var includesEnd = RangeIncludes(rangeOne, rangeTwo.KeyEnd)

	if includesBegin && includesEnd {
		return FullRangeContain
	} else if includesBegin != includesEnd {
		return PartialRangeContain
	} else {
		return NoRangeContain
	}
}

// Intersection returns the intersection of two overlapping Ranges. If the ranges do not
// overlap, this function will panic.
func RangeIntersection(rangeOne *pf.RangeSpec, rangeTwo *pf.RangeSpec) pf.RangeSpec {
	var result = pf.RangeSpec{}
	result.KeyBegin = rangeOne.KeyBegin
	result.KeyEnd = rangeOne.KeyEnd

	if rangeTwo.KeyBegin > rangeOne.KeyBegin {
		result.KeyBegin = rangeTwo.KeyBegin
	}
	if rangeTwo.KeyEnd < rangeOne.KeyEnd {
		result.KeyEnd = rangeTwo.KeyEnd
	}
	if result.KeyBegin > result.KeyEnd {
		panic("intersected partition ranges that do not overlap")
	}
	return result
}
