package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

func makeTestMessage(t *testing.T, payload any) contracts.Message {
	t.Helper()
	msg, err := contracts.NewMessage(contracts.MessageRegister, "agent-analyst", "coordinator", payload)
	if err != nil {
		t.Fatalf("NewMessage failed: %v", err)
	}
	msg.Timestamp = contracts.NewUTCTime(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC))
	return msg
}

func TestFrameLengthCountsUTF8BytesAndRoundTrips(t *testing.T) {
	msg := makeTestMessage(t, map[string]any{"name": "仓库分析", "accepted": true})
	frame, err := EncodeMessage(msg)
	if err != nil {
		t.Fatalf("EncodeMessage failed: %v", err)
	}
	payload := frame[4:]
	gotLen := binary.BigEndian.Uint32(frame[:4])
	if int(gotLen) != len(payload) {
		t.Fatalf("header length %d != payload len %d", gotLen, len(payload))
	}
	if !bytes.Contains(payload, []byte("仓库分析")) {
		t.Fatalf("expected raw UTF-8 Chinese text in payload")
	}
	decoded, err := DecodeJSON(payload)
	if err != nil {
		t.Fatalf("DecodeJSON failed: %v", err)
	}
	if decoded.MessageID != msg.MessageID || decoded.Sender != msg.Sender {
		t.Fatalf("decoded mismatch: %+v vs %+v", decoded, msg)
	}
}

func TestDecodeJSONRejectsInvalidInputsAndNonFiniteNumbers(t *testing.T) {
	for _, bad := range [][]byte{[]byte{0xff}, []byte("{"), []byte("{}"), []byte("[]")} {
		if _, err := DecodeJSON(bad); !errors.Is(err, ErrCodec) {
			t.Fatalf("expected ErrCodec for %q, got %v", bad, err)
		}
	}

	base, err := EncodeJSON(makeTestMessage(t, map[string]any{"number": nil}))
	if err != nil {
		t.Fatalf("EncodeJSON failed: %v", err)
	}
	for _, num := range [][]byte{[]byte("NaN"), []byte("Infinity"), []byte("1e400")} {
		mutated := bytes.Replace(base, []byte(`"number":null`), append([]byte(`"number":`), num...), 1)
		if _, err := DecodeJSON(mutated); !errors.Is(err, ErrCodec) {
			t.Fatalf("expected ErrCodec for %s, got %v", num, err)
		}
	}
}

func TestDecodeJSONPreservesUnknownTypeAndVersionForTransport(t *testing.T) {
	data, _ := json.Marshal(map[string]any{
		"version":    "2.0",
		"message_id": uuid.NewString(),
		"type":       "FUTURE_TYPE",
		"sender":     "agent-b",
		"receiver":   "coordinator",
		"timestamp":  "2026-12-14T00:00:00Z",
		"payload":    map[string]any{},
	})
	msg, err := DecodeJSON(data)
	if err != nil {
		t.Fatalf("expected DecodeJSON to accept unknown type/version, got %v", err)
	}
	if msg.Type != "FUTURE_TYPE" || msg.Version != "2.0" {
		t.Fatalf("got type=%q version=%q", msg.Type, msg.Version)
	}
}

func TestReadMessageSplitFramesAndErrorBoundaries(t *testing.T) {
	first := makeTestMessage(t, map[string]any{"name": "仓库分析"})
	second := makeTestMessage(t, map[string]any{"name": "部署"})
	firstFrame, err := EncodeMessage(first)
	if err != nil {
		t.Fatalf("EncodeMessage first: %v", err)
	}
	secondFrame, err := EncodeMessage(second)
	if err != nil {
		t.Fatalf("EncodeMessage second: %v", err)
	}

	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write(firstFrame[:2])
		_, _ = pw.Write(firstFrame[2:8])
		_, _ = pw.Write(firstFrame[8:])
		_, _ = pw.Write(secondFrame)
		_ = pw.Close()
	}()

	got1, err := ReadMessage(pr)
	if err != nil || got1.MessageID != first.MessageID {
		t.Fatalf("first read: msg=%+v err=%v", got1, err)
	}
	got2, err := ReadMessage(pr)
	if err != nil || got2.MessageID != second.MessageID {
		t.Fatalf("second read: msg=%+v err=%v", got2, err)
	}
	if _, err := ReadMessage(pr); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got %v", err)
	}
}

func TestReadMessageInvalidLengthsTruncatedAndCodecPreservesNextFrame(t *testing.T) {
	// Zero and oversized lengths fail immediately before reading payload.
	for _, length := range []uint32{0, MaxPayloadSize + 1} {
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], length)
		if _, err := ReadMessage(bytes.NewReader(hdr[:])); !errors.Is(err, ErrFrame) {
			t.Fatalf("length=%d: expected ErrFrame, got %v", length, err)
		}
	}

	// Truncated header and payload.
	truncatedPayloads := [][]byte{
		{0x00, 0x00},
		{0x00, 0x00, 0x00, 0x02, '{'},
	}
	for _, raw := range truncatedPayloads {
		if _, err := ReadMessage(bytes.NewReader(raw)); !errors.Is(err, ErrFrame) {
			t.Fatalf("truncated %x: expected ErrFrame, got %v", raw, err)
		}
	}

	// Codec error consumes declared frame and preserves the next valid frame.
	good := makeTestMessage(t, map[string]any{"ok": true})
	goodFrame, _ := EncodeMessage(good)
	var stream bytes.Buffer
	_ = binary.Write(&stream, binary.BigEndian, uint32(1))
	stream.WriteByte('{')
	stream.Write(goodFrame)

	if _, err := ReadMessage(&stream); !errors.Is(err, ErrCodec) {
		t.Fatalf("expected ErrCodec on bad frame, got %v", err)
	}
	got, err := ReadMessage(&stream)
	if err != nil || got.MessageID != good.MessageID {
		t.Fatalf("expected next frame intact, got err=%v msg=%+v", err, got)
	}
}

func TestExactMaxPayloadSizeLimit(t *testing.T) {
	base := makeTestMessage(t, map[string]any{"text": ""})
	baseBytes, err := EncodeJSON(base)
	if err != nil {
		t.Fatalf("EncodeJSON failed: %v", err)
	}
	padLen := MaxPayloadSize - len(baseBytes)
	exact := makeTestMessage(t, map[string]any{"text": strings.Repeat("x", padLen)})
	exact.MessageID = base.MessageID
	exact.Timestamp = base.Timestamp
	frame, err := EncodeMessage(exact)
	if err != nil {
		t.Fatalf("expected exact MaxPayloadSize to succeed, got %v", err)
	}
	if _, err := ReadMessage(bytes.NewReader(frame)); err != nil {
		t.Fatalf("ReadMessage exact limit failed: %v", err)
	}

	over := makeTestMessage(t, map[string]any{"text": strings.Repeat("x", padLen+1)})
	over.MessageID = base.MessageID
	over.Timestamp = base.Timestamp
	if _, err := EncodeMessage(over); !errors.Is(err, ErrFrame) {
		t.Fatalf("expected ErrFrame for oversized payload, got %v", err)
	}
}
