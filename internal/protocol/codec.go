package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"unicode/utf8"

	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

const (
	// ProtocolVersion is the current wire protocol version.
	ProtocolVersion = contracts.ProtocolVersion
	// MaxPayloadSize is the maximum allowed JSON body size in one TCP frame (4 MiB).
	MaxPayloadSize = 4 * 1024 * 1024
	frameHeaderLen = 4
)

var (
	// ErrProtocol is the base error for protocol encoding/decoding failures.
	ErrProtocol = errors.New("protocol error")
	// ErrCodec indicates a message body is invalid UTF-8 JSON or violates the Message schema.
	// When returned by ReadMessage, the declared frame has already been consumed.
	ErrCodec = fmt.Errorf("%w: codec error", ErrProtocol)
	// ErrFrame indicates an invalid frame length or truncated stream; the caller must close the connection.
	ErrFrame = fmt.Errorf("%w: frame error", ErrProtocol)
)

// EncodeJSON serializes a Message as compact UTF-8 JSON without a frame header.
func EncodeJSON(msg contracts.Message) ([]byte, error) {
	if err := msg.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCodec, err)
	}
	if err := validateFiniteJSONNumbers(msg.Payload); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCodec, err)
	}
	// Compact payload into a clean UTF-8 representation without HTML escaping.
	var payloadBuf bytes.Buffer
	if err := json.Compact(&payloadBuf, msg.Payload); err != nil {
		return nil, fmt.Errorf("%w: invalid payload JSON: %v", ErrCodec, err)
	}
	msg.Payload = json.RawMessage(payloadBuf.Bytes())

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(msg); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCodec, err)
	}
	// Strip the trailing newline appended by json.Encoder.
	out := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if !utf8.Valid(out) {
		return nil, fmt.Errorf("%w: encoded message is not valid UTF-8", ErrCodec)
	}
	return out, nil
}

// DecodeJSON decodes one UTF-8 JSON object and validates the shared Message envelope.
func DecodeJSON(data []byte) (contracts.Message, error) {
	if !utf8.Valid(data) {
		return contracts.Message{}, fmt.Errorf("%w: message body is not valid UTF-8", ErrCodec)
	}
	if err := validateFiniteJSONNumbers(data); err != nil {
		return contracts.Message{}, fmt.Errorf("%w: %v", ErrCodec, err)
	}
	var msg contracts.Message
	if err := json.Unmarshal(data, &msg); err != nil {
		return contracts.Message{}, fmt.Errorf("%w: %v", ErrCodec, err)
	}
	return msg, nil
}

// EncodeMessage encodes a Message into one length-prefixed TCP frame.
func EncodeMessage(msg contracts.Message) ([]byte, error) {
	payload, err := EncodeJSON(msg)
	if err != nil {
		return nil, err
	}
	if err := validatePayloadSize(len(payload)); err != nil {
		return nil, err
	}
	frame := make([]byte, frameHeaderLen+len(payload))
	binary.BigEndian.PutUint32(frame[:frameHeaderLen], uint32(len(payload)))
	copy(frame[frameHeaderLen:], payload)
	return frame, nil
}

// ReadMessage reads one length-prefixed frame from r.
// Returns io.EOF cleanly when EOF occurs between frames.
// After ErrFrame the caller must discard the stream.
// After ErrCodec the declared frame has been consumed and the next frame boundary is preserved.
func ReadMessage(r io.Reader) (contracts.Message, error) {
	var header [frameHeaderLen]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return contracts.Message{}, io.EOF
		}
		return contracts.Message{}, fmt.Errorf("%w: connection ended inside frame header: %v", ErrFrame, err)
	}

	size := binary.BigEndian.Uint32(header[:])
	if err := validatePayloadSize(int(size)); err != nil {
		return contracts.Message{}, err
	}

	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return contracts.Message{}, fmt.Errorf("%w: connection ended inside frame payload: %v", ErrFrame, err)
	}
	return DecodeJSON(payload)
}

func validatePayloadSize(size int) error {
	if size <= 0 {
		return fmt.Errorf("%w: frame payload must not be empty", ErrFrame)
	}
	if size > MaxPayloadSize {
		return fmt.Errorf("%w: frame payload exceeds %d bytes", ErrFrame, MaxPayloadSize)
	}
	return nil
}

// validateFiniteJSONNumbers scans a JSON document with UseNumber to reject
// non-finite numbers such as 1e400 (which Go's default float64 unmarshaler or
// RawMessage pass-through might otherwise accept) as well as trailing tokens.
func validateFiniteJSONNumbers(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return err
	}
	// Ensure no trailing non-whitespace tokens exist.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("unexpected trailing JSON data")
	}
	return checkFiniteValue(root)
}

func checkFiniteValue(v any) error {
	switch x := v.(type) {
	case json.Number:
		f, err := strconv.ParseFloat(string(x), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("JSON number %q is outside supported finite float64 range", string(x))
		}
	case map[string]any:
		for _, val := range x {
			if err := checkFiniteValue(val); err != nil {
				return err
			}
		}
	case []any:
		for _, val := range x {
			if err := checkFiniteValue(val); err != nil {
				return err
			}
		}
	}
	return nil
}
