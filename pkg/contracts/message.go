package contracts

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ProtocolVersion is the wire protocol version exchanged in Message envelopes.
const ProtocolVersion = "1.0"

// UTCTime is a timezone-aware ISO 8601 timestamp normalized to UTC.
type UTCTime struct {
	time.Time
}

// NowUTC returns the current UTC time wrapped as UTCTime.
func NowUTC() UTCTime {
	return UTCTime{Time: time.Now().UTC()}
}

// NewUTCTime normalizes t to UTC.
func NewUTCTime(t time.Time) UTCTime {
	return UTCTime{Time: t.UTC()}
}

// MarshalJSON encodes the timestamp as UTC RFC3339Nano (trailing zeros omitted).
func (t UTCTime) MarshalJSON() ([]byte, error) {
	if t.Time.IsZero() {
		return nil, errors.New("timestamp must not be zero")
	}
	return json.Marshal(t.Time.UTC().Format(time.RFC3339Nano))
}

// UnmarshalJSON parses a timezone-aware ISO 8601 timestamp and normalizes it to UTC.
func (t *UTCTime) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return errors.New("timestamp must be an ISO 8601 datetime string with a time zone")
	}
	parsed, err := parseISOTimeWithTZ(raw)
	if err != nil {
		return err
	}
	t.Time = parsed.UTC()
	return nil
}

func parseISOTimeWithTZ(raw string) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, errors.New("timestamp must be an ISO 8601 datetime with a time zone")
	}
	// Accept either 'T', 't', or space between date and time as Python's fromisoformat does.
	if len(s) > 10 && (s[10] == ' ' || s[10] == 't') {
		s = s[:10] + "T" + s[11:]
	}
	// Go's RFC3339Nano requires a timezone designator (Z or ±HH:MM), rejecting naive timestamps.
	if parsed, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return parsed, nil
	}
	// Also accept lowercase 'z' or timezone offset without colon (e.g. +0000).
	for _, layout := range []string{
		"2006-01-02T15:04:05.999999999-0700",
		"2006-01-02T15:04:05-0700",
	} {
		if parsed, err := time.Parse(layout, s); err == nil {
			return parsed, nil
		}
	}
	if strings.HasSuffix(s, "z") {
		if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSuffix(s, "z")+"Z"); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, errors.New("timestamp must be an ISO 8601 datetime with a time zone")
}

// Message is the shared JSON envelope exchanged between Coordinator and Worker nodes.
type Message struct {
	Version   string          `json:"version"`
	MessageID string          `json:"message_id"`
	Type      string          `json:"type"`
	Sender    string          `json:"sender"`
	Receiver  string          `json:"receiver"`
	RunID     *string         `json:"run_id"`
	TaskID    *string         `json:"task_id"`
	SubtaskID *string         `json:"subtask_id"`
	Timestamp UTCTime         `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}

// NewMessage constructs a protocol 1.0 Message with a fresh UUID v4 and current UTC timestamp.
func NewMessage(kind MessageType, sender, receiver string, payload any) (Message, error) {
	raw, err := marshalPayloadObject(payload)
	if err != nil {
		return Message{}, err
	}
	return Message{
		Version:   ProtocolVersion,
		MessageID: uuid.NewString(),
		Type:      string(kind),
		Sender:    sender,
		Receiver:  receiver,
		Timestamp: NowUTC(),
		Payload:   raw,
	}, nil
}

// WithIDs attaches optional correlation IDs to a copy of the message.
func (m Message) WithIDs(runID, taskID, subtaskID *string) Message {
	m.RunID = runID
	m.TaskID = taskID
	m.SubtaskID = subtaskID
	return m
}

// StrPtr returns a pointer to s, or nil if s is empty.
func StrPtr(s string) *string {
	if s == "" {
		return nil
	}
	v := s
	return &v
}

// DerefStr returns the dereferenced string or "" when nil.
func DerefStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// DecodePayload unmarshals the JSON object payload into dst.
func (m Message) DecodePayload(dst any) error {
	if !isJSONObject(m.Payload) {
		return errors.New("message payload must be a JSON object")
	}
	return json.Unmarshal(m.Payload, dst)
}

// Validate checks envelope invariants (UUID, non-zero timestamp, JSON object payload).
// Note: unknown Version and Type values are intentionally preserved so the transport
// layer can reply with UNSUPPORTED_VERSION / UNKNOWN_MESSAGE_TYPE.
func (m Message) Validate() error {
	if m.Version == "" {
		return errors.New("version is required")
	}
	if _, err := uuid.Parse(m.MessageID); err != nil {
		return fmt.Errorf("invalid message_id UUID: %w", err)
	}
	if m.Type == "" {
		return errors.New("type is required")
	}
	if m.Timestamp.IsZero() {
		return errors.New("timestamp is required")
	}
	if !isJSONObject(m.Payload) {
		return errors.New("payload must be a JSON object")
	}
	return nil
}

// UnmarshalJSON enforces that all required envelope fields are present and well-typed.
func (m *Message) UnmarshalJSON(data []byte) error {
	if !isJSONObject(data) {
		return errors.New("message must be a JSON object")
	}
	type rawMessage struct {
		Version   *string          `json:"version"`
		MessageID *string          `json:"message_id"`
		Type      *string          `json:"type"`
		Sender    *string          `json:"sender"`
		Receiver  *string          `json:"receiver"`
		RunID     *string          `json:"run_id"`
		TaskID    *string          `json:"task_id"`
		SubtaskID *string          `json:"subtask_id"`
		Timestamp *UTCTime         `json:"timestamp"`
		Payload   *json.RawMessage `json:"payload"`
	}
	var raw rawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.Version == nil {
		return errors.New("missing required field: version")
	}
	if raw.MessageID == nil {
		return errors.New("missing required field: message_id")
	}
	if raw.Type == nil {
		return errors.New("missing required field: type")
	}
	if raw.Sender == nil {
		return errors.New("missing required field: sender")
	}
	if raw.Receiver == nil {
		return errors.New("missing required field: receiver")
	}
	if raw.Timestamp == nil {
		return errors.New("missing required field: timestamp")
	}
	if raw.Payload == nil {
		return errors.New("missing required field: payload")
	}
	candidate := Message{
		Version:   *raw.Version,
		MessageID: *raw.MessageID,
		Type:      *raw.Type,
		Sender:    *raw.Sender,
		Receiver:  *raw.Receiver,
		RunID:     raw.RunID,
		TaskID:    raw.TaskID,
		SubtaskID: raw.SubtaskID,
		Timestamp: *raw.Timestamp,
		Payload:   *raw.Payload,
	}
	if err := candidate.Validate(); err != nil {
		return err
	}
	*m = candidate
	return nil
}

func marshalPayloadObject(payload any) (json.RawMessage, error) {
	if payload == nil {
		return json.RawMessage(`{}`), nil
	}
	if raw, ok := payload.(json.RawMessage); ok {
		if len(bytes.TrimSpace(raw)) == 0 {
			return json.RawMessage(`{}`), nil
		}
		if !isJSONObject(raw) {
			return nil, errors.New("payload must be a JSON object")
		}
		return raw, nil
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}
	if !isJSONObject(data) {
		return nil, errors.New("payload must serialize to a JSON object")
	}
	return json.RawMessage(data), nil
}

func isJSONObject(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return false
	}
	return json.Valid(trimmed)
}

// RegisterPayload is the payload of a REGISTER message.
type RegisterPayload struct {
	NodeID       string `json:"node_id"`
	Role         string `json:"role"`
	Name         string `json:"name"`
	AgentVersion string `json:"agent_version"`
}

// Validate enforces the Coordinator's registration contract.
func (r RegisterPayload) Validate() error {
	if r.NodeID == "" {
		return errors.New("Invalid REGISTER field node_id: String should have at least 1 character")
	}
	if r.Role != "AGENT" {
		return errors.New("Invalid REGISTER field role: Input should be 'AGENT'")
	}
	if r.Name == "" {
		return errors.New("Invalid REGISTER field name: String should have at least 1 character")
	}
	if r.AgentVersion == "" {
		return errors.New("Invalid REGISTER field agent_version: String should have at least 1 character")
	}
	return nil
}

// RegisterAckPayload is the payload of a REGISTER_ACK message.
type RegisterAckPayload struct {
	Accepted      bool    `json:"accepted"`
	CoordinatorID string  `json:"coordinator_id"`
	Reason        *string `json:"reason"`
}

// ErrorPayload is the payload of a protocol ERROR message.
type ErrorPayload struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
