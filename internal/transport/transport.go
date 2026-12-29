package transport

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// MessageHandler processes one validated inbound message.
type MessageHandler func(ctx context.Context, msg contracts.Message) error

// MessageGuard runs synchronous inbound validation before invoking a handler.
type MessageGuard func(msg contracts.Message) error

// DisconnectCallback is invoked when a bound peer connection closes.
type DisconnectCallback func(nodeID string, connID uuid.UUID)

// ErrConnection is the base error for TCP transport connectivity and delivery failures.
var ErrConnection = errors.New("transport connection error")

// ConnectionError wraps an underlying connectivity or I/O error.
type ConnectionError struct {
	Msg string
	Err error
}

func (e *ConnectionError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Msg, e.Err)
	}
	return e.Msg
}

func (e *ConnectionError) Unwrap() error {
	return e.Err
}

func (e *ConnectionError) Is(target error) bool {
	return target == ErrConnection
}

// MessageRejected signals that an inbound message should be rejected with a protocol ERROR reply.
type MessageRejected struct {
	Code   string
	Detail string
}

func (e *MessageRejected) Error() string {
	return e.Detail
}

// Reject constructs a MessageRejected error.
func Reject(code, detail string) *MessageRejected {
	return &MessageRejected{Code: code, Detail: detail}
}

// Transport is the shared contract for Coordinator and Agent TCP transports.
type Transport interface {
	Send(msg contracts.Message) error
	RegisterHandler(msgType contracts.MessageType, handler MessageHandler)
	Close() error
}

// ConnectionAwareTransport is the Coordinator-side transport interface used by NodeRegistry.
type ConnectionAwareTransport interface {
	Transport
	NodeID() string
	GetConnectionID(nodeID string) (uuid.UUID, bool)
	SetMessageGuard(guard MessageGuard)
	OnDisconnect(cb DisconnectCallback)
	Disconnect(nodeID string) bool
}
