package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/protocol"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

type peerValidator func(conn *Conn, msg contracts.Message, msgType contracts.MessageType) error

type baseTransport struct {
	nodeID    string
	ioTimeout time.Duration
	logger    *slog.Logger

	handlerMu sync.RWMutex
	handlers  map[contracts.MessageType]MessageHandler
}

func newBaseTransport(nodeID string, ioTimeout time.Duration, logger *slog.Logger) baseTransport {
	if ioTimeout <= 0 {
		ioTimeout = 10 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return baseTransport{
		nodeID:    nodeID,
		ioTimeout: ioTimeout,
		logger:    logger,
		handlers:  make(map[contracts.MessageType]MessageHandler),
	}
}

// NodeID returns the local node identifier.
func (b *baseTransport) NodeID() string {
	return b.nodeID
}

// RegisterHandler installs or replaces the handler for a documented protocol message type.
func (b *baseTransport) RegisterHandler(msgType contracts.MessageType, handler MessageHandler) {
	if !msgType.IsValid() {
		panic(fmt.Sprintf("invalid message type %q", msgType))
	}
	b.handlerMu.Lock()
	b.handlers[msgType] = handler
	b.handlerMu.Unlock()
}

func (b *baseTransport) getHandler(msgType contracts.MessageType) MessageHandler {
	b.handlerMu.RLock()
	defer b.handlerMu.RUnlock()
	return b.handlers[msgType]
}

func (b *baseTransport) sendOver(conn *Conn, msg contracts.Message) error {
	if msg.Sender != b.nodeID {
		return fmt.Errorf("message sender %q must match local node ID %q", msg.Sender, b.nodeID)
	}
	if conn == nil {
		return &ConnectionError{Msg: fmt.Sprintf("node %q is not connected", msg.Receiver)}
	}
	frame, err := protocol.EncodeMessage(msg)
	if err != nil {
		return err
	}
	return conn.Send(frame)
}

func (b *baseTransport) receiveLoop(ctx context.Context, conn *Conn, validatePeer peerValidator, onExit func()) {
	defer func() {
		_ = conn.Close()
		if onExit != nil {
			onExit()
		}
		conn.markDone()
	}()

	for conn.IsOpen() {
		msg, err := conn.ReadMessage()
		if err != nil {
			if errors.Is(err, io.EOF) || !conn.IsOpen() {
				return
			}
			if errors.Is(err, protocol.ErrFrame) {
				_ = b.sendError(conn, "INVALID_FRAME", "Invalid or incomplete TCP frame", nil)
				return
			}
			if errors.Is(err, protocol.ErrCodec) {
				_ = b.sendError(conn, "INVALID_MESSAGE", "Invalid UTF-8 JSON or Message envelope", nil)
				if conn.PeerID() == "" {
					return
				}
				continue
			}
			b.logger.Debug("tcp connection ended", "node_id", b.nodeID, "peer_id", conn.PeerID(), "error", err)
			return
		}

		if err := b.dispatch(ctx, conn, msg, validatePeer); err != nil {
			var rejected *MessageRejected
			if errors.As(err, &rejected) {
				_ = b.sendError(conn, rejected.Code, rejected.Detail, &msg)
				if conn.PeerID() == "" {
					return
				}
				continue
			}
			return
		}
	}
}

func (b *baseTransport) dispatch(ctx context.Context, conn *Conn, msg contracts.Message, validatePeer peerValidator) error {
	if msg.Version != protocol.ProtocolVersion {
		return Reject("UNSUPPORTED_VERSION", "Unsupported protocol version")
	}
	if msg.Receiver != b.nodeID {
		return Reject("WRONG_RECEIVER", "Message receiver does not match the local node ID")
	}
	msgType, err := contracts.ParseMessageType(msg.Type)
	if err != nil {
		return Reject("UNKNOWN_MESSAGE_TYPE", "Unknown message type")
	}

	if msgType == contracts.MessageRegister {
		var reg struct {
			NodeID string `json:"node_id"`
		}
		_ = json.Unmarshal(msg.Payload, &reg)
		if msg.Sender == "" || reg.NodeID != msg.Sender {
			return Reject("INVALID_NODE_ID", "REGISTER node_id must match the sender")
		}
	}

	if err := validatePeer(conn, msg, msgType); err != nil {
		return err
	}

	handler := b.getHandler(msgType)
	if handler == nil {
		if msgType == contracts.MessageError {
			b.logger.Warn("received ERROR message without registered handler", "node_id", b.nodeID, "sender", msg.Sender)
			return nil
		}
		return Reject("NO_HANDLER", "No handler registered for this message type")
	}

	if err := invokeHandler(ctx, handler, msg); err != nil {
		var rejected *MessageRejected
		if errors.As(err, &rejected) {
			return rejected
		}
		b.logger.Error("message handler failed", "node_id", b.nodeID, "type", msgType, "error", err)
		return Reject("HANDLER_FAILED", "Message handler failed")
	}
	return nil
}

func invokeHandler(ctx context.Context, handler MessageHandler, msg contracts.Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	return handler(ctx, msg)
}

func (b *baseTransport) sendError(conn *Conn, code, detail string, request *contracts.Message) error {
	if request != nil && request.Type == string(contracts.MessageError) {
		return nil
	}
	peerID := conn.PeerID()
	if peerID == "" && request != nil {
		peerID = request.Sender
	}
	if peerID == "" {
		return nil
	}

	msg, err := contracts.NewMessage(contracts.MessageError, b.nodeID, peerID, contracts.ErrorPayload{
		Code:    code,
		Message: detail,
	})
	if err != nil {
		return err
	}
	if request != nil {
		msg.RunID = request.RunID
		msg.TaskID = request.TaskID
	}
	frame, err := protocol.EncodeMessage(msg)
	if err != nil {
		return err
	}
	return conn.Send(frame)
}
