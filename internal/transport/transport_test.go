package transport

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/protocol"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

func mustMsg(t *testing.T, sender, receiver string, kind contracts.MessageType, taskID *string, payload any) contracts.Message {
	t.Helper()
	msg, err := contracts.NewMessage(kind, sender, receiver, payload)
	if err != nil {
		t.Fatalf("NewMessage failed: %v", err)
	}
	msg.TaskID = taskID
	return msg
}

func registerMsg(t *testing.T, nodeID string) contracts.Message {
	return mustMsg(t, nodeID, "coordinator", contracts.MessageRegister, nil, contracts.RegisterPayload{
		NodeID:       nodeID,
		Role:         "AGENT",
		Name:         nodeID,
		AgentVersion: "1.0",
	})
}

func startTestServer(t *testing.T) (*TCPServer, string, int) {
	t.Helper()
	srv := NewTCPServer("127.0.0.1", 0, WithServerIOTimeout(2*time.Second))
	srv.RegisterHandler(contracts.MessageRegister, func(_ context.Context, req contracts.Message) error {
		ack := mustMsg(t, "coordinator", req.Sender, contracts.MessageRegisterAck, nil, contracts.RegisterAckPayload{
			Accepted:      true,
			CoordinatorID: "coordinator",
			Reason:        nil,
		})
		return srv.Send(ack)
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("server.Start failed: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	addr := srv.TCPAddr()
	return srv, addr.IP.String(), addr.Port
}

func connectTestClient(t *testing.T, host string, port int, nodeID string) (*TCPClient, chan contracts.Message) {
	t.Helper()
	cli := NewTCPClient(host, port, nodeID, WithClientIOTimeout(2*time.Second), WithConnectTimeout(2*time.Second))
	inbox := make(chan contracts.Message, 32)
	for _, kind := range []contracts.MessageType{contracts.MessageRegisterAck, contracts.MessageTaskAssign, contracts.MessageError} {
		cli.RegisterHandler(kind, func(_ context.Context, msg contracts.Message) error {
			inbox <- msg
			return nil
		})
	}
	if err := cli.Start(context.Background()); err != nil {
		t.Fatalf("client.Start failed: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	if err := cli.Send(registerMsg(t, nodeID)); err != nil {
		t.Fatalf("client.Send register failed: %v", err)
	}
	return cli, inbox
}

func waitMsg(t *testing.T, ch <-chan contracts.Message) contracts.Message {
	t.Helper()
	select {
	case msg := <-ch:
		return msg
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for message")
		return contracts.Message{}
	}
}

func TestRoutesConcurrentSendsAndDispatchesBidirectionally(t *testing.T) {
	srv, host, port := startTestServer(t)
	cliA, inboxA := connectTestClient(t, host, port, "agent-a")
	cliB, inboxB := connectTestClient(t, host, port, "agent-b")
	if waitMsg(t, inboxA).Type != string(contracts.MessageRegisterAck) {
		t.Fatal("expected REGISTER_ACK for agent-a")
	}
	if waitMsg(t, inboxB).Type != string(contracts.MessageRegisterAck) {
		t.Fatal("expected REGISTER_ACK for agent-b")
	}

	results := make(chan contracts.Message, 16)
	srv.RegisterHandler(contracts.MessageTaskResult, func(_ context.Context, msg contracts.Message) error {
		results <- msg
		return nil
	})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("a-%d", i)
			_ = srv.Send(mustMsg(t, "coordinator", "agent-a", contracts.MessageTaskAssign, &id, map[string]any{"i": i}))
		}()
	}
	bID := "b"
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = srv.Send(mustMsg(t, "coordinator", "agent-b", contracts.MessageTaskAssign, &bID, map[string]any{}))
	}()
	wg.Wait()

	gotA := make(map[string]bool)
	for i := 0; i < 8; i++ {
		m := waitMsg(t, inboxA)
		gotA[contracts.DerefStr(m.TaskID)] = true
	}
	if len(gotA) != 8 {
		t.Fatalf("expected 8 distinct tasks for agent-a, got %d", len(gotA))
	}
	if contracts.DerefStr(waitMsg(t, inboxB).TaskID) != "b" {
		t.Fatal("expected task b for agent-b")
	}

	a0 := "a-0"
	if err := cliA.Send(mustMsg(t, "agent-a", "coordinator", contracts.MessageTaskResult, &a0, map[string]any{})); err != nil {
		t.Fatalf("cliA send: %v", err)
	}
	if err := cliB.Send(mustMsg(t, "agent-b", "coordinator", contracts.MessageTaskResult, &bID, map[string]any{})); err != nil {
		t.Fatalf("cliB send: %v", err)
	}
	res1 := waitMsg(t, results)
	res2 := waitMsg(t, results)
	senders := map[string]bool{res1.Sender: true, res2.Sender: true}
	if !senders["agent-a"] || !senders["agent-b"] {
		t.Fatalf("expected results from agent-a and agent-b, got %v", senders)
	}
}

func TestBlockedHandlerPreservesPerConnectionOrderWithoutBlockingPeers(t *testing.T) {
	srv, host, port := startTestServer(t)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	handled := make(chan string, 4)

	srv.RegisterHandler(contracts.MessageTaskResult, func(_ context.Context, msg contracts.Message) error {
		id := contracts.DerefStr(msg.TaskID)
		if id == "a-1" {
			close(firstStarted)
			<-releaseFirst
		}
		handled <- id
		return nil
	})

	cliA, inboxA := connectTestClient(t, host, port, "agent-a")
	cliB, inboxB := connectTestClient(t, host, port, "agent-b")
	waitMsg(t, inboxA)
	waitMsg(t, inboxB)

	a1, a2, b1 := "a-1", "a-2", "b-1"
	_ = cliA.Send(mustMsg(t, "agent-a", "coordinator", contracts.MessageTaskResult, &a1, map[string]any{}))
	<-firstStarted
	_ = cliA.Send(mustMsg(t, "agent-a", "coordinator", contracts.MessageTaskResult, &a2, map[string]any{}))
	_ = cliB.Send(mustMsg(t, "agent-b", "coordinator", contracts.MessageTaskResult, &b1, map[string]any{}))

	if got := <-handled; got != "b-1" {
		t.Fatalf("expected b-1 to pass while a-1 is blocked, got %s", got)
	}
	close(releaseFirst)
	if got := <-handled; got != "a-1" {
		t.Fatalf("expected a-1 next, got %s", got)
	}
	if got := <-handled; got != "a-2" {
		t.Fatalf("expected a-2 last, got %s", got)
	}
}

func TestDuplicateNodeCannotTakeOverOriginalRoute(t *testing.T) {
	srv, host, port := startTestServer(t)
	_, origInbox := connectTestClient(t, host, port, "agent")
	waitMsg(t, origInbox)

	_, dupInbox := connectTestClient(t, host, port, "agent")
	errMsg := waitMsg(t, dupInbox)
	if errMsg.Type != string(contracts.MessageError) {
		t.Fatalf("expected ERROR, got %s", errMsg.Type)
	}
	var ep contracts.ErrorPayload
	_ = errMsg.DecodePayload(&ep)
	if ep.Code != "DUPLICATE_NODE_ID" {
		t.Fatalf("expected DUPLICATE_NODE_ID, got %s", ep.Code)
	}

	task := mustMsg(t, "coordinator", "agent", contracts.MessageTaskAssign, nil, map[string]any{"x": 1})
	if err := srv.Send(task); err != nil {
		t.Fatalf("srv.Send failed: %v", err)
	}
	if got := waitMsg(t, origInbox); got.MessageID != task.MessageID {
		t.Fatalf("original route did not receive task")
	}
}

func TestProtocolErrorsScopedToConnectionAndHandlerFailureKeepsOpen(t *testing.T) {
	srv, host, port := startTestServer(t)
	_, otherInbox := connectTestClient(t, host, port, "other-agent")
	waitMsg(t, otherInbox)

	rawConn, err := net.DialTimeout("tcp", net.JoinHostPort(host, fmt.Sprintf("%d", port)), 2*time.Second)
	if err != nil {
		t.Fatalf("dial raw: %v", err)
	}
	defer rawConn.Close()

	regFrame, _ := protocol.EncodeMessage(registerMsg(t, "raw-agent"))
	_, _ = rawConn.Write(regFrame)
	ack, err := protocol.ReadMessage(rawConn)
	if err != nil || ack.Type != string(contracts.MessageRegisterAck) {
		t.Fatalf("raw register ack failed: %v %+v", err, ack)
	}

	// Send invalid JSON frame + unknown type + spoofed sender + invalid register node_id.
	var badHdr [4]byte
	binary.BigEndian.PutUint32(badHdr[:], 1)
	_, _ = rawConn.Write(append(badHdr[:], '{'))

	taskID := "task-1"
	unknownType := mustMsg(t, "raw-agent", "coordinator", contracts.MessageHeartbeat, &taskID, map[string]any{})
	unknownType.Type = "UNKNOWN"
	f1, _ := protocol.EncodeMessage(unknownType)
	spoofed := mustMsg(t, "other-agent", "coordinator", contracts.MessageTaskResult, nil, map[string]any{})
	f2, _ := protocol.EncodeMessage(spoofed)
	badReg := mustMsg(t, "raw-agent", "coordinator", contracts.MessageRegister, nil, map[string]any{"node_id": "other-agent"})
	f3, _ := protocol.EncodeMessage(badReg)
	_, _ = rawConn.Write(append(append(f1, f2...), f3...))

	for _, wantCode := range []string{"INVALID_MESSAGE", "UNKNOWN_MESSAGE_TYPE", "WRONG_SENDER", "INVALID_NODE_ID"} {
		resp, err := protocol.ReadMessage(rawConn)
		if err != nil {
			t.Fatalf("read error response for %s: %v", wantCode, err)
		}
		var ep contracts.ErrorPayload
		_ = resp.DecodePayload(&ep)
		if ep.Code != wantCode {
			t.Fatalf("got code %q, want %q", ep.Code, wantCode)
		}
		if wantCode == "UNKNOWN_MESSAGE_TYPE" && contracts.DerefStr(resp.TaskID) != "task-1" {
			t.Fatalf("expected task_id propagated on UNKNOWN_MESSAGE_TYPE")
		}
	}

	// Oversized frame triggers INVALID_FRAME and closes connection.
	binary.BigEndian.PutUint32(badHdr[:], protocol.MaxPayloadSize+1)
	_, _ = rawConn.Write(badHdr[:])
	resp, err := protocol.ReadMessage(rawConn)
	if err != nil {
		t.Fatalf("read INVALID_FRAME response: %v", err)
	}
	var ep contracts.ErrorPayload
	_ = resp.DecodePayload(&ep)
	if ep.Code != "INVALID_FRAME" {
		t.Fatalf("expected INVALID_FRAME, got %s", ep.Code)
	}
	if _, err := protocol.ReadMessage(rawConn); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after INVALID_FRAME, got %v", err)
	}

	// Handler failure reports HANDLER_FAILED and keeps connection open.
	srv.RegisterHandler(contracts.MessageHeartbeat, func(_ context.Context, _ contracts.Message) error {
		return errors.New("boom")
	})
	cli, cliInbox := connectTestClient(t, host, port, "healthy-agent")
	waitMsg(t, cliInbox)
	_ = cli.Send(mustMsg(t, "healthy-agent", "coordinator", contracts.MessageHeartbeat, nil, map[string]any{}))
	errResp := waitMsg(t, cliInbox)
	_ = errResp.DecodePayload(&ep)
	if ep.Code != "HANDLER_FAILED" {
		t.Fatalf("expected HANDLER_FAILED, got %s", ep.Code)
	}
	followUp := mustMsg(t, "coordinator", "healthy-agent", contracts.MessageTaskAssign, nil, map[string]any{})
	if err := srv.Send(followUp); err != nil {
		t.Fatalf("send after handler failure: %v", err)
	}
	if got := waitMsg(t, cliInbox); got.MessageID != followUp.MessageID {
		t.Fatal("expected followUp message on kept-open connection")
	}

	// Other peer unaffected.
	otherTask := mustMsg(t, "coordinator", "other-agent", contracts.MessageTaskAssign, nil, map[string]any{})
	if err := srv.Send(otherTask); err != nil {
		t.Fatalf("send to other-agent: %v", err)
	}
	if got := waitMsg(t, otherInbox); got.MessageID != otherTask.MessageID {
		t.Fatal("other-agent did not receive task")
	}
}

func TestServerAndClientCanCloseFromInsideHandlerAndRestart(t *testing.T) {
	srv, host, port := startTestServer(t)
	cli, inbox := connectTestClient(t, host, port, "agent")
	waitMsg(t, inbox)

	clientClosed := make(chan struct{})
	cli.RegisterHandler(contracts.MessageTaskAssign, func(_ context.Context, _ contracts.Message) error {
		_ = cli.Close()
		close(clientClosed)
		return nil
	})
	_ = srv.Send(mustMsg(t, "coordinator", "agent", contracts.MessageTaskAssign, nil, map[string]any{}))
	select {
	case <-clientClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("client close from handler timed out (deadlock)")
	}
	if cli.Connected() {
		t.Fatal("expected client to be disconnected")
	}

	// Reconnect and test closing server from inside server handler.
	deadline := time.Now().Add(2 * time.Second)
	for len(srv.ConnectedNodeIDs()) > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if err := cli.Start(context.Background()); err != nil {
		t.Fatalf("client restart: %v", err)
	}
	_ = cli.Send(registerMsg(t, "agent"))
	waitMsg(t, inbox)

	serverClosed := make(chan struct{})
	srv.RegisterHandler(contracts.MessageHeartbeat, func(_ context.Context, _ contracts.Message) error {
		_ = srv.Close()
		close(serverClosed)
		return nil
	})
	_ = cli.Send(mustMsg(t, "agent", "coordinator", contracts.MessageHeartbeat, nil, map[string]any{}))
	select {
	case <-serverClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("server close from handler timed out (deadlock)")
	}
	if srv.Addr() != "" || len(srv.ConnectedNodeIDs()) != 0 {
		t.Fatalf("expected server stopped cleanly")
	}

	// Restart server on ephemeral port.
	if err := srv.Start(); err != nil {
		t.Fatalf("server restart failed: %v", err)
	}
	newAddr := srv.TCPAddr()
	_, restartedInbox := connectTestClient(t, newAddr.IP.String(), newAddr.Port, "agent")
	if waitMsg(t, restartedInbox).Type != string(contracts.MessageRegisterAck) {
		t.Fatal("expected REGISTER_ACK after server restart")
	}
}
