package registry

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/transport"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

const (
	testCoordinator = "coordinator-test"
	testAgent       = "agent-analyst"
	testTask        = "REPOSITORY_ANALYSIS"
)

func agentMsg(t *testing.T, kind contracts.MessageType, payload any) contracts.Message {
	t.Helper()
	msg, err := contracts.NewMessage(kind, testAgent, testCoordinator, payload)
	if err != nil {
		t.Fatalf("NewMessage failed: %v", err)
	}
	return msg
}

func setupRegistryTest(t *testing.T) (*transport.TCPServer, *NodeRegistry, *transport.TCPClient, chan contracts.Message, chan contracts.Message) {
	t.Helper()
	srv := transport.NewTCPServer("127.0.0.1", 0, transport.WithServerNodeID(testCoordinator), transport.WithServerIOTimeout(2*time.Second))
	reg := NewNodeRegistry(srv)
	processed := make(chan contracts.Message, 16)
	srv.RegisterHandler(contracts.MessageHeartbeat, func(_ context.Context, msg contracts.Message) error {
		processed <- msg
		return nil
	})
	srv.RegisterHandler(contracts.MessageTaskResult, func(_ context.Context, msg contracts.Message) error {
		processed <- msg
		return nil
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	addr := srv.TCPAddr()
	cli := transport.NewTCPClient(addr.IP.String(), addr.Port, testAgent, transport.WithPeerID(testCoordinator), transport.WithClientIOTimeout(2*time.Second))
	inbox := make(chan contracts.Message, 16)
	cli.RegisterHandler(contracts.MessageRegisterAck, func(_ context.Context, msg contracts.Message) error {
		inbox <- msg
		return nil
	})
	cli.RegisterHandler(contracts.MessageError, func(_ context.Context, msg contracts.Message) error {
		inbox <- msg
		return nil
	})
	if err := cli.Start(context.Background()); err != nil {
		t.Fatalf("client.Start: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return srv, reg, cli, inbox, processed
}

func recv(t *testing.T, ch <-chan contracts.Message) contracts.Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for message")
		return contracts.Message{}
	}
}

func TestRegistersFindsAgentsDeepCopiesAndHandlesReconnect(t *testing.T) {
	srv, reg, cli, inbox, processed := setupRegistryTest(t)

	if len(reg.ListNodes(false)) != 0 {
		t.Fatal("expected empty registry initially")
	}

	changed := reg.Changed()
	_ = cli.Send(agentMsg(t, contracts.MessageRegister, contracts.RegisterPayload{
		NodeID:       testAgent,
		Role:         "AGENT",
		Name:         "Repository Analyst",
		AgentVersion: "1.0",
	}))
	ackMsg := recv(t, inbox)
	var ack contracts.RegisterAckPayload
	_ = ackMsg.DecodePayload(&ack)
	if !ack.Accepted || ack.CoordinatorID != testCoordinator || ack.Reason != nil {
		t.Fatalf("unexpected REGISTER_ACK: %+v", ack)
	}
	select {
	case <-changed:
	case <-time.After(2 * time.Second):
		t.Fatal("expected Changed() signal on register")
	}

	node, ok := reg.GetNode(testAgent)
	if !ok || node.Status != StatusRegistered {
		t.Fatalf("expected REGISTERED node, got ok=%v node=%+v", ok, node)
	}
	if len(reg.FindAgents(testTask)) != 0 {
		t.Fatal("expected no READY agents before CAPABILITY_REPORT")
	}

	// Report capability.
	_ = cli.Send(agentMsg(t, contracts.MessageCapabilityReport, contracts.Capability{
		AgentID:        testAgent,
		Name:           "Repository Analyst",
		Description:    "Analyzes repositories",
		SupportedTasks: []string{testTask},
	}))
	_ = cli.Send(agentMsg(t, contracts.MessageHeartbeat, map[string]any{}))
	if recv(t, processed).Type != string(contracts.MessageHeartbeat) {
		t.Fatal("expected HEARTBEAT processed")
	}

	matches := reg.FindAgents(testTask)
	if len(matches) != 1 || matches[0].Status != StatusReady {
		t.Fatalf("expected 1 READY agent, got %+v", matches)
	}
	// Mutating returned capability must not corrupt registry state.
	matches[0].Capability.SupportedTasks[0] = "MUTATED"
	if reg.FindAgents(testTask)[0].Capability.SupportedTasks[0] != testTask {
		t.Fatal("registry capability was mutated externally")
	}

	// Disconnect makes node OFFLINE and notifies Changed().
	discCh := reg.Changed()
	_ = cli.Close()
	select {
	case <-discCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected Changed() signal on disconnect")
	}
	offlineNode, _ := reg.GetNode(testAgent)
	if offlineNode.Status != StatusOffline || len(reg.ListNodes(true)) != 0 || len(reg.FindAgents(testTask)) != 0 {
		t.Fatalf("expected OFFLINE after disconnect, got %+v", offlineNode)
	}

	// Reconnect requires fresh capability report.
	if err := cli.Start(context.Background()); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	_ = cli.Send(agentMsg(t, contracts.MessageRegister, contracts.RegisterPayload{
		NodeID:       testAgent,
		Role:         "AGENT",
		Name:         "Repository Analyst",
		AgentVersion: "1.0",
	}))
	recv(t, inbox)
	// Wait briefly for server to finish committing registration after sending ack.
	time.Sleep(20 * time.Millisecond)
	reconn, _ := reg.GetNode(testAgent)
	if reconn.ConnectionID == node.ConnectionID || reconn.Status != StatusRegistered || reconn.Capability != nil {
		t.Fatalf("expected fresh REGISTERED state on reconnect, got %+v", reconn)
	}
	_ = srv
}

func TestRejectsInvalidRegistrationAndInvalidCapability(t *testing.T) {
	_, reg, cli, inbox, processed := setupRegistryTest(t)

	_ = cli.Send(agentMsg(t, contracts.MessageRegister, contracts.RegisterPayload{
		NodeID:       testAgent,
		Role:         "COORDINATOR",
		Name:         "Bad",
		AgentVersion: "1.0",
	}))
	ackMsg := recv(t, inbox)
	var ack contracts.RegisterAckPayload
	_ = ackMsg.DecodePayload(&ack)
	if ack.Accepted || ack.Reason == nil || !strings.Contains(*ack.Reason, "role") {
		t.Fatalf("expected rejected ack mentioning role, got %+v", ack)
	}
	if _, ok := reg.GetNode(testAgent); ok {
		t.Fatal("node should not be registered after rejection")
	}

	// Business messages rejected until valid REGISTER.
	_ = cli.Send(agentMsg(t, contracts.MessageTaskResult, map[string]any{}))
	errResp := recv(t, inbox)
	var ep contracts.ErrorPayload
	_ = errResp.DecodePayload(&ep)
	if ep.Code != "REGISTRATION_REQUIRED" {
		t.Fatalf("expected REGISTRATION_REQUIRED, got %s", ep.Code)
	}

	// Now register validly and verify invalid capability is rejected.
	_ = cli.Send(agentMsg(t, contracts.MessageRegister, contracts.RegisterPayload{
		NodeID:       testAgent,
		Role:         "AGENT",
		Name:         "Analyst",
		AgentVersion: "1.0",
	}))
	recv(t, inbox)
	_ = cli.Send(agentMsg(t, contracts.MessageTaskResult, map[string]any{}))
	recv(t, processed)

	_ = cli.Send(agentMsg(t, contracts.MessageCapabilityReport, map[string]any{"agent_id": testAgent}))
	errResp = recv(t, inbox)
	_ = errResp.DecodePayload(&ep)
	if ep.Code != "INVALID_CAPABILITY" {
		t.Fatalf("expected INVALID_CAPABILITY, got %s", ep.Code)
	}
}

func TestHeartbeatMonitorEvictsSilentNode(t *testing.T) {
	_, reg, cli, inbox, _ := setupRegistryTest(t)

	_ = cli.Send(agentMsg(t, contracts.MessageRegister, contracts.RegisterPayload{
		NodeID:       testAgent,
		Role:         "AGENT",
		Name:         "Analyst",
		AgentVersion: "1.0",
	}))
	recv(t, inbox)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go reg.StartHeartbeatMonitor(ctx, 120*time.Millisecond, 30*time.Millisecond)

	select {
	case <-cli.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected silent node to be evicted by heartbeat monitor")
	}

	node, _ := reg.GetNode(testAgent)
	if node.Status != StatusOffline {
		t.Fatalf("expected evicted node to be OFFLINE, got %s", node.Status)
	}
}
