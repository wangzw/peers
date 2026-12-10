package peers_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// exampleBroker starts the fake Broker an example runs against and returns it
// with a function that stops it and removes its socket directory.
func exampleBroker(h peerstest.Handlers) (*peerstest.Server, func(), error) {
	for _, base := range []string{"", "/tmp"} {
		//tmp:allow the short fallback when TMPDIR's socket path is too long
		dir, err := os.MkdirTemp(base, "peers-example-")
		if err != nil {
			continue
		}
		path := filepath.Join(dir, "broker.sock")
		if len(path) > peerstest.MaxSocketPath {
			_ = os.RemoveAll(dir)
			continue
		}
		srv, err := peerstest.Listen(path, h)
		if err != nil {
			_ = os.RemoveAll(dir)
			continue
		}
		return srv, func() {
			srv.Stop()
			_ = os.RemoveAll(dir)
		}, nil
	}
	return nil, nil, errors.New("no temporary directory fits a Unix socket path")
}

// exampleClient builds a Client that reaches the fake Broker.
func exampleClient(srv *peerstest.Server) *peers.Client {
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: srv.Path(), Kind: localclient.KindUser},
	})
	return peers.NewClient(peers.ClientOptions{Program: "example", Connector: conn})
}

// exampleRegister registers the agent and completes its registration.
func exampleRegister(srv *peerstest.Server, client *peers.Client, o peers.AgentOptions, h peers.Handler) (*peers.Agent, *peerstest.AgentConn, error) {
	a, err := client.Register(o, h)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := srv.NextAgent(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := conn.Complete("agent-1", o.Name+"@hostB", true); err != nil {
		return nil, nil, err
	}
	if err := a.WaitRegistered(ctx); err != nil {
		return nil, nil, err
	}
	return a, conn, nil
}

func exampleStatus(s peers.Status) string {
	switch s {
	case peers.StatusIdle:
		return "idle"
	case peers.StatusBusy:
		return "busy"
	case peers.StatusWaiting:
		return "waiting"
	case peers.StatusShell:
		return "shell"
	case peers.StatusUnknown:
		return "unknown"
	default:
		return "unset"
	}
}

// Example registers an agent, receives one message with an outcome, and sends
// one.
func Example() {
	srv, stop, err := exampleBroker(peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	if err != nil {
		panic(err)
	}
	defer stop()
	client := exampleClient(srv)
	defer func() { _ = client.Close() }()

	agent, conn, err := exampleRegister(srv, client,
		peers.AgentOptions{Name: "bot", StableID: "example-1"},
		peers.HandlerFunc(func(_ context.Context, m peers.Message) peers.Outcome {
			fmt.Printf("received from %s: %s\n", m.From, m.Text)
			return peers.Accepted
		}))
	if err != nil {
		panic(err)
	}
	defer agent.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  1,
		MessageId:   "4d1f0e1a-2f0e-4d4f-8a6b-1b2c3d4e5f60",
		Sender:      "alice@hostA#abcd",
		Text:        "hi",
		TimeLimitMs: 5000,
	}); err != nil {
		panic(err)
	}
	// Wait for the report so the handler's line comes first.
	if _, err := conn.Recv(ctx); err != nil {
		panic(err)
	}

	if err := agent.Send(ctx, "worker@hostB", "hello"); err != nil {
		panic(err)
	}
	fmt.Println("sent hello")

	// Output:
	// received from alice@hostA#abcd: hi
	// sent hello
}

// ExampleAgent_SendTopic sends one message to every member of a topic.
func ExampleAgent_SendTopic() {
	srv, stop, err := exampleBroker(peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{Agents: []*localpb.AgentEntry{
				{Address: "alice@hostA", UniqueAddress: "alice[1]@aa"},
				{Address: "bob@hostB", UniqueAddress: "bob[2]@bb"},
			}}, nil
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	if err != nil {
		panic(err)
	}
	defer stop()
	client := exampleClient(srv)
	defer func() { _ = client.Close() }()

	agent, _, err := exampleRegister(srv, client,
		peers.AgentOptions{Name: "bot", StableID: "example-1"},
		peers.HandlerFunc(func(context.Context, peers.Message) peers.Outcome { return peers.Accepted }))
	if err != nil {
		panic(err)
	}
	defer agent.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results, err := agent.SendTopic(ctx, "t1", "hello")
	if err != nil {
		panic(err)
	}
	for _, r := range results {
		fmt.Printf("%s: %v\n", r.To, r.Err)
	}

	// Output:
	// alice[1]@aa: <nil>
	// bob[2]@bb: <nil>
}

// ExampleAgent_ListAgents lists the agents visible in a topic.
func ExampleAgent_ListAgents() {
	srv, stop, err := exampleBroker(peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{
				SelfAddress:       "bot@hostB",
				SelfUniqueAddress: "bot[1]@ff",
				Agents: []*localpb.AgentEntry{{
					Address:       "alice@hostA",
					UniqueAddress: "alice[1]@aa",
					SharedTopics:  []string{"t1"},
					Status:        localpb.AgentStatus_AGENT_STATUS_IDLE,
				}},
			}, nil
		},
	})
	if err != nil {
		panic(err)
	}
	defer stop()
	client := exampleClient(srv)
	defer func() { _ = client.Close() }()

	agent, _, err := exampleRegister(srv, client,
		peers.AgentOptions{Name: "bot", StableID: "example-1"},
		peers.HandlerFunc(func(context.Context, peers.Message) peers.Outcome { return peers.Accepted }))
	if err != nil {
		panic(err)
	}
	defer agent.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	list, err := agent.ListAgents(ctx, peers.AgentFilter{Topic: "t1"})
	if err != nil {
		panic(err)
	}
	fmt.Printf("self: %s\n", list.Self)
	for _, info := range list.Agents {
		fmt.Printf("%s (%s) topics=%v\n", info.Address, exampleStatus(info.Status), info.SharedTopics)
	}

	// Output:
	// self: bot@hostB
	// alice@hostA (idle) topics=[t1]
}

// memoryStore is a minimal Store an example supplies itself.
type memoryStore struct {
	topics  []peers.Topic
	records []peers.Record
}

func (s *memoryStore) LoadTopics(context.Context) ([]peers.Topic, error) { return s.topics, nil }

func (s *memoryStore) SaveTopics(_ context.Context, topics []peers.Topic) error {
	s.topics = topics
	return nil
}

func (s *memoryStore) AppendRecord(_ context.Context, r peers.Record) error {
	s.records = append(s.records, r)
	return nil
}

var _ peers.Store = (*memoryStore)(nil)

// ExampleStore supplies a Store so the agent saves its membership and records
// the messages it sends.
func ExampleStore() {
	srv, stop, err := exampleBroker(peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	if err != nil {
		panic(err)
	}
	defer stop()
	client := exampleClient(srv)
	defer func() { _ = client.Close() }()

	store := &memoryStore{}
	agent, _, err := exampleRegister(srv, client,
		peers.AgentOptions{Name: "bot", StableID: "example-1", Store: store},
		peers.HandlerFunc(func(context.Context, peers.Message) peers.Outcome { return peers.Accepted }))
	if err != nil {
		panic(err)
	}
	defer agent.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := agent.Join(ctx, peers.Topic{Name: "t1"}); err != nil {
		panic(err)
	}
	if err := agent.Send(ctx, "worker@hostB", "hello"); err != nil {
		panic(err)
	}
	fmt.Printf("saved topics: %d\n", len(store.topics))
	fmt.Printf("records: %d, last result %s\n", len(store.records), store.records[len(store.records)-1].Result)

	// Output:
	// saved topics: 1
	// records: 1, last result sent
}

// Example_serve registers an agent, joins a topic and serves messages until
// the program receives SIGINT or SIGTERM.
func Example_serve() {
	client := peers.NewClient(peers.ClientOptions{Program: "mybot"})
	defer func() { _ = client.Close() }()

	agent, err := client.Register(peers.AgentOptions{
		Name:     "bot",
		StableID: "mybot-1",
	}, peers.HandlerFunc(func(_ context.Context, m peers.Message) peers.Outcome {
		fmt.Printf("received from %s: %s\n", m.From, m.Text)
		return peers.Accepted
	}))
	if err != nil {
		log.Printf("register: %v", err)
		return
	}
	defer agent.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := agent.WaitRegistered(ctx); err != nil {
		log.Printf("wait for registration: %v; %v", err, agent.State().Err)
		return
	}
	if _, err := agent.Join(ctx, peers.Topic{Name: "ops"}); err != nil {
		log.Printf("join: %v", err)
		return
	}

	sendCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := agent.Send(sendCtx, "alice@workstation", "hello from mybot"); err != nil {
		log.Printf("send: %v", err)
	}

	<-ctx.Done()
}
