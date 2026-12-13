// Package peers is the Go SDK for programs that take part in peers as agents.
//
// A program builds a Client, which selects this account's Broker, and registers
// one Agent per thing it represents. The Agent keeps the registration open,
// hands each arriving message to the program's Handler, keeps the agent's
// topics, and carries the typed operations: sending to an address or a topic,
// joining and leaving topics, listing agents and topics, and reporting the
// agent's status and name.
//
// The package sits on pkg/peers/localclient for the Broker connection, on
// pkg/peers/localpb for the messages of the local interface, and on
// pkg/peers/envelope for the name rule, so a program outside this module
// imports no package under internal/.
//
// # File transfer
//
// An agent can send and receive files. SendFile offers a regular file to one
// agent and returns once the file policy and the path checks pass, with the
// transfer in TransferHashing; hashing and the offer continue in the
// background. A program that also implements FileHandler learns of each transfer
// through HandleFile and accepts an incoming offer only by calling AcceptFile,
// which returns the receiving directory; DeclineFile refuses one, CancelTransfer
// ends one, and Transfers lists the agent's active and finished transfers. A
// received file is written to the receiving directory under a random name with
// mode 0600; the offered name, path, mode and note are the sender's unverified
// claims. The file policy comes from the Broker, and ClientOptions.NeverSend adds
// paths no agent of the Client sends.
//
// # Contexts and timeouts
//
// Every call takes a context, and the SDK adds no timeout of its own. Give Send
// at least 30 seconds: the Broker's send.request_timeout is 20 seconds by
// default, and a send that ends before the Broker answers is reported delivery
// unknown even though the message may already have been delivered.
//
// # Errors
//
// A Broker refusal comes back as *Error, whose Code names the failure, and
// errors.Is matches it against one sentinel per code, such as ErrNotFound or
// ErrNotVisible. A send that ends without the Broker's answer matches
// ErrDeliveryUnknown and carries the underlying cause, because the message may
// already have reached its recipient. While the Broker cannot be reached the
// agent stays Connecting and carries a *localclient.Unavailable in State.Err;
// Send, SendTopic, Join, JoinIf, Leave, LeaveJoined, ListAgents and ListTopics
// then fail fast with ErrNotRegistered until the agent registers, while Rename
// and SetStatus keep working and take effect at the next registration, Rename
// still refusing a non-compliant name locally.
//
// # Persistence
//
// The SDK writes no file. A program that wants its agent's topics and messages
// to survive a restart supplies a Store: LoadTopics gives the topics to restore
// at the first registration, SaveTopics receives the full membership after each
// change, and AppendRecord receives one record per send and per accepted
// message. A Store implements all three methods, a no-op one included, and must
// not call back into the Agent. The SDK serializes the Store calls of one agent,
// so an implementation need not lock, and a Store failure is logged and changes
// no result, outcome or membership. A nil Store keeps the agent purely in
// memory.
//
// # Identity
//
// The Broker derives an agent's identity from the caller's account and the
// stable identifier string the program states, so the same string on a later run
// is the same agent. Give each program its own stable identifier prefix so that
// two programs never claim each other's agents, and keep the rest of the string
// stable across runs.
//
// The exported interface of this package is unstable: an incompatible change
// may come in a minor release, and such a change is listed in CHANGELOG.md as
// breaking for programs that import pkg/peers. It is never made in a patch
// release.
package peers
