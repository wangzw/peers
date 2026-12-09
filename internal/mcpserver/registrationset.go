package mcpserver

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/broker/localpb"
)

// registrationSet holds the registrations of one MCP server process. A type
// registered at start has one registration for the process; a type registered
// on a tool call has one registration per stable identifier seen in calls.
type registrationSet struct {
	spec     agentTypeSpec
	log      *slog.Logger
	client   *adapter.Client
	topics   *sessionTopicList
	onDemand *onDemandConn
	env      typeEnv
	wait     func(context.Context, time.Duration) error
	// beforeOpen, when set, runs in resolve after the unlocked fast-path check
	// and before the critical section that re-checks and inserts the
	// registration; tests use it to hold one call there while another for the
	// same identity resolves. It is nil in production.
	beforeOpen func()

	mu     sync.Mutex
	single *registrationController
	byID   map[string]*registrationController
	all    []*registrationController
}

func newRegistrationSet(spec agentTypeSpec, log *slog.Logger, client *adapter.Client, topics *sessionTopicList,
	onDemand *onDemandConn, env typeEnv, wait func(context.Context, time.Duration) error) *registrationSet {
	return &registrationSet{
		spec:     spec,
		log:      log,
		client:   client,
		topics:   topics,
		onDemand: onDemand,
		env:      env,
		wait:     wait,
	}
}

// singleController returns the one registration of a registerAtStart agent
// type, creating it on the first call.
func (s *registrationSet) singleController() *registrationController {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.single == nil {
		s.single = s.newControllerLocked()
	}
	return s.single
}

// singleRegistration returns the process's one registration, if the agent type
// opened it.
func (s *registrationSet) singleRegistration() (*registrationController, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.single, s.single != nil
}

// newControllerLocked builds a registration, begins its stop context and
// records it for stop. The caller holds s.mu.
func (s *registrationSet) newControllerLocked() *registrationController {
	c := &registrationController{
		log:      s.log,
		client:   s.client,
		st:       &statusStore{},
		topics:   s.topics,
		onDemand: s.onDemand,
		wait:     s.wait,
		spec:     s.spec,
		env:      s.env,
	}
	c.begin()
	s.all = append(s.all, c)
	return c
}

// resolve returns the registration for id, opening it when check (the agent
// type's reachability check, nil for none) passes. needsAgent says whether the
// call needs the agent identity: a call that does runs the check again on
// every later call as well, so a session that became unreachable answers that
// call and keeps its open registration; a call that does not runs the check
// only on the first call, which opens the registration.
func (s *registrationSet) resolve(id identity, check func() error, needsAgent bool) (*registrationController, error) {
	s.mu.Lock()
	c := s.byID[id.stableID]
	s.mu.Unlock()
	if c != nil {
		if needsAgent && check != nil {
			if err := check(); err != nil {
				return nil, err
			}
		}
		return c, nil
	}

	if check != nil {
		if err := check(); err != nil {
			return nil, err
		}
	}

	if s.beforeOpen != nil {
		s.beforeOpen()
	}

	s.mu.Lock()
	if c := s.byID[id.stableID]; c != nil {
		s.mu.Unlock()
		return c, nil
	}
	c = s.newControllerLocked()
	c.st.Update(func(st *Status) { *st = Status{Phase: PhaseStarting} })
	if s.byID == nil {
		s.byID = make(map[string]*registrationController)
	}
	s.byID[id.stableID] = c
	s.mu.Unlock()

	c.openRegistration(id)
	return c, nil
}

// only returns the process's registration when exactly one exists, so a call
// that carried no identity can still act for it.
func (s *registrationSet) only() (*registrationController, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.single != nil {
		return s.single, true
	}
	if len(s.byID) == 1 {
		for _, c := range s.byID {
			return c, true
		}
	}
	return nil, false
}

// noIdentityAccess is the access of a tool call that carried no identity and
// found no single registration to act for.
func (s *registrationSet) noIdentityAccess() registrationAccess {
	return &noCallAccess{onDemand: s.onDemand, detail: s.spec.noCallIdentityText}
}

// stop ends every registration and the on-demand connection.
func (s *registrationSet) stop() {
	s.mu.Lock()
	all := append([]*registrationController(nil), s.all...)
	s.mu.Unlock()
	for _, c := range all {
		c.stop()
	}
	s.onDemand.close()
}

// noCallAccess is the per-call access of a tool call that carried no identity.
// A tool that needs the agent fails with the agent type's explanation; a tool
// that does not uses the on-demand connection.
type noCallAccess struct {
	onDemand *onDemandConn
	detail   string
}

func (a *noCallAccess) Status() Status {
	return Status{Phase: PhaseNoCallIdentity, Detail: a.detail}
}

func (a *noCallAccess) Refresh() {}

func (a *noCallAccess) Client(ctx context.Context) (localpb.LocalClient, error) {
	return a.onDemand.client(ctx)
}

func (a *noCallAccess) Join(context.Context, string, bool, string) ([]string, error) {
	return nil, registrationNotRegisteredError()
}

func (a *noCallAccess) Leave(context.Context, string) ([]string, error) {
	return nil, registrationNotRegisteredError()
}

type callAccessKey struct{}

// withCallAccess stores the registration a tool call runs under.
func withCallAccess(ctx context.Context, access registrationAccess) context.Context {
	return context.WithValue(ctx, callAccessKey{}, access)
}

// accessFromCall returns the registration the call-identity middleware
// resolved for this tool call.
func accessFromCall(ctx context.Context) (registrationAccess, bool) {
	access, ok := ctx.Value(callAccessKey{}).(registrationAccess)
	return access, ok
}
