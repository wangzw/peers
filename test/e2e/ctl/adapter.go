package ctl

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/wangzw/peers/test/e2e/node"
)

// AdapterStartResult names the test adapter a start created.
type AdapterStartResult struct {
	// ID is the adapter's identifier within its set.
	ID string `json:"id"`
}

// AdapterIDRequest names a test adapter.
type AdapterIDRequest struct {
	// ID is the adapter's identifier.
	ID string `json:"id"`
}

// AdapterOpenRequest opens one registration handle on an adapter.
type AdapterOpenRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Spec is the registration to open.
	Spec node.AdapterAgentSpec `json:"spec"`
}

// AdapterHandleResult names a registration handle.
type AdapterHandleResult struct {
	// Handle is the handle's identifier within its adapter.
	Handle string `json:"handle"`
}

// AdapterHandleRequest names a handle of an adapter.
type AdapterHandleRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Handle is the handle's identifier.
	Handle string `json:"handle"`
}

// AdapterWaitStateRequest waits for a handle's state to match Want.
type AdapterWaitStateRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Handle is the handle's identifier.
	Handle string `json:"handle"`
	// Want selects the state to wait for.
	Want node.AdapterStateMatch `json:"want"`
	// TimeoutMS bounds the wait; zero returns the first state read.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// AdapterWaitStateResult reports the state a wait ended on and whether it
// matched.
type AdapterWaitStateResult struct {
	// State is the latest state.
	State node.AdapterState `json:"state"`
	// OK reports whether the state matched.
	OK bool `json:"ok"`
}

// AdapterSetModeRequest replaces the mode a handle applies to later
// deliveries.
type AdapterSetModeRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Handle is the handle's identifier.
	Handle string `json:"handle"`
	// Mode is the new mode.
	Mode node.DeliveryMode `json:"mode"`
}

// AdapterReleaseResult reports whether a hold was ended.
type AdapterReleaseResult struct {
	// Held reports whether a held delivery was released.
	Held bool `json:"held"`
}

// AdapterDeliveriesRequest reads a handle's deliveries, optionally waiting for
// a count.
type AdapterDeliveriesRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Handle is the handle's identifier.
	Handle string `json:"handle"`
	// WaitN is the delivery count to wait for; zero returns at once.
	WaitN int `json:"wait_n,omitempty"`
	// TimeoutMS bounds the wait.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// AdapterReportNameRequest reports a new name on a handle's stream.
type AdapterReportNameRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Handle is the handle's identifier.
	Handle string `json:"handle"`
	// Name is the new name.
	Name string `json:"name"`
}

// AdapterReportStatusRequest reports a new status on a handle's stream.
type AdapterReportStatusRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Handle is the handle's identifier.
	Handle string `json:"handle"`
	// Status is the new status.
	Status string `json:"status"`
}

// AdapterTopicRequest joins or leaves one topic for a handle.
type AdapterTopicRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Handle is the handle's identifier.
	Handle string `json:"handle"`
	// Topic is the topic name.
	Topic string `json:"topic"`
	// Public reports whether a joined topic is public.
	Public bool `json:"public,omitempty"`
	// Description is a joined topic's description.
	Description string `json:"description,omitempty"`
}

// AdapterSendRequest sends one message as a handle's agent.
type AdapterSendRequest struct {
	// Adapter is the adapter's identifier.
	Adapter string `json:"adapter"`
	// Handle is the handle's identifier.
	Handle string `json:"handle"`
	// To is the recipient address.
	To string `json:"to"`
	// Text is the message body.
	Text string `json:"text"`
}

// NewAdapterHandler returns the control protocol handler for a set of test
// adapters. It serves the /v1/adapter/ endpoints and nothing else.
func NewAdapterHandler(s *node.TestAdapters) http.Handler {
	return &adapterHandler{adapters: s}
}

type adapterHandler struct {
	adapters *node.TestAdapters
}

func (h *adapterHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "ctl: only POST is allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBody))
	if err != nil {
		writeEnvelope(w, Envelope{OK: false, Error: fmt.Sprintf("ctl: reading request: %v", err)})
		return
	}
	result, err := h.handle(r.URL.Path, body)
	if err != nil {
		writeEnvelope(w, Envelope{OK: false, Error: err.Error()})
		return
	}
	data, err := json.Marshal(result)
	if err != nil {
		writeEnvelope(w, Envelope{OK: false, Error: fmt.Sprintf("ctl: encoding answer: %v", err)})
		return
	}
	writeEnvelope(w, Envelope{OK: true, Result: data})
}

func (h *adapterHandler) handle(path string, body []byte) (any, error) {
	switch path {
	case "/v1/adapter/start":
		spec, err := decode[node.TestAdapterSpec](body)
		if err != nil {
			return nil, err
		}
		id := h.adapters.Start(spec)
		if id == "" {
			return nil, fmt.Errorf("ctl: the test adapter set is closed")
		}
		return AdapterStartResult{ID: id}, nil

	case "/v1/adapter/get":
		req, err := decode[AdapterIDRequest](body)
		if err != nil {
			return nil, err
		}
		if _, err := h.adapters.Get(req.ID); err != nil {
			return nil, err
		}
		return AdapterStartResult(req), nil

	case "/v1/adapter/stop":
		req, err := decode[AdapterIDRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.adapters.Stop(req.ID); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/adapter/close":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		h.adapters.Close()
		return struct{}{}, nil

	case "/v1/adapter/open":
		req, err := decode[AdapterOpenRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		handle, err := a.Open(req.Spec)
		if err != nil {
			return nil, err
		}
		return AdapterHandleResult{Handle: handle}, nil

	case "/v1/adapter/state":
		req, err := decode[AdapterHandleRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		state, err := a.State(req.Handle)
		if err != nil {
			return nil, err
		}
		return state, nil

	case "/v1/adapter/wait_state":
		req, err := decode[AdapterWaitStateRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		state, ok, err := a.WaitState(req.Handle, req.Want, time.Duration(req.TimeoutMS)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return AdapterWaitStateResult{State: state, OK: ok}, nil

	case "/v1/adapter/set_mode":
		req, err := decode[AdapterSetModeRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		if err := a.SetMode(req.Handle, req.Mode); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/adapter/release":
		req, err := decode[AdapterHandleRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		held, err := a.Release(req.Handle)
		if err != nil {
			return nil, err
		}
		return AdapterReleaseResult{Held: held}, nil

	case "/v1/adapter/deliveries":
		req, err := decode[AdapterDeliveriesRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		got, err := a.Deliveries(req.Handle, req.WaitN, time.Duration(req.TimeoutMS)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return got, nil

	case "/v1/adapter/report_name":
		req, err := decode[AdapterReportNameRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		if err := a.ReportName(req.Handle, req.Name); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/adapter/report_status":
		req, err := decode[AdapterReportStatusRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		if err := a.ReportStatus(req.Handle, req.Status); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/adapter/join":
		req, err := decode[AdapterTopicRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		result, err := a.Join(req.Handle, req.Topic, req.Public, req.Description)
		if err != nil {
			return nil, err
		}
		return result, nil

	case "/v1/adapter/leave":
		req, err := decode[AdapterTopicRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		result, err := a.Leave(req.Handle, req.Topic)
		if err != nil {
			return nil, err
		}
		return result, nil

	case "/v1/adapter/list_topics":
		req, err := decode[AdapterHandleRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		result, err := a.ListTopics(req.Handle)
		if err != nil {
			return nil, err
		}
		return result, nil

	case "/v1/adapter/send":
		req, err := decode[AdapterSendRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		result, err := a.Send(req.Handle, req.To, req.Text)
		if err != nil {
			return nil, err
		}
		return result, nil

	case "/v1/adapter/close_handle":
		req, err := decode[AdapterHandleRequest](body)
		if err != nil {
			return nil, err
		}
		a, err := h.adapters.Get(req.Adapter)
		if err != nil {
			return nil, err
		}
		if err := a.Close(req.Handle); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	default:
		return nil, fmt.Errorf("ctl: unknown endpoint %q", path)
	}
}
