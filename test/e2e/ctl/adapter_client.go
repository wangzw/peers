package ctl

import (
	"context"

	"github.com/wangzw/peers/test/e2e/node"
)

// StartAdapter creates a test adapter in the node's set and returns its ID.
func (c *Client) StartAdapter(ctx context.Context, spec node.TestAdapterSpec) (AdapterStartResult, error) {
	var out AdapterStartResult
	err := c.do(ctx, "/v1/adapter/start", spec, &out)
	return out, err
}

// GetAdapter reports the ID of an existing test adapter.
func (c *Client) GetAdapter(ctx context.Context, req AdapterIDRequest) (AdapterStartResult, error) {
	var out AdapterStartResult
	err := c.do(ctx, "/v1/adapter/get", req, &out)
	return out, err
}

// StopAdapter closes every handle of a test adapter.
func (c *Client) StopAdapter(ctx context.Context, req AdapterIDRequest) error {
	return c.do(ctx, "/v1/adapter/stop", req, nil)
}

// CloseAdapters stops every test adapter in the set. It is idempotent.
func (c *Client) CloseAdapters(ctx context.Context) error {
	return c.do(ctx, "/v1/adapter/close", struct{}{}, nil)
}

// OpenAdapterHandle opens one registration handle on a test adapter.
func (c *Client) OpenAdapterHandle(ctx context.Context, req AdapterOpenRequest) (AdapterHandleResult, error) {
	var out AdapterHandleResult
	err := c.do(ctx, "/v1/adapter/open", req, &out)
	return out, err
}

// AdapterState returns a handle's latest state.
func (c *Client) AdapterState(ctx context.Context, req AdapterHandleRequest) (node.AdapterState, error) {
	var out node.AdapterState
	err := c.do(ctx, "/v1/adapter/state", req, &out)
	return out, err
}

// WaitAdapterState waits for a handle's state to match the request's Want.
func (c *Client) WaitAdapterState(ctx context.Context, req AdapterWaitStateRequest) (AdapterWaitStateResult, error) {
	var out AdapterWaitStateResult
	err := c.do(ctx, "/v1/adapter/wait_state", req, &out)
	return out, err
}

// SetAdapterMode replaces the mode a handle applies to later deliveries.
func (c *Client) SetAdapterMode(ctx context.Context, req AdapterSetModeRequest) error {
	return c.do(ctx, "/v1/adapter/set_mode", req, nil)
}

// ReleaseAdapter ends the oldest hold of a handle and reports whether one was
// held.
func (c *Client) ReleaseAdapter(ctx context.Context, req AdapterHandleRequest) (AdapterReleaseResult, error) {
	var out AdapterReleaseResult
	err := c.do(ctx, "/v1/adapter/release", req, &out)
	return out, err
}

// AdapterDeliveries reads a handle's deliveries, waiting for the requested
// count when WaitN is greater than zero.
func (c *Client) AdapterDeliveries(ctx context.Context, req AdapterDeliveriesRequest) (node.AdapterDeliveries, error) {
	var out node.AdapterDeliveries
	err := c.do(ctx, "/v1/adapter/deliveries", req, &out)
	return out, err
}

// ReportAdapterName reports a new name on a handle's stream.
func (c *Client) ReportAdapterName(ctx context.Context, req AdapterReportNameRequest) error {
	return c.do(ctx, "/v1/adapter/report_name", req, nil)
}

// ReportAdapterStatus reports a new status on a handle's stream.
func (c *Client) ReportAdapterStatus(ctx context.Context, req AdapterReportStatusRequest) error {
	return c.do(ctx, "/v1/adapter/report_status", req, nil)
}

// JoinAdapterTopic joins one topic for a handle.
func (c *Client) JoinAdapterTopic(ctx context.Context, req AdapterTopicRequest) (node.AdapterCallResult, error) {
	var out node.AdapterCallResult
	err := c.do(ctx, "/v1/adapter/join", req, &out)
	return out, err
}

// LeaveAdapterTopic leaves one topic of a handle.
func (c *Client) LeaveAdapterTopic(ctx context.Context, req AdapterTopicRequest) (node.AdapterCallResult, error) {
	var out node.AdapterCallResult
	err := c.do(ctx, "/v1/adapter/leave", req, &out)
	return out, err
}

// AdapterListTopics returns the topics a handle's agent has joined.
func (c *Client) AdapterListTopics(ctx context.Context, req AdapterHandleRequest) (node.AdapterCallResult, error) {
	var out node.AdapterCallResult
	err := c.do(ctx, "/v1/adapter/list_topics", req, &out)
	return out, err
}

// SendAdapterMessage sends one message as a handle's agent.
func (c *Client) SendAdapterMessage(ctx context.Context, req AdapterSendRequest) (node.AdapterCallResult, error) {
	var out node.AdapterCallResult
	err := c.do(ctx, "/v1/adapter/send", req, &out)
	return out, err
}

// CloseAdapterHandle closes one registration handle.
func (c *Client) CloseAdapterHandle(ctx context.Context, req AdapterHandleRequest) error {
	return c.do(ctx, "/v1/adapter/close_handle", req, nil)
}
