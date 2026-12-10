package harness

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// dialProxyCallBound bounds one call to a node's dial proxy control routes.
const dialProxyCallBound = EventTimeout

// DialRule is a rule applied on a node's dial proxy.
type DialRule struct {
	// Targets name requested host:port pairs, host names or IP addresses.
	Targets []string
	// Action is "refuse", "hold" or "reset_on_data".
	Action string
	// Purpose, when non-empty, limits the rule to connections dialed with
	// exactly that purpose; empty applies it to every connection to its targets.
	Purpose string
}

// DialMatch selects dial proxy connections; an empty field matches all, and
// Local and Remote match in either orientation.
type DialMatch struct {
	ID     string
	Local  string
	Remote string
	Target string
	// Purpose, when non-empty, limits the match to connections dialed with that
	// purpose; empty matches connections with and without one.
	Purpose string
}

// DialConn is one dial proxy attempt or connection.
type DialConn struct {
	// ID names the attempt within the node's proxy.
	ID string
	// Network is the requested network: tcp, tcp4 or tcp6.
	Network string
	// Target is the requested host:port.
	Target string
	// Local and Remote are the upstream addresses once connected.
	Local  string
	Remote string
	// Outcome is "" while pending, then connected, refused, unreachable,
	// timeout or lookup.
	Outcome string
	// State is held, dialing, open or closed.
	State string
	// CloseBy is "" until the connection closes, then client, target or proxy.
	CloseBy string
	// Origin is "product" or "agent"; PID is the dialing process.
	Origin string
	PID    int
	// Purpose is the purpose the dial carried, or "" when it carried none.
	Purpose string
	// At, ConnectedAt and ClosedAt are the attempt's times.
	At          time.Time
	ConnectedAt time.Time
	ClosedAt    time.Time
	// BytesUp, BytesDown and BytesHeld are the byte counts.
	BytesUp   int64
	BytesDown int64
	BytesHeld int64
}

// TLSRecord is one parsed TLS record.
type TLSRecord struct {
	// Type is the record content type.
	Type uint8
	// Version is the record layer version.
	Version uint16
	// Length is the declared body length.
	Length int
}

// DialProxy is the dial proxy of one node, reached through its control socket.
type DialProxy struct {
	t      testing.TB
	node   string
	client *ctl.Client
}

// DialProxy returns the dial proxy of node. It fails the test when the cluster
// has no such node or when the node runs an older release without the proxy.
func (c *Cluster) DialProxy(t testing.TB, node string) *DialProxy {
	t.Helper()
	c.mu.Lock()
	client, ok := c.clients[node]
	hookless := c.hookless[node]
	c.mu.Unlock()
	if !ok {
		t.Fatalf("harness: cluster %s has no node %q", c.project, node)
		return nil
	}
	if hookless {
		t.Fatalf("harness: node %s runs an older release and has no dial proxy", node)
		return nil
	}
	return &DialProxy{t: t, node: node, client: client}
}

func (d *DialProxy) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), dialProxyCallBound)
}

// AddRule adds a rule with any action and returns its id. It fails the test when
// the node returns an empty id, which it does for an action it does not know.
func (d *DialProxy) AddRule(rule DialRule) string {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	res, err := d.client.DialProxyAddRule(ctx, ctl.DialProxyAddRuleRequest{Targets: rule.Targets, Action: rule.Action, Purpose: rule.Purpose})
	if err != nil {
		d.t.Fatalf("harness: node %s: adding a dial proxy rule: %v", d.node, err)
	}
	if res.ID == "" {
		d.t.Fatalf("harness: node %s: the dial proxy did not accept action %q", d.node, rule.Action)
	}
	return res.ID
}

// RemoveRule removes a rule.
func (d *DialProxy) RemoveRule(id string) {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	if _, err := d.client.DialProxyRemoveRule(ctx, ctl.DialProxyRemoveRuleRequest{ID: id}); err != nil {
		d.t.Fatalf("harness: node %s: removing dial proxy rule %s: %v", d.node, id, err)
	}
}

// SetHosts replaces the dial proxy's name table with hosts.
func (d *DialProxy) SetHosts(hosts map[string]string) {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	if _, err := d.client.DialProxySetHosts(ctx, ctl.DialProxySetHostsRequest{Hosts: hosts}); err != nil {
		d.t.Fatalf("harness: node %s: setting the dial proxy hosts: %v", d.node, err)
	}
}

// Conns lists the product dials to target; an empty target matches all. Agent
// dials are hidden, but a probe the node runs through Node.Exec, such as
// e2e-node probe-hello, is a separate process and is listed as a product dial.
func (d *DialProxy) Conns(target string, includeClosed bool) []DialConn {
	return d.conns(target, includeClosed, false)
}

// ConnsIncludingAgent is Conns, also listing the node agent's own dials.
func (d *DialProxy) ConnsIncludingAgent(target string, includeClosed bool) []DialConn {
	return d.conns(target, includeClosed, true)
}

// Attempts lists every product dial attempt, refused and held ones included. An
// attempt is every dial the proxy received, so a closed one is always listed;
// the same Exec exception as Conns applies.
func (d *DialProxy) Attempts() []DialConn {
	return d.conns("", true, false)
}

// AttemptsIncludingAgent is Attempts, also listing the node agent's own dials.
func (d *DialProxy) AttemptsIncludingAgent() []DialConn {
	return d.conns("", true, true)
}

// OneOpenConn returns the one open connection that node's dial proxy recorded
// to target with purpose, waiting up to EventTimeout for exactly one. An empty
// target matches every target. It reads the proxy's records, so a control
// connection to the same address does not count.
func (c *Cluster) OneOpenConn(t testing.TB, node, target, purpose string) DialConn {
	t.Helper()
	var conn DialConn
	Eventually(t, EventTimeout, fmt.Sprintf("exactly one open %s connection from %s to %s", purpose, node, target), func() (bool, string) {
		var open []DialConn
		for _, dc := range c.DialProxy(t, node).Conns(target, false) {
			if dc.State == "open" && dc.Purpose == purpose {
				open = append(open, dc)
			}
		}
		if len(open) != 1 {
			return false, fmt.Sprintf("%d open %s connections", len(open), purpose)
		}
		conn = open[0]
		return true, ""
	})
	return conn
}

func (d *DialProxy) conns(target string, includeClosed, includeAgent bool) []DialConn {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	res, err := d.client.DialProxyConns(ctx, ctl.DialProxyConnsRequest{
		Target:        target,
		IncludeClosed: includeClosed,
		IncludeAgent:  includeAgent,
	})
	if err != nil {
		d.t.Fatalf("harness: node %s: listing dial proxy connections: %v", d.node, err)
	}
	conns := make([]DialConn, 0, len(res.Conns))
	for _, conn := range res.Conns {
		conns = append(conns, dialConnFromCtl(conn))
	}
	return conns
}

// Reset resets the selected open connections and returns how many it reset. It
// does not filter by origin, so the count includes the agent's own connections.
func (d *DialProxy) Reset(match DialMatch) int {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	res, err := d.client.DialProxyReset(ctx, ctl.DialProxyResetRequest{Match: ctlMatch(match)})
	if err != nil {
		d.t.Fatalf("harness: node %s: resetting dial proxy connections: %v", d.node, err)
	}
	return res.Count
}

// Stall holds delivery on the selected open connections and returns an id for
// Unstall. It does not filter by origin, so it can stall the agent's own
// connections too.
func (d *DialProxy) Stall(match DialMatch) string {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	res, err := d.client.DialProxyStall(ctx, ctl.DialProxyStallRequest{Match: ctlMatch(match)})
	if err != nil {
		d.t.Fatalf("harness: node %s: stalling dial proxy connections: %v", d.node, err)
	}
	return res.ID
}

// Unstall releases a stall.
func (d *DialProxy) Unstall(id string) {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	if _, err := d.client.DialProxyUnstall(ctx, ctl.DialProxyUnstallRequest{ID: id}); err != nil {
		d.t.Fatalf("harness: node %s: unstalling dial proxy connections: %v", d.node, err)
	}
}

// Record records the connections to target dialed after the call, up to limit
// bytes of each direction; an empty target records every later connection and a
// limit of 0 records 4 MiB.
func (d *DialProxy) Record(target string, limit int) {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	if _, err := d.client.DialProxyRecord(ctx, ctl.DialProxyRecordRequest{Target: target, Limit: limit}); err != nil {
		d.t.Fatalf("harness: node %s: recording dial proxy connections: %v", d.node, err)
	}
}

// Scan reports for each needle whether it occurs in either recorded direction
// of connection id.
func (d *DialProxy) Scan(id string, needles [][]byte) []bool {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	res, err := d.client.DialProxyScan(ctx, ctl.DialProxyScanRequest{ID: id, Needles: needles})
	if err != nil {
		d.t.Fatalf("harness: node %s: scanning dial proxy connection %s: %v", d.node, id, err)
	}
	return res.Found
}

// TLSRecords parses the recorded direction ("up" or "down") of connection id
// into TLS records.
func (d *DialProxy) TLSRecords(id, direction string) []TLSRecord {
	records, _ := d.TLSRecordsWithBytes(id, direction)
	return records
}

// TLSRecordsWithBytes is TLSRecords that also returns the recorded byte count
// of the direction at the moment the records were parsed.
func (d *DialProxy) TLSRecordsWithBytes(id, direction string) ([]TLSRecord, int64) {
	d.t.Helper()
	ctx, cancel := d.ctx()
	defer cancel()
	res, err := d.client.DialProxyTLSRecords(ctx, ctl.DialProxyTLSRecordsRequest{ID: id, Direction: direction})
	if err != nil {
		d.t.Fatalf("harness: node %s: parsing TLS records of connection %s: %v", d.node, id, err)
	}
	records := make([]TLSRecord, 0, len(res.Records))
	for _, record := range res.Records {
		records = append(records, TLSRecord{Type: record.Type, Version: record.Version, Length: record.Length})
	}
	return records, res.Bytes
}

func ctlMatch(match DialMatch) ctl.DialProxyMatch {
	return ctl.DialProxyMatch{ID: match.ID, Local: match.Local, Remote: match.Remote, Target: match.Target, Purpose: match.Purpose}
}

func dialConnFromCtl(conn ctl.DialProxyConn) DialConn {
	return DialConn{
		ID:          conn.ID,
		Network:     conn.Network,
		Target:      conn.Target,
		Local:       conn.Local,
		Remote:      conn.Remote,
		Outcome:     conn.Outcome,
		State:       conn.State,
		CloseBy:     conn.CloseBy,
		Origin:      conn.Origin,
		PID:         conn.PID,
		Purpose:     conn.Purpose,
		At:          conn.At,
		ConnectedAt: conn.ConnectedAt,
		ClosedAt:    conn.ClosedAt,
		BytesUp:     conn.BytesUp,
		BytesDown:   conn.BytesDown,
		BytesHeld:   conn.BytesHeld,
	}
}
