package broker

import (
	"context"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// maxFileEventDetailBytes is the longest detail an adapter report may carry.
const maxFileEventDetailBytes = 1024

// ReportFileEvent records a file security event an adapter observed. Only the
// four adapter kinds are accepted, only for an agent of the caller's account,
// and only when the report names no detail over the limit. A token or content
// failure is accepted only for an accepted incoming offer the Broker holds for
// the agent, once per offer and kind, with the peer taken from the table. A
// report is limited per local connection; a refused report records nothing.
func (b *Broker) ReportFileEvent(ctx context.Context, req *localpb.FileEventRequest) (*localpb.FileEventResponse, error) {
	if _, err := b.agentFor(ctx, req.GetAgentId()); err != nil {
		return nil, toStatus(err)
	}
	kind, reason, ok := fileReportKind(req.GetKind())
	if !ok {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"unsupported file event kind %s", req.GetKind()))
	}
	if len(req.GetDetail()) > maxFileEventDetailBytes {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"detail is longer than %d bytes", maxFileEventDetailBytes))
	}
	snap, ok := b.lookupAgent(AgentID(req.GetAgentId()))
	if !ok {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
			"agent %q is not registered for this account", req.GetAgentId()))
	}

	state, ok := fileSecurityStateOf(b.deps.Config)
	if !ok {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "file security events are not assembled"))
	}
	conn, _ := authInfoFrom(ctx)
	if !state.takeReport(conn) {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			"too many file event reports on this connection; try again in 10 seconds"))
	}

	// A report names no reason beyond its kind, so its MergeKey is that reason
	// and never the offer id, a path or another per-transfer value.
	event := config.Event{
		Event:    kind,
		MergeKey: reason,
		Target:   &config.TargetRef{Address: snap.UniqueAddress, Account: snap.Caller.Username},
	}
	switch req.GetKind() {
	case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH:
		entry, ok := b.offers.claimReport(AgentID(req.GetAgentId()), req.GetOfferId(), string(kind))
		if !ok {
			return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				"no accepted incoming offer %q for this agent", req.GetOfferId()))
		}
		if fp, peer := parseOfferSide(entry.key.side); peer {
			alias := ""
			if b.deps.Pairing != nil {
				alias, _ = b.deps.Pairing.Alias(fp)
			}
			event.Peer = &config.PeerRef{Fingerprint: fp, Alias: alias}
		}
		event.Detail = fileReportDetail(reason, entry.key.offerID)
	case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED:
		event.Actor = snap.UniqueAddress
		event.Account = snap.Caller.Username
		event.Detail = req.GetDetail()
	}
	b.deps.Config.Audit(event)
	return &localpb.FileEventResponse{}, nil
}

// fileReportDetail builds a report's detail from its reason and offer id. An
// offer id that is not a canonical UUID is named in fixed text, never as
// received.
func fileReportDetail(reason, offerID string) string {
	return fileRefusalDetail(reason, offerID, "")
}

// fileReportKind maps a report kind to its audit event kind and its reason,
// which is the event's MergeKey. Only the four adapter kinds map.
func fileReportKind(k localpb.AuditEventKind) (config.EventKind, string, bool) {
	switch k {
	case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED:
		return config.EventFileTokenRejected, "token_rejected", true
	case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH:
		return config.EventFileContentMismatch, "content_mismatch", true
	case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED:
		return config.EventFileSendRefused, "send_refused", true
	case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED:
		return config.EventFileWriteRefused, "write_refused", true
	default:
		return "", "", false
	}
}
