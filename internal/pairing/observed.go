package pairing

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"sort"
)

const (
	observedFileFormat = 1

	// peersObservedFileName is the observations file in the state directory.
	peersObservedFileName = "peers-observed.json"

	// observationsWriteFailedEvent is the Warn event written when a write of
	// peers-observed.json fails; the failure never fails the caller.
	observationsWriteFailedEvent = "observations_write_failed"

	// observationsReadFailedEvent is the Warn event written when an
	// observations file the account owns cannot be read; it reads as empty.
	observationsReadFailedEvent = "observations_read_failed"
)

type observedFile struct {
	Format int              `json:"format"`
	Peers  []observedRecord `json:"peers"`
}

// observedRecord is one peer's observations. Peer, Card and LastConnected are
// written for a dialer only; for an acceptor they are absent and ignored when
// read.
type observedRecord struct {
	Fingerprint   string     `json:"fingerprint"`
	Alias         string     `json:"alias"`
	Peer          *[]addrDoc `json:"peer,omitempty"`
	Card          *[]addrDoc `json:"card,omitempty"`
	LastConnected *string    `json:"last_connected,omitempty"`
}

func (r *observedRecord) peerDocs() []addrDoc {
	if r.Peer == nil {
		return nil
	}
	return *r.Peer
}

func (r *observedRecord) cardDocs() []addrDoc {
	if r.Card == nil {
		return nil
	}
	return *r.Card
}

func (r *observedRecord) lastConnected() string {
	if r.LastConnected == nil {
		return ""
	}
	return *r.LastConnected
}

// marshalObserved sorts by fingerprint so repeated writes produce identical
// bytes and leaves out every ephemeral entry.
func marshalObserved(peers map[Fingerprint]*peerEntry) ([]byte, error) {
	fps := make([]Fingerprint, 0, len(peers))
	for fp, e := range peers {
		if e.ephemeral {
			continue
		}
		fps = append(fps, fp)
	}
	sort.Slice(fps, func(i, j int) bool {
		return bytes.Compare(fps[i][:], fps[j][:]) < 0
	})

	file := observedFile{
		Format: observedFileFormat,
		Peers:  make([]observedRecord, 0, len(fps)),
	}
	for _, fp := range fps {
		file.Peers = append(file.Peers, peers[fp].toObservedRecord())
	}
	return json.MarshalIndent(file, "", "  ")
}

// toObservedRecord maps an observation to its on-disk form. An acceptor record
// carries only its alias.
func (e *peerEntry) toObservedRecord() observedRecord {
	r := observedRecord{
		Fingerprint: fingerprintHex(e.rel.fingerprint),
		Alias:       e.obs.alias,
	}
	if e.rel.role == RoleDialer {
		peerDocs := addrDocs(e.obs.peer)
		cardDocs := addrDocs(e.obs.card)
		last := e.obs.lastConnected
		r.Peer = &peerDocs
		r.Card = &cardDocs
		r.LastConnected = &last
	}
	return r
}

// loadObserved applies data, the content of peers-observed.json, to the peer
// table. A file that cannot be parsed or has another format is logged at error
// level and read as empty; an entry whose fingerprint the table does not hold
// is ignored and left out of the next write.
func (t *peerTable) loadObserved(data []byte) {
	var file observedFile
	if err := json.Unmarshal(data, &file); err != nil {
		slog.Error("pairing: parse peers-observed.json", "path", t.statePath, "error", err)
		return
	}
	if file.Format != observedFileFormat {
		slog.Error("pairing: unsupported peers-observed.json format", "path", t.statePath, "format", file.Format)
		return
	}
	for i := range file.Peers {
		rec := &file.Peers[i]
		fp, err := parseFingerprint(rec.Fingerprint)
		if err != nil {
			slog.Error("pairing: ignore peers-observed.json record", "path", t.statePath, "error", err)
			continue
		}
		e, ok := t.peers[fp]
		if !ok {
			continue
		}
		e.obs.alias = normalizeAlias(rec.Alias)
		if e.rel.role != RoleDialer {
			continue
		}
		e.obs.peer = adoptKnown(addrConfigs(rec.peerDocs()))
		e.obs.card = adoptKnown(addrConfigs(rec.cardDocs()))
		e.obs.lastConnected = rec.lastConnected()
	}
}
