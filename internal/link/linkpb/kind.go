// Package linkpb defines the link protocol's messages and frame kinds.
package linkpb

// ProtocolVersion is the link protocol version carried in Hello.protocol_version.
const ProtocolVersion uint32 = 2

// Frame kinds for link payloads.
const (
	KindHello       uint32 = 1
	KindPeerInfo    uint32 = 2
	KindReject      uint32 = 3
	KindUnsupported uint32 = 4
	// KindDataOpen is the first frame of a file-transfer connection; its
	// payload is a DataOpen carrying the offer id.
	KindDataOpen uint32 = 5
	// KindDataAccept answers KindDataOpen; the payload is empty.
	KindDataAccept uint32 = 6
	// KindData carries one opaque transfer record; it is the only frame either
	// side sends on a file-transfer connection after KindDataAccept.
	KindData uint32 = 7
)
