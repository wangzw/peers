package transfer

import "time"

// InlineMax is the largest file, in bytes, that travels inline in the A2A
// message; a larger file travels over a file-transfer connection.
const InlineMax = 750_000

// BlockSize is a Data record's payload and a block hash's span, in bytes.
const BlockSize = 65_536

// MaxPathBytes is the longest path, in bytes, an offer carries.
const MaxPathBytes = 4096

// MaxNoteBytes is the longest note, in bytes, an offer or decline carries.
const MaxNoteBytes = 4096

// MaxNameBytes is the longest file name, in bytes, an offer carries.
const MaxNameBytes = 255

// MaxOwnerBytes is the longest owner name, in bytes, an offer carries.
const MaxOwnerBytes = 256

// MaxMediaType is the longest media type, in bytes, an offer carries.
const MaxMediaType = 127

// MaxDetailBytes is the longest abort detail, in bytes.
const MaxDetailBytes = 256

// MaxDataPartBytes is the largest encoded data part, in bytes.
const MaxDataPartBytes = 128 << 10

// SegmentBytes is the allocation segment size, in bytes, of a part file.
const SegmentBytes = 64 << 20

// MaxResumes is the most resumes one transfer accepts.
const MaxResumes = 16

// ReadyTimeout is how long a sender waits for the receiver's Ready record.
const ReadyTimeout = 30 * time.Second
