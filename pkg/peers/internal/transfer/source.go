package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// maxReportDetailBytes is the longest detail a file security event carries.
const maxReportDetailBytes = 1024

// The delivery values of an offer.
const (
	deliveryInline  = "inline"
	deliveryChannel = "channel"
)

// errNotStat reports a file whose info carries no system stat.
var errNotStat = errors.New("transfer: the file info has no stat")

// SourceRequest is the input of OpenSource.
type SourceRequest struct {
	// Path is the path as the agent gave it.
	Path string
	// WorkDir is the process's working directory.
	WorkDir string
	// NeverSend is ClientOptions.NeverSend, added to the policy's list.
	NeverSend []string
	// Note is the sending agent's note.
	Note string
	// Report receives a file security event; it may be nil.
	Report func(kind localpb.AuditEventKind, detail string)
	// Log receives the run-log line of the hard-link check; nil discards it.
	Log *slog.Logger
}

// sourceStat is the identity a changed file differs in.
type sourceStat struct {
	dev, ino, nlink uint64
	size            int64
	mtime, ctime    syscall.Timespec
	mode            uint32
	uid             uint32
}

// Source is a file opened and checked for one offer.
type Source struct {
	f         *os.File
	path      string // the given path made absolute
	realPath  string // the path of the open descriptor
	pathType  string // "file" or "symlink"
	name      string
	size      uint64
	mode      uint32
	uid       uint32
	owner     string
	modified  string
	mediaType string
	delivery  string
	note      string
	stat      sourceStat
	sha256    string
	blocks    [][sha256.Size]byte
	inline    []byte
}

// OpenSource makes the path absolute, checks it against the never-send list,
// opens the resolved file without opening a device or FIFO for reading, and
// returns it ready for hashing.
func OpenSource(ctx context.Context, p Policy, r SourceRequest) (*Source, error) {
	abs, err := absolutePath(r.Path, r.WorkDir)
	if err != nil {
		return nil, openError(r.Path, err)
	}
	h, err := currentHomes()
	if err != nil {
		return nil, openError(abs, err)
	}
	entries := effectiveNeverSend(p, r.NeverSend)
	if err := refuseNeverSendBeforeOpen(r, entries, h, abs); err != nil {
		return nil, err
	}
	if err := pathLengthError(abs); err != nil {
		return nil, err
	}

	linkInfo, err := os.Lstat(abs)
	if err != nil {
		return nil, openError(abs, err)
	}
	pathType := "file"
	if linkInfo.Mode()&os.ModeSymlink != 0 {
		pathType = "symlink"
	}

	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, openError(abs, err)
	}
	f, info, openErr := openSourceFile(abs, resolved)
	if openErr != nil {
		return nil, openErr
	}
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
		}
	}()

	realPath, err := descriptorPath(f)
	if err != nil {
		return nil, openError(abs, err)
	}
	if err := pathLengthError(realPath); err != nil {
		return nil, err
	}
	id, err := statOf(info)
	if err != nil {
		return nil, openError(abs, err)
	}

	s := &Source{
		f:         f,
		path:      abs,
		realPath:  realPath,
		pathType:  pathType,
		name:      filepath.Base(abs),
		size:      uint64(info.Size()),
		mode:      id.mode,
		uid:       id.uid,
		owner:     ownerName(id.uid),
		modified:  time.Unix(id.mtime.Sec, id.mtime.Nsec).UTC().Format(time.RFC3339),
		mediaType: guessMediaType(filepath.Base(abs)),
		delivery:  deliveryOf(uint64(info.Size())),
		stat:      id,
	}

	m := newEntryMatcher(entries, h, volumeCaseInsensitive(int(f.Fd())))
	if entry, candidate, hit := m.matchAny(abs, resolveDirs(abs), realPath); hit {
		return nil, s.refuseSend(r, realPath, candidate, entry)
	}
	if id.nlink > 1 {
		if entry, link, hit := m.hardLinkMatches(id.dev, id.ino, r.Log); hit {
			return nil, s.refuseSend(r, realPath, link, entry)
		}
	}

	if rule, valid := checkComponent(s.name); !valid {
		return nil, nameRefusal(abs, rule)
	}
	if err := sizeLimitError(abs, s.size); err != nil {
		return nil, err
	}
	note := replaceInvalid(r.Note)
	if err := noteLengthError(note); err != nil {
		return nil, err
	}
	s.note = note
	if err := offerSizeError(s.baseOffer()); err != nil {
		return nil, err
	}

	ok = true
	return s, nil
}

// Close closes the open descriptor.
func (s *Source) Close() error { return s.f.Close() }

// ErrSourceChanged reports a file that changed after it was offered.
var ErrSourceChanged = errors.New("transfer: source changed")

// Hash records the descriptor's identity and hashes the file from the
// descriptor. An inline file is held whole in memory; a channel file keeps one
// SHA-256 per BlockSize block. Hash stops when ctx ends.
func (s *Source) Hash(ctx context.Context) error {
	info, err := s.f.Stat()
	if err != nil {
		return err
	}
	id, err := statOf(info)
	if err != nil {
		return err
	}
	s.stat = id
	s.size = uint64(id.size)
	s.mode = id.mode
	s.uid = id.uid
	s.owner = ownerName(id.uid)
	s.modified = time.Unix(id.mtime.Sec, id.mtime.Nsec).UTC().Format(time.RFC3339)
	s.delivery = deliveryOf(s.size)
	if err := sizeLimitError(s.path, s.size); err != nil {
		return err
	}

	if s.size <= InlineMax {
		if err := ctx.Err(); err != nil {
			return err
		}
		buf := make([]byte, int(s.size))
		n, err := s.f.ReadAt(buf, 0)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if uint64(n) != s.size {
			return ErrSourceChanged
		}
		s.inline = buf
		sum := sha256.Sum256(buf)
		s.sha256 = hex.EncodeToString(sum[:])
		return nil
	}

	whole := sha256.New()
	block := make([]byte, BlockSize)
	s.blocks = nil
	for off := int64(0); off < int64(s.size); off += BlockSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		want := BlockSize
		if remaining := int64(s.size) - off; remaining < int64(want) {
			want = int(remaining)
		}
		n, err := s.f.ReadAt(block[:want], off)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n != want {
			return ErrSourceChanged
		}
		s.blocks = append(s.blocks, sha256.Sum256(block[:n]))
		whole.Write(block[:n])
	}
	s.sha256 = hex.EncodeToString(whole.Sum(nil))
	return nil
}

// Offer returns the offer with every member but key and expires_in_ms.
func (s *Source) Offer() *localpb.FileOffer {
	offer := s.baseOffer()
	offer.Sha256 = s.sha256
	return offer
}

// Inline returns the hashed buffer of an inline delivery, nil otherwise.
func (s *Source) Inline() []byte { return s.inline }

// Unchanged returns ErrSourceChanged when the descriptor's device, inode, size,
// modification time or change time differ from the hashed ones. The pinned
// descriptor is never looked up again by name.
func (s *Source) Unchanged() error {
	info, err := s.f.Stat()
	if err != nil {
		return err
	}
	id, err := statOf(info)
	if err != nil {
		return err
	}
	if id.dev != s.stat.dev || id.ino != s.stat.ino || id.size != s.stat.size ||
		id.mtime != s.stat.mtime || id.ctime != s.stat.ctime {
		return ErrSourceChanged
	}
	return nil
}

// ReadBlock reads one block at off from the kept descriptor and checks it
// against its block hash. A changed source or block returns ErrSourceChanged
// and none of the block's bytes.
func (s *Source) ReadBlock(off int64, p []byte) (int, error) {
	if err := s.Unchanged(); err != nil {
		return 0, err
	}
	if off < 0 || uint64(off) >= s.size {
		return 0, io.EOF
	}
	if off%BlockSize != 0 {
		return 0, fmt.Errorf("transfer: read at offset %d is not block-aligned", off)
	}
	index := int(off / BlockSize)
	if index >= len(s.blocks) {
		return 0, ErrSourceChanged
	}
	want := BlockSize
	if remaining := int64(s.size) - off; remaining < int64(want) {
		want = int(remaining)
	}
	if len(p) < want {
		return 0, fmt.Errorf("transfer: a %d-byte buffer cannot hold the %d-byte block", len(p), want)
	}
	n, err := s.f.ReadAt(p[:want], off)
	if err != nil && !errors.Is(err, io.EOF) {
		return n, err
	}
	if n != want {
		return 0, ErrSourceChanged
	}
	if sha256.Sum256(p[:n]) != s.blocks[index] {
		return 0, ErrSourceChanged
	}
	return n, nil
}

// refuseSend reports a refused send and returns its error.
func (s *Source) refuseSend(r SourceRequest, detail, path, entry string) *Error {
	return refuseSendError(r, detail, path, entry)
}

// refuseSendError reports a refused send and returns its error. The detail is
// the resolved path with each invalid byte replaced by U+FFFD, cut to
// maxReportDetailBytes on a character boundary.
func refuseSendError(r SourceRequest, detail, path, entry string) *Error {
	if r.Report != nil {
		r.Report(localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED,
			cutUTF8(replaceInvalid(detail), maxReportDetailBytes))
	}
	return &Error{
		Code: "invalid_argument",
		Text: fmt.Sprintf("%s is under the never-send entry %s", quotePath(path), quotePath(entry)),
	}
}

// refuseNeverSendBeforeOpen checks the given path and its resolved directory
// components against the entries before the file is opened, so a never-send hit
// is reported before the length checks.
func refuseNeverSendBeforeOpen(r SourceRequest, entries []string, h homes, abs string) *Error {
	m := newEntryMatcher(entries, h, volumeCaseInsensitiveDir(filepath.Dir(abs)))
	entry, candidate, hit := m.matchAny(abs, resolveDirs(abs))
	if !hit {
		return nil
	}
	detail := resolveDirs(abs)
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		detail = resolved
	}
	return refuseSendError(r, detail, candidate, entry)
}

// maxOfferSize is the largest file an offer can carry.
const maxOfferSize = 1<<53 - 1

// sizeLimitError returns the error a file larger than maxOfferSize gets, before
// any byte is read.
func sizeLimitError(path string, size uint64) *Error {
	if size <= maxOfferSize {
		return nil
	}
	return &Error{
		Code: "invalid_argument",
		Text: fmt.Sprintf("%s is larger than %d bytes", quotePath(path), uint64(maxOfferSize)),
	}
}

// baseOffer returns the offer members known before hashing: every member but
// sha256, key and expires_in_ms.
func (s *Source) baseOffer() *localpb.FileOffer {
	pathText, pathBytes := memberBytes(s.path)
	realText, realBytes := memberBytes(s.realPath)
	nameText, nameBytes := memberBytes(s.name)
	return &localpb.FileOffer{
		Path:          pathText,
		PathBytes:     pathBytes,
		RealPath:      realText,
		RealPathBytes: realBytes,
		Name:          nameText,
		NameBytes:     nameBytes,
		PathType:      s.pathType,
		Size:          s.size,
		Mode:          s.mode,
		Owner:         &localpb.FileOwner{Uid: s.uid, Name: s.owner},
		Modified:      s.modified,
		Delivery:      s.delivery,
		Note:          s.note,
		MediaType:     s.mediaType,
	}
}

// offerSizeError returns the error an offer whose encoded data part exceeds
// MaxDataPartBytes gets.
func offerSizeError(offer *localpb.FileOffer) *Error {
	offer.Sha256 = strings.Repeat("0", 64)
	if offer.Delivery == deliveryChannel {
		offer.Key = make([]byte, 32)
	}
	offer.ExpiresInMs = 1<<53 - 1
	encoded, err := protojson.Marshal(&localpb.FileMessage{Kind: &localpb.FileMessage_Offer{Offer: offer}})
	if err != nil {
		return nil
	}
	if len(encoded) > MaxDataPartBytes {
		return &Error{
			Code: "invalid_argument",
			Text: fmt.Sprintf("offer too large: %d bytes encoded, limit %d; shorten the note", len(encoded), MaxDataPartBytes),
		}
	}
	return nil
}

// deliveryOf returns the delivery an offer of size bytes uses.
func deliveryOf(size uint64) string {
	if size <= InlineMax {
		return deliveryInline
	}
	return deliveryChannel
}

// absolutePath makes path absolute without lexical cleaning: a leading `~/`
// expands to the adapter account's home, and a relative path, `~` alone
// included, is joined to workDir. The kernel resolves `..` and a trailing
// slash.
func absolutePath(path, workDir string) (string, error) {
	if path == "" {
		return "", errors.New("the path is empty")
	}
	if strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		path = joinRaw(home, path[2:])
	}
	if !filepath.IsAbs(path) {
		if workDir == "" {
			wd, err := os.Getwd()
			if err != nil {
				return "", err
			}
			workDir = wd
		}
		path = joinRaw(workDir, path)
	}
	return path, nil
}

// joinRaw joins dir and name with one separator and no lexical cleaning.
func joinRaw(dir, name string) string {
	if dir == "" {
		return name
	}
	if strings.HasSuffix(dir, string(filepath.Separator)) {
		return dir + name
	}
	return dir + string(filepath.Separator) + name
}

// directoryError returns the error a directory path gets.
func directoryError(path string) *Error {
	return &Error{
		Code: "invalid_argument",
		Text: fmt.Sprintf("%s is a directory; pack it into one file first", quotePath(path)),
	}
}

// kindError returns the error a non-regular file gets.
func kindError(path, kind string) *Error {
	return &Error{
		Code: "invalid_argument",
		Text: fmt.Sprintf("%s is a %s; only a regular file can be sent", quotePath(path), kind),
	}
}

// openError returns the error an unopenable path gets, naming the cause the
// system gave.
func openError(path string, err error) *Error {
	return &Error{
		Code: "invalid_argument",
		Text: fmt.Sprintf("cannot open %s: %v", quotePath(path), causeOf(err)),
	}
}

// causeOf unwraps the path a file operation adds, so the text names the
// system's cause alone.
func causeOf(err error) error {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

// usernameOf returns the account name of uid; it is a variable so a test can
// supply a non-UTF-8 name.
var usernameOf = func(uid uint32) (string, error) {
	u, err := user.LookupId(strconv.FormatUint(uint64(uid), 10))
	if err != nil {
		return "", err
	}
	return u.Username, nil
}

// ownerName returns the account name of uid with each invalid byte replaced by
// U+FFFD, empty when the lookup fails or the replaced name is longer than
// MaxOwnerBytes.
func ownerName(uid uint32) string {
	name, err := usernameOf(uid)
	if err != nil {
		return ""
	}
	name = replaceInvalid(name)
	if len(name) > MaxOwnerBytes {
		return ""
	}
	return name
}

// cutUTF8 cuts s to at most max bytes on a character boundary.
func cutUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	end := max
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}
