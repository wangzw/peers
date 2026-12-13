package transfer

import (
	"context"
	"errors"
	"fmt"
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
}

// OpenSource makes the path absolute, follows every link, opens the result and
// runs the sending checks of design-sdk-transfer.md "Sending" steps 2 to 6.
func OpenSource(ctx context.Context, p Policy, r SourceRequest) (*Source, error) {
	abs, err := absolutePath(r.Path, r.WorkDir)
	if err != nil {
		return nil, openError(r.Path, err)
	}
	if err := pathLengthError(abs); err != nil {
		return nil, err
	}
	if err := noteLengthError(r.Note); err != nil {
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
	f, err := os.OpenFile(resolved, sourceOpenFlags, 0)
	if err != nil {
		if kind := specialKind(resolved); kind != "" {
			return nil, kindError(abs, kind)
		}
		return nil, openError(abs, err)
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
	info, err := f.Stat()
	if err != nil {
		return nil, openError(abs, err)
	}
	if err := checkKind(int(f.Fd()), abs, info); err != nil {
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
		note:      r.Note,
		stat:      id,
	}

	h, err := currentHomes()
	if err != nil {
		return nil, openError(abs, err)
	}
	m := newEntryMatcher(effectiveNeverSend(p, r.NeverSend), h, volumeCaseInsensitive(int(f.Fd())))
	if entry, hit := m.match(abs); hit {
		return nil, s.refuseSend(r, abs, entry)
	}
	if entry, hit := m.match(realPath); hit {
		return nil, s.refuseSend(r, realPath, entry)
	}
	if id.nlink > 1 {
		if entry, hit := m.hardLinkMatches(id.dev, id.ino, r.Log); hit {
			return nil, s.refuseSend(r, realPath, entry)
		}
	}

	if rule, valid := checkComponent(s.name); !valid {
		return nil, nameRefusal(abs, rule)
	}
	if err := offerSizeError(s.baseOffer()); err != nil {
		return nil, err
	}

	ok = true
	return s, nil
}

// Close closes the open descriptor.
func (s *Source) Close() error { return s.f.Close() }

// refuseSend reports a refused send and returns its error.
func (s *Source) refuseSend(r SourceRequest, path, entry string) *Error {
	if r.Report != nil {
		r.Report(localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED, cutUTF8(s.realPath, maxReportDetailBytes))
	}
	return &Error{
		Code: "invalid_argument",
		Text: fmt.Sprintf("%s is under the never-send entry %s", quotePath(path), entry),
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
// MaxDataPartBytes gets. Within the path and note limits no accepted offer
// reaches it; it is a defensive bound.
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

// absolutePath makes path absolute: a leading `~/` expands to the adapter
// account's home, and a relative path resolves against workDir.
func absolutePath(path, workDir string) (string, error) {
	if path == "" {
		return "", errors.New("the path is empty")
	}
	if path == "~" || strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		if path == "~" {
			path = home
		} else {
			path = filepath.Join(home, path[2:])
		}
	}
	if !filepath.IsAbs(path) {
		if workDir == "" {
			wd, err := os.Getwd()
			if err != nil {
				return "", err
			}
			workDir = wd
		}
		path = filepath.Join(workDir, path)
	}
	return filepath.Clean(path), nil
}

// checkKind refuses a path that is not a regular file, with the kind's text.
func checkKind(fd int, path string, info os.FileInfo) *Error {
	if info.Mode().IsRegular() {
		if pseudo, err := isPseudoFileSystem(fd); err == nil && pseudo {
			return kindError(path, "file on a pseudo file system")
		}
		return nil
	}
	switch {
	case info.IsDir():
		return &Error{
			Code: "invalid_argument",
			Text: fmt.Sprintf("%s is a directory; pack it into one file first", quotePath(path)),
		}
	case info.Mode()&os.ModeDevice != 0:
		return kindError(path, "device")
	case info.Mode()&os.ModeNamedPipe != 0:
		return kindError(path, "FIFO")
	case info.Mode()&os.ModeSocket != 0:
		return kindError(path, "socket")
	}
	return kindError(path, "device")
}

// specialKind returns the kind of a path that refuses to open, or "" when the
// path is not one of the special kinds.
func specialKind(path string) string {
	info, err := os.Lstat(path)
	if err != nil {
		return ""
	}
	switch {
	case info.Mode()&os.ModeSocket != 0:
		return "socket"
	case info.Mode()&os.ModeNamedPipe != 0:
		return "FIFO"
	case info.Mode()&os.ModeDevice != 0:
		return "device"
	}
	return ""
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

// ownerName returns the account name of uid, empty when the lookup fails or the
// name is longer than MaxOwnerBytes.
func ownerName(uid uint32) string {
	u, err := user.LookupId(strconv.FormatUint(uint64(uid), 10))
	if err != nil || len(u.Username) > MaxOwnerBytes {
		return ""
	}
	return u.Username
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
