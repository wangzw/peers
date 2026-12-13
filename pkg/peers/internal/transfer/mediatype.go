package transfer

import (
	"strings"
)

// fallbackMediaType is the media type an unknown extension gets and the one a
// table value falls back to when it breaks the offer check's media type rule.
const fallbackMediaType = "application/octet-stream"

// mediaTypeTable maps a lowercase extension, without the dot, to its media
// type. It is fixed here rather than read from the host's MIME database, so the
// same file gets the same type on every host.
var mediaTypeTable = map[string]string{
	"avif": "image/avif",
	"css":  "text/css",
	"csv":  "text/csv",
	"gif":  "image/gif",
	"gz":   "application/gzip",
	"htm":  "text/html",
	"html": "text/html",
	"ico":  "image/vnd.microsoft.icon",
	"jpeg": "image/jpeg",
	"jpg":  "image/jpeg",
	"js":   "text/javascript",
	"json": "application/json",
	"md":   "text/markdown",
	"mjs":  "text/javascript",
	"mp3":  "audio/mpeg",
	"mp4":  "video/mp4",
	"ogg":  "audio/ogg",
	"pdf":  "application/pdf",
	"png":  "image/png",
	"svg":  "image/svg+xml",
	"tar":  "application/x-tar",
	"toml": "application/toml",
	"txt":  "text/plain",
	"wav":  "audio/wav",
	"webm": "video/webm",
	"webp": "image/webp",
	"xml":  "application/xml",
	"yaml": "application/yaml",
	"yml":  "application/yaml",
	"zip":  "application/zip",
}

// guessMediaType returns the media type of the file named name: the table's
// value for its extension, or fallbackMediaType when the extension is unknown
// or the value breaks the offer check's media type rule.
func guessMediaType(name string) string {
	return guessMediaTypeFrom(mediaTypeTable, name)
}

// guessMediaTypeFrom is guessMediaType over a given table, so a test can supply
// a value that breaks the rule.
func guessMediaTypeFrom(table map[string]string, name string) string {
	ext := extensionOf(name)
	if value, ok := table[ext]; ok && validMediaType(value) {
		return value
	}
	return fallbackMediaType
}

// extensionOf returns the part of name after its last '.', when that '.' is not
// the name's first byte, with only A-Z lowercased.
func extensionOf(name string) string {
	i := strings.LastIndexByte(name, '.')
	if i <= 0 {
		return ""
	}
	return asciiLower(name[i+1:])
}

// asciiLower lowercases the ASCII letters of s and leaves every other byte.
func asciiLower(s string) string {
	b := []byte(s)
	for i := range b {
		if b[i] >= 'A' && b[i] <= 'Z' {
			b[i] += 'a' - 'A'
		}
	}
	return string(b)
}

func validMediaType(s string) bool {
	if len(s) == 0 || len(s) > MaxMediaType {
		return false
	}
	typ, sub, ok := strings.Cut(s, "/")
	if !ok || strings.Contains(sub, "/") {
		return false
	}
	return validMediaTypePart(typ) && validMediaTypePart(sub)
}

// validMediaTypePart reports whether p is one valid part of a media type.
func validMediaTypePart(p string) bool {
	if len(p) < 1 || len(p) > 63 {
		return false
	}
	if !mediaTypeAlnum(p[0]) {
		return false
	}
	for i := 0; i < len(p); i++ {
		if !mediaTypeAlnum(p[i]) && !strings.ContainsRune("!#$&-^_.+", rune(p[i])) {
			return false
		}
	}
	return true
}

// mediaTypeAlnum reports whether b is an ASCII letter or digit.
func mediaTypeAlnum(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9'
}
