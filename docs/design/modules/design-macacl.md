# macacl

`macacl` reads a macOS file's extended access control list and decides whether an entry lets a principal other than the owner write. It is the one implementation of that read and that decision, so the [SDK](sdk/design-sdk-transfer.md)'s receiving-directory check, [relay](design-relay.md)'s file checks and [config](design-config.md)'s root-only-writable rule judge every macOS access control list by the same rule. It is the package `github.com/wangzw/peers/pkg/macacl`, under `pkg/` rather than `internal/`, so that programs outside this module can import it.

The organizing mechanism is the entry decision: the caller names the rights that make the object writable for its purpose, and the package answers whether any allow entry of another principal grants one of them.

## Responsibilities

- Read the extended security information of an open file with `fgetattrlist` on the file's descriptor, so the decision sees the object that was opened and nothing reached by name.
- Map the file's owner uid to the account UUID that the kernel files that account's own access control entry against, with `mbr_uid_to_uuid`, without cgo.
- Decide each access control entry: an allow entry filed against a principal other than the owner that grants a right in the caller's refusing set refuses the file.
- Report the verdict as a boolean, and a failure to read or parse the list or to map the owner as an error whose text is the system's error.
- Provide the entry decision and the parser of the returned structure on every platform, so both are testable without a macOS file.

### Non-Responsibilities

- Does not choose which rights make a file writable for a purpose; the caller passes the refusing set.
- Does not check the file's owner, group or permission bits; the caller does.
- Does not read the `com.apple.system.Security` attribute, which only the superuser may read.
- Does not pass on a permission error: a failed read or mapping is an error, and the caller refuses the file.
- Does not judge Linux POSIX access control lists or any other platform's.

## External Interface Contract

```go
// Rights is a set of macOS access control list rights.
type Rights uint32

const (
	WriteData               Rights = 1 << 2
	Delete                  Rights = 1 << 4
	AppendData              Rights = 1 << 5
	DeleteChild             Rights = 1 << 6
	WriteAttributes         Rights = 1 << 8
	WriteExtendedAttributes Rights = 1 << 10
	WriteSecurity           Rights = 1 << 12
	TakeOwnership           Rights = 1 << 13
	GenericAll              Rights = 1 << 21
	GenericWrite            Rights = 1 << 23
)

// OthersMayWrite reports whether f's access control list grants a principal
// other than its owner a right in refusing. ownerUID is the file's owner uid.
func OthersMayWrite(f *os.File, ownerUID uint32, refusing Rights) (bool, error)

// EntryRefuses reports whether one entry refuses the object.
func EntryRefuses(allow bool, qualifier, owner [16]byte, rights, refusing Rights) bool
```

`OthersMayWrite` is available on macOS only; other platforms compile `Rights`, `EntryRefuses` and the unexported `aclFromAttr` and `filesecAllowsOtherWrite`, whose tests run there without a macOS file. The rights values are the `KAUTH_VNODE_*` and `KAUTH_ACE_GENERIC_*` bits of `<sys/kauth.h>`, which an entry's rights word uses. `EntryRefuses` is exported because it is the platform-independent decision on which `OthersMayWrite` is built, and the three callers' tests state their rights sets through it.

## Dependencies

The standard library, and on macOS `github.com/ebitengine/purego` and `golang.org/x/sys/unix`. Under `pkg/`, it references no package of this project and no package under `internal/`, so it is a leaf of the module dependency graph; the dependency check enforces that. It imports no cgo, because a release is built with `CGO_ENABLED=0`. `mbr_uid_to_uuid` is reached through purego's `Dlopen` and `Dlsym` rather than a hand-written assembly trampoline: `CGO_ENABLED=0` rules out cgo, and Go's linkname check refuses a hand-written trampoline's reference to a symbol the linker cannot otherwise reach, while purego resolves the symbol at run time without cgo.

## Core Data Structures

A macOS access control list is the `kauth_filesec` that `fgetattrlist` returns for the extended security information attribute:

| Field | Size | Meaning |
|---|---|---|
| magic | 4 bytes | `0x012cc16d` |
| owner UUID | 16 bytes | unused by the decision |
| group UUID | 16 bytes | unused by the decision |
| entry count | 4 bytes | number of `kauth_ace` structures, or `0xffffffff` for no list |
| flags | 4 bytes | unused by the decision |
| entries | 24 bytes each | principal UUID, flags, rights |

Each entry's flags hold its kind in the low four bits: permit is 1, deny is 2 and audit is 3. Only a permit entry refuses. The entry's rights word is compared with the caller's refusing set.

Four principals are well-known, listed in `<sys/kauth.h>`: the owner GUID (`abcd efab cdef abcd efab cdef 0000 000a`), the everybody GUID (`… 0000 000c`), the group GUID (`… 0000 0010`) and the nobody GUID (`… ffff fffe`). A file's own owner is instead filed under its account UUID, which `mbr_uid_to_uuid` returns for the owner uid. An entry filed against the well-known owner GUID or the account UUID is the owner's; one filed against the well-known everybody or group GUID names another principal; one filed against the well-known nobody GUID names no account and is ignored.

## Core Algorithms and Flows

### Reading the list

`OthersMayWrite` requests `ATTR_CMN_RETURNED_ATTRS` and `ATTR_CMN_EXTENDED_SECURITY` from `fgetattrlist` on the file's descriptor, first with a 4096-byte buffer and then with a 65536-byte one. The buffer's first word is its total length; the common attribute set follows, and the extended security information is a length-prefixed reference inside it. A file system that returns no extended security information yields no list and never refuses. A buffer that is short, whose magic is wrong, whose entry count exceeds the buffer or whose reference lies outside it is malformed and is an error.

### Deciding the entries

`OthersMayWrite` maps the owner uid to its account UUID only when a list is present. Every entry is offered to `EntryRefuses` with the caller's refusing set. The decision is:

```text
refuse when  allow
         and rights ∩ refusing ≠ ∅
         and qualifier ∉ { owner UUID, well-known owner, well-known nobody }
```

An entry that only applies through inheritance (`file_inherit`, `directory_inherit`, `only_inherit`) is an ordinary allow entry here: an inherited entry would give that principal the same right on the children a writer creates. An allow entry whose rights word is zero grants no right and is accepted, whatever the caller refuses. A deny entry never refuses.

### Mapping the owner

`mbr_uid_to_uuid` returns 0 on success and the error number itself on failure; it does not set `errno`. The cause of a failure is therefore the returned value. A uid with no account record is not a failure: the call returns a synthesized UUID of the form `ffffeeee-dddd-cccc-bbbb-aaaa` followed by the uid, which no access control entry can match, so the file is still judged by its entries.

## Error and Failure Semantics

`OthersMayWrite` returns `(false, nil)` for a file without an access control list and for a list whose entries all pass. It returns an error when `fgetattrlist` fails, when the buffer is malformed, or when `mbr_uid_to_uuid` fails; the error's text is the system's, and the caller refuses the file. It never converts a failure into a pass. `EntryRefuses` cannot fail.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Read the extended access control list | Implemented | `pkg/macacl/macacl_darwin.go` `OthersMayWrite`, `attrBuffer` |
| Parse the access control list | Implemented | `pkg/macacl/macacl.go` `aclFromAttr`, `filesecAllowsOtherWrite` |
| Map an owner uid to its account UUID | Implemented | `pkg/macacl/macacl_darwin.go` `accountUUID` |
| Decide one entry | Implemented | `pkg/macacl/macacl.go` `EntryRefuses` |
