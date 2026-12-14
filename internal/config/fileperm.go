package config

import (
	"io/fs"

	"github.com/wangzw/peers/pkg/macacl"
)

// configFileRefusingRights is the macOS refusing set of the configuration file
// under the root-only-writable rule. It is the write set the design names; on
// macOS an allow entry that grants delete also refuses the file, because a
// delete right lets another account remove root's configuration.
const configFileRefusingRights = macacl.WriteData | macacl.AppendData |
	macacl.WriteAttributes | macacl.WriteExtendedAttributes |
	macacl.WriteSecurity | macacl.TakeOwnership | macacl.Delete |
	macacl.GenericAll | macacl.GenericWrite

func rootOnlyWritableFor(uid uint32, mode fs.FileMode) bool {
	return uid == 0 && mode.Perm()&0o022 == 0
}
