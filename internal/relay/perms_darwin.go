//go:build darwin

package relay

import (
	"errors"
	"fmt"
	"os"

	"github.com/wangzw/peers/pkg/macacl"
)

// macaclOthersMayWrite is macacl.OthersMayWrite; tests replace it.
var macaclOthersMayWrite = macacl.OthersMayWrite

// checkFileACL checks the file's macOS access control list against r.
func checkFileACL(f *os.File, r fileRule) error {
	grants, err := macaclOthersMayWrite(f, r.UID, relayRefusingRights)
	if err != nil {
		return fmt.Errorf("cannot read the access control list of %s: %w", f.Name(), err)
	}
	if !grants {
		return nil
	}
	gid, err := fileGID(f)
	if err != nil {
		return fmt.Errorf("cannot read the access control list of %s: %w", f.Name(), err)
	}
	return errors.New(aclText(f.Name(), ruleOfFile(r), r.expectedMode(), gid, "chmod -N"))
}
