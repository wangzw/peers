package relay

import (
	"math/bits"
	"strconv"
)

// iecUnits are the units FormatBytes chooses from beyond plain bytes, from the
// smallest to the largest.
var iecUnits = [...]string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}

// FormatBytes returns n bytes in IEC units for the relay's texts and tables.
// Values below 1024 are "<n> B". Otherwise it returns the largest of KiB, MiB,
// GiB, TiB, PiB and EiB whose value is at least 1, rounded half up to one
// decimal place, with a trailing ".0" left out.
func FormatBytes(n int64) string {
	if n < 1024 {
		return strconv.FormatInt(n, 10) + " B"
	}
	unit := 0
	factor := int64(1024)
	for unit+1 < len(iecUnits) && n >= factor*1024 {
		factor *= 1024
		unit++
	}
	hi, lo := bits.Mul64(uint64(n), 10)
	tenths, rem := bits.Div64(hi, lo, uint64(factor))
	if rem*2 >= uint64(factor) {
		tenths++
	}
	whole, frac := tenths/10, tenths%10
	if frac == 0 {
		return strconv.FormatUint(whole, 10) + " " + iecUnits[unit]
	}
	return strconv.FormatUint(whole, 10) + "." + strconv.FormatUint(frac, 10) + " " + iecUnits[unit]
}
