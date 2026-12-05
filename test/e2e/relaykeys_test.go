//go:build e2e

package e2e

// relayKeyOf returns a relay API key of the valid form derived from seed, for a
// configuration whose relay never issued it.
func relayKeyOf(seed string) string {
	const alphabet = "0123456789abcdefghjkmnpqrstvwxyz"
	out := make([]byte, 0, 56)
	out = append(out, "prk_"...)
	for i := 0; len(out) < 56; i++ {
		out = append(out, alphabet[(int(seed[i%len(seed)])+i)%len(alphabet)])
	}
	return string(out)
}
