//go:build e2e_darwin || !e2e

package dsutil

// Query reports launchctl print's output for a domain and label and whether
// the query succeeded. A caller whose domain needs privileges supplies its own
// query.
type Query func(domain, label string) (string, bool)
