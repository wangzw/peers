// Command ci-skip decides whether a push to main may skip its CI run because
// the pull request run of the same commit already passed.
//
// It reads the response of the list-workflow-runs API from standard input and
// prints one line, skip=true or skip=false, to standard output. It prints one
// line to standard error naming the run it relies on, or the reason there is
// none. The event and commit come from flags; the workflow step that runs the
// command makes the authenticated API request and passes the response on.
package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	event := flag.String("event", "", "event that started the run, such as push or pull_request")
	sha := flag.String("sha", "", "commit the run is for")
	flag.Parse()
	skip, line := decide(*event, *sha, os.Stdin)
	_, _ = fmt.Fprintln(os.Stderr, line)
	if skip {
		fmt.Println("skip=true")
	} else {
		fmt.Println("skip=false")
	}
}
