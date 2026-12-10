package main

import (
	"encoding/json"
	"fmt"
	"io"
)

// runsResponse is the part of the list-workflow-runs API response the decision
// reads.
type runsResponse struct {
	WorkflowRuns []workflowRun `json:"workflow_runs"`
}

// workflowRun is one run of the response.
type workflowRun struct {
	Event      string `json:"event"`
	HeadSHA    string `json:"head_sha"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

// decide reports whether the run of event and sha may be skipped and returns
// the line to print about it. A push is skipped when the same workflow already
// completed a pull request run of the same commit with conclusion success;
// every other event runs in full. A response that cannot be read, such as the
// body of a failed API call, is not a reason to skip.
func decide(event, sha string, response io.Reader) (bool, string) {
	if event != "push" {
		return false, fmt.Sprintf("a %s run never skips", event)
	}
	var body runsResponse
	if err := json.NewDecoder(response).Decode(&body); err != nil {
		return false, fmt.Sprintf("warning: cannot read the workflow runs response: %v; not skipping", err)
	}
	for _, run := range body.WorkflowRuns {
		if run.Event == "pull_request" && run.Conclusion == "success" && run.HeadSHA == sha {
			return true, fmt.Sprintf("the pull request run %s passed on %s", run.HTMLURL, sha)
		}
	}
	return false, fmt.Sprintf("no successful pull request run of %s was found; not skipping", sha)
}
