package main

import (
	"strings"
	"testing"
)

func TestDecide(t *testing.T) {
	const sha = "514a08ab52bf20a4112b444a955db77d8f74abdf"
	const url = "https://github.com/wangzw/peers/actions/runs/1"
	tests := []struct {
		name     string
		event    string
		sha      string
		response string
		wantSkip bool
		wantLine string
	}{
		{
			name:  "push with a successful pull request run",
			event: "push",
			sha:   sha,
			response: `{"workflow_runs":[
				{"event":"pull_request","head_sha":"` + sha + `","conclusion":"success","html_url":"` + url + `"}
			]}`,
			wantSkip: true,
			wantLine: url,
		},
		{
			name:  "push with only failed and cancelled pull request runs",
			event: "push",
			sha:   sha,
			response: `{"workflow_runs":[
				{"event":"pull_request","head_sha":"` + sha + `","conclusion":"failure","html_url":"https://example.test/1"},
				{"event":"pull_request","head_sha":"` + sha + `","conclusion":"cancelled","html_url":"https://example.test/2"}
			]}`,
			wantSkip: false,
			wantLine: "no successful pull request run",
		},
		{
			name:     "push with no runs",
			event:    "push",
			sha:      sha,
			response: `{"total_count":0,"workflow_runs":[]}`,
			wantSkip: false,
			wantLine: "no successful pull request run",
		},
		{
			name:  "push with a successful run of another commit",
			event: "push",
			sha:   sha,
			response: `{"workflow_runs":[
				{"event":"pull_request","head_sha":"0000000000000000000000000000000000000000","conclusion":"success","html_url":"https://example.test/other"}
			]}`,
			wantSkip: false,
			wantLine: "no successful pull request run",
		},
		{
			name:  "push with a successful run that is not a pull request",
			event: "push",
			sha:   sha,
			response: `{"workflow_runs":[
				{"event":"push","head_sha":"` + sha + `","conclusion":"success","html_url":"https://example.test/push"}
			]}`,
			wantSkip: false,
			wantLine: "no successful pull request run",
		},
		{
			name:  "pull request never skips",
			event: "pull_request",
			sha:   sha,
			response: `{"workflow_runs":[
				{"event":"pull_request","head_sha":"` + sha + `","conclusion":"success","html_url":"` + url + `"}
			]}`,
			wantSkip: false,
			wantLine: "never skips",
		},
		{
			name:  "workflow dispatch never skips",
			event: "workflow_dispatch",
			sha:   sha,
			response: `{"workflow_runs":[
				{"event":"pull_request","head_sha":"` + sha + `","conclusion":"success","html_url":"` + url + `"}
			]}`,
			wantSkip: false,
			wantLine: "never skips",
		},
		{
			name:     "unreadable API response",
			event:    "push",
			sha:      sha,
			response: "",
			wantSkip: false,
			wantLine: "warning: cannot read the workflow runs response",
		},
		{
			name:     "API error body",
			event:    "push",
			sha:      sha,
			response: `{"message":"Bad credentials","documentation_url":"https://docs.github.com/rest"}`,
			wantSkip: false,
			wantLine: "no successful pull request run",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			skip, line := decide(tt.event, tt.sha, strings.NewReader(tt.response))
			if skip != tt.wantSkip {
				t.Errorf("decide = %v, want %v", skip, tt.wantSkip)
			}
			if !strings.Contains(line, tt.wantLine) {
				t.Errorf("decide line = %q, want it to contain %q", line, tt.wantLine)
			}
		})
	}
}
