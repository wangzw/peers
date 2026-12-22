package harness

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestWaitBoundsCoverPolledToolCalls rejects a wait whose bound is shorter than
// the wait bound of the tool its callback calls.
func TestWaitBoundsCoverPolledToolCalls(t *testing.T) {
	root, err := repositoryRoot()
	if err != nil {
		t.Fatal(err)
	}
	violations, skips, checked := boundGuardWalk(t, filepath.Join(root, "test", "e2e"))
	if checked < 50 {
		t.Fatalf("checked only %d wait call sites, want at least 50; the walk is not seeing test/e2e", checked)
	}

	sort.Strings(violations)
	for _, violation := range violations {
		t.Error(violation)
	}
	if len(violations) > 0 {
		t.Errorf("%d wait bounds are shorter than the wait bound of the tool they call; use the tool's ToolWaitBound, or a product timer plus EventTimeout", len(violations))
	}

	boundGuardCheckSkips(t, skips)
	t.Logf("checked %d wait call sites, skipped %d", checked, len(skips))
}

// boundGuardWalk checks every wait call site under e2eDir and returns the
// violations it found, the sites it could not check and how many sites it
// checked.
func boundGuardWalk(t *testing.T, e2eDir string) (violations []string, skips []boundGuardSkipRecord, checked int) {
	t.Helper()
	var sources []boundGuardSource
	fset := token.NewFileSet()
	err := filepath.WalkDir(e2eDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if err != nil {
			return err
		}
		sources = append(sources, boundGuardSource{path: path, file: file})
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", e2eDir, err)
	}

	filesByDir := make(map[string][]boundGuardSource)
	for _, src := range sources {
		dir := filepath.Dir(src.path)
		filesByDir[dir] = append(filesByDir[dir], src)
	}

	for _, dirSources := range filesByDir {
		files := make([]*ast.File, len(dirSources))
		for i, src := range dirSources {
			files[i] = src.file
		}
		consts := boundGuardConsts(files)
		tools := boundGuardToolFuncs(files)
		dispatches := boundGuardDispatches(files, tools)
		for _, src := range dirSources {
			file := src.file
			closures := closureLiterals(file)
			sites := boundGuardCallSites(e2eDir, src.path, file)
			resolve := func(expr ast.Expr) map[string]bool {
				return boundGuardCallbackTools(expr, closures, tools)
			}
			ast.Inspect(file, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				name, ok := callName(call)
				if !ok {
					return true
				}
				site := sites[call]
				if dispatch, ok := dispatches[name]; ok && dispatch.boundPos >= 0 {
					if dispatch.boundPos >= len(call.Args) {
						boundGuardSkip(&skips, site, "the call passes no argument at the dispatch's bound position")
						return true
					}
					polled := boundGuardCloneTools(dispatch.tools)
					for _, at := range dispatch.callbackPositions {
						if at < len(call.Args) {
							boundGuardUnionTools(polled, resolve(call.Args[at]))
						}
					}
					if boundGuardCheck(t, fset, call, site, call.Args[dispatch.boundPos], name, polled, consts, &violations, &skips) {
						checked++
					}
					return true
				}
				if name != "EventuallyPoll" {
					return true
				}
				if len(call.Args) < 2 {
					boundGuardSkip(&skips, site, "the call passes no bound argument")
					return true
				}
				if boundGuardCheck(t, fset, call, site, call.Args[1], name, resolve(lastArg(call)), consts, &violations, &skips) {
					checked++
				}
				return true
			})
		}
	}
	return violations, skips, checked
}

type boundGuardSource struct {
	path string
	file *ast.File
}

// boundGuardSkipSite identifies a skipped wait call by its file, enclosing
// function, callee and position among the function's calls of that callee.
type boundGuardSkipSite struct {
	file     string
	function string
	callee   string
	ordinal  int
}

func (s boundGuardSkipSite) String() string {
	return fmt.Sprintf("%s: %s call %d of %s", s.file, s.function, s.ordinal, s.callee)
}

// boundGuardCallSites labels every call in file with its enclosing function and
// its position among that function's calls of the same name.
func boundGuardCallSites(e2eDir, path string, file *ast.File) map[*ast.CallExpr]boundGuardSkipSite {
	name := path
	if rel, err := filepath.Rel(e2eDir, name); err == nil {
		name = rel
	}
	name = filepath.ToSlash(name)
	sites := make(map[*ast.CallExpr]boundGuardSkipSite)
	var stack []ast.Node
	function := "(package)"
	counts := make(map[string]int)
	ast.Inspect(file, func(n ast.Node) bool {
		if n == nil {
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if _, ok := top.(*ast.FuncDecl); ok {
				function = "(package)"
				counts = make(map[string]int)
			}
			return true
		}
		stack = append(stack, n)
		if fn, ok := n.(*ast.FuncDecl); ok {
			function = fn.Name.Name
			counts = make(map[string]int)
			return true
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		callee, ok := callName(call)
		if !ok {
			return true
		}
		counts[callee]++
		sites[call] = boundGuardSkipSite{file: name, function: function, callee: callee, ordinal: counts[callee]}
		return true
	})
	return sites
}

// boundGuardDispatch describes a function whose wait bound is one of its
// parameters; boundPos is that position, or -1 when the function is not a
// dispatch.
type boundGuardDispatch struct {
	boundPos          int
	callbackPositions []int
	tools             map[string]bool
}

// boundGuardExternDurations resolves a duration constant a wait bound names from
// another package; the mcpserver and localclient entries are product timers the
// harness values do not cover.
var boundGuardExternDurations = map[string]time.Duration{
	"EventTimeout":            EventTimeout,
	"ToolCallWaitBound":       ToolCallWaitBound,
	"ListAgentsWaitBound":     ListAgentsWaitBound,
	"ListAgentsPollBound":     ListAgentsPollBound,
	"TopicCallWaitBound":      TopicCallWaitBound,
	"TopicCallPollBound":      TopicCallPollBound,
	"RegistrationReportBound": RegistrationReportBound,
	"HandlerRPCPollBound":     HandlerRPCPollBound,
	"SendMessagePollBound":    SendMessagePollBound,
	"ConnectBrokerPollBound":  ConnectBrokerPollBound,
	"PollInterval":            PollInterval,
	"FastReconnectMax":        FastReconnectMax,
	"FastDialTimeout":         FastDialTimeout,
	"SystemRetryDeadline":     10 * time.Second, // localclient.SystemRetryDeadline
	"RegistrationBackoffCap":  5 * time.Second,  // the registration runtime's capped reconnect delay
}

// boundGuardCheck compares call's bound with the wait bound of each tool in
// polled, recording a skip and returning false when the tool or the bound cannot
// be resolved; a caller must not count that site as checked.
func boundGuardCheck(t *testing.T, fset *token.FileSet, call *ast.CallExpr, site boundGuardSkipSite, boundExpr ast.Expr, owner string, polled map[string]bool, consts map[string]ast.Expr, violations *[]string, skips *[]boundGuardSkipRecord) bool {
	t.Helper()
	if len(polled) == 0 {
		boundGuardSkip(skips, site, "the callback polls no statically resolvable tool")
		return false
	}
	bound, ok := boundGuardDuration(boundExpr, consts, map[string]bool{})
	if !ok {
		boundGuardSkip(skips, site, "the bound is not a static duration")
		return false
	}
	// EventuallyPoll lifts a short bound to ToolCallWaitBound, so the check
	// compares the lifted value; a slower tool still exceeds it.
	if bound < ToolCallWaitBound {
		bound = ToolCallWaitBound
	}
	var slowest string
	var need time.Duration
	for tool := range polled {
		if want := ToolWaitBound(tool); want > need {
			need = want
			slowest = tool
		}
	}
	if need == 0 {
		boundGuardSkip(skips, site, "the callback polls no tool with a known handler bound")
		return false
	}
	if bound >= need {
		return true
	}
	tools := make([]string, 0, len(polled))
	for tool := range polled {
		tools = append(tools, tool)
	}
	sort.Strings(tools)
	*violations = append(*violations, fmt.Sprintf(
		"%s: %s waits %s for %v, shorter than the %s wait bound (%s); a single stalled call can consume the wait",
		fset.Position(call.Lparen), owner, bound, tools, slowest, need))
	return true
}

func boundGuardSkip(skips *[]boundGuardSkipRecord, site boundGuardSkipSite, reason string) {
	*skips = append(*skips, boundGuardSkipRecord{site: site, reason: reason})
}

// boundGuardSkipRecord registers one skipped wait call site and why the guard
// cannot check it.
type boundGuardSkipRecord struct {
	site   boundGuardSkipSite
	reason string
}

func boundGuardSkipAt(file, function, callee string, ordinal int, reason string) boundGuardSkipRecord {
	return boundGuardSkipRecord{
		site:   boundGuardSkipSite{file: file, function: function, callee: callee, ordinal: ordinal},
		reason: reason,
	}
}

// boundGuardExpectedSkips lists every wait call site TestWaitBoundsCoverPolledToolCalls
// cannot check, each with its reason; a skip without a record and a record whose
// site the walk did not skip both fail the test, and a record whose bound is not
// static states the hand-checked conclusion in the form "bound is not static:
// ... checked by hand".
var boundGuardExpectedSkips = []boundGuardSkipRecord{
	boundGuardSkipAt("file_path_test.go", "filePathWaitCondition", "EventuallyPoll", 1, "bound is not static: the helper's bound parameter is checked at every caller's site, which the walk does; checked by hand"),
	boundGuardSkipAt("file_path_test.go", "filePathAwaitCompleted", "filePathWaitCondition", 1, "bound is not static: the helper's bound parameter is checked at every caller's site, which the walk does; checked by hand"),
	boundGuardSkipAt("adapter_remote_test.go", "TestAdapterAcrossHosts", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("adapter_remote_test.go", "TestAdapterAcrossHosts", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("adapter_remote_test.go", "TestAdapterRemoteSendFaults", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("adapter_remote_test.go", "TestAdapterRemoteSendFaults", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("adapter_remote_test.go", "TestAdapterRemoteSendFaults", "srWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("adapter_remote_test.go", "TestAdapterRemoteSendFaults", "srWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("adapter_remote_test.go", "TestAdapterRemoteSendFaults", "srWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("adapter_remote_test.go", "TestAdapterRemoteSendFaults", "srWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "aaStartBase", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "aaStartBase", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging093_UniqueAddressAlwaysRoutes", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging093_UniqueAddressAlwaysRoutes", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging093_UniqueAddressAlwaysRoutes", "vrWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging094_PrefixNamesABroker", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging094_PrefixNamesABroker", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging094_PrefixNamesABroker", "EventuallyPoll", 1, "bound is not static: discBound(2) adds the discovery timer to EventTimeout, checked by hand"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging097_BrokerReadAfterHash", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging097_BrokerReadAfterHash", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging095_AmbiguousFingerprintPrefix", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging095_AmbiguousFingerprintPrefix", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging096_DisplayAddressOverSharedAlias", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging096_DisplayAddressOverSharedAlias", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging101_AliasThatIsAnotherPeersPrefix", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging101_AliasThatIsAnotherPeersPrefix", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging100_InteroperationWith063", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging100_InteroperationWith063", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging100_InteroperationWith063", "vrWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("agent_addresses_test.go", "TestREQAgentMessaging100_InteroperationWith063", "vrWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("address_command_test.go", "TestREQAgentMessaging144_AddressCommandPrintsSenderField", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("address_command_test.go", "TestREQAgentMessaging144_AddressCommandPrintsSenderField", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("address_command_test.go", "TestREQAgentMessaging145_AddressCommandRefuses", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("address_command_test.go", "TestREQAgentMessaging145_AddressCommandRefuses", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 11, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitConnected", 12, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("addresses_test.go", "TestAdvertisedAddresses", "adWaitPeerAddresses", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitConnected", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestAliases", "alWaitPeerCount", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "TestLongHostnameAlias", "alWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("aliases_test.go", "alWaitSelfSuffix", "EventuallyPoll", 1, "the bound is not a static duration"),
	boundGuardSkipAt("aliases_test.go", "alWaitAgentSuffix", "EventuallyPoll", 1, "bound is not static: caller-provided, every caller passes ListAgentsWaitBound 48s for list_agents (48s), checked by hand"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitBroker", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitBroker", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("card_exchange_test.go", "TestCardExchange", "discWaitBroker", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "chatAwaitRegistered", "chatAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "chatOp", "chatAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "chatStartNew", "chatAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "chatStartResume", "chatAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "chatStartNewWithTopics", "chatAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "chatExpectMessage", "chatAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTopicsAndLineMode", "chatAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTopicsAndLineMode", "chatAwait", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTopicsAndLineMode", "chatAwait", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTopicsAndLineMode", "chatAwait", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTopicsAndLineMode", "chatAwait", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTopicsAndLineMode", "chatAwait", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTopicsAndLineMode", "chatAwaitFrom", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTopicsAndLineMode", "chatAwaitFrom", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTwoHosts", "chatAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("chat_test.go", "TestChatTwoHosts", "chatAwait", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("file_receive_test.go", "fileRecvChatNotice", "chatAwaitFrom", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("file_receive_test.go", "fileRecvAwaitDriverFile", "sdkAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("file_receive_test.go", "TestREQFileTransfer077_CommandLineCommands", "chatAwaitFrom", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("file_receive_test.go", "TestREQFileTransfer077_CommandLineCommands", "chatAwaitFrom", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("file_receive_test.go", "TestREQFileTransfer077_CommandLineCommands", "chatAwaitFrom", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("file_receive_test.go", "TestREQFileTransfer077_CommandLineCommands", "chatAwaitFrom", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("file_receive_test.go", "TestREQFileTransfer077_CommandLineCommands", "chatAwaitFrom", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 11, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 12, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 13, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_cluster_test.go", "TestConfigToolsCluster", "pkWaitConnected", 14, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "alWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "alWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 11, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("config_tools_test.go", "TestConfigTools", "ctWaitConfigValue", 12, "the callback polls no statically resolvable tool"),
	// The darwinservice sites below wait on a callback that checks launchd state
	// or whether a file exists rather than polling a tool, so the walk resolves
	// no tool for them and cannot compare the bound with a tool wait bound. The
	// system package repeats the same launchd and file checks under root.
	boundGuardSkipAt("darwinservice/dsutil/relogin.go", "BootstrapAfterBootout", "WaitForUnloaded", 1, "the callback polls no statically resolvable tool"),                                                 // WaitForUnloaded runs the launchctl print query passed as q, not a tool
	boundGuardSkipAt("darwinservice/dsutil/relogin_test.go", "TestBootstrapAfterBootoutWaitsForTheJobToLeaveLaunchd", "BootstrapAfterBootout", 1, "the callback polls no statically resolvable tool"),      // the call passes fakeLaunchd.query to WaitForUnloaded, not a tool
	boundGuardSkipAt("darwinservice/install_summary_test.go", "TestREQBrokerConfig050_UserServiceInstallPrintsSummary", "waitForFile", 1, "the callback polls no statically resolvable tool"),              // waitForFile stats userAuditPath with os.Stat
	boundGuardSkipAt("darwinservice/install_summary_test.go", "TestREQBrokerConfig050_UserServiceInstallPrintsSummary", "waitForFile", 2, "the callback polls no statically resolvable tool"),              // waitForFile stats userRunLogPath with os.Stat
	boundGuardSkipAt("darwinservice/relay_test.go", "exerciseRelayService", "waitForNewRelayPID", 1, "the callback polls no statically resolvable tool"),                                                   // relayPID reads the pid from launchctl print
	boundGuardSkipAt("darwinservice/relay_test.go", "exerciseRelayService", "waitForRelayGone", 1, "the callback polls no statically resolvable tool"),                                                     // relayPID reads the pid from launchctl print
	boundGuardSkipAt("darwinservice/relay_test.go", "exerciseRelayService", "waitForRelayGone", 2, "the callback polls no statically resolvable tool"),                                                     // relayPID reads the pid from launchctl print
	boundGuardSkipAt("darwinservice/system/install_summary_test.go", "TestREQBrokerConfig050_SystemServiceInstallPrintsSummary", "waitForRootFile", 1, "the callback polls no statically resolvable tool"), // waitForRootFile stats the audit path
	boundGuardSkipAt("darwinservice/system/install_summary_test.go", "TestREQBrokerConfig050_SystemServiceInstallPrintsSummary", "waitForRootFile", 2, "the callback polls no statically resolvable tool"), // waitForRootFile stats the run log
	boundGuardSkipAt("darwinservice/system/relay_test.go", "exerciseRelayService", "waitForNewRelayPID", 1, "the callback polls no statically resolvable tool"),                                            // relayPID reads the pid from launchctl print
	boundGuardSkipAt("darwinservice/system/relay_test.go", "exerciseRelayService", "waitForRelayGone", 1, "the callback polls no statically resolvable tool"),                                              // relayPID reads the pid from launchctl print
	boundGuardSkipAt("darwinservice/system/relay_test.go", "exerciseRelayService", "waitForRelayGone", 2, "the callback polls no statically resolvable tool"),                                              // relayPID reads the pid from launchctl print
	boundGuardSkipAt("darwinservice/system/relay_test.go", "TestRelayUpdateLaunchd", "waitForNewRelayPID", 1, "the callback polls no statically resolvable tool"),                                          // relayPID reads the pid from launchctl print
	boundGuardSkipAt("darwinservice/system/relay_test.go", "TestRelayUpdateLaunchd", "waitForRelayGone", 1, "the callback polls no statically resolvable tool"),                                            // relayPID reads the pid from launchctl print
	boundGuardSkipAt("degraded_run_test.go", "TestDegradedRun", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("degraded_run_test.go", "TestDegradedRun", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("degraded_run_test.go", "TestDegradedRun", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("degraded_run_test.go", "TestDegradedRun", "srWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("degraded_run_test.go", "TestDegradedRun", "srWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardFollowsAddressChange", "dadWaitCardAddresses", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardFollowsAddressChange", "dadWaitCardAt", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardShowsConfiguredAddresses", "adWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardShowsConfiguredAddresses", "adWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardShowsConfiguredAddresses", "adWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardShowsConfiguredAddresses", "dadWaitCardAddresses", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardShowsConfiguredAddresses", "dadWaitCardAddresses", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardShowsConfiguredAddresses", "dadWaitPeerAddresses", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestCardShowsConfiguredAddresses", "dadWaitPeerAddresses", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "TestNoDialToCardAddress", "dadWaitCardAt", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "dadCluster", "adWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_address_test.go", "dadCluster", "adWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_expiry_test.go", "TestCardExpiresAfterSevenDays", "dxWaitCard", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_expiry_test.go", "TestCardRenewedDaily", "dxWaitCard", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_hostile_test.go", "TestDirectoryHoldsRapidRecordReplacement", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_hostile_test.go", "TestDirectoryMalformedDirectAddress", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_hostile_test.go", "TestDirectoryPerLinkLimit", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_hostile_test.go", "TestDirectoryRejectsExportedCards", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_hostile_test.go", "TestDirectoryRejectsTamperedCards", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_hostile_test.go", "TestDirectoryRejectsUnpairedSource", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_hostile_test.go", "TestDirectoryUnknownAddressKind", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "TestDiscoveryCardReachesWholeNetwork", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "TestDiscoveryCardReachesWholeNetwork", "discWaitBroker", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "TestDiscoveryNoDialToCardHolder", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "TestDiscoveryPrivateBrokerLearnsCards", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "TestDiscoveryPrivateByDefault", "EventuallyPoll", 2, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "TestDiscoveryPublicWithoutListen", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "TestDiscoveryRevokeWithin60s", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "TestDiscoveryRevokeWithin60s", "discWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "TestPublicTopicFollowsLastMember", "discWaitPublicTopic", 1, "bound is not static: discBound(1) = 1*1s + EventTimeout = 31s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "TestPublicTopicFollowsLastMember", "discWaitPublicTopic", 2, "bound is not static: discBound(1) = 1*1s + EventTimeout = 31s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "TestPublicTopicFollowsLastMember", "discWaitPublicTopicGone", 1, "bound is not static: discBound(1) = 1*1s + EventTimeout = 31s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "TestPublicTopicFollowsLastMember", "discWaitPublicTopicGone", 2, "bound is not static: discBound(1) = 1*1s + EventTimeout = 31s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "TestPublicTopicGoneWhenBrokerPrivate", "discWaitPublicTopic", 1, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "TestPublicTopicGoneWhenBrokerPrivate", "discWaitPublicTopic", 2, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "TestPublicTopicGoneWhenBrokerPrivate", "discWaitPublicTopicGone", 1, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "TestPublicTopicVisibleAcrossNetwork", "EventuallyPoll", 1, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "discCallOK", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "discPair", "discWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "discPair", "discWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("discovery_test.go", "discWaitPublicTopic", "EventuallyPoll", 1, "bound is not static: caller-provided, callers pass discBound(1) 31s or discBound(2) 32s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("discovery_test.go", "discWaitPublicTopicGone", "EventuallyPoll", 1, "bound is not static: caller-provided, callers pass discBound(1) 31s or discBound(2) 32s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("harness/wait.go", "WaitConnected", "EventuallyPoll", 1, "bound is not static: liftWaitBound(bound, list_brokers) is at least ToolWaitBound 28s for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("harness/wait.go", "WaitRegistered", "EventuallyPoll", 1, "bound is not static: liftWaitBound(bound, list_agents) is at least ListAgentsWaitBound 48s for list_agents (48s), checked by hand"),
	boundGuardSkipAt("harness/relaythrottle_test.go", "TestWaitRelayThrottledRecordReadsPastTheTransfer", "WaitRelayThrottledRecord", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("harness/wait_test.go", "TestCallUntilOKDoesNotRetryTransportError", "CallUntilOK", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("harness/wait_test.go", "TestCallUntilOKRetriesToolError", "CallUntilOK", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("harness/wait_test.go", "TestEventuallyPollKeepsLongerBound", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("harness/wait_test.go", "TestEventuallyPollLiftsBoundAndPassesDeadline", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("harness/oracle_test.go", "TestEventuallyStatusRetriesATransportError", "EventuallyStatus", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_collaborate_test.go", "TestJourneyCollaborateInTopic", "collabWaitPeer", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_collaborate_test.go", "TestJourneyCollaborateInTopic", "collabWaitPeer", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_human_test.go", "humanPairedHosts", "pairWaitOraclePeer", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_human_test.go", "humanPairedHosts", "pairWaitOraclePeer", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_pair_test.go", "TestJourneyPairBrokers", "pairWaitOraclePeer", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_pair_test.go", "TestJourneyPairBrokers", "pairWaitOraclePeer", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_pair_test.go", "TestJourneyPairBrokers", "pairWaitOraclePeer", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_pair_test.go", "TestJourneyPairBrokers", "pairWaitOraclePeer", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_public_broker_test.go", "TestJourneyConnectPublicBroker", "EventuallyPoll", 1, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("journey_public_broker_test.go", "TestJourneyConnectPublicBroker", "EventuallyPoll", 3, "bound is not static: max(discBound(1), ListAgentsWaitBound) = 48s for list_agents (48s), raised from 31s, checked by hand"),
	boundGuardSkipAt("journey_public_broker_test.go", "TestJourneyConnectPublicBroker", "EventuallyPoll", 5, "bound is not static: max(discBound(1), ListAgentsWaitBound) = 48s for list_agents (48s), raised from 31s, checked by hand"),
	boundGuardSkipAt("journey_public_broker_test.go", "TestJourneyConnectPublicBroker", "EventuallyPoll", 6, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("journey_public_broker_test.go", "TestJourneyConnectPublicBroker", "EventuallyPoll", 7, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("journey_public_broker_test.go", "TestJourneyConnectPublicBroker", "journeyWaitPeer", 1, "bound is not static: discBound(1) = 1*1s + EventTimeout = 31s for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("journey_public_broker_test.go", "journeyCallOK", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("journey_public_broker_test.go", "journeyWaitPeer", "EventuallyPoll", 1, "bound is not static: caller-provided, callers pass discBound(1) 31s or EventTimeout 30s for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("json_output_test.go", "TestJSONOutputPairing", "lkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("json_output_test.go", "TestJSONOutputPairing", "lkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_grace_test.go", "TestLinkGraceRedial", "lkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_grace_test.go", "TestLinkGraceRedial", "lkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_grace_test.go", "TestLinkGraceRedial", "lkWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_grace_test.go", "TestLinkGraceRedial", "lkWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "lrwWaitStopped", "EventuallyPoll", 1, "the bound is not a static duration"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialWindowRestart", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialWindowRestart", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialWindowStops", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialWindowStops", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialForKey", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialForKey", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialForKey", "srWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialForKey", "srWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialForKey", "srWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialForKeyConstraint", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_window_test.go", "TestLinkRedialForKeyConstraint", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "lrcWaitToolBroker", "EventuallyPoll", 1, "bound is not static: the helper's bound parameter is checked at every caller's site, which the walk does; checked by hand"),
	boundGuardSkipAt("link_redial_commands_test.go", "lrcWaitConnectedTool", "lrcWaitToolBroker", 1, "bound is not static: the helper's bound parameter is checked at every caller's site, which the walk does; checked by hand"),
	boundGuardSkipAt("link_redial_commands_test.go", "lrcWaitStopped", "lrcWaitToolBroker", 1, "bound is not static: the helper's bound parameter is checked at every caller's site, which the walk does; checked by hand"),
	boundGuardSkipAt("link_redial_commands_test.go", "lrcObserveStopWindow", "lrcWaitStopped", 1, "bound is not static: passes harness.ToolWaitBound(list_brokers) (28s) for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialAcceptor", "lrcWaitToolBroker", 1, "bound is not static: passes harness.ToolWaitBound(list_brokers) (28s) for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing093_RedialAfterRejection", "lrcWaitToolBroker", 2, "bound is not static: passes harness.ToolWaitBound(list_brokers) (28s) for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialStoppedDialer", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialStoppedDialer", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialStoppedDialer", "srWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialStoppedDialer", "srWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialStoppedDialer", "srWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialStoppedDialer", "srWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialAcceptor", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialAcceptor", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialAcceptor", "srWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing082_RedialAcceptor", "srWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing083_RedialOutcomes", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing083_RedialOutcomes", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing083_RedialOutcomes", "srWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing083_RedialOutcomes", "srWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing084_RedialJSON", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing084_RedialJSON", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing093_RedialAfterRejection", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing093_RedialAfterRejection", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing035_CardPeerRemedy", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_redial_commands_test.go", "TestREQBrokerPairing035_CardPeerRemedy", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 11, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 12, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 13, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 14, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 15, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 16, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinks", "lkWaitConnected", 17, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinksRestartWithTwoPeers", "lkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinksRestartWithTwoPeers", "lkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinksSourceFlood", "lkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinksSourceFlood", "lkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinksSourceFlood", "lkWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinksSourceFlood", "lkWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinksSourceFlood", "lkWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("links_test.go", "TestLinksSourceFlood", "lkWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "EventuallyPoll", 2, "bound is not static: harness.ToolWaitBound(send_message) = 2*SendMessagePollBound = 68s for send_message (68s), checked by hand"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "lkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "lkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "lkWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "lkWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "lkWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "lkWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "lkWaitConnected", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOffline", "lkWaitConnected", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOfflineDirectory", "EventuallyPoll", 1, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOfflineDirectory", "EventuallyPoll", 2, "bound is not static: discBound(2) = 2*1s + EventTimeout = 32s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOfflineDirectory", "lkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOfflineDirectory", "lkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOfflineDirectory", "lkWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("offline_test.go", "TestBrokerOfflineDirectory", "lkWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("pairing_keys_test.go", "TestPairingKeys", "pkWaitConnected", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 11, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peers_file_upgrade_test.go", "TestREQBrokerConfig173_EarlierPeersFile", "pairWaitOraclePeer", 12, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("repeated_aliases_test.go", "TestRepeatedAliases", "raWaitPeerAliases", 11, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_cards_test.go", "TestREQBrokerDiscovery021_RelayAddressUsableWithKey", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_grace_test.go", "TestRelayGraceLastAddressFirst", "lkWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_grace_test.go", "TestRelayGraceLastAddressFirst", "lkWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_pairing_test.go", "TestRelayAddressFirstInPrompt", "ctWaitConfigValue", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_paths_test.go", "rpkWaitPath", "EventuallyPoll", 1, "bound is not static: caller-provided, callers pass rpkProbeBound (1m + 5s + 14s + 3s = 82s), EventTimeout 30s or 30s for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("relay_paths_test.go", "TestRelayLinkPaths", "rpkWaitPathList", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_paths_test.go", "TestRelayLinkPaths", "rpkWaitPathList", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_paths_test.go", "TestRelayLinkPaths", "rpkWaitPathList", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_paths_test.go", "TestRelayDirectProbeOff", "rpkWaitPathList", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_waits_test.go", "rwcRegistrationWaitCap", "rwcRegistrationLegs", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_waits_test.go", "rwcRegistrationWaitCap", "rwcRegistrationLegs", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_waits_test.go", "rwcRelinkWaitCap", "rwcWaitDials", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_waits_test.go", "rwcRelinkWaitCap", "rwcWaitDials", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("relay_registration_return_test.go", "TestRelayRegistrationReturnRedials", "rgrWaitPeerConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("security_test.go", "TestLinkEncrypted", "secWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("security_test.go", "TestLinkEncrypted", "secWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("security_test.go", "TestPrivateTopicNamesStayHome", "secWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("security_test.go", "TestPrivateTopicNamesStayHome", "secWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("send_remote_test.go", "TestRemoteSendFaults", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("send_remote_test.go", "TestRemoteSendFaults", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("send_remote_test.go", "TestRemoteSendFaults", "srWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("send_remote_test.go", "TestRemoteSendFaults", "srWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("send_remote_test.go", "TestRemoteSendFaults", "srWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("send_remote_test.go", "TestRemoteSendFaults", "srWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("send_remote_test.go", "TestRemoteSendInboundQuota", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("send_remote_test.go", "TestRemoteSendInboundQuota", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	// The SDK probe's waits read the probe's output lines rather than polling a
	// tool, so the walk resolves no tool for them.
	boundGuardSkipAt("sdk_test.go", "sdkOp", "sdkAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("sdk_test.go", "sdkWaitPhase", "sdkAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("sdk_test.go", "sdkWaitMessage", "sdkAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("sdk_test.go", "TestSDKSameHost", "sdkAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("sdk_test.go", "TestSDKSameHost", "sdkAwaitFrom", 1, "the callback polls no statically resolvable tool"),
	// The status division test's waits poll list_brokers through discList,
	// which the walk cannot resolve. sdWaitPeer's callers pass
	// harness.EventTimeout (30s) and discWaitBroker's caller passes
	// discBound(2) (32s), each at least list_brokers' 28s ToolWaitBound,
	// checked by hand.
	boundGuardSkipAt("status_division_test.go", "TestStatusAndBrokerListDivision", "discWaitBroker", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("status_division_test.go", "TestStatusAndBrokerListDivision", "sdWaitPeer", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("status_division_test.go", "TestStatusAndBrokerListDivision", "sdWaitPeer", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("status_division_test.go", "TestStatusAndBrokerListDivision", "sdWaitPeer", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("status_division_test.go", "TestStatusAndBrokerListDivision", "sdWaitPeer", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("status_division_test.go", "TestStatusAndBrokerListDivision", "sdWaitPeer", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("status_division_test.go", "TestStatusAndBrokerListDivision", "sdWaitPeer", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("syscontainer/pair_test.go", "TestPairAwaitReadsTheOtherHostsFile", "PairAwait", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("topics_local_test.go", "topicsWaitJoinedSetWithin", "EventuallyPoll", 1, "bound is not static: caller-provided, callers pass TopicCallWaitBound 28s or EventTimeout 30s for list_topics (28s), checked by hand"),
	boundGuardSkipAt("visibility_remote_test.go", "TestRemoteVisibility", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("visibility_remote_test.go", "TestRemoteVisibility", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("visibility_remote_test.go", "TestRemoteVisibility", "vrWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("visibility_remote_test.go", "TestRemoteVisibility", "vrWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "rsWaitReconnected", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "rsWaitReconnected", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 7, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 8, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 9, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("reachability_send_test.go", "TestReachabilitySends", "srWaitConnected", 10, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peer_reachability_list_test.go", "prWaitListings", "EventuallyPoll", 1, "bound is not static: caller-provided, every caller passes harness.EventTimeout (30s) for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("peer_reachability_list_test.go", "TestPeerReachabilityListed", "srWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("peer_reachability_list_test.go", "TestPeerReachabilityListed", "srWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("opencode_test.go", "TestOpencodeAgentType", "vrWaitConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("opencode_test.go", "TestOpencodeAgentType", "vrWaitConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("visibility_remote_test.go", "TestRemoteVisibility", "vrWaitConnected", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("visibility_remote_test.go", "TestRemoteVisibility", "vrWaitConnected", 6, "the callback polls no statically resolvable tool"),
	// The Broker data-file scenario waits for the set-aside files the name-owner
	// save loop writes; its callback lists the data directory rather than
	// polling a tool.
	boundGuardSkipAt("broker_data_files_test.go", "TestBrokerKeepsThreeNewestNameOwnerSetAsides", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	// The sweep scenario waits for A to list its one paired peer before it reads
	// peers.json; the helper's callback polls through alPeers, which the walk
	// cannot resolve.
	boundGuardSkipAt("broker_data_files_test.go", "TestBrokerSweepsStaleTemporariesAtStart", "alWaitPeerCount", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("session_continuation_test.go", "TestLocalSessionRestartMemoryOrder", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("system/session_continuation_test.go", "sysWaitTopics", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("system/session_continuation_test.go", "sysWaitNoAgent", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	// The link startup-dial and opener-path tests read dial-proxy records and
	// the local interface rather than polling a tool inside these waits.
	boundGuardSkipAt("link_startup_dial_test.go", "lsdWaitPeer", "EventuallyPoll", 1, "bound is not static: caller-provided, every caller passes harness.EventTimeout (30s) or a longer product-timer bound for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("link_startup_dial_test.go", "lsdWaitConnected", "lsdWaitPeer", 1, "bound is not static: forwards the caller's bound for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("link_startup_dial_test.go", "lsdWaitLinkState", "lsdWaitPeer", 1, "bound is not static: forwards the caller's bound for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("link_startup_dial_test.go", "lsdWaitAdvertised", "lsdWaitPeer", 1, "bound is not static: forwards the caller's bound for list_brokers (28s), checked by hand"),
	boundGuardSkipAt("link_startup_dial_test.go", "TestREQBrokerPairing085_StartupDialDirect", "lsdWaitOpenLink", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_dial_test.go", "TestREQBrokerPairing085_StartupDialDirect", "lsdWaitOpenLink", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_dial_test.go", "TestREQBrokerPairing085_StartupDialRelay", "lsdWaitOpenLink", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_dial_test.go", "TestREQBrokerPairing085_StartupDialRelay", "lsdWaitOpenLink", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_dial_test.go", "TestREQBrokerPairing085_PersistenceDirectory", "lsdWaitOpenLink", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_addresses_test.go", "runREQBrokerPairing086Direct", "lsdWaitOpenLink", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_addresses_test.go", "runREQBrokerPairing086Direct", "lsdWaitOpenLink", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_addresses_test.go", "runREQBrokerPairing086Direct", "lsdWaitOpenLink", 3, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_addresses_test.go", "runREQBrokerPairing086Direct", "lsdWaitOpenLink", 4, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_addresses_test.go", "runREQBrokerPairing086Direct", "lsdWaitOpenLink", 5, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_addresses_test.go", "runREQBrokerPairing086Direct", "lsdWaitOpenLink", 6, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_startup_addresses_test.go", "TestREQBrokerPairing086_Relay", "lsdWaitOpenLink", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_round_bounds_test.go", "TestREQBrokerPairing088", "lsdWaitOracleConnected", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_round_bounds_test.go", "TestREQBrokerPairing088", "lsdWaitOracleConnected", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_opener_paths_test.go", "TestREQRelay136", "lsdWaitOpenLink", 1, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_opener_paths_test.go", "TestREQRelay136", "lsdWaitOpenLink", 2, "the callback polls no statically resolvable tool"),
	boundGuardSkipAt("link_opener_paths_test.go", "TestREQFileTransfer121", "lsdWaitOpenLink", 1, "the callback polls no statically resolvable tool"),
}

// boundGuardNotStaticReason is the reason the walk records for a wait whose
// bound it cannot evaluate; a hand-checked record replaces it with
// boundGuardHandCheckedPrefix and the conclusion.
const (
	boundGuardNotStaticReason   = "the bound is not a static duration"
	boundGuardHandCheckedPrefix = "bound is not static:"
)

func boundGuardCheckSkips(t *testing.T, skips []boundGuardSkipRecord) {
	t.Helper()
	for _, problem := range boundGuardSkipProblems(skips, boundGuardExpectedSkips) {
		t.Error(problem)
	}
}

// boundGuardSkipProblems returns one message per skipped site without a record,
// record whose site the walk did not skip, record with an empty reason and
// record whose reason does not match the walk's.
func boundGuardSkipProblems(skips, expected []boundGuardSkipRecord) []string {
	var problems []string
	actual := make(map[boundGuardSkipSite]string, len(skips))
	for _, skip := range skips {
		actual[skip.site] = skip.reason
	}
	if len(skips) != len(expected) {
		problems = append(problems, fmt.Sprintf("the walk recorded %d skipped wait call sites, boundGuardExpectedSkips lists %d", len(skips), len(expected)))
	}
	expectedBySite := make(map[boundGuardSkipSite]boundGuardSkipRecord, len(expected))
	for _, record := range expected {
		if record.reason == "" {
			problems = append(problems, fmt.Sprintf("boundGuardExpectedSkips lists %s with an empty reason", record.site))
		}
		expectedBySite[record.site] = record
	}
	for _, skip := range skips {
		record, ok := expectedBySite[skip.site]
		if !ok {
			problems = append(problems, fmt.Sprintf("unregistered wait bound skip, add it to boundGuardExpectedSkips with its reason: %s: %s", skip.site, skip.reason))
			continue
		}
		if skip.reason != record.reason && (skip.reason != boundGuardNotStaticReason || !strings.HasPrefix(record.reason, boundGuardHandCheckedPrefix)) {
			problems = append(problems, fmt.Sprintf("boundGuardExpectedSkips records %s with reason %q, but the walk recorded %q", skip.site, record.reason, skip.reason))
		}
	}
	for _, record := range expected {
		if _, ok := actual[record.site]; !ok {
			problems = append(problems, fmt.Sprintf("boundGuardExpectedSkips lists a skip the walk did not record, remove the stale entry: %s: %s", record.site, record.reason))
		}
	}
	return problems
}

// boundGuardDuration evaluates expr as a duration, understanding integer
// literals, time units, arithmetic, the max and min builtins, package-level
// constants in consts and the harness, mcpserver and localclient constants above.
func boundGuardDuration(expr ast.Expr, consts map[string]ast.Expr, stack map[string]bool) (time.Duration, bool) {
	value, ok := boundGuardValue(expr, consts, stack)
	if !ok || !value.duration {
		return 0, false
	}
	return time.Duration(value.count), true
}

// boundGuardNumber is an evaluated number, either a plain count or a duration
// in nanoseconds.
type boundGuardNumber struct {
	count    int64
	duration bool
}

func boundGuardValue(expr ast.Expr, consts map[string]ast.Expr, stack map[string]bool) (boundGuardNumber, bool) {
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return boundGuardValue(e.X, consts, stack)
	case *ast.BasicLit:
		if e.Kind != token.INT {
			return boundGuardNumber{}, false
		}
		n, err := strconv.ParseInt(e.Value, 0, 64)
		if err != nil {
			return boundGuardNumber{}, false
		}
		return boundGuardNumber{count: n}, true
	case *ast.SelectorExpr:
		pkg, ok := e.X.(*ast.Ident)
		if !ok {
			return boundGuardNumber{}, false
		}
		if pkg.Name == "time" {
			if unit, ok := boundGuardTimeUnit(e.Sel.Name); ok {
				return boundGuardNumber{count: int64(unit), duration: true}, true
			}
			return boundGuardNumber{}, false
		}
		if pkg.Name != "harness" && pkg.Name != "mcpserver" && pkg.Name != "localclient" {
			return boundGuardNumber{}, false
		}
		if d, ok := boundGuardExternDurations[e.Sel.Name]; ok {
			return boundGuardNumber{count: int64(d), duration: true}, true
		}
		return boundGuardNumber{}, false
	case *ast.Ident:
		if stack[e.Name] {
			return boundGuardNumber{}, false
		}
		if value, ok := consts[e.Name]; ok {
			stack[e.Name] = true
			got, ok := boundGuardValue(value, consts, stack)
			delete(stack, e.Name)
			return got, ok
		}
		if d, ok := boundGuardExternDurations[e.Name]; ok {
			return boundGuardNumber{count: int64(d), duration: true}, true
		}
		return boundGuardNumber{}, false
	case *ast.BinaryExpr:
		left, ok := boundGuardValue(e.X, consts, stack)
		if !ok {
			return boundGuardNumber{}, false
		}
		right, ok := boundGuardValue(e.Y, consts, stack)
		if !ok {
			return boundGuardNumber{}, false
		}
		switch e.Op {
		case token.MUL:
			switch {
			case left.duration && right.duration:
				return boundGuardNumber{}, false
			case !left.duration && !right.duration:
				return boundGuardNumber{count: left.count * right.count}, true
			case left.duration:
				return boundGuardNumber{count: left.count * right.count, duration: true}, true
			default:
				return boundGuardNumber{count: left.count * right.count, duration: true}, true
			}
		case token.QUO:
			if right.count == 0 {
				return boundGuardNumber{}, false
			}
			switch {
			case left.duration && !right.duration:
				return boundGuardNumber{count: left.count / right.count, duration: true}, true
			case !left.duration && !right.duration:
				return boundGuardNumber{count: left.count / right.count}, true
			}
			return boundGuardNumber{}, false
		case token.ADD, token.SUB:
			if left.duration != right.duration {
				return boundGuardNumber{}, false
			}
			count := left.count + right.count
			if e.Op == token.SUB {
				count = left.count - right.count
			}
			return boundGuardNumber{count: count, duration: left.duration}, true
		}
		return boundGuardNumber{}, false
	case *ast.CallExpr:
		id, ok := callFun(e.Fun).(*ast.Ident)
		if !ok || len(e.Args) != 2 || (id.Name != "max" && id.Name != "min") {
			return boundGuardNumber{}, false
		}
		left, ok := boundGuardValue(e.Args[0], consts, stack)
		if !ok {
			return boundGuardNumber{}, false
		}
		right, ok := boundGuardValue(e.Args[1], consts, stack)
		if !ok || left.duration != right.duration {
			return boundGuardNumber{}, false
		}
		if id.Name == "max" {
			if left.count >= right.count {
				return left, true
			}
			return right, true
		}
		if left.count <= right.count {
			return left, true
		}
		return right, true
	}
	return boundGuardNumber{}, false
}

func boundGuardTimeUnit(name string) (time.Duration, bool) {
	switch name {
	case "Nanosecond":
		return time.Nanosecond, true
	case "Microsecond":
		return time.Microsecond, true
	case "Millisecond":
		return time.Millisecond, true
	case "Second":
		return time.Second, true
	case "Minute":
		return time.Minute, true
	case "Hour":
		return time.Hour, true
	}
	return 0, false
}

func boundGuardConsts(files []*ast.File) map[string]ast.Expr {
	consts := make(map[string]ast.Expr)
	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				value, ok := spec.(*ast.ValueSpec)
				if !ok || len(value.Names) != len(value.Values) {
					continue
				}
				for i, name := range value.Names {
					consts[name.Name] = value.Values[i]
				}
			}
		}
	}
	return consts
}

// boundGuardToolFuncs maps each function in files to the tools it polls,
// directly or through a same-directory helper.
func boundGuardToolFuncs(files []*ast.File) map[string]map[string]bool {
	funcs := make(map[string]*ast.FuncDecl)
	direct := make(map[string]map[string]bool)
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			funcs[fn.Name.Name] = fn
			direct[fn.Name.Name] = boundGuardDirectTools(fn.Body)
		}
	}
	all := make(map[string]map[string]bool, len(direct))
	for name, tools := range direct {
		all[name] = boundGuardCloneTools(tools)
	}
	for changed := true; changed; {
		changed = false
		for name, fn := range funcs {
			before := len(all[name])
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				callee, ok := callName(call)
				if !ok {
					return true
				}
				boundGuardUnionTools(all[name], all[callee])
				return true
			})
			if len(all[name]) != before {
				changed = true
			}
		}
	}
	return all
}

func boundGuardDirectTools(body *ast.BlockStmt) map[string]bool {
	tools := make(map[string]bool)
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		boundGuardAddPollTool(call, tools)
		return true
	})
	return tools
}

func boundGuardAddPollTool(call *ast.CallExpr, tools map[string]bool) {
	name, ok := callName(call)
	if !ok {
		return
	}
	var at int
	switch name {
	case "PollCall":
		at = 2
	case "PollCallWithin", "pollDecode", "sysPollDecode":
		at = 3
	default:
		return
	}
	if at >= len(call.Args) {
		return
	}
	lit, ok := call.Args[at].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return
	}
	tool, err := strconv.Unquote(lit.Value)
	if err != nil || ToolPollBound(tool) == ToolCallPollBound {
		return
	}
	tools[tool] = true
}

func boundGuardCallbackTools(expr ast.Expr, closures map[string]*ast.FuncLit, toolFuncs map[string]map[string]bool) map[string]bool {
	switch value := expr.(type) {
	case *ast.FuncLit:
		return boundGuardBodyTools(value.Body, toolFuncs)
	case *ast.Ident:
		if lit := closures[value.Name]; lit != nil {
			return boundGuardBodyTools(lit.Body, toolFuncs)
		}
		if tools, ok := toolFuncs[value.Name]; ok {
			return boundGuardCloneTools(tools)
		}
	}
	return nil
}

func boundGuardBodyTools(body *ast.BlockStmt, toolFuncs map[string]map[string]bool) map[string]bool {
	tools := make(map[string]bool)
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		boundGuardAddPollTool(call, tools)
		if callee, ok := callName(call); ok {
			boundGuardUnionTools(tools, toolFuncs[callee])
		}
		return true
	})
	return tools
}

// boundGuardDispatches maps each function that runs a wait whose bound is one of
// its parameters to that position and the wait's tools; a function that forwards
// its bound to another dispatch is included by the fixpoint.
func boundGuardDispatches(files []*ast.File, toolFuncs map[string]map[string]bool) map[string]*boundGuardDispatch {
	type builder struct {
		boundPositions    []int
		callbackPositions []int
		tools             map[string]bool
	}
	funcs := make(map[string]*ast.FuncDecl)
	params := make(map[string]map[string]int)
	builders := make(map[string]*builder)
	wrappers := wrapperFuncs(files)
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			funcs[name] = fn
			params[name] = boundGuardParamPositions(fn.Type)
			b := &builder{
				callbackPositions: append([]int(nil), wrappers[name]...),
				tools:             make(map[string]bool),
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				wait, ok := waitCallName(call)
				if !ok || wait == "ConsistentlyPoll" {
					return true
				}
				if len(call.Args) >= 2 {
					if id, ok := call.Args[1].(*ast.Ident); ok {
						if at, ok := params[name][id.Name]; ok {
							b.boundPositions = append(b.boundPositions, at)
						}
					}
				}
				if lit, ok := lastArg(call).(*ast.FuncLit); ok {
					boundGuardUnionTools(b.tools, boundGuardBodyTools(lit.Body, toolFuncs))
				}
				return true
			})
			builders[name] = b
		}
	}
	for changed := true; changed; {
		changed = false
		for name, fn := range funcs {
			b := builders[name]
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				callee, ok := callName(call)
				if !ok {
					return true
				}
				other := builders[callee]
				if other == nil || len(other.boundPositions) != 1 || other.boundPositions[0] >= len(call.Args) {
					return true
				}
				id, ok := call.Args[other.boundPositions[0]].(*ast.Ident)
				if !ok {
					return true
				}
				at, ok := params[name][id.Name]
				if !ok {
					return true
				}
				before := len(b.tools) + len(b.boundPositions) + len(b.callbackPositions)
				if !boundGuardHasInt(b.boundPositions, at) {
					b.boundPositions = append(b.boundPositions, at)
				}
				boundGuardUnionTools(b.tools, other.tools)
				for _, pos := range other.callbackPositions {
					if !boundGuardHasInt(b.callbackPositions, pos) {
						b.callbackPositions = append(b.callbackPositions, pos)
					}
				}
				if len(b.tools)+len(b.boundPositions)+len(b.callbackPositions) != before {
					changed = true
				}
				return true
			})
		}
	}
	dispatches := make(map[string]*boundGuardDispatch)
	for name, b := range builders {
		boundPos := -1
		if len(b.boundPositions) == 1 {
			boundPos = b.boundPositions[0]
		}
		dispatches[name] = &boundGuardDispatch{
			boundPos:          boundPos,
			callbackPositions: b.callbackPositions,
			tools:             b.tools,
		}
	}
	return dispatches
}

func boundGuardParamPositions(ft *ast.FuncType) map[string]int {
	positions := make(map[string]int)
	if ft == nil || ft.Params == nil {
		return positions
	}
	position := 0
	for _, field := range ft.Params.List {
		width := len(field.Names)
		if width == 0 {
			width = 1
		}
		for i, name := range field.Names {
			positions[name.Name] = position + i
		}
		position += width
	}
	return positions
}

func boundGuardCloneTools(tools map[string]bool) map[string]bool {
	if len(tools) == 0 {
		return make(map[string]bool)
	}
	out := make(map[string]bool, len(tools))
	for tool := range tools {
		out[tool] = true
	}
	return out
}

func boundGuardUnionTools(dst, more map[string]bool) {
	for tool := range more {
		dst[tool] = true
	}
}

func boundGuardHasInt(values []int, want int) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// TestBoundGuardSkipRecordsSurviveLineMoves checks that inserting lines above a
// skipped wait call leaves its record matching.
func TestBoundGuardSkipRecordsSurviveLineMoves(t *testing.T) {
	before := boundGuardWriteFixture(t, `package fixture

func first() {
	EventuallyPoll(nil, 0, "x", func() (bool, string) { return false, "" })
}
`)
	after := boundGuardWriteFixture(t, `package fixture

// Lines above the call do not belong to its identity.

func first() {
	moved := true
	_ = moved
	EventuallyPoll(nil, 0, "x", func() (bool, string) { return false, "" })
}
`)

	_, beforeSkips, beforeChecked := boundGuardWalk(t, before)
	_, afterSkips, afterChecked := boundGuardWalk(t, after)
	if beforeChecked != afterChecked {
		t.Fatalf("checked %d sites before the insertion and %d after", beforeChecked, afterChecked)
	}
	if len(beforeSkips) != 1 || len(afterSkips) != 1 {
		t.Fatalf("walk skipped %d sites before the insertion and %d after, want one each", len(beforeSkips), len(afterSkips))
	}
	if beforeSkips[0].site != afterSkips[0].site {
		t.Fatalf("site changed from %s to %s", beforeSkips[0].site, afterSkips[0].site)
	}
	if problems := boundGuardSkipProblems(afterSkips, beforeSkips); len(problems) != 0 {
		t.Fatalf("inserting lines changed the records: %v", problems)
	}
}

// TestBoundGuardSkipProblemsReportsUnrecordedSite checks that a skipped site
// with no record fails.
func TestBoundGuardSkipProblemsReportsUnrecordedSite(t *testing.T) {
	dir := boundGuardWriteFixture(t, `package fixture

func first() {
	EventuallyPoll(nil, 0, "x", func() (bool, string) { return false, "" })
}

func second() {
	EventuallyPoll(nil, 0, "x", func() (bool, string) { return false, "" })
}
`)
	_, skips, _ := boundGuardWalk(t, dir)
	expected := []boundGuardSkipRecord{
		boundGuardSkipAt("fixture.go", "first", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	}
	for _, problem := range boundGuardSkipProblems(skips, expected) {
		if strings.Contains(problem, "unregistered") && strings.Contains(problem, "fixture.go") && strings.Contains(problem, "second") && strings.Contains(problem, "EventuallyPoll") {
			return
		}
	}
	t.Fatalf("no problem names the unrecorded site fixture.go: second call 1 of EventuallyPoll: %v", boundGuardSkipProblems(skips, expected))
}

// TestBoundGuardSkipProblemsReportsStaleRecord checks that a record whose site
// the walk did not skip fails.
func TestBoundGuardSkipProblemsReportsStaleRecord(t *testing.T) {
	dir := boundGuardWriteFixture(t, `package fixture

func first() {
	EventuallyPoll(nil, 0, "x", func() (bool, string) { return false, "" })
}
`)
	_, skips, _ := boundGuardWalk(t, dir)
	expected := []boundGuardSkipRecord{
		boundGuardSkipAt("fixture.go", "first", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
		boundGuardSkipAt("fixture.go", "gone", "EventuallyPoll", 1, "the callback polls no statically resolvable tool"),
	}
	for _, problem := range boundGuardSkipProblems(skips, expected) {
		if strings.Contains(problem, "stale") && strings.Contains(problem, "gone") {
			return
		}
	}
	t.Fatalf("no problem names the stale record: %v", boundGuardSkipProblems(skips, expected))
}

// TestBoundGuardSkipProblemsRejectsEmptyReason checks that a record without a
// reason fails.
func TestBoundGuardSkipProblemsRejectsEmptyReason(t *testing.T) {
	dir := boundGuardWriteFixture(t, `package fixture

func first() {
	EventuallyPoll(nil, 0, "x", func() (bool, string) { return false, "" })
}
`)
	_, skips, _ := boundGuardWalk(t, dir)
	expected := []boundGuardSkipRecord{
		boundGuardSkipAt("fixture.go", "first", "EventuallyPoll", 1, ""),
	}
	for _, problem := range boundGuardSkipProblems(skips, expected) {
		if strings.Contains(problem, "empty reason") {
			return
		}
	}
	t.Fatalf("no problem reports the empty reason: %v", boundGuardSkipProblems(skips, expected))
}

// boundGuardWriteFixture writes a single Go source file to a temporary
// directory and returns that directory.
func boundGuardWriteFixture(t *testing.T, source string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "fixture.go"), []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}
