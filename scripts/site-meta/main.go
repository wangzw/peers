// Command site-meta checks the search and sharing metadata of the built
// website: every index.html carries a consistent description, Open Graph,
// Twitter card and schema.org summary, every sitemap URL a lastmod, and a
// redirect page is skipped. Given the build's version class, it also checks
// the robots, canonical, og:url and hreflang signals, that the html lang
// attribute equals the page's own hreflang, the version selector and banner
// (and, given -versions and -latest, that the selector lists every version and
// the banner names the latest release), the Markdown and llms Version lines,
// and the presence of a sitemap.
// Every home page carries a JSON-LD @graph with a WebSite, a
// SoftwareApplication and the author Person; the application references the
// author and the site by @id, and a dev build omits its softwareVersion. The
// Chinese page names the Chinese author and links the author's page in the
// page's language. Every JSON-LD block is valid JSON,
// the robots meta and canonical link appear once, each home directory has an
// llms.txt and an llms-full.txt, and every llms-full.txt has at least one
// Source block. Given -links and the build's -base, every internal link to a
// page or section carries the trailing slash that page's URL has. The root
// sitemap of a latest build is a urlset whose URLs, lastmods and hreflang
// alternates equal the union of the language sitemaps, which keep the form
// Hugo writes.
package main

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"golang.org/x/net/html"
)

// class is the version class of one build.
type class string

const (
	classLatest     class = "latest"
	classLatestCopy class = "latest-copy"
	classOlder      class = "older"
	classDev        class = "dev"
)

func (c class) valid() bool {
	switch c {
	case classLatest, classLatestCopy, classOlder, classDev:
		return true
	}
	return false
}

func (c class) robots() string {
	if c == classLatest || c == classLatestCopy {
		return "index, follow"
	}
	return "noindex, follow"
}

func (c class) banner() bool {
	return c == classOlder || c == classDev
}

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run parses the flags and checks the tree, returning the process exit code: 0
// when clean, 1 on violations and 2 on bad flags or a failed read.
func run(args []string, stderr io.Writer) int {
	flags := flag.NewFlagSet("site-meta", flag.ContinueOnError)
	flags.SetOutput(stderr)
	publicDir := flags.String("public", "docs/site/public", "generated website root")
	className := flags.String("class", string(classLatest), "version class of the build: latest, latest-copy, older or dev")
	canonicalBase := flags.String("canonical-base", "", "root base URL with a trailing slash; required for latest-copy and rejected otherwise")
	links := flags.Bool("links", false, "check that every internal page link carries its page URL's trailing slash")
	base := flags.String("base", "", "the build's base URL or path with a trailing slash; used by -links")
	latest := flags.String("latest", "", "latest release name that the version banner and selector must name")
	versionsFlag := flags.String("versions", "", "comma-separated version names that the version selector must list")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	cls := class(*className)
	if !cls.valid() {
		_, _ = fmt.Fprintf(stderr, "site-meta: unknown class %q; want latest, latest-copy, older or dev\n", *className)
		return 2
	}
	if cls == classLatestCopy {
		if *canonicalBase == "" {
			_, _ = fmt.Fprintln(stderr, "site-meta: -canonical-base is required for -class latest-copy")
			return 2
		}
		*canonicalBase = strings.TrimSuffix(*canonicalBase, "/") + "/"
	} else if *canonicalBase != "" {
		_, _ = fmt.Fprintln(stderr, "site-meta: -canonical-base is only valid for -class latest-copy")
		return 2
	}
	var linkBase *linkBase
	if *links {
		parsed, err := parseLinkBase(*base)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "site-meta: %v\n", err)
			return 2
		}
		linkBase = &parsed
	} else if *base != "" {
		_, _ = fmt.Fprintln(stderr, "site-meta: -base is only valid with -links")
		return 2
	}

	expected := versionData{latest: strings.TrimSpace(*latest)}
	for _, name := range strings.Split(*versionsFlag, ",") {
		if name = strings.TrimSpace(name); name != "" {
			expected.versions = append(expected.versions, name)
		}
	}
	problems, err := checkWithVersionData(*publicDir, cls, *canonicalBase, linkBase, expected)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "site-meta: %v\n", err)
		return 2
	}
	for _, problem := range problems {
		_, _ = fmt.Fprintln(stderr, "site-meta: "+problem)
	}
	if len(problems) > 0 {
		return 1
	}
	return 0
}

// versionData is the version list and latest release a build's pages are
// expected to name. Empty values leave the corresponding check off.
type versionData struct {
	latest   string
	versions []string
}

// check walks the generated tree and returns one message per problem. When
// links is non-nil, it also checks every internal page link for the trailing
// slash its page URL carries.
func check(publicDir string, cls class, canonicalBase string, links *linkBase) ([]string, error) {
	return checkWithVersionData(publicDir, cls, canonicalBase, links, versionData{})
}

// checkWithVersionData is check with the version selector and banner content
// expected on every page.
func checkWithVersionData(publicDir string, cls class, canonicalBase string, links *linkBase, expected versionData) ([]string, error) {
	var pages, sitemaps, markdowns, llms []string
	err := filepath.WalkDir(publicDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		switch d.Name() {
		case "index.html":
			pages = append(pages, p)
		case "sitemap.xml":
			sitemaps = append(sitemaps, p)
		case "index.md":
			markdowns = append(markdowns, p)
		case "llms.txt", "llms-full.txt":
			llms = append(llms, p)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(pages) == 0 {
		return nil, fmt.Errorf("no index.html under %s", publicDir)
	}
	sort.Strings(pages)
	sort.Strings(sitemaps)
	sort.Strings(markdowns)
	sort.Strings(llms)

	var problems []string
	homes, err := homeDirs(publicDir, markdowns)
	if err != nil {
		return nil, err
	}
	englishName, err := englishHomeAuthorName(publicDir, pages)
	if err != nil {
		return nil, err
	}
	llmsSet := map[string]bool{}
	for _, p := range llms {
		llmsSet[relSlash(publicDir, p)] = true
	}
	for _, p := range pages {
		rel := relSlash(publicDir, p)
		pp, err := parsePage(p)
		if err != nil {
			return nil, err
		}
		found, app := checkPage(pp, cls, canonicalBase, rel, englishName, expected)
		for _, problem := range found {
			problems = append(problems, rel+": "+problem)
		}
		if pp.redirect {
			continue
		}
		if links != nil {
			for _, problem := range linkProblems(publicDir, *links, rel, pp.links) {
				problems = append(problems, rel+": "+problem)
			}
		}
		dir := pageDirKey(rel)
		if !homes[dir] {
			continue
		}
		if !app {
			problems = append(problems, rel+": home page JSON-LD SoftwareApplication is missing")
		}
		for _, name := range []string{"llms.txt", "llms-full.txt"} {
			relPath := name
			if dir != "" {
				relPath = dir + "/" + name
			}
			if !llmsSet[relPath] {
				problems = append(problems, relPath+": missing")
			}
		}
	}

	switch cls {
	case classLatest:
		var rootSitemap string
		var languageSitemaps []string
		for _, p := range sitemaps {
			if relSlash(publicDir, p) == "sitemap.xml" {
				rootSitemap = p
			} else {
				languageSitemaps = append(languageSitemaps, p)
			}
		}
		if rootSitemap == "" {
			problems = append(problems, "sitemap.xml: missing for class latest")
		}
		for _, p := range sitemaps {
			found, err := checkSitemap(p)
			if err != nil {
				return nil, err
			}
			for _, problem := range found {
				problems = append(problems, relSlash(publicDir, p)+": "+problem)
			}
		}
		if rootSitemap != "" {
			found, err := checkRootSitemap(rootSitemap, languageSitemaps)
			if err != nil {
				return nil, err
			}
			for _, problem := range found {
				problems = append(problems, relSlash(publicDir, rootSitemap)+": "+problem)
			}
		}
	default:
		for _, p := range sitemaps {
			problems = append(problems, relSlash(publicDir, p)+": sitemap.xml must not exist for class "+string(cls))
		}
	}

	for _, p := range markdowns {
		found, err := checkVersionFile(p, kindIndex, cls)
		if err != nil {
			return nil, err
		}
		for _, problem := range found {
			problems = append(problems, relSlash(publicDir, p)+": "+problem)
		}
	}
	for _, p := range llms {
		kind := kindLLMS
		if filepath.Base(p) == "llms-full.txt" {
			kind = kindLLMSFull
		}
		found, err := checkVersionFile(p, kind, cls)
		if err != nil {
			return nil, err
		}
		for _, problem := range found {
			problems = append(problems, relSlash(publicDir, p)+": "+problem)
		}
	}
	return problems, nil
}

func relSlash(root, p string) string {
	rel, err := filepath.Rel(root, p)
	if err != nil {
		return filepath.ToSlash(p)
	}
	return filepath.ToSlash(rel)
}

// pageDir returns the page's directory below the build root with a trailing
// slash, which is the path its URL carries.
func pageDir(rel string) string {
	dir := path.Dir(rel)
	if dir == "." {
		return ""
	}
	return dir + "/"
}

// pageDirKey returns the page's directory below the build root without a
// trailing slash; the build root is "".
func pageDirKey(rel string) string {
	return strings.TrimSuffix(pageDir(rel), "/")
}

// linkBase locates the build root: the path prefix its URLs carry and the host
// of the build's base URL, empty when the base is a bare path. Relative links
// resolve inside the build root.
type linkBase struct {
	host   string
	prefix string
}

// parseLinkBase parses a build base URL or absolute path. An empty base is the
// root, "/". Anything else must end in a slash, because it names the prefix
// the build's pages are served under.
func parseLinkBase(raw string) (linkBase, error) {
	if raw == "" {
		return linkBase{prefix: "/"}, nil
	}
	if !strings.Contains(raw, "://") {
		if !strings.HasPrefix(raw, "/") || !strings.HasSuffix(raw, "/") {
			return linkBase{}, fmt.Errorf("base %q is not a URL or an absolute path with a trailing slash", raw)
		}
		return linkBase{prefix: raw}, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return linkBase{}, fmt.Errorf("base %q: %v", raw, err)
	}
	prefix := u.Path
	if prefix == "" {
		prefix = "/"
	}
	if !strings.HasPrefix(prefix, "/") || !strings.HasSuffix(prefix, "/") {
		return linkBase{}, fmt.Errorf("base %q has no trailing slash", raw)
	}
	return linkBase{host: u.Host, prefix: prefix}, nil
}

// linkProblems returns one message per anchor that targets a page or section
// of this build through a URL without the trailing slash that page's URL
// carries. Links to files, anchors on the page itself and other hosts are not
// page links.
func linkProblems(publicDir string, base linkBase, rel string, hrefs []string) []string {
	page := pageDir(rel)
	var problems []string
	for _, href := range hrefs {
		u, err := url.Parse(href)
		if err != nil {
			continue
		}
		if u.Scheme != "" && u.Scheme != "http" && u.Scheme != "https" {
			continue
		}
		if u.Host != "" && (base.host == "" || !strings.EqualFold(u.Host, base.host)) {
			continue
		}
		p := u.Path
		if p == "" {
			continue
		}
		var target string
		if strings.HasPrefix(p, "/") {
			rest, ok := strings.CutPrefix(p, base.prefix)
			if !ok {
				continue
			}
			target = rest
		} else {
			target = path.Clean(page + p)
			if target == "." {
				continue
			}
		}
		target = strings.TrimSuffix(target, "/")
		if target == "" {
			continue
		}
		pageIndex := filepath.Join(publicDir, filepath.FromSlash(target), "index.html")
		if info, err := os.Stat(pageIndex); err != nil || info.IsDir() {
			continue
		}
		if !strings.HasSuffix(p, "/") {
			problems = append(problems, fmt.Sprintf("link %q targets the page %s/ without its trailing slash", href, target))
		}
	}
	return problems
}

// homeDirs returns the directories whose index.md is a home page's Markdown
// rendition. That file starts with the "> " summary and carries no Source
// line; every other index.md is a documentation page.
func homeDirs(publicDir string, markdowns []string) (map[string]bool, error) {
	dirs := map[string]bool{}
	for _, p := range markdowns {
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		if firstSourceLine(splitLines(string(data))) >= 0 {
			continue
		}
		dirs[pageDirKey(relSlash(publicDir, p))] = true
	}
	return dirs, nil
}

// metaTag names one meta tag by the attribute that identifies it.
type metaTag struct {
	attr, value string
}

func (m metaTag) String() string {
	return fmt.Sprintf("meta %s=%q", m.attr, m.value)
}

var (
	description        = metaTag{"name", "description"}
	ogType             = metaTag{"property", "og:type"}
	robotsTag          = metaTag{"name", "robots"}
	ogURLTag           = metaTag{"property", "og:url"}
	sameAsDescriptions = []metaTag{
		{"property", "og:description"},
		{"name", "twitter:description"},
		{"itemprop", "description"},
	}
)

// hreflangLink is one alternate link: its language code and the page it
// targets.
type hreflangLink struct {
	code, href string
}

// parsedPage is the metadata and version markup read from one generated page.
type parsedPage struct {
	metas              map[metaTag]string
	metaCounts         map[metaTag]int
	canonical          string
	hasCanonical       bool
	duplicateCanonical bool
	mdAlt              string
	hasMDAlt           bool
	lang               string
	hreflangs          []hreflangLink
	selector           bool
	banner             bool
	selectorLinks      []versionLink
	bannerLinks        []versionLink
	redirect           bool
	jsonLD             []string
	links              []string
}

// versionLink is one anchor inside a version selector or banner.
type versionLink struct {
	text, href string
}

// parsePage reads one generated page into its metadata and version markup.
func parsePage(p string) (*parsedPage, error) {
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	doc, err := html.Parse(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", p, err)
	}
	pp := &parsedPage{metas: map[metaTag]string{}, metaCounts: map[metaTag]int{}}
	var walk func(*html.Node, bool, bool, bool)
	walk = func(n *html.Node, inHead, inSelector, inBanner bool) {
		if n.Type == html.ElementNode {
			for _, a := range n.Attr {
				switch a.Key {
				case "data-version-selector":
					pp.selector = true
					inSelector = true
				case "data-version-banner":
					pp.banner = true
					inBanner = true
				}
			}
			switch n.Data {
			case "html":
				pp.lang = attr(n, "lang")
			case "head":
				inHead = true
			case "body":
				inHead = false
			case "meta":
				if inHead {
					pp.addMeta(n)
				}
			case "link":
				if inHead {
					pp.addLink(n)
				}
			case "script":
				if attr(n, "type") == "application/ld+json" {
					pp.jsonLD = append(pp.jsonLD, textContent(n))
				}
			case "a":
				if href := attr(n, "href"); href != "" {
					pp.links = append(pp.links, href)
					if inSelector || inBanner {
						link := versionLink{text: strings.TrimSpace(nodeText(n)), href: href}
						if inSelector {
							pp.selectorLinks = append(pp.selectorLinks, link)
						}
						if inBanner {
							pp.bannerLinks = append(pp.bannerLinks, link)
						}
					}
				}
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c, inHead, inSelector, inBanner)
		}
	}
	walk(doc, false, false, false)
	return pp, nil
}

// nodeText returns the concatenated text of n and its descendants.
func nodeText(n *html.Node) string {
	var b strings.Builder
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.TextNode {
			b.WriteString(n.Data)
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(n)
	return b.String()
}

func (pp *parsedPage) addMeta(n *html.Node) {
	var content string
	var keys []metaTag
	for _, a := range n.Attr {
		switch a.Key {
		case "content":
			content = a.Val
		case "name", "property", "itemprop":
			keys = append(keys, metaTag{a.Key, a.Val})
		case "http-equiv":
			if strings.EqualFold(a.Val, "refresh") {
				pp.redirect = true
			}
		}
	}
	for _, key := range keys {
		pp.metaCounts[key]++
		if _, seen := pp.metas[key]; !seen {
			pp.metas[key] = content
		}
	}
}

func (pp *parsedPage) addLink(n *html.Node) {
	var rel, typ, href, hreflang string
	for _, a := range n.Attr {
		switch a.Key {
		case "rel":
			rel = a.Val
		case "type":
			typ = a.Val
		case "href":
			href = a.Val
		case "hreflang":
			hreflang = a.Val
		}
	}
	if hasToken(rel, "canonical") {
		if pp.hasCanonical {
			pp.duplicateCanonical = true
		} else {
			pp.canonical = href
			pp.hasCanonical = true
		}
	}
	if !hasToken(rel, "alternate") {
		return
	}
	if typ == "text/markdown" && !pp.hasMDAlt {
		pp.mdAlt = href
		pp.hasMDAlt = true
	}
	if hreflang != "" {
		pp.hreflangs = append(pp.hreflangs, hreflangLink{code: hreflang, href: href})
	}
}

// hreflangCodes returns the language code of every alternate link.
func (pp *parsedPage) hreflangCodes() []string {
	codes := make([]string, len(pp.hreflangs))
	for i, hl := range pp.hreflangs {
		codes[i] = hl.code
	}
	return codes
}

func attr(n *html.Node, key string) string {
	for _, a := range n.Attr {
		if a.Key == key {
			return a.Val
		}
	}
	return ""
}

func hasToken(list, want string) bool {
	for _, token := range strings.Fields(list) {
		if token == want {
			return true
		}
	}
	return false
}

func textContent(n *html.Node) string {
	var b strings.Builder
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		if c.Type == html.TextNode {
			b.WriteString(c.Data)
		}
	}
	return b.String()
}

// checkPage returns the problems of one page and whether it carries a
// SoftwareApplication JSON-LD object.
func checkPage(pp *parsedPage, cls class, canonicalBase, rel, englishName string, expected versionData) ([]string, bool) {
	if pp.redirect {
		return nil, false
	}

	var problems []string
	want, ok := pp.metas[description]
	if !ok || strings.TrimSpace(want) == "" {
		problems = append(problems, description.String()+" is missing or empty")
	}
	for _, tag := range append([]metaTag{description, ogType}, sameAsDescriptions...) {
		if v, ok := pp.metas[tag]; ok && v != strings.TrimSpace(v) {
			problems = append(problems, fmt.Sprintf("%s has surrounding whitespace: %q", tag, v))
		}
	}
	if v, ok := pp.metas[ogType]; !ok || strings.TrimSpace(v) == "" {
		problems = append(problems, ogType.String()+" is missing or empty")
	}
	for _, tag := range sameAsDescriptions {
		v, ok := pp.metas[tag]
		if ok && strings.TrimSpace(v) != strings.TrimSpace(want) {
			problems = append(problems, fmt.Sprintf("%s differs from the description: %q", tag, truncate(v)))
		}
	}

	gotRobots, hasRobots := pp.metas[robotsTag]
	if !hasRobots {
		problems = append(problems, robotsTag.String()+" is missing")
	} else if strings.TrimSpace(gotRobots) != cls.robots() {
		problems = append(problems, fmt.Sprintf("%s is %q, want %q", robotsTag, gotRobots, cls.robots()))
	}
	if pp.metaCounts[robotsTag] > 1 {
		problems = append(problems, robotsTag.String()+" appears more than once")
	}

	if !pp.hasMDAlt {
		problems = append(problems, "no text/markdown alternate link")
	}
	if !pp.hasCanonical {
		problems = append(problems, `link rel="canonical" is missing`)
	} else if want, known := expectedCanonical(pp, cls, canonicalBase, rel); known && pp.canonical != want {
		problems = append(problems, fmt.Sprintf(`link rel="canonical" is %q, want %q`, pp.canonical, want))
	}
	if pp.duplicateCanonical {
		problems = append(problems, `link rel="canonical" appears more than once`)
	}

	ogURL, hasOGURL := pp.metas[ogURLTag]
	switch {
	case !hasOGURL || strings.TrimSpace(ogURL) == "":
		problems = append(problems, ogURLTag.String()+" is missing or empty")
	case pp.hasCanonical && ogURL != pp.canonical:
		problems = append(problems, fmt.Sprintf("%s differs from the canonical: %q", ogURLTag, truncate(ogURL)))
	}

	if cls == classLatest {
		codes := pp.hreflangCodes()
		for _, want := range []string{"en", "zh-CN", "x-default"} {
			if !slices.Contains(codes, want) {
				problems = append(problems, fmt.Sprintf(`link rel="alternate" hreflang=%q is missing`, want))
			}
		}
		for _, hl := range pp.hreflangs {
			// x-default points at the English page, which on an English page is
			// the page itself; it is not a language code to compare against.
			if hl.code == "x-default" {
				continue
			}
			if pp.hasCanonical && hl.href == pp.canonical && pp.lang != hl.code {
				problems = append(problems, fmt.Sprintf(`html lang is %q, want %q, the page's own hreflang`, pp.lang, hl.code))
				break
			}
		}
	} else if len(pp.hreflangs) > 0 {
		problems = append(problems, fmt.Sprintf("hreflang links are not allowed for class %s: %s", cls, strings.Join(pp.hreflangCodes(), ", ")))
	}

	if !pp.selector {
		problems = append(problems, "no element with data-version-selector")
	}
	if cls.banner() && !pp.banner {
		problems = append(problems, "no element with data-version-banner")
	}
	if !cls.banner() && pp.banner {
		problems = append(problems, fmt.Sprintf("element with data-version-banner is not allowed for class %s", cls))
	}
	if len(expected.versions) > 0 {
		listed := make(map[string]bool, len(pp.selectorLinks))
		for _, link := range pp.selectorLinks {
			listed[strings.TrimSpace(link.text)] = true
		}
		for _, name := range expected.versions {
			if !listed[name] {
				problems = append(problems, fmt.Sprintf("version selector does not list %s", name))
			}
		}
	}
	if cls.banner() && expected.latest != "" {
		named := false
		for _, link := range pp.bannerLinks {
			if strings.TrimSpace(link.text) == expected.latest {
				named = true
				break
			}
		}
		if !named {
			problems = append(problems, fmt.Sprintf("version banner does not name the latest release %s", expected.latest))
		}
	}

	appFound := false
	for _, raw := range pp.jsonLD {
		if !json.Valid([]byte(raw)) {
			problems = append(problems, "JSON-LD block is not valid JSON")
			continue
		}
		nodes := decodeJSONLD(raw)
		for _, obj := range nodes {
			if typ, _ := obj["@type"].(string); typ != "SoftwareApplication" {
				continue
			}
			appFound = true
			problems = append(problems, checkAuthor(cls, authorNode(obj, nodes), rel, englishName)...)
			version, hasVersion := obj["softwareVersion"]
			if cls == classDev {
				if hasVersion {
					problems = append(problems, "JSON-LD SoftwareApplication carries softwareVersion for class dev")
				}
				continue
			}
			s, _ := version.(string)
			if !hasVersion || strings.TrimSpace(s) == "" {
				problems = append(problems, "JSON-LD SoftwareApplication has no softwareVersion")
			}
		}
	}
	return problems, appFound
}

// authorNode returns the object that carries the application's author name and
// url: an inline author, or the graph node whose @id the author references.
func authorNode(app map[string]any, nodes []map[string]any) map[string]any {
	author, _ := app["author"].(map[string]any)
	if name, _ := author["name"].(string); strings.TrimSpace(name) != "" {
		return author
	}
	id, _ := author["@id"].(string)
	if id == "" {
		return author
	}
	for _, n := range nodes {
		if nid, _ := n["@id"].(string); nid == id {
			return n
		}
	}
	return author
}

// checkAuthor reports an application author without a name or url (a release
// build may omit both, a dev build may not), whose url leads to the author's
// page in another language than the page's own, or whose name on the Chinese
// page is not the Chinese author's. The Chinese home page is under zh/, every
// other one is English. A name equal to the English page's or the account
// handle "wangzw" names the English author on the Chinese page.
func checkAuthor(cls class, author map[string]any, rel, englishName string) []string {
	name, _ := author["name"].(string)
	link, _ := author["url"].(string)
	hasName := strings.TrimSpace(name) != ""
	hasLink := strings.TrimSpace(link) != ""
	if !hasName && !hasLink && cls != classDev {
		return nil
	}
	if !hasName || !hasLink {
		return []string{"JSON-LD SoftwareApplication has no author name and url"}
	}
	lang := "en"
	if strings.HasPrefix(rel, "zh/") {
		lang = "zh"
	}
	var problems []string
	u, err := url.Parse(link)
	if err != nil || !strings.HasPrefix(u.Path, "/"+lang+"/") {
		problems = append(problems, fmt.Sprintf("JSON-LD SoftwareApplication author url %q is not under /%s/", link, lang))
	}
	if lang == "zh" {
		switch {
		case name == "wangzw":
			problems = append(problems, fmt.Sprintf("JSON-LD SoftwareApplication author name %q is the account handle, not a display name", name))
		case englishName != "" && name == englishName:
			problems = append(problems, fmt.Sprintf("JSON-LD SoftwareApplication author name %q is the same as the English page's", name))
		}
	}
	return problems
}

// englishHomeAuthorName returns the SoftwareApplication author name of the
// build's English home page, or "" when it has none. The Chinese home page's
// name is compared against it.
func englishHomeAuthorName(publicDir string, pages []string) (string, error) {
	for _, p := range pages {
		if relSlash(publicDir, p) != "index.html" {
			continue
		}
		pp, err := parsePage(p)
		if err != nil {
			return "", err
		}
		if pp.redirect {
			return "", nil
		}
		for _, raw := range pp.jsonLD {
			if !json.Valid([]byte(raw)) {
				continue
			}
			nodes := decodeJSONLD(raw)
			for _, obj := range nodes {
				if typ, _ := obj["@type"].(string); typ != "SoftwareApplication" {
					continue
				}
				author := authorNode(obj, nodes)
				name, _ := author["name"].(string)
				return strings.TrimSpace(name), nil
			}
		}
		return "", nil
	}
	return "", nil
}

func expectedCanonical(pp *parsedPage, cls class, canonicalBase, rel string) (string, bool) {
	if cls == classLatestCopy {
		return canonicalBase + pageDir(rel), true
	}
	if !pp.hasMDAlt {
		return "", false
	}
	return strings.TrimSuffix(pp.mdAlt, "index.md"), true
}

// decodeJSONLD returns the objects a JSON-LD block holds. An object that
// carries an @graph contributes that graph's nodes.
func decodeJSONLD(raw string) []map[string]any {
	var v any
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return nil
	}
	return jsonLDNodes(v)
}

func jsonLDNodes(v any) []map[string]any {
	switch t := v.(type) {
	case map[string]any:
		if graph, ok := t["@graph"].([]any); ok {
			var objs []map[string]any
			for _, e := range graph {
				objs = append(objs, jsonLDNodes(e)...)
			}
			return objs
		}
		return []map[string]any{t}
	case []any:
		var objs []map[string]any
		for _, e := range t {
			objs = append(objs, jsonLDNodes(e)...)
		}
		return objs
	}
	return nil
}

// truncate shortens a value for a message.
func truncate(s string) string {
	const limit = 80
	r := []rune(s)
	if len(r) <= limit {
		return s
	}
	return string(r[:limit]) + "…"
}

type versionFileKind int

const (
	kindIndex versionFileKind = iota
	kindLLMS
	kindLLMSFull
)

// checkVersionFile reports every Version line missing or malformed in a
// Markdown rendition, llms.txt or llms-full.txt.
func checkVersionFile(p string, kind versionFileKind, cls class) ([]string, error) {
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	lines := splitLines(string(data))
	switch kind {
	case kindIndex:
		if i := firstSourceLine(lines); i >= 0 {
			return checkAfterSource(lines, i, cls), nil
		}
		return checkAfterSummary(lines, cls), nil
	case kindLLMS:
		return checkAfterSummary(lines, cls), nil
	case kindLLMSFull:
		var problems []string
		found := false
		for i := range lines {
			if isSourceLine(lines[i]) {
				found = true
				problems = append(problems, checkAfterSource(lines, i, cls)...)
			}
		}
		if !found {
			problems = append(problems, `no "Source:" block`)
		}
		return problems, nil
	}
	return nil, nil
}

func splitLines(s string) []string {
	return strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n")
}

func isSourceLine(line string) bool {
	return strings.HasPrefix(line, "Source: ")
}

func firstSourceLine(lines []string) int {
	for i, line := range lines {
		if isSourceLine(line) {
			return i
		}
	}
	return -1
}

func checkAfterSource(lines []string, i int, cls class) []string {
	next := i + 1
	if next >= len(lines) || !strings.HasPrefix(lines[next], "Version: ") {
		return []string{`the line after "Source:" is not a Version line`}
	}
	return versionFormProblems(lines[next], cls)
}

func checkAfterSummary(lines []string, cls class) []string {
	start := -1
	for i, line := range lines {
		if strings.HasPrefix(line, "> ") {
			start = i
			break
		}
	}
	if start < 0 {
		return []string{`no "> " summary line to place the Version line after`}
	}
	for _, line := range lines[start+1:] {
		if strings.TrimSpace(line) == "" {
			continue
		}
		if !strings.HasPrefix(line, "Version: ") {
			return []string{`the first line after the "> " summary is not a Version line`}
		}
		return versionFormProblems(line, cls)
	}
	return []string{`no Version line after the "> " summary`}
}

func versionFormProblems(line string, cls class) []string {
	ok := false
	switch cls {
	case classLatest, classLatestCopy:
		ok = strings.HasSuffix(line, "(latest release)")
	case classOlder:
		ok = strings.Contains(line, "(superseded; latest release ")
	case classDev:
		ok = strings.HasPrefix(line, "Version: development (unreleased; latest release ")
	}
	if ok {
		return nil
	}
	return []string{fmt.Sprintf("Version line is not the %s form: %q", cls, truncate(line))}
}

// sitemapPage is one URL of a sitemap with the metadata the root check
// compares: its lastmod and its hreflang alternates, each as
// "<hreflang> <href>", sorted.
type sitemapPage struct {
	lastmod    string
	alternates []string
}

// readSitemap returns the pages of a sitemap keyed by loc, and whether the
// file is a sitemap index rather than a urlset.
func readSitemap(path string) (map[string]sitemapPage, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, false, err
	}
	var doc struct {
		XMLName xml.Name
		URLs    []struct {
			Loc     string `xml:"loc"`
			Lastmod string `xml:"lastmod"`
			Links   []struct {
				Hreflang string `xml:"hreflang,attr"`
				Href     string `xml:"href,attr"`
			} `xml:"link"`
		} `xml:"url"`
	}
	if err := xml.Unmarshal(data, &doc); err != nil {
		return nil, false, fmt.Errorf("parse %s: %w", path, err)
	}
	pages := map[string]sitemapPage{}
	for _, u := range doc.URLs {
		alternates := make([]string, 0, len(u.Links))
		for _, l := range u.Links {
			alternates = append(alternates, l.Hreflang+" "+l.Href)
		}
		sort.Strings(alternates)
		pages[u.Loc] = sitemapPage{lastmod: u.Lastmod, alternates: alternates}
	}
	return pages, doc.XMLName.Local == "sitemapindex", nil
}

// checkRootSitemap checks that the root sitemap is a urlset that lists every
// page of every language site: its URLs, with their lastmod and hreflang
// alternates, must equal the union of the language sitemaps. An index does
// not list pages and is reported.
func checkRootSitemap(root string, languageSitemaps []string) ([]string, error) {
	pages, isIndex, err := readSitemap(root)
	if err != nil {
		return nil, err
	}
	if isIndex {
		return []string{"root sitemap is a sitemap index, want a urlset of every language's pages"}, nil
	}
	union := map[string]sitemapPage{}
	for _, p := range languageSitemaps {
		languagePages, _, err := readSitemap(p)
		if err != nil {
			return nil, err
		}
		for loc, page := range languagePages {
			union[loc] = page
		}
	}
	var problems []string
	for loc := range pages {
		if _, ok := union[loc]; !ok {
			problems = append(problems, "lists "+loc+", which no language sitemap lists")
		}
	}
	for loc, want := range union {
		got, ok := pages[loc]
		if !ok {
			problems = append(problems, "missing "+loc)
			continue
		}
		if got.lastmod != want.lastmod {
			problems = append(problems, fmt.Sprintf("lastmod for %s is %q, want %q", loc, got.lastmod, want.lastmod))
		}
		if !slices.Equal(got.alternates, want.alternates) {
			problems = append(problems, fmt.Sprintf("hreflang alternates for %s are %q, want %q", loc, got.alternates, want.alternates))
		}
	}
	sort.Strings(problems)
	return problems, nil
}

// checkSitemap reports every URL of a sitemap that appears more than once or
// has no lastmod. A sitemap index lists other sitemaps rather than pages and
// is skipped here; the root sitemap's form and its union over the language
// sitemaps are checked by checkRootSitemap.
func checkSitemap(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var set struct {
		XMLName xml.Name
		URLs    []struct {
			Loc     string `xml:"loc"`
			Lastmod string `xml:"lastmod"`
		} `xml:"url"`
	}
	if err := xml.Unmarshal(data, &set); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if set.XMLName.Local != "urlset" {
		return nil, nil
	}
	var problems []string
	seen := map[string]bool{}
	for _, u := range set.URLs {
		if seen[u.Loc] {
			problems = append(problems, u.Loc+" appears more than once")
			continue
		}
		seen[u.Loc] = true
		if strings.TrimSpace(u.Lastmod) == "" {
			problems = append(problems, "no lastmod for "+u.Loc)
		}
	}
	return problems, nil
}
