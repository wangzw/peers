package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const urlsetOpen = `<?xml version="1.0" encoding="utf-8"?>` +
	`<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:xhtml="http://www.w3.org/1999/xhtml">`

const urlsetClose = `</urlset>`

const sitemapEntryEn = `<url><loc>https://peers.zhanwei.wang/</loc><lastmod>2026-11-26T00:00:00+00:00</lastmod>` +
	`<xhtml:link rel="alternate" hreflang="en" href="https://peers.zhanwei.wang/"/>` +
	`<xhtml:link rel="alternate" hreflang="zh-CN" href="https://peers.zhanwei.wang/zh/"/>` +
	`</url>`

const sitemapEntryZh = `<url><loc>https://peers.zhanwei.wang/zh/</loc><lastmod>2026-11-26T00:00:00+00:00</lastmod>` +
	`<xhtml:link rel="alternate" hreflang="en" href="https://peers.zhanwei.wang/"/>` +
	`<xhtml:link rel="alternate" hreflang="zh-CN" href="https://peers.zhanwei.wang/zh/"/>` +
	`</url>`

// sitemapXML wraps URL entries in a urlset.
func sitemapXML(entries ...string) string {
	return urlsetOpen + strings.Join(entries, "") + urlsetClose
}

const sitemapIndex = `<?xml version="1.0" encoding="utf-8"?>` +
	`<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">` +
	`<sitemap><loc>https://peers.zhanwei.wang/en/sitemap.xml</loc></sitemap>` +
	`<sitemap><loc>https://peers.zhanwei.wang/zh/sitemap.xml</loc></sitemap>` +
	`</sitemapindex>`

const blocksSeparator = "\n\n---\n\n"

const rootBase = "https://peers.zhanwei.wang/"

// pageSpec is the head and version markup of a generated page.
type pageSpec struct {
	description         string
	ogDescription       string
	ogType              string
	twitterDescription  string
	itempropDescription string
	robots              string
	canonical           string
	markdownAlt         string
	lang                string
	ownHreflang         string
	hreflangs           []string
	ogURL               string
	jsonLD              string
	selector            bool
	banner              bool
}

func renderPage(s pageSpec) string {
	var b strings.Builder
	fmt.Fprintf(&b, `<!doctype html><html lang="%s"><head>`, s.lang)
	fmt.Fprintf(&b, `<meta name="description" content="%s">`, s.description)
	fmt.Fprintf(&b, `<meta property="og:description" content="%s">`, s.ogDescription)
	fmt.Fprintf(&b, `<meta property="og:type" content="%s">`, s.ogType)
	fmt.Fprintf(&b, `<meta name="twitter:description" content="%s">`, s.twitterDescription)
	fmt.Fprintf(&b, `<meta itemprop="description" content="%s">`, s.itempropDescription)
	fmt.Fprintf(&b, `<meta name="robots" content="%s">`, s.robots)
	if s.canonical != "" {
		fmt.Fprintf(&b, `<link rel="canonical" href="%s">`, s.canonical)
	}
	if s.markdownAlt != "" {
		fmt.Fprintf(&b, `<link rel="alternate" type="text/markdown" href="%s">`, s.markdownAlt)
	}
	for _, h := range s.hreflangs {
		href := "https://peers.zhanwei.wang/" + h + "/"
		switch h {
		case s.ownHreflang:
			href = s.canonical
		case "x-default":
			// The English page, which on an English page is the page itself.
			href = strings.Replace(s.canonical, "/zh/", "/", 1)
		}
		fmt.Fprintf(&b, `<link rel="alternate" hreflang="%s" href="%s">`, h, href)
	}
	if s.ogURL != "" {
		fmt.Fprintf(&b, `<meta property="og:url" content="%s">`, s.ogURL)
	}
	if s.jsonLD != "" {
		fmt.Fprintf(&b, `<script type="application/ld+json">%s</script>`, s.jsonLD)
	}
	b.WriteString("</head><body>")
	if s.selector {
		b.WriteString(`<nav data-version-selector></nav>`)
	}
	if s.banner {
		b.WriteString(`<div data-version-banner></div>`)
	}
	b.WriteString("</body></html>")
	return b.String()
}

func classBase(cls class) string {
	switch cls {
	case classLatest:
		return rootBase
	case classLatestCopy:
		return rootBase + "v0.6.2/"
	case classOlder:
		return rootBase + "v0.6.1/"
	case classDev:
		return rootBase + "dev/"
	}
	return ""
}

const personID = "https://zhanwei.wang/#person"

// homeGraph is a home page's JSON-LD @graph in language lang. An empty version
// leaves softwareVersion out, and an empty author name or url leaves it out of
// the Person node that the application references by @id.
func homeGraph(lang, version, authorName, authorURL string) string {
	person := map[string]any{"@type": "Person", "@id": personID}
	if authorName != "" {
		person["name"] = authorName
	}
	if authorURL != "" {
		person["url"] = authorURL
	}
	website := map[string]any{
		"@type":      "WebSite",
		"@id":        rootBase + "#website",
		"url":        rootBase,
		"name":       "peers",
		"inLanguage": localeForLang(lang),
		"author":     map[string]any{"@id": personID},
	}
	app := map[string]any{
		"@type":               "SoftwareApplication",
		"@id":                 rootBase + "#software",
		"name":                "peers",
		"url":                 rootBase,
		"applicationCategory": "DeveloperApplication",
		"operatingSystem":     "Linux, macOS",
		"installUrl":          rootBase + "docs/getting-started/",
		"softwareHelp":        rootBase + "docs/",
		"license":             "https://www.apache.org/licenses/LICENSE-2.0",
		"downloadUrl":         rootBase + "releases/tag/v0.6.2",
		"offers":              map[string]any{"@type": "Offer", "price": "0", "priceCurrency": "USD"},
		"author":              map[string]any{"@id": personID},
		"isPartOf":            map[string]any{"@id": rootBase + "#website"},
		"sameAs":              []any{"https://github.com/wangzw/peers", "https://pkg.go.dev/github.com/wangzw/peers"},
	}
	if version != "" {
		app["softwareVersion"] = version
	}
	graph := map[string]any{
		"@context": "https://schema.org",
		"@graph":   []any{website, app, person},
	}
	data, err := json.Marshal(graph)
	if err != nil {
		panic(err)
	}
	return string(data)
}

// homeJSONLD is the graph of a home page in language lang; a dev build has no
// softwareVersion.
func homeJSONLD(cls class, lang string) string {
	version := "0.6.2"
	if cls == classDev {
		version = ""
	}
	return homeGraph(lang, version, authorNameForLang(lang), "https://zhanwei.wang/"+lang+"/")
}

// authorNameForLang is the author's display name in each language, which the
// Chinese page must not carry the English one.
func authorNameForLang(lang string) string {
	if lang == "zh" {
		return "王占伟"
	}
	return "Zhanwei Wang"
}

// localeForLang is the inLanguage code of a language.
func localeForLang(lang string) string {
	if lang == "zh" {
		return "zh-CN"
	}
	return "en"
}

func hreflangs(cls class) []string {
	if cls == classLatest {
		return []string{"en", "zh-CN", "x-default"}
	}
	return nil
}

// pageLang is the locale a page's html lang and its own hreflang carry: the
// Chinese pages are under zh/, the others are English.
func pageLang(rel string) string {
	if strings.HasPrefix(rel, "zh/") {
		return "zh-CN"
	}
	return "en"
}

func validPage(rel string, cls class) pageSpec {
	alt := classBase(cls) + pageDir(rel) + "index.md"
	canonical := strings.TrimSuffix(alt, "index.md")
	if cls == classLatestCopy {
		canonical = rootBase + pageDir(rel)
	}
	s := pageSpec{
		description:         "Short summary.",
		ogDescription:       "Short summary.",
		ogType:              "website",
		twitterDescription:  "Short summary.",
		itempropDescription: "Short summary.",
		robots:              cls.robots(),
		canonical:           canonical,
		markdownAlt:         alt,
		lang:                pageLang(rel),
		ownHreflang:         pageLang(rel),
		hreflangs:           hreflangs(cls),
		ogURL:               canonical,
		selector:            true,
		banner:              cls.banner(),
	}
	switch rel {
	case "index.html":
		s.jsonLD = homeJSONLD(cls, "en")
	case "zh/index.html":
		s.jsonLD = homeJSONLD(cls, "zh")
	}
	return s
}

func versionLine(cls class) string {
	switch cls {
	case classLatest, classLatestCopy:
		return "Version: v0.6.2 (latest release)"
	case classOlder:
		return "Version: v0.6.1 (superseded; latest release v0.6.2 at https://peers.zhanwei.wang/docs/quickstart/)"
	case classDev:
		return "Version: development (unreleased; latest release v0.6.2 at https://peers.zhanwei.wang/docs/quickstart/)"
	}
	return ""
}

func siteIndex(cls class) string {
	return fmt.Sprintf("# peers\n\n> A cross-host messaging system.\n\n%s\n\n## Documentation\n\n- [Quick start](https://peers.zhanwei.wang/docs/quickstart/): Start here.", versionLine(cls))
}

func pageMarkdown(cls class, title, dir string) string {
	return fmt.Sprintf("# %s\n\nSource: %s%s/index.md\n%s\n\nBody.", title, classBase(cls), dir, versionLine(cls))
}

func redirectPage() string {
	return `<!doctype html><html lang=en><head><title>https://peers.zhanwei.wang/</title>` +
		`<link rel=canonical href=https://peers.zhanwei.wang/><meta charset=utf-8>` +
		`<meta http-equiv=refresh content="0; url=https://peers.zhanwei.wang/"></head></html>`
}

// validFiles returns a build tree that passes every check for the class.
func validFiles(cls class) map[string]string {
	files := map[string]string{
		"en/index.html": redirectPage(),
	}
	for _, rel := range []string{"index.html", "zh/index.html", "docs/quickstart/index.html", "zh/docs/quickstart/index.html"} {
		files[rel] = renderPage(validPage(rel, cls))
	}
	files["index.md"] = siteIndex(cls)
	files["en/index.md"] = siteIndex(cls)
	files["zh/index.md"] = siteIndex(cls)
	files["docs/quickstart/index.md"] = pageMarkdown(cls, "Quick start", "docs/quickstart")
	files["zh/docs/quickstart/index.md"] = pageMarkdown(cls, "快速开始", "zh/docs/quickstart")
	files["llms.txt"] = siteIndex(cls)
	files["llms-full.txt"] = pageMarkdown(cls, "Quick start", "docs/quickstart") + blocksSeparator + pageMarkdown(cls, "FAQ", "docs/faq")
	files["zh/llms.txt"] = siteIndex(cls)
	files["zh/llms-full.txt"] = pageMarkdown(cls, "快速开始", "zh/docs/quickstart")
	if cls == classLatest {
		files["sitemap.xml"] = sitemapXML(sitemapEntryEn, sitemapEntryZh)
		files["en/sitemap.xml"] = sitemapXML(sitemapEntryEn)
		files["zh/sitemap.xml"] = sitemapXML(sitemapEntryZh)
	}
	return files
}

func canonicalBaseFor(cls class) string {
	if cls == classLatestCopy {
		return rootBase
	}
	return ""
}

// writeTree writes a generated tree into a temporary directory and returns its
// root.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, content := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("create directory for %s: %v", rel, err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	return root
}

// checkSite writes a generated tree into a temporary directory and runs check
// with the page-link check over a root base.
func checkSite(t *testing.T, cls class, files map[string]string) []string {
	t.Helper()
	return checkSiteWithBase(t, cls, files, linkBase{prefix: "/"})
}

// checkSiteWithBase runs check over a tree with the page-link check over base.
func checkSiteWithBase(t *testing.T, cls class, files map[string]string, base linkBase) []string {
	t.Helper()
	root := writeTree(t, files)
	problems, err := check(root, cls, canonicalBaseFor(cls), &base)
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	return problems
}

// wantProblems fails unless every fragment appears in some problem and the
// number of problems matches.
func wantProblems(t *testing.T, problems []string, fragments ...string) {
	t.Helper()
	if len(problems) != len(fragments) {
		t.Fatalf("got %d problems, want %d:\n%s", len(problems), len(fragments), strings.Join(problems, "\n"))
	}
	for _, fragment := range fragments {
		found := false
		for _, p := range problems {
			if strings.Contains(p, fragment) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("no problem contains %q:\n%s", fragment, strings.Join(problems, "\n"))
		}
	}
}

func withCanonical(s pageSpec, canonical string) pageSpec {
	s.canonical = canonical
	s.ogURL = canonical
	return s
}

// TestValidSitePassesEachClass checks that a tree with the right signals for
// its class produces no problem.
func TestValidSitePassesEachClass(t *testing.T) {
	for _, cls := range []class{classLatest, classLatestCopy, classOlder, classDev} {
		t.Run(string(cls), func(t *testing.T) {
			wantProblems(t, checkSite(t, cls, validFiles(cls)))
		})
	}
}

// withLink appends one anchor per href to a rendered page's body.
func withLink(page string, hrefs ...string) string {
	var b strings.Builder
	for _, href := range hrefs {
		fmt.Fprintf(&b, `<a href="%s">link</a>`, href)
	}
	return strings.Replace(page, "</body>", b.String()+"</body>", 1)
}

// TestPageLinkWithoutTrailingSlash checks that an internal link to a page
// that exists is reported when it lacks the page URL's trailing slash.
func TestPageLinkWithoutTrailingSlash(t *testing.T) {
	files := validFiles(classLatest)
	files["index.html"] = withLink(files["index.html"], "docs/quickstart")
	wantProblems(t, checkSite(t, classLatest, files),
		`link "docs/quickstart" targets the page docs/quickstart/ without its trailing slash`)
}

// TestPageLinkFragmentWithoutTrailingSlash checks a page link with a fragment
// on a page's own URL path.
func TestPageLinkFragmentWithoutTrailingSlash(t *testing.T) {
	files := validFiles(classLatest)
	files["index.html"] = withLink(files["index.html"], "docs/quickstart#install")
	wantProblems(t, checkSite(t, classLatest, files),
		`link "docs/quickstart#install" targets the page docs/quickstart/ without its trailing slash`)
}

// TestRelativePageLinkWithoutTrailingSlash checks that a relative link is
// resolved against the linking page's own directory.
func TestRelativePageLinkWithoutTrailingSlash(t *testing.T) {
	files := validFiles(classLatest)
	files["docs/quickstart/index.html"] = withLink(files["docs/quickstart/index.html"], "../../zh")
	wantProblems(t, checkSite(t, classLatest, files),
		`link "../../zh" targets the page zh/ without its trailing slash`)
}

// TestPageLinksWithTrailingSlashPass checks that parsed page links that carry
// the slash are accepted, relative, root-relative and with a fragment.
func TestPageLinksWithTrailingSlashPass(t *testing.T) {
	files := validFiles(classLatest)
	files["index.html"] = withLink(files["index.html"],
		"docs/quickstart/", "docs/quickstart/#install", "/docs/quickstart/", "zh/docs/quickstart/", "/")
	wantProblems(t, checkSite(t, classLatest, files))
}

// TestFileAndExternalLinksPass checks that links to files, anchors on the page
// and other hosts are not page links.
func TestFileAndExternalLinksPass(t *testing.T) {
	files := validFiles(classLatest)
	files["index.html"] = withLink(files["index.html"],
		"https://example.com/docs/quickstart", "//example.com/docs/quickstart",
		"mailto:someone@example.com", "demo/demo-en.mp4", "docs/quickstart/index.md",
		"#main", "?view=print")
	wantProblems(t, checkSite(t, classLatest, files))
}

// TestPageLinkOutsideBuildBaseIsSkipped checks that a root-relative link that
// leaves the build's path prefix is not resolved inside the build.
func TestPageLinkOutsideBuildBaseIsSkipped(t *testing.T) {
	files := validFiles(classDev)
	files["index.html"] = withLink(files["index.html"], "/docs/quickstart", "/dev/docs/quickstart")
	wantProblems(t, checkSiteWithBase(t, classDev, files, linkBase{prefix: "/dev/"}),
		`link "/dev/docs/quickstart" targets the page docs/quickstart/ without its trailing slash`)
}

// TestSameHostPageLinkWithoutTrailingSlash checks that an absolute link to the
// build's own host is checked while one to another host is not.
func TestSameHostPageLinkWithoutTrailingSlash(t *testing.T) {
	files := validFiles(classDev)
	files["index.html"] = withLink(files["index.html"],
		"https://peers.zhanwei.wang/dev/docs/quickstart",
		"https://other.example/dev/docs/quickstart")
	wantProblems(t, checkSiteWithBase(t, classDev, files, linkBase{host: "peers.zhanwei.wang", prefix: "/dev/"}),
		`link "https://peers.zhanwei.wang/dev/docs/quickstart" targets the page docs/quickstart/ without its trailing slash`)
}

// TestRunPageLinkWithoutTrailingSlash checks that -links turns the planted
// link into a failed run.
func TestRunPageLinkWithoutTrailingSlash(t *testing.T) {
	files := validFiles(classLatest)
	files["index.html"] = withLink(files["index.html"], "docs/quickstart")
	root := writeTree(t, files)
	var stderr bytes.Buffer
	if code := run([]string{"-public", root, "-links"}, &stderr); code != 1 {
		t.Fatalf("run() = %d, want 1; stderr:\n%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "without its trailing slash") {
		t.Errorf("stderr does not report the planted link:\n%s", stderr.String())
	}
}

// TestWhitespaceAroundOpenGraphValues checks that whitespace around the
// description and og:type values is reported.
func TestWhitespaceAroundOpenGraphValues(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("index.html", classLatest)
	s.ogDescription = "\n    Short summary.\n  "
	s.ogType = "\n    website\n  "
	files["index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files),
		`index.html: meta property="og:description" has surrounding whitespace`,
		`index.html: meta property="og:type" has surrounding whitespace`,
	)
}

// TestTwitterDescriptionFromPageSummary checks that a Twitter or schema.org
// description that differs from the page description is reported.
func TestTwitterDescriptionFromPageSummary(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	s.twitterDescription = "Quick start curl -fsSL https://example.com/install.sh | sh"
	s.itempropDescription = s.twitterDescription
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files),
		`docs/quickstart/index.html: meta name="twitter:description" differs from the description`,
		`docs/quickstart/index.html: meta itemprop="description" differs from the description`,
	)
}

// TestMissingDescriptionAndType checks that an empty description and og:type
// are reported.
func TestMissingDescriptionAndType(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	s.description = ""
	s.ogDescription = ""
	s.twitterDescription = ""
	s.itempropDescription = ""
	s.ogType = ""
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files),
		`docs/quickstart/index.html: meta name="description" is missing or empty`,
		`docs/quickstart/index.html: meta property="og:type" is missing or empty`,
	)
}

// TestAliasRedirectPageIsSkippedEachClass checks that the redirect page Hugo
// writes for an alias is skipped for every class.
func TestAliasRedirectPageIsSkippedEachClass(t *testing.T) {
	for _, cls := range []class{classLatest, classLatestCopy, classOlder, classDev} {
		t.Run(string(cls), func(t *testing.T) {
			files := validFiles(cls)
			files["en/index.html"] = redirectPage()
			wantProblems(t, checkSite(t, cls, files))
		})
	}
}

// TestSitemapURLWithoutLastmod checks that a sitemap URL without a lastmod is
// reported, for a language sitemap and for the root sitemap alike.
func TestSitemapURLWithoutLastmod(t *testing.T) {
	files := validFiles(classLatest)
	entry := `<url><loc>https://peers.zhanwei.wang/</loc>` +
		`<xhtml:link rel="alternate" hreflang="en" href="https://peers.zhanwei.wang/"/>` +
		`<xhtml:link rel="alternate" hreflang="zh-CN" href="https://peers.zhanwei.wang/zh/"/>` +
		`</url>`
	files["en/sitemap.xml"] = sitemapXML(entry)
	files["sitemap.xml"] = sitemapXML(entry, sitemapEntryZh)
	wantProblems(t, checkSite(t, classLatest, files),
		`en/sitemap.xml: no lastmod for https://peers.zhanwei.wang/`,
		`sitemap.xml: no lastmod for https://peers.zhanwei.wang/`)
}

// TestRootSitemapIsURLSet checks that a root sitemap that is still a sitemap
// index is reported.
func TestRootSitemapIsURLSet(t *testing.T) {
	files := validFiles(classLatest)
	files["sitemap.xml"] = sitemapIndex
	wantProblems(t, checkSite(t, classLatest, files),
		`sitemap.xml: root sitemap is a sitemap index, want a urlset of every language's pages`)
}

// TestRootSitemapMissing checks that a latest build whose language sitemaps
// exist but whose root sitemap does not is reported.
func TestRootSitemapMissing(t *testing.T) {
	files := validFiles(classLatest)
	delete(files, "sitemap.xml")
	wantProblems(t, checkSite(t, classLatest, files),
		`sitemap.xml: missing for class latest`)
}

// TestRootSitemapDuplicateURL checks that the root sitemap listing one URL
// twice is reported.
func TestRootSitemapDuplicateURL(t *testing.T) {
	files := validFiles(classLatest)
	files["sitemap.xml"] = sitemapXML(sitemapEntryEn, sitemapEntryEn, sitemapEntryZh)
	wantProblems(t, checkSite(t, classLatest, files),
		`sitemap.xml: https://peers.zhanwei.wang/ appears more than once`)
}

// TestLanguageSitemapDuplicateURL checks that a language sitemap listing one
// URL twice is reported.
func TestLanguageSitemapDuplicateURL(t *testing.T) {
	files := validFiles(classLatest)
	files["en/sitemap.xml"] = sitemapXML(sitemapEntryEn, sitemapEntryEn)
	wantProblems(t, checkSite(t, classLatest, files),
		`en/sitemap.xml: https://peers.zhanwei.wang/ appears more than once`)
}

// TestRootSitemapMissingLanguageURL checks that a root sitemap without a URL
// a language sitemap lists is reported.
func TestRootSitemapMissingLanguageURL(t *testing.T) {
	files := validFiles(classLatest)
	files["sitemap.xml"] = sitemapXML(sitemapEntryEn)
	wantProblems(t, checkSite(t, classLatest, files),
		`sitemap.xml: missing https://peers.zhanwei.wang/zh/`)
}

// TestRootSitemapExtraURL checks that a root sitemap with a URL no language
// sitemap lists is reported.
func TestRootSitemapExtraURL(t *testing.T) {
	files := validFiles(classLatest)
	extra := `<url><loc>https://peers.zhanwei.wang/docs/</loc><lastmod>2026-11-26T00:00:00+00:00</lastmod></url>`
	files["sitemap.xml"] = sitemapXML(sitemapEntryEn, sitemapEntryZh, extra)
	wantProblems(t, checkSite(t, classLatest, files),
		`sitemap.xml: lists https://peers.zhanwei.wang/docs/, which no language sitemap lists`)
}

// TestRootSitemapLastmodDiffers checks that a root sitemap URL whose lastmod
// differs from the language sitemap's is reported.
func TestRootSitemapLastmodDiffers(t *testing.T) {
	files := validFiles(classLatest)
	zh := strings.Replace(sitemapEntryZh, "2026-11-26T00:00:00+00:00", "2026-11-25T00:00:00+00:00", 1)
	files["sitemap.xml"] = sitemapXML(sitemapEntryEn, zh)
	wantProblems(t, checkSite(t, classLatest, files),
		`sitemap.xml: lastmod for https://peers.zhanwei.wang/zh/ is "2026-11-25T00:00:00+00:00", want "2026-11-26T00:00:00+00:00"`)
}

// TestRootSitemapAlternateMissing checks that a root sitemap URL without an
// alternate link the language sitemaps carry is reported.
func TestRootSitemapAlternateMissing(t *testing.T) {
	files := validFiles(classLatest)
	zh := strings.Replace(sitemapEntryZh,
		`<xhtml:link rel="alternate" hreflang="zh-CN" href="https://peers.zhanwei.wang/zh/"/>`, "", 1)
	files["sitemap.xml"] = sitemapXML(sitemapEntryEn, zh)
	wantProblems(t, checkSite(t, classLatest, files),
		`sitemap.xml: hreflang alternates for https://peers.zhanwei.wang/zh/`)
}

// TestRootSitemapAlternateDiffers checks that a root sitemap URL whose
// alternate link differs from the language sitemaps' is reported.
func TestRootSitemapAlternateDiffers(t *testing.T) {
	files := validFiles(classLatest)
	zh := strings.Replace(sitemapEntryZh,
		`hreflang="en" href="https://peers.zhanwei.wang/"`,
		`hreflang="en" href="https://peers.zhanwei.wang/zh/"`, 1)
	files["sitemap.xml"] = sitemapXML(sitemapEntryEn, zh)
	wantProblems(t, checkSite(t, classLatest, files),
		`sitemap.xml: hreflang alternates for https://peers.zhanwei.wang/zh/`)
}

// TestRobotsMetaMatchesClass checks that the wrong robots value is reported
// for each class.
func TestRobotsMetaMatchesClass(t *testing.T) {
	cases := []struct {
		cls   class
		wrong string
	}{
		{classLatest, "noindex, follow"},
		{classLatestCopy, "noindex, follow"},
		{classOlder, "index, follow"},
		{classDev, "index, follow"},
	}
	for _, tc := range cases {
		t.Run(string(tc.cls), func(t *testing.T) {
			files := validFiles(tc.cls)
			s := validPage("docs/quickstart/index.html", tc.cls)
			s.robots = tc.wrong
			files["docs/quickstart/index.html"] = renderPage(s)
			wantProblems(t, checkSite(t, tc.cls, files), `docs/quickstart/index.html: meta name="robots"`)
		})
	}
}

// TestCrossPageCanonicalOnOlder checks that an older page canonicalising to a
// different page is reported.
func TestCrossPageCanonicalOnOlder(t *testing.T) {
	files := validFiles(classOlder)
	s := withCanonical(validPage("docs/quickstart/index.html", classOlder), classBase(classOlder)+"docs/faq/")
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classOlder, files), `docs/quickstart/index.html: link rel="canonical"`)
}

// TestRootCanonicalOnOlder checks that an older page canonicalising to the
// same path under the root is reported.
func TestRootCanonicalOnOlder(t *testing.T) {
	files := validFiles(classOlder)
	s := withCanonical(validPage("docs/quickstart/index.html", classOlder), rootBase+"docs/quickstart/")
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classOlder, files), `docs/quickstart/index.html: link rel="canonical"`)
}

// TestLatestCopyCanonicalIgnoresOwnPermalink checks that a latest-copy page
// canonicalising to its own versioned URL is reported.
func TestLatestCopyCanonicalIgnoresOwnPermalink(t *testing.T) {
	files := validFiles(classLatestCopy)
	s := withCanonical(validPage("docs/quickstart/index.html", classLatestCopy), classBase(classLatestCopy)+"docs/quickstart/")
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatestCopy, files), `docs/quickstart/index.html: link rel="canonical"`)
}

// TestOGURLDiffersFromCanonical checks that an og:url different from the
// canonical is reported.
func TestOGURLDiffersFromCanonical(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	s.ogURL = "https://example.com/other/"
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.html: meta property="og:url" differs from the canonical`)
}

// TestMissingXDefaultOnLatest checks that a latest page without x-default is
// reported.
func TestMissingXDefaultOnLatest(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	s.hreflangs = []string{"en", "zh-CN"}
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.html: link rel="alternate" hreflang="x-default" is missing`)
}

// TestHreflangOnDev checks that any hreflang link on a dev page is reported.
func TestHreflangOnDev(t *testing.T) {
	files := validFiles(classDev)
	s := validPage("docs/quickstart/index.html", classDev)
	s.hreflangs = []string{"en"}
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classDev, files), `docs/quickstart/index.html: hreflang links are not allowed for class dev`)
}

// TestHTMLLangDiffersFromOwnHreflang checks that a page whose html lang is not
// its own hreflang's locale is reported.
func TestHTMLLangDiffersFromOwnHreflang(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("zh/docs/quickstart/index.html", classLatest)
	s.lang = "zh"
	files["zh/docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files), `zh/docs/quickstart/index.html: html lang is "zh", want "zh-CN", the page's own hreflang`)
}

// TestMissingSelectorOnDocsPage checks that a page without the version
// selector is reported.
func TestMissingSelectorOnDocsPage(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	s.selector = false
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.html: no element with data-version-selector`)
}

// TestBannerMissingOnOlderAndDev checks that a page without the banner on the
// classes that require it is reported.
func TestBannerMissingOnOlderAndDev(t *testing.T) {
	for _, cls := range []class{classOlder, classDev} {
		t.Run(string(cls), func(t *testing.T) {
			files := validFiles(cls)
			s := validPage("docs/quickstart/index.html", cls)
			s.banner = false
			files["docs/quickstart/index.html"] = renderPage(s)
			wantProblems(t, checkSite(t, cls, files), `docs/quickstart/index.html: no element with data-version-banner`)
		})
	}
}

// TestBannerPresentOnLatestAndLatestCopy checks that the banner on the classes
// that forbid it is reported.
func TestBannerPresentOnLatestAndLatestCopy(t *testing.T) {
	for _, cls := range []class{classLatest, classLatestCopy} {
		t.Run(string(cls), func(t *testing.T) {
			files := validFiles(cls)
			s := validPage("docs/quickstart/index.html", cls)
			s.banner = true
			files["docs/quickstart/index.html"] = renderPage(s)
			wantProblems(t, checkSite(t, cls, files), `docs/quickstart/index.html: element with data-version-banner is not allowed for class `+string(cls))
		})
	}
}

// TestMissingVersionLineInIndex checks that an index.md whose line after
// Source is not a Version line is reported.
func TestMissingVersionLineInIndex(t *testing.T) {
	files := validFiles(classLatest)
	files["docs/quickstart/index.md"] = "# Quick start\n\nSource: https://peers.zhanwei.wang/docs/quickstart/index.md\n\nBody."
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.md: the line after "Source:" is not a Version line`)
}

// TestMissingVersionLineInLLMS checks that an llms.txt without a Version line
// after the summary is reported.
func TestMissingVersionLineInLLMS(t *testing.T) {
	files := validFiles(classLatest)
	files["llms.txt"] = "# peers\n\n> A cross-host messaging system.\n\n## Documentation\n\n- [Quick start](https://peers.zhanwei.wang/docs/quickstart/): Start here."
	wantProblems(t, checkSite(t, classLatest, files), `llms.txt: the first line after the "> " summary is not a Version line`)
}

// TestMissingVersionLineInLLMSFullBlock checks that a page block of
// llms-full.txt without a Version line is reported.
func TestMissingVersionLineInLLMSFullBlock(t *testing.T) {
	files := validFiles(classLatest)
	files["llms-full.txt"] = pageMarkdown(classLatest, "Quick start", "docs/quickstart") + blocksSeparator +
		"# FAQ\n\nSource: https://peers.zhanwei.wang/docs/faq/index.md\n\nBody."
	wantProblems(t, checkSite(t, classLatest, files), `llms-full.txt: the line after "Source:" is not a Version line`)
}

// TestVersionLineOneLineTooLate checks that a Version line separated from
// Source by a blank line is reported.
func TestVersionLineOneLineTooLate(t *testing.T) {
	files := validFiles(classLatest)
	files["docs/quickstart/index.md"] = "# Quick start\n\nSource: https://peers.zhanwei.wang/docs/quickstart/index.md\n\n" + versionLine(classLatest) + "\n\nBody."
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.md: the line after "Source:" is not a Version line`)
}

// TestLatestVersionFormOnOlder checks that the latest wording on an older page
// is reported.
func TestLatestVersionFormOnOlder(t *testing.T) {
	files := validFiles(classOlder)
	files["docs/quickstart/index.md"] = "# Quick start\n\nSource: https://peers.zhanwei.wang/v0.6.1/docs/quickstart/index.md\nVersion: v0.6.1 (latest release)\n\nBody."
	wantProblems(t, checkSite(t, classOlder, files), `docs/quickstart/index.md: Version line is not the older form`)
}

// TestTranslatedVersionLineInChinese checks that a translated Version line in
// a zh rendition is reported.
func TestTranslatedVersionLineInChinese(t *testing.T) {
	files := validFiles(classLatest)
	files["zh/docs/quickstart/index.md"] = "# 快速开始\n\nSource: https://peers.zhanwei.wang/zh/docs/quickstart/index.md\nVersion: v0.6.2（最新版本）\n\n正文。"
	wantProblems(t, checkSite(t, classLatest, files), `zh/docs/quickstart/index.md: Version line is not the latest form`)
}

// TestSoftwareVersionMissingOnLatest checks that the home page JSON-LD without
// softwareVersion is reported on latest.
func TestSoftwareVersionMissingOnLatest(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("index.html", classLatest)
	s.jsonLD = homeGraph("en", "", authorNameForLang("en"), "https://zhanwei.wang/en/")
	files["index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files), `index.html: JSON-LD SoftwareApplication has no softwareVersion`)
}

// TestSoftwareVersionPresentOnDev checks that softwareVersion on the dev home
// page is reported.
func TestSoftwareVersionPresentOnDev(t *testing.T) {
	files := validFiles(classDev)
	s := validPage("index.html", classDev)
	s.jsonLD = homeJSONLD(classLatest, "en")
	files["index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classDev, files), `index.html: JSON-LD SoftwareApplication carries softwareVersion for class dev`)
}

// TestHomeAuthorOutsidePageLanguage checks that a home page whose
// SoftwareApplication author links to the author's page in another language
// is reported.
func TestHomeAuthorOutsidePageLanguage(t *testing.T) {
	for _, tc := range []struct{ rel, pageLang, urlLang string }{
		{"index.html", "en", "zh"},
		{"zh/index.html", "zh", "en"},
	} {
		t.Run(tc.rel, func(t *testing.T) {
			files := validFiles(classLatest)
			s := validPage(tc.rel, classLatest)
			s.jsonLD = homeGraph(tc.pageLang, "0.6.2", authorNameForLang(tc.pageLang), "https://zhanwei.wang/"+tc.urlLang+"/")
			files[tc.rel] = renderPage(s)
			wantProblems(t, checkSite(t, classLatest, files), tc.rel+`: JSON-LD SoftwareApplication author url "https://zhanwei.wang/`+tc.urlLang+`/" is not under /`+tc.pageLang+`/`)
		})
	}
}

// TestHomeAuthorName checks that a Chinese home page whose SoftwareApplication
// names the author as the English page does, or by the account handle, is
// reported.
func TestHomeAuthorName(t *testing.T) {
	for _, tc := range []struct{ caseName, authorName, want string }{
		{"English name on the Chinese page", "Zhanwei Wang", `zh/index.html: JSON-LD SoftwareApplication author name "Zhanwei Wang" is the same as the English page's`},
		{"account handle", "wangzw", `zh/index.html: JSON-LD SoftwareApplication author name "wangzw" is the account handle, not a display name`},
	} {
		t.Run(tc.caseName, func(t *testing.T) {
			files := validFiles(classLatest)
			s := validPage("zh/index.html", classLatest)
			s.jsonLD = homeGraph("zh", "0.6.2", tc.authorName, "https://zhanwei.wang/zh/")
			files["zh/index.html"] = renderPage(s)
			wantProblems(t, checkSite(t, classLatest, files), tc.want)
		})
	}
}

// TestDevHomeAuthorMissing checks that a dev home page SoftwareApplication
// without an author name and url, or without only one of them, is reported.
func TestDevHomeAuthorMissing(t *testing.T) {
	for _, tc := range []struct{ name, authorName, authorURL string }{
		{"both missing", "", ""},
		{"url only missing", "Zhanwei Wang", ""},
		{"name only missing", "", "https://zhanwei.wang/en/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := validFiles(classDev)
			s := validPage("index.html", classDev)
			s.jsonLD = homeGraph("en", "", tc.authorName, tc.authorURL)
			files["index.html"] = renderPage(s)
			wantProblems(t, checkSite(t, classDev, files), `index.html: JSON-LD SoftwareApplication has no author name and url`)
		})
	}
}

// TestPublishedHomeAuthorMissing checks that a release's home pages without an
// author pass.
func TestPublishedHomeAuthorMissing(t *testing.T) {
	for _, cls := range []class{classLatest, classLatestCopy, classOlder} {
		t.Run(string(cls), func(t *testing.T) {
			files := validFiles(cls)
			for _, lang := range []string{"en", "zh"} {
				rel := "index.html"
				if lang == "zh" {
					rel = "zh/index.html"
				}
				s := validPage(rel, cls)
				s.jsonLD = homeGraph(lang, "0.6.2", "", "")
				files[rel] = renderPage(s)
			}
			wantProblems(t, checkSite(t, cls, files))
		})
	}
}

// TestPublishedHomeAuthorPartial checks that a release's home page whose
// SoftwareApplication author has only a name or only a url is reported.
func TestPublishedHomeAuthorPartial(t *testing.T) {
	for _, cls := range []class{classLatest, classLatestCopy, classOlder} {
		for _, tc := range []struct{ name, authorName, authorURL string }{
			{"url only missing", "Zhanwei Wang", ""},
			{"name only missing", "", "https://zhanwei.wang/en/"},
		} {
			t.Run(string(cls)+"/"+tc.name, func(t *testing.T) {
				files := validFiles(cls)
				s := validPage("index.html", cls)
				s.jsonLD = homeGraph("en", "0.6.2", tc.authorName, tc.authorURL)
				files["index.html"] = renderPage(s)
				wantProblems(t, checkSite(t, cls, files), `index.html: JSON-LD SoftwareApplication has no author name and url`)
			})
		}
	}
}

// TestSitemapPresentForOlder checks that a sitemap in a non-latest build is
// reported.
func TestSitemapPresentForOlder(t *testing.T) {
	files := validFiles(classOlder)
	files["sitemap.xml"] = sitemapIndex
	wantProblems(t, checkSite(t, classOlder, files), `sitemap.xml: sitemap.xml must not exist for class older`)
}

// TestSitemapMissingForLatest checks that a latest build without a sitemap is
// reported.
func TestSitemapMissingForLatest(t *testing.T) {
	files := validFiles(classLatest)
	delete(files, "sitemap.xml")
	delete(files, "en/sitemap.xml")
	delete(files, "zh/sitemap.xml")
	wantProblems(t, checkSite(t, classLatest, files), `sitemap.xml: missing for class latest`)
}

// TestMissingMarkdownAlternate checks that a page without the text/markdown
// alternate link is reported.
func TestMissingMarkdownAlternate(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	s.markdownAlt = ""
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.html: no text/markdown alternate link`)
}

// TestMissingHomeJSONLD checks that each home page without a
// SoftwareApplication is reported.
func TestMissingHomeJSONLD(t *testing.T) {
	for _, rel := range []string{"index.html", "zh/index.html"} {
		t.Run(rel, func(t *testing.T) {
			files := validFiles(classLatest)
			s := validPage(rel, classLatest)
			s.jsonLD = ""
			files[rel] = renderPage(s)
			wantProblems(t, checkSite(t, classLatest, files), rel+": home page JSON-LD SoftwareApplication is missing")
		})
	}
}

// TestDevLatestVersionForm checks that the latest Version line on a dev page
// is reported.
func TestDevLatestVersionForm(t *testing.T) {
	files := validFiles(classDev)
	files["docs/quickstart/index.md"] = "# Quick start\n\nSource: https://peers.zhanwei.wang/dev/docs/quickstart/index.md\nVersion: v0.6.2 (latest release)\n\nBody."
	wantProblems(t, checkSite(t, classDev, files), `docs/quickstart/index.md: Version line is not the dev form`)
}

// TestRunExitCodes checks that a clean tree exits 0 and a tree with a
// violation exits 1.
func TestRunExitCodes(t *testing.T) {
	t.Run("clean tree", func(t *testing.T) {
		root := writeTree(t, validFiles(classLatest))
		var stderr bytes.Buffer
		if code := run([]string{"-public", root}, &stderr); code != 0 {
			t.Fatalf("run() = %d, want 0; stderr:\n%s", code, stderr.String())
		}
	})
	t.Run("violation", func(t *testing.T) {
		files := validFiles(classLatest)
		s := validPage("docs/quickstart/index.html", classLatest)
		s.robots = "noindex, follow"
		files["docs/quickstart/index.html"] = renderPage(s)
		root := writeTree(t, files)
		var stderr bytes.Buffer
		if code := run([]string{"-public", root}, &stderr); code != 1 {
			t.Fatalf("run() = %d, want 1; stderr:\n%s", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "robots") {
			t.Errorf("stderr does not name the robots violation:\n%s", stderr.String())
		}
	})
}

// TestCanonicalBaseWithoutTrailingSlash checks that -canonical-base without a
// trailing slash is accepted and normalised.
func TestCanonicalBaseWithoutTrailingSlash(t *testing.T) {
	root := writeTree(t, validFiles(classLatestCopy))
	var stderr bytes.Buffer
	args := []string{"-public", root, "-class", "latest-copy", "-canonical-base", "https://peers.zhanwei.wang"}
	if code := run(args, &stderr); code != 0 {
		t.Fatalf("run() = %d, want 0; stderr:\n%s", code, stderr.String())
	}
}

// TestDuplicateRobotsMeta checks that a second robots meta is reported.
func TestDuplicateRobotsMeta(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	page := renderPage(s)
	marker := fmt.Sprintf(`<meta name="robots" content="%s">`, s.robots)
	page = strings.Replace(page, marker, marker+marker, 1)
	files["docs/quickstart/index.html"] = page
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.html: meta name="robots" appears more than once`)
}

// TestDuplicateCanonical checks that a second canonical link is reported.
func TestDuplicateCanonical(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	page := renderPage(s)
	marker := fmt.Sprintf(`<link rel="canonical" href="%s">`, s.canonical)
	page = strings.Replace(page, marker, marker+marker, 1)
	files["docs/quickstart/index.html"] = page
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.html: link rel="canonical" appears more than once`)
}

// TestInvalidJSONLD checks that a malformed JSON-LD block is reported.
func TestInvalidJSONLD(t *testing.T) {
	files := validFiles(classLatest)
	s := validPage("docs/quickstart/index.html", classLatest)
	s.jsonLD = `{"@type":`
	files["docs/quickstart/index.html"] = renderPage(s)
	wantProblems(t, checkSite(t, classLatest, files), `docs/quickstart/index.html: JSON-LD block is not valid JSON`)
}

// TestMissingLLMSFiles checks that a home directory without llms.txt or
// llms-full.txt is reported.
func TestMissingLLMSFiles(t *testing.T) {
	cases := []struct {
		rel  string
		want string
	}{
		{"llms.txt", "llms.txt: missing"},
		{"llms-full.txt", "llms-full.txt: missing"},
		{"zh/llms.txt", "zh/llms.txt: missing"},
	}
	for _, tc := range cases {
		t.Run(tc.rel, func(t *testing.T) {
			files := validFiles(classLatest)
			delete(files, tc.rel)
			wantProblems(t, checkSite(t, classLatest, files), tc.want)
		})
	}
}

// TestLLMSFullWithoutSourceBlock checks that an llms-full.txt with no Source
// line is reported.
func TestLLMSFullWithoutSourceBlock(t *testing.T) {
	files := validFiles(classLatest)
	files["llms-full.txt"] = "# peers\n\nA page block without a Source line."
	wantProblems(t, checkSite(t, classLatest, files), `llms-full.txt: no "Source:" block`)
}

// TestBadFlagsExitTwo checks that bad flag combinations exit with code 2.
func TestBadFlagsExitTwo(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name string
		args []string
	}{
		{"canonical base missing for latest-copy", []string{"-public", dir, "-class", "latest-copy"}},
		{"canonical base given for older", []string{"-public", dir, "-class", "older", "-canonical-base", rootBase}},
		{"unknown class", []string{"-public", dir, "-class", "beta"}},
		{"base without links", []string{"-public", dir, "-base", "/dev/"}},
		{"base without trailing slash", []string{"-public", dir, "-links", "-base", "https://example.test/dev"}},
		{"base that is not a path", []string{"-public", dir, "-links", "-base", "dev/"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if code := run(tc.args, io.Discard); code != 2 {
				t.Fatalf("run(%v) = %d, want 2", tc.args, code)
			}
		})
	}
}

// withVersionMarkup fills each page's version selector with one link per
// version and its version banner with a link naming the latest release.
func withVersionMarkup(files map[string]string, versions []string, latest string) {
	var selector strings.Builder
	selector.WriteString(`<nav data-version-selector>`)
	for _, version := range versions {
		fmt.Fprintf(&selector, `<a href="/%s/">%s</a>`, version, version)
	}
	selector.WriteString(`</nav>`)
	banner := fmt.Sprintf(`<div data-version-banner><a class="hextra-version-banner-link" href="/">%s</a></div>`, latest)
	for rel, content := range files {
		if !strings.HasSuffix(rel, ".html") {
			continue
		}
		content = strings.ReplaceAll(content, `<nav data-version-selector></nav>`, selector.String())
		content = strings.ReplaceAll(content, `<div data-version-banner></div>`, banner)
		files[rel] = content
	}
}

// TestVersionSelectorListsEveryPublishedVersion checks that a selector missing
// one of the versions it must list is reported.
func TestVersionSelectorListsEveryPublishedVersion(t *testing.T) {
	files := validFiles(classLatest)
	versions := []string{"dev", "v0.6.2"}
	withVersionMarkup(files, versions, "v0.6.2")
	root := writeTree(t, files)
	problems, err := checkWithVersionData(root, classLatest, "", nil, versionData{latest: "v0.6.2", versions: versions})
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	wantProblems(t, problems)

	files["docs/quickstart/index.html"] = strings.Replace(
		files["docs/quickstart/index.html"], `>v0.6.2</a>`, `>v0.6.2-old</a>`, 1)
	root = writeTree(t, files)
	problems, err = checkWithVersionData(root, classLatest, "", nil, versionData{latest: "v0.6.2", versions: versions})
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	wantProblems(t, problems, `docs/quickstart/index.html: version selector does not list v0.6.2`)
}

// TestVersionBannerNamesLatest checks that an older page's banner naming
// another version instead of the latest release is reported.
func TestVersionBannerNamesLatest(t *testing.T) {
	files := validFiles(classOlder)
	versions := []string{"dev", "v0.6.2"}
	withVersionMarkup(files, versions, "v0.6.2")
	root := writeTree(t, files)
	problems, err := checkWithVersionData(root, classOlder, "", nil, versionData{latest: "v0.6.2", versions: versions})
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	wantProblems(t, problems)

	files["docs/quickstart/index.html"] = strings.Replace(
		files["docs/quickstart/index.html"],
		`class="hextra-version-banner-link" href="/">v0.6.2</a>`,
		`class="hextra-version-banner-link" href="/">v0.6.1</a>`, 1)
	root = writeTree(t, files)
	problems, err = checkWithVersionData(root, classOlder, "", nil, versionData{latest: "v0.6.2", versions: versions})
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	wantProblems(t, problems, `docs/quickstart/index.html: version banner does not name the latest release v0.6.2`)
}

// TestRunVersionDataFlags checks that run wires -latest and -versions into
// the selector and banner checks of an older version's output.
func TestRunVersionDataFlags(t *testing.T) {
	t.Run("matching flags pass", func(t *testing.T) {
		files := validFiles(classOlder)
		withVersionMarkup(files, []string{"dev", "v0.6.1", "v0.6.2"}, "v0.6.2")
		root := writeTree(t, files)
		var stderr bytes.Buffer
		args := []string{"-public", root, "-class", "older", "-latest", "v0.6.2", "-versions", "dev,v0.6.1,v0.6.2"}
		if code := run(args, &stderr); code != 0 {
			t.Fatalf("run() = %d, want 0; stderr:\n%s", code, stderr.String())
		}
	})
	t.Run("selector omits a published version", func(t *testing.T) {
		files := validFiles(classOlder)
		withVersionMarkup(files, []string{"dev", "v0.6.2"}, "v0.6.2")
		root := writeTree(t, files)
		var stderr bytes.Buffer
		args := []string{"-public", root, "-class", "older", "-latest", "v0.6.2", "-versions", "dev,v0.6.1,v0.6.2"}
		if code := run(args, &stderr); code != 1 {
			t.Fatalf("run() = %d, want 1; stderr:\n%s", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "version selector does not list v0.6.1") {
			t.Errorf("stderr does not report the omitted version:\n%s", stderr.String())
		}
	})
	t.Run("banner names another latest", func(t *testing.T) {
		files := validFiles(classOlder)
		withVersionMarkup(files, []string{"dev", "v0.6.1", "v0.6.2"}, "v0.6.1")
		root := writeTree(t, files)
		var stderr bytes.Buffer
		args := []string{"-public", root, "-class", "older", "-latest", "v0.6.2", "-versions", "dev,v0.6.1,v0.6.2"}
		if code := run(args, &stderr); code != 1 {
			t.Fatalf("run() = %d, want 1; stderr:\n%s", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "version banner does not name the latest release v0.6.2") {
			t.Errorf("stderr does not report the banner:\n%s", stderr.String())
		}
	})
}
