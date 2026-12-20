# Build every published release of the website from its own tag

## Context

The website under `docs/site/` is a Hugo site deployed to GitHub Pages by `.github/workflows/site.yml`. A single build of main's content documents behaviour a reader running an earlier release does not have. Every published patch release from the oldest release `docs/site/versions.yaml` names is a version a reader can have installed, and the unreleased main is a further version the documentation shows.

A release's whole site belongs to that release: its documentation, demo videos and posters, share cards, page descriptions, llms.txt text, templates, stylesheets, translations, static files, `hugo.yaml`, and the theme version its `go.mod` pins. Showing a release's documentation with another release's media, wording, template or stylesheet disagrees with the release in the same way as main-only content. Earlier releases may also lack media files, template features and configuration keys that later releases added.

- GitHub Pages serves one uploaded artifact per deployment, sets no response headers and performs no server-side redirect, so every version is in one artifact.
- Existing links address the site root: `README.md`, `.github/ISSUE_TEMPLATE/config.yml`, external pages, and the Cloudflare rule documented in `docs/site/hugo.yaml` that answers a request with `Accept: text/markdown` with the page's `index.md`.
- The signals that tell search engines and agents which version a page belongs to (robots meta, canonical, banner, version selector, `Version:` lines; [ADR-versioned-website-indexing](adr-versioned-website-indexing.md)) are rendered by a version's own templates. An earlier version's signals depend on releases published after it: the selector lists them and the banner names the current latest. Its own ref cannot know those releases, so the shared version data is the only configuration it needs from outside its ref.
- Pages take their dates from git history (`enableGitInfo` in `docs/site/hugo.yaml`), which needs each version's full history.
- The `github-pages` environment accepts deployments from main only.

## Options Considered

### Build one site from main

**Rejected**: a reader of an earlier release reads documentation of behaviour that release does not have, which is the disagreement the decision removes.

### Store built snapshots

Build each release once when it is published and keep the output, on a `gh-pages` branch or as release assets, adding only the new release at each deploy.

**Rejected**: a stored snapshot keeps the selector, banner and indexing signals of the deploy that built it, so an earlier release neither lists later releases nor names the current latest, and a template correction never reaches it. Changing that requires rebuilding the snapshots.

### Build each release from its own ref with no shared version data

Check out each release and build its whole `docs/site/` as it was, with no version configuration from the deploying commit.

**Rejected**: the templates of a release emit the selector and banner derived from the versions they knew at its tag, so an earlier release would not list releases published after it, would not name the current latest, and would classify itself against itself rather than against the latest release.

### Take templates, stylesheets, translations, static files and configuration from the deploying commit

Build each release from its own content and media but take its templates under `docs/site/layouts/`, stylesheets under `docs/site/assets/`, translations under `docs/site/i18n/`, non-image static files, `go.mod` and `go.sum`, and the rest of `docs/site/hugo.yaml` beyond the version data from the deploying commit, so one template set renders every version.

**Rejected**: sharing site files between releases needs an explicit reason, and a version's whole site is part of its release. A shared template, stylesheet, translation, static file or configuration entry puts another release's code or wording on a published version's pages, and a later change to any of them alters every earlier release at once without a new release.

### Take each release's content with the deploying commit's media and wording

Build each release from its own content but take its media files and per-language `title` and `params` from the deploying commit.

**Rejected**: a release's pages pair its documentation with the newest demo, share cards, description and llms.txt text, so a page can show or describe behaviour that release does not have. A later release that changes its demo or wording changes every earlier release's pages at once.

### Fill a release's missing media and configuration from the deploying commit

Take each release's ref as the source, and take any file, `params` key or language `title` or `params` that ref lacks from the deploying commit rather than leaving it out.

**Rejected**: a release that lacks a media file, a `params` key or a language's `title` or `params` would show the deploying commit's newest media or wording for it, the disagreement the decision removes. It would also let a new `params` key or a new media file change older releases' pages without a new release.

### Point a published version at a maintenance commit in `docs/site/versions.yaml`

Add an entry to `docs/site/versions.yaml` naming a commit other than the version's tag, so a fault in a published release's own site files can be repaired without a new release.

**Rejected**: a published version is its tag and is never changed. A maintenance commit or a ref pointing a version at another commit makes the deployed version differ from its release; a version that cannot build from its own tag, cannot render the version signals from the shared data, or fails the current checks leaves the site instead.

### Serve the latest release at /latest/

Put every version under its own path, the latest included, and send the root to `/latest/`.

**Rejected**: GitHub Pages has no server-side redirect, so the root would answer with a client-side redirect page; existing links and the Markdown rewrite rule address the root, and a crawler or agent that does not follow that page gets no content there.

### Build every published release from its own tag on each deploy

**Adopted**; see Decision.

## Decision

Adopt a rebuild of every published release entirely from its own tag on each deploy of the website, keeping nothing built between deploys:

- The deployed versions are the `vX.Y.Z` tags at or after the oldest release `docs/site/versions.yaml` records that have a published GitHub release, neither a draft nor a prerelease. Checks build every `vX.Y.Z` tag from the oldest on. The latest is the highest by semantic version. A version's ref is its tag; the repository supplies no other commit for it.
- Each version builds its whole site from its own ref, checked out with full history: its `docs/site/` (content, media under `docs/site/static/images/`, templates under `docs/site/layouts/`, stylesheets under `docs/site/assets/`, translations under `docs/site/i18n/`, non-image static files under `docs/site/static/`, `docs/site/hugo.yaml`, `docs/site/go.mod` and `docs/site/go.sum`), its media under `docs/assets/`, and its `Makefile`'s `HUGO_VERSION`. Nothing under `docs/site/` or `docs/assets/` is taken from the deploying commit. The runner provides one Hugo, the version main pins; every published release must pin that version, and a ref whose pin differs fails the whole run clearly rather than building with another version.
- The working tree is built as `/dev/` from its own files.
- The only configuration shared with a version is the version data passed as an overlay configuration: `params.release`; `params.version` with `name`, `class` (`latest`, `latest-copy`, `older` or `dev`), `canonicalBaseURL`, `latestBaseURL` and `latestName`; and `params.versions` with the `name`, `url` and `class` of every published version and of `/dev/`. The version's own templates render its selector, banner, robots meta, canonical and `Version:` lines from that data. The keys and their shape are an interface: a later change keeps supplying the same shape to every version whose templates read it.
- Each version is a snapshot of its release. The only links between versions are the version selector, the older-version banner, the 404 page's version list and latest link, and the `Version:` lines and other-version list of the Markdown renditions and llms.txt files, all rendered by each version's own templates from the shared version data. A link between versions, whether into another version's directory or from a non-root version into the root, is allowed only as one of these and otherwise fails the checks; the target of an allowed link may not exist in the other version, and the reader then gets the 404 page. Between snapshots there is no other relation, and nothing rewrites a version's output during deploy: after its own build, a version's files are only copied into place and checked.
- The deploying commit's checks run on every published version's own output: its `scripts/site-meta` check with the build's class and version data, and its assembly checks. Those checks are shared rather than taken from the version's tag because a served version passes the current checks, and one that does not leaves the site.
- A version leaves the site when it cannot build from its own tag, when its own templates do not render the version signals from the shared version data, or when its output fails the current checks. Because `docs/site/versions.yaml` names only `oldest`, a version leaves only by raising `oldest` past it, which also removes every older version.
- Each build gets its own base URL and its own class's disabled kinds; a non-latest build disables `sitemap` and `robotstxt` in addition to the kinds its own `hugo.yaml` lists. The latest release is served at the root and at `/vX.Y.Z/`, every other published release at `/vX.Y.Z/`, and the working tree at `/dev/`. The files served at the host root come from the latest release's build.
- The Site workflow deploys from main on a push to main and after every successful run of the Release workflow; a pull request that touches the website builds and checks every version without deploying.

## Consequences

A release's pages carry that release's whole site: its content, media, templates, stylesheets, translations, static files, configuration and theme version, while its version selector, banner and indexing signals follow from the shared version data. A template change on main has to render only main's content, since each release renders its own, while a change to the shared version data's keys or shape must still be understood by every version whose templates read it. New wording, media, templates and styles reach the root only when a release that carries them is published, while the working tree shows them at `/dev/` in the meantime. A version becomes the default only after its GitHub release is published; a tag whose Release run fails is never deployed. Versions below the oldest recorded release are not built, so their paths answer with the latest release's 404 page.

**Costs accepted:**

- Deploy and check time grow with the number of published releases: every deploy and every pull request that touches the website builds each one.
- A published version's pages never change, so it keeps its own template defects; a template or style fix reaches readers only through a new release that carries it.
- An upgrade of Hugo on main has to bring each Hugo version a published release pins with it.
- A deploy reads the list of published releases from GitHub, and every build needs the repository's full history and tags; a shallow clone or an export without history cannot run it.
- The deploying commit's checks run on every published version's own output, so a check added later can make a published version, and with it every older one, leave the site.

## Invalidation Conditions

Choosing which versions the site serves or another build model has to be weighed again if the runner cannot supply each Hugo version a published release pins, if one Site workflow run can no longer build every published release within the GitHub Actions job time limit, or if versions leaving the site remove a release readers still need.
