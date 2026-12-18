# Rebuild every published release of the website from git on each deploy

## Context

The website under `docs/site/` is a Hugo site deployed to GitHub Pages by `.github/workflows/site.yml`. A single build of main's content documents behaviour a reader running an earlier release does not have. Every published patch release from v0.6.1 on is a version a reader can have installed, and the unreleased main is a further version the documentation shows.

A release's pages carry media and product wording that belong to it: its demo videos and posters, share cards, page description and the text its llms.txt carries describe what that release does. Showing a release's documentation with another release's media or wording disagrees with the release in the same way as main-only content. Earlier releases may also lack media files and per-language `params` keys that later releases added.

- GitHub Pages serves one uploaded artifact per deployment, sets no response headers and performs no server-side redirect, so every version is in one artifact.
- Existing links address the site root: `README.md`, `.github/ISSUE_TEMPLATE/config.yml`, external pages, and the Cloudflare rule documented in `docs/site/hugo.yaml` that answers a request with `Accept: text/markdown` with the page's `index.md`.
- The signals that tell search engines and agents which version a page belongs to (robots meta, canonical, banner, version selector, `Version:` lines; [ADR-versioned-website-indexing](adr-versioned-website-indexing.md)) are rendered by the templates, and an earlier version's signals depend on releases published after it: the selector lists them and the banner names the current latest.
- The templates and configuration at v0.6.1's tag carry none of those signals, and its site content was aligned with the release only in a commit after the tag.
- Pages take their dates from git history (`enableGitInfo` in `docs/site/hugo.yaml`), which needs each version's full history.
- The `github-pages` environment accepts deployments from main only.

## Options Considered

### Build one site from main

**Rejected**: a reader of an earlier release reads documentation of behaviour that release does not have, which is the disagreement the decision removes.

### Store built snapshots

Build each release once when it is published and keep the output, on a `gh-pages` branch or as release assets, adding only the new release at each deploy.

**Rejected**: a stored snapshot keeps the selector, banner and indexing signals of the deploy that built it, so an earlier release neither lists later releases nor names the current latest, and a template correction never reaches it. Changing that requires rebuilding the snapshots.

### Build each release with its own templates

Check out each release and build its whole `docs/site/` as it was.

**Rejected**: the templates at v0.6.1 emit no version signals, and every later release would keep the signals of its own time, so the versions in one deployment would disagree on robots meta, canonical and selector.

### Take each release's content with the deploying commit's media and wording

Build each release from its own content but take its media files, per-language `title` and `params`, and templates from the deploying commit.

**Rejected**: a release's pages pair its documentation with the newest demo, share cards, description and llms.txt text, so a page can show or describe behaviour that release does not have. A later release that changes its demo or wording changes every earlier release's pages at once.

### Fill a release's missing media and configuration from the deploying commit

Take each release's ref as the source, and take any file, `params` key or language `title` or `params` that ref lacks from the deploying commit rather than leaving it out.

**Rejected**: a release that lacks a media file, a `params` key or a language's `title` or `params` would show the deploying commit's newest media or wording for it, the disagreement the decision removes. It would also let a new `params` key or a new media file change older releases' pages without a new release.

### Serve the latest release at /latest/

Put every version under its own path, the latest included, and send the root to `/latest/`.

**Rejected**: GitHub Pages has no server-side redirect, so the root would answer with a client-side redirect page; existing links and the Markdown rewrite rule address the root, and a crawler or agent that does not follow that page gets no content there.

### Rebuild every published release from git on each deploy

**Adopted**; see Decision.

## Decision

Adopt a rebuild of every published release on each deploy of the website, keeping nothing built between deploys:

- The deployed versions are the `vX.Y.Z` tags at or after the oldest release the repository records for the website that have a published GitHub release, neither a draft nor a prerelease. Checks build every `vX.Y.Z` tag from the oldest on. The latest is the highest by semantic version.
- Each version takes from its own ref, which is its tag unless the repository names another commit for it, checked out with full history: its site content under `docs/site/content/`, its media under `docs/assets/` and `docs/site/static/images/`, and, from its `docs/site/hugo.yaml`, each language's `title` and `params`. Its pages therefore show that version's content with that version's media and product wording: its demo videos and posters, share cards, page descriptions and llms.txt text.
- Everything else comes from the deploying commit, so one template set renders every version: the templates under `docs/site/layouts/`, the stylesheets under `docs/site/assets/`, the translations under `docs/site/i18n/`, the non-image static files under `docs/site/static/`, `go.mod` and `go.sum`, and the rest of `docs/site/hugo.yaml` beyond each language's `title` and `params`, such as its menus, language list and labels, outputs, module settings and site-level parameters. The working tree is built as `/dev/` from its own files.
- A version's ref is the only source for its content, media and per-language `title` and `params`: what the ref lacks, a file under those paths, a `params` key, or a language's `title` or `params`, is absent from that version's build, never taken from the deploying commit. Shared templates omit the element whose file or key is missing; for example, pages without a share card emit no `og:image`, a version without demo media renders no demo embed, and a build without llms.txt text leaves out that section.
- The latest release is served at the root and at `/vX.Y.Z/`, every other published release at `/vX.Y.Z/`, and the working tree at `/dev/`. The files served at the host root come from the root build.
- The Site workflow deploys from main on a push to main and after every successful run of the Release workflow; a pull request that touches the website builds and checks every version without deploying.

## Consequences

A release's pages keep that release's content, media and product wording while their templates, metadata and signals follow the latest deploy. An earlier release keeps its own demo, share card and description, and the root, as the latest release, shows the latest published release's wording and media: new wording reaches the root only when a release that carries it is published, while the working tree shows it at `/dev/` in the meantime. A version becomes the default only after its GitHub release is published; a tag whose Release run fails is never deployed.

**Costs accepted:**

- Deploy and check time grow with the number of published releases: every deploy and every pull request that touches the website builds each one.
- A template or configuration change must render the content, media and per-language configuration of every published release. A change that needs something an earlier release lacks, such as a front matter field, a shortcode, a media file or a `params` key, cannot land until it handles that release's content and leaves out the elements it lacks, because an earlier release's content, media and wording are never edited.
- An earlier release that lacks a media file, a `params` key or a language's `title` or `params` keeps that absence: its pages leave out the corresponding element, such as a share card's `og:image`, a demo embed or an llms.txt section, rather than showing the deploying commit's.
- New wording, demos and share cards reach the root only with a release; until then only `/dev/` shows them.
- A deploy reads the list of published releases from GitHub, and every build needs the repository's full history and tags; a shallow clone or an export without history cannot run it.
- A release whose aligned site content lands after its tag needs an entry in `docs/site/versions.yaml` naming that commit, which supplies that version's content, media and wording.
- One Hugo version and one theme version build every release; upgrading either must build all of them.

## Invalidation Conditions

The decision holds while one Site workflow run builds every published release. If that build outgrows the job time limit of GitHub Actions, or a template change can no longer render an earlier release's content, media and configuration without editing it, storing or freezing earlier builds has to be weighed again.
