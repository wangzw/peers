---
name: release
description: "How a peers release is made (the release change, make release-check, the annotated vX.Y.Z tag, the Release and Site workflows, and the PyPI and npm publishes). Use before preparing a release change, running make release-check, or creating or pushing a release tag."
---

# Releases

## Setup before the first release that publishes an SDK

Before the first release that publishes the Python SDK, the repository owner sets up the PyPI pending publisher (project `peers-sdk`, owner `wangzw`, repository `peers`, workflow `release.yml`, environment `pypi`) and the `pypi` environment, which has no required reviewers.

Before the first release that publishes the TypeScript SDK, the repository owner publishes the package's placeholder version `0.0.0-dev` to npm by hand with `npm publish --access public --tag dev`, because the first trusted publish cannot create the package and npm refuses a prerelease without a tag; npm stages the first publish of a new package (a public `0.0.0-stage` placeholder) until the owner approves it with 2FA, in the Staged Packages tab or with `npm stage approve`. Then, within the window npm allows before that first trusted publish, the owner adds the trusted publisher for owner `wangzw`, repository `peers`, workflow `release.yml` and environment `npm`, and creates that `npm` environment without required reviewers. The Release workflow then publishes `@wangzw85/peers` to the npm registry under the tag's version.

## The TypeScript SDK release switch

Whether a release tag publishes the TypeScript SDK is committed in the Makefile as `TS_SDK_RELEASE`, and the Release workflow's `release-check` job reads it from the tagged commit through `make -s release-switches`. It is `on`, so a release tag runs the whole sequence below, the four-platform addon build, the tarball check, the TypeScript verification and the npm publish included, together with the Python SDK's build and `publish-pypi`, and `publish-release` waits for PyPI and npm alike. Setting it to `off` would skip `sdk-addon`, `sdk-node-pack`, the TypeScript legs of `sdk-verify` and `publish-npm`, so a release tag would build and verify only the Python SDK, publish `peers-sdk`, and publish the GitHub release once PyPI has the package. A prerelease tag builds and publishes no SDK, with the switch in either position.

## The release run

A release is an annotated tag `vX.Y.Z` on a commit of main. It is made in this order:

1. Prepare one change on main that adds a dated `## [X.Y.Z] - YYYY-MM-DD` section to `CHANGELOG.md`, sets `RELEASE_NOTES_VERSION` in the `Makefile` to `vX.Y.Z`, and brings `docs/site/content/` in line with that section: review every page, in English and Chinese, that the section's entries affect, because the website publishes this content as the release's documentation. The tag fixes the release's whole website (its `docs/site/`, `docs/assets/` and `HUGO_VERSION`), so a site or style fix made after the tag reaches only the next release. The SDK version is never edited by hand: the source tree keeps the placeholder, and the Release workflow writes the tag's version through `make sdk-version`.
2. Merge that change into main and push it.
3. Fetch `origin`, check out the commit to tag with a clean working tree, and run `make release-check VERSION=vX.Y.Z`. It needs Hugo at `HUGO_VERSION`, lychee, and the full history with every tag.
4. Create the annotated tag `vX.Y.Z` on that commit and push the tag.
5. The Release workflow runs on the pushed tag. On a release tag it runs `release-check`, then `sdk-python-build`, `sdk-addon` and `sdk-node-pack`, then `sdk-verify` on Linux and macOS (the Python and TypeScript checks), then `goreleaser`, which creates the GitHub release as a draft, then the registry publishes `publish-pypi` and `publish-npm` as soon as `goreleaser` succeeds, because the `pypi` and `npm` environments have no required reviewers, and last `publish-release`, which turns the draft into a published release once every registry upload job of the run that ran has succeeded. A failure stops the run at that job before anything later in the order runs.
6. If `publish-pypi` or `publish-npm` fails, rerun the run's failed jobs with "Re-run failed jobs". Each upload skips a version that is already on its registry, so a rerun is safe, and because the release stays a draft, the website keeps the previous release as its default until the whole run succeeds.
7. After the Release workflow succeeds, the Site workflow deploys the website with the new release as its default.

A prerelease tag `vX.Y.Z-<suffix>` skips `make release-check`, `publish-pypi` and `publish-npm`, builds and publishes no SDK, and runs `goreleaser` and `publish-release`: its GitHub release is created as a draft and published as a prerelease with no registry upload. It never appears on the website.

## make release-check

`make release-check VERSION=vX.Y.Z` checks that the commit at HEAD can be tagged as release `VERSION`: the version has that form and is higher than every `vX.Y.Z` tag, the commit is on `origin/main` and the working tree is clean, `CHANGELOG.md` has a dated section for the version that `scripts/release-notes` extracts, the Makefile's `RELEASE_NOTES_VERSION` names it, every SDK version file holds its placeholder (`sdk/python/src/peers/_version.py` holds `0.0.0.dev0` and `sdk/typescript/package.json` holds `0.0.0-dev`), the reference-page tests pass, and `make site-check SITE_AS_RELEASE=$(VERSION)` passes. It reads `origin/main` as it is and does not fetch. It is not part of `make check`; the Releases section says when to run it, and the Release workflow runs it again before publishing.
