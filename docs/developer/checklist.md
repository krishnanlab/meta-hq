# Publishing Checklist

Before a MetaHQ package is published to PyPI, make sure all statements below are satisfied.

1. All tests passing.
2. Updated/checked hard-coded variables in:
    - `/packages/core/src/metahq_core/util/supported.py` for `metahq_core`.
    - `/packages/cli/src/metahq_cli/util/supported.py` for `metahq_cli`.
3. Made note of any new hard-coded variables.
4. Updated/checked dependencies in:
    - `/packages/core/pyproject.toml` for `metahq_core`.
    - `/packages/cli/hatch_build.py` (`BASE_DEPENDENCIES`) for `metahq_cli`.
5. Updated/checked `metahq setup` example specifying a DOI in `docs/user-guide/setup.md` with newest MetaHQ data package DOI.
6. Updated/checked manual documentation in `docs/user-guide`.

Package versions are **not** edited by hand (see below).

## Cutting a release

`metahq-core` and `metahq-cli` always share one version, and it comes from the git tag.
Once the checklist above is done and the release commit is on `main`:

```bash
git checkout main && git pull
git tag vX.Y.Z
git push origin vX.Y.Z
```

The [`release.yml`](https://github.com/krishnanlab/meta-hq/blob/main/.github/workflows/release.yml) workflow then:

1. Builds `metahq-core` and `metahq-cli` at version `X.Y.Z`, with `metahq-cli` pinned to `metahq-core==X.Y.Z`.
2. Checks that the built versions and the pin match the tag.
3. Builds the standalone `metahq` binaries.
4. Publishes both packages to PyPI, but only if every build above succeeded.
5. Creates the GitHub Release with the packages and binaries attached.

Tags must look like `vX.Y.Z`. Don't use `v*` tags for anything else (e.g. `metahq-build`, which is versioned
by hand in `packages/db_build/src/metahq_build/__version__.py` and never published).

Between releases, local installs report development versions such as `1.3.1.dev4+gabc1234`.

## Dry run on TestPyPI

To rehearse a release without publishing anything real, go to *Actions → Release → Run workflow* and pick a branch.
This runs the same package and binary builds and checks, then:

1. Uploads `metahq-core` and `metahq-cli` to [TestPyPI](https://test.pypi.org/).
2. Installs `metahq-cli` back from TestPyPI and checks the versions and that `metahq --help` runs.

It does **not** publish to PyPI or create a GitHub Release.

The version defaults to `<next patch>.dev<run id>` (e.g. `1.3.1.dev12345678`). You can type one instead, such as
`1.3.1rc1`. TestPyPI never accepts the same version twice, so pick a new one for each run, and don't use a
version you plan to release for real.

The *Run workflow* button only appears once `release.yml` is on `main`.

### One-time setup

Uploads use [trusted publishing](https://docs.pypi.org/trusted-publishers/), so no API token is stored in the repo.

- On pypi.org, for **both** `metahq-core` and `metahq-cli`: *Manage → Publishing → Add a trusted publisher* with
  owner `krishnanlab`, repository `meta-hq`, workflow `release.yml`, environment `pypi`.
- On test.pypi.org (a separate account from pypi.org), do the same with environment `testpypi`. If the projects don't
  exist on TestPyPI yet, add them as *pending publishers* from your account's *Publishing* page.
- On GitHub: *Settings → Environments*, create environments named `pypi` and `testpypi`. Optionally add required
  reviewers to `pypi` to get a manual approval step before a real upload.
