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

If publishing to PyPI succeeds but creating the GitHub Release fails, re-run only the failed job from the Actions tab.
Don't delete and re-push the tag: PyPI never accepts the same version twice, so the publish step would fail.

Tags must look like `vX.Y.Z` or, for a pre-release, `vX.Y.ZaN`, `vX.Y.ZbN` or `vX.Y.ZrcN` (e.g. `v1.4.0rc1`).
Write them exactly like that: `v1.4.0-rc.1` or `v1.4.0.rc1` are rejected. Don't use `v*` tags for anything else
(e.g. `metahq-build`, which is versioned by hand in `packages/db_build/src/metahq_build/__version__.py` and never
published).

### Release candidates

A pre-release tag goes through the same steps and is published to the real PyPI, and its GitHub Release is marked
as a pre-release (it never becomes "Latest"). pip only installs a pre-release when asked for it, so
`pip install metahq-cli` keeps installing the latest final release. To try a release candidate:

```bash
pip install metahq-cli==1.4.0rc1   # also installs metahq-core==1.4.0rc1
# or
pip install --pre metahq-cli
```

When the candidate is good, tag the final release (`v1.4.0`), on the same commit or a later one.

Between releases, local installs report development versions such as `1.3.1.dev4+gabc1234`.

## Dry run on TestPyPI

To rehearse a release without publishing anything real, go to *Actions → Release → Run workflow* and pick a branch.
This runs the same package and binary builds and checks, then:

1. Uploads `metahq-core` and `metahq-cli` to [TestPyPI](https://test.pypi.org/).
2. Installs `metahq-cli` back from TestPyPI and checks the versions and that `metahq --help` runs.

It does **not** publish to PyPI or create a GitHub Release.

The version defaults to `<next patch>.dev<run id><run attempt>` (e.g. `1.3.1.dev123456781`), so *Re-run all jobs*
gets a new version each time. You can type one instead, such as `1.3.1rc1`. TestPyPI never accepts the same version
twice, so a typed version can't be re-run: start a new run with a new version instead. Versions used on TestPyPI
don't affect the real PyPI.

The smoke test downloads only `metahq-core` and `metahq-cli` from TestPyPI and installs every other dependency from the
real PyPI, because anyone can upload packages to TestPyPI.

The *Run workflow* button only appears once `release.yml` is on `main`.

### One-time setup

Uploads use [trusted publishing](https://docs.pypi.org/trusted-publishers/), so no API token is stored in the repo.

- On pypi.org, for **both** `metahq-core` and `metahq-cli`: *Manage → Publishing → Add a trusted publisher* with
  owner `krishnanlab`, repository `meta-hq`, workflow `release.yml`, environment `pypi`.
- On test.pypi.org (a separate account from pypi.org), do the same with environment `testpypi`. If the projects don't
  exist on TestPyPI yet, add them as *pending publishers* from your account's *Publishing* page.
- On GitHub: *Settings → Environments*, create environments named `pypi` and `testpypi` **before the first release**.
  GitHub creates a missing environment automatically on first use, but with no protection rules. For `pypi`, set
  *Deployment branches and tags* to *Selected branches and tags* with a **tag** rule `v*`, and add required reviewers to
  get a manual approval step before a real upload.
