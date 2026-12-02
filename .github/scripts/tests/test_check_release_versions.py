"""Tests for .github/scripts/check_release_versions.py.

The script is not part of an installed package, so it is loaded from its path.
Run with:  uv run pytest .github/scripts/tests
"""

import importlib.util
import sys
import zipfile
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "check_release_versions.py"
_spec = importlib.util.spec_from_file_location("check_release_versions", SCRIPT)
crv = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(crv)

CLI_BASE_REQUIRES = ("click>=8.3.0", "rich>=13.0.0")


def make_wheel(dist: Path, dist_name: str, version: str, requires=()) -> Path:
    """Write a minimal wheel containing only a METADATA file."""
    wheel = dist / f"{dist_name}-{version}-py3-none-any.whl"
    lines = ["Metadata-Version: 2.4", f"Name: {dist_name}", f"Version: {version}"]
    lines += [f"Requires-Dist: {req}" for req in requires]
    with zipfile.ZipFile(wheel, "w") as zf:
        zf.writestr(
            f"{dist_name}-{version}.dist-info/METADATA", "\n".join(lines) + "\n"
        )
    return wheel


def make_release(dist: Path, core: str, cli: str, core_req: str | None) -> None:
    """Write a metahq-core wheel and a metahq-cli wheel requiring `core_req`."""
    make_wheel(dist, "metahq_core", core)
    requires = [*CLI_BASE_REQUIRES] + ([core_req] if core_req else [])
    make_wheel(dist, "metahq_cli", cli, requires)


class TestVersionFromTag:
    @pytest.mark.parametrize(
        ("tag", "expected"),
        [
            ("v1.4.0", "1.4.0"),
            ("v10.20.30", "10.20.30"),
            ("v1.4.0a1", "1.4.0a1"),
            ("v1.4.0b2", "1.4.0b2"),
            ("v1.4.0rc1", "1.4.0rc1"),
            ("v1.4.0rc12", "1.4.0rc12"),
        ],
        ids=["final", "multi-digit", "alpha", "beta", "rc", "rc-multi-digit"],
    )
    def test_accepts_final_and_prerelease_tags(self, tag, expected):
        assert crv.version_from_tag(tag) == expected

    @pytest.mark.parametrize(
        "tag",
        [
            "",
            "v1.4",
            "1.4.0",
            "v1.4.0-rc.1",
            "v1.0.0-rc.4",
            "v1.4.0.rc1",
            "v1.4.0rc",
            "v1.4.0c1",
            "v1.4.0.dev1",
            "v1.4.0.post1",
            "v1.4.0+local",
            "v1.4.0\n",
            "push",
        ],
        ids=[
            "empty",
            "two-parts",
            "no-v",
            "dashed-rc",
            "old-repo-rc-tag",
            "dotted-rc",
            "rc-without-number",
            "c-instead-of-rc",
            "dev",
            "post",
            "local",
            "trailing-newline",
            "non-version-tag",
        ],
    )
    def test_rejects_other_tag_forms(self, tag):
        assert crv.version_from_tag(tag) is None


class TestFindWheel:
    def test_returns_the_only_matching_wheel(self, tmp_path):
        wheel = make_wheel(tmp_path, "metahq_core", "1.4.0")
        make_wheel(tmp_path, "metahq_cli", "1.4.0")

        assert crv.find_wheel(tmp_path, "metahq_core") == wheel

    def test_exits_when_no_wheel_matches(self, tmp_path):
        with pytest.raises(SystemExit, match="Expected one metahq_core wheel"):
            crv.find_wheel(tmp_path, "metahq_core")

    def test_exits_when_several_wheels_match(self, tmp_path):
        make_wheel(tmp_path, "metahq_core", "1.4.0")
        make_wheel(tmp_path, "metahq_core", "1.4.1")

        with pytest.raises(SystemExit, match=r"found \[.*1\.4\.0.*1\.4\.1"):
            crv.find_wheel(tmp_path, "metahq_core")


class TestReadMetadata:
    def test_collects_repeated_headers_in_order(self, tmp_path):
        wheel = make_wheel(
            tmp_path, "metahq_cli", "1.4.0", ["click>=8.3.0", "metahq-core==1.4.0"]
        )

        meta = crv.read_metadata(wheel)

        assert meta["Version"] == ["1.4.0"]
        assert meta["Requires-Dist"] == ["click>=8.3.0", "metahq-core==1.4.0"]


class TestCheck:
    @pytest.mark.parametrize(
        "version", ["1.4.0", "1.4.0rc1", "1.3.1.dev123456781"], ids=["final", "rc", "dev"]
    )
    def test_consistent_wheels_have_no_errors(self, tmp_path, version):
        make_release(tmp_path, version, version, f"metahq-core=={version}")

        assert crv.check(version, tmp_path) == []

    def test_reports_core_version_mismatch(self, tmp_path):
        make_release(tmp_path, "1.3.9", "1.4.0", "metahq-core==1.4.0")

        assert crv.check("1.4.0", tmp_path) == [
            "metahq-core version is 1.3.9, expected 1.4.0"
        ]

    def test_reports_cli_version_mismatch(self, tmp_path):
        make_release(tmp_path, "1.4.0", "1.4.0rc1", "metahq-core==1.4.0")

        assert crv.check("1.4.0", tmp_path) == [
            "metahq-cli version is 1.4.0rc1, expected 1.4.0"
        ]

    @pytest.mark.parametrize(
        ("core_req", "found"),
        [
            (None, "[]"),
            ("metahq-core", "['metahq-core']"),
            ("metahq-core>=1.4.0", "['metahq-core>=1.4.0']"),
            ("metahq-core==1.3.0", "['metahq-core==1.3.0']"),
        ],
        ids=["missing", "unpinned", "lower-bound", "wrong-version"],
    )
    def test_reports_bad_core_pin(self, tmp_path, core_req, found):
        make_release(tmp_path, "1.4.0", "1.4.0", core_req)

        assert crv.check("1.4.0", tmp_path) == [
            f"metahq-cli requires {found}, expected ['metahq-core==1.4.0']"
        ]


class TestMain:
    def run_main(self, monkeypatch, *args):
        monkeypatch.setattr(sys, "argv", ["check_release_versions.py", *args])
        crv.main()

    def test_passes_for_matching_prerelease_tag(self, tmp_path, monkeypatch, capsys):
        make_release(tmp_path, "1.4.0rc1", "1.4.0rc1", "metahq-core==1.4.0rc1")

        self.run_main(monkeypatch, str(tmp_path), "--tag", "v1.4.0rc1")

        assert "OK: metahq-core and metahq-cli wheels are both 1.4.0rc1" in (
            capsys.readouterr().out
        )

    def test_passes_for_matching_explicit_version(self, tmp_path, monkeypatch, capsys):
        make_release(tmp_path, "1.3.1.dev5", "1.3.1.dev5", "metahq-core==1.3.1.dev5")

        self.run_main(monkeypatch, str(tmp_path), "--version", "1.3.1.dev5")

        assert "wheels are both 1.3.1.dev5" in capsys.readouterr().out

    def test_rejects_malformed_tag_before_reading_wheels(self, tmp_path, monkeypatch):
        with pytest.raises(SystemExit, match=r"'v1\.4\.0-rc\.1' must look like vX\.Y\.Z"):
            self.run_main(monkeypatch, str(tmp_path), "--tag", "v1.4.0-rc.1")

    def test_exits_1_and_prints_every_error(self, tmp_path, monkeypatch, capsys):
        make_release(tmp_path, "1.3.9", "1.3.9", "metahq-core")

        with pytest.raises(SystemExit) as excinfo:
            self.run_main(monkeypatch, str(tmp_path), "--tag", "v1.4.0")

        assert excinfo.value.code == 1
        out = capsys.readouterr().out
        assert "ERROR: metahq-core version is 1.3.9, expected 1.4.0" in out
        assert "ERROR: metahq-cli version is 1.3.9, expected 1.4.0" in out
        assert "ERROR: metahq-cli requires ['metahq-core']" in out

    def test_tag_and_version_are_mutually_exclusive(self, tmp_path, monkeypatch, capsys):
        with pytest.raises(SystemExit) as excinfo:
            self.run_main(
                monkeypatch, str(tmp_path), "--tag", "v1.4.0", "--version", "1.4.0"
            )

        assert excinfo.value.code == 2
        assert "not allowed with argument" in capsys.readouterr().err
