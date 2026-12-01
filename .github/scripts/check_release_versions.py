"""Check that built metahq-core / metahq-cli wheels have the expected version.

Run from CI before anything is published, either against a release tag:

    python .github/scripts/check_release_versions.py dist/ --tag v1.3.1

or against an explicit version (used by TestPyPI dry runs):

    python .github/scripts/check_release_versions.py dist/ --version 1.3.1.dev123

Fails (exit 1) unless:
- a tag, if given, looks like ``vX.Y.Z``,
- there is exactly one metahq-core and one metahq-cli wheel in the directory,
- both wheels have the expected version, and
- the metahq-cli wheel requires exactly ``metahq-core==<expected version>``.
"""

import argparse
import re
import zipfile
from email.parser import Parser
from pathlib import Path

TAG_PATTERN = re.compile(r"^v(\d+\.\d+\.\d+)$")


def read_metadata(wheel: Path) -> dict[str, list[str]]:
    """Return a wheel's METADATA headers as {header: [values]}."""
    with zipfile.ZipFile(wheel) as zf:
        name = next(n for n in zf.namelist() if n.endswith(".dist-info/METADATA"))
        message = Parser().parsestr(zf.read(name).decode())
    fields: dict[str, list[str]] = {}
    for key, value in message.items():
        fields.setdefault(key, []).append(value)
    return fields


def find_wheel(dist: Path, prefix: str) -> Path:
    """Return the single wheel in `dist` whose name starts with `prefix`."""
    wheels = sorted(dist.glob(f"{prefix}-*.whl"))
    if len(wheels) != 1:
        raise SystemExit(f"Expected one {prefix} wheel in {dist}, found {wheels}")
    return wheels[0]


def version_from_tag(tag: str) -> str | None:
    """Return ``X.Y.Z`` for a ``vX.Y.Z`` tag, or None if the tag is malformed."""
    match = TAG_PATTERN.match(tag)
    return match.group(1) if match else None


def check(expected: str, dist: Path) -> list[str]:
    """Return a list of problems (empty means the wheels are consistent)."""
    errors = []
    core = read_metadata(find_wheel(dist, "metahq_core"))
    cli = read_metadata(find_wheel(dist, "metahq_cli"))

    for label, meta in (("metahq-core", core), ("metahq-cli", cli)):
        version = meta["Version"][0]
        if version != expected:
            errors.append(f"{label} version is {version}, expected {expected}")

    core_reqs = [
        r for r in cli.get("Requires-Dist", []) if r.startswith("metahq-core")
    ]
    if core_reqs != [f"metahq-core=={expected}"]:
        errors.append(
            f"metahq-cli requires {core_reqs}, expected ['metahq-core=={expected}']"
        )
    return errors


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("dist", type=Path, help="directory containing the wheels")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--tag", help="release tag, must look like vX.Y.Z")
    group.add_argument("--version", help="expected version, e.g. 1.3.1.dev123")
    args = parser.parse_args()

    if args.tag is not None:
        expected = version_from_tag(args.tag)
        if expected is None:
            raise SystemExit(f"ERROR: Tag {args.tag!r} is not of the form vX.Y.Z")
    else:
        expected = args.version

    errors = check(expected, args.dist)
    if errors:
        for error in errors:
            print(f"ERROR: {error}")
        raise SystemExit(1)
    print(f"OK: metahq-core and metahq-cli wheels are both {expected}")


if __name__ == "__main__":
    main()
