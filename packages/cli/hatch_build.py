"""Hatchling metadata hook for metahq-cli.

Sets the package's runtime dependencies so that metahq-cli is always pinned to
the metahq-core release with the same version. Both versions come from the same
`vX.Y.Z` git tag, so they cannot drift apart.

To add or change a dependency of metahq-cli, edit `BASE_DEPENDENCIES` below.
"""

from typing import Any

from hatchling.metadata.plugin.interface import MetadataHookInterface
from packaging.version import Version

BASE_DEPENDENCIES = [
    "certifi>=2026.10.19",
    "click>=8.3.0",
    "rich>=13.0.0",
    "requests>=2.34.2",
    "urllib3>=2.8.0",
]


def core_requirement(version: str) -> str:
    """Return the metahq-core requirement for a given metahq-cli version.

    Any publishable version (e.g. ``1.3.1``, ``1.3.1rc1``, or a TestPyPI dry-run
    version like ``1.3.1.dev123``) gets an exact pin. Versions with a local part
    (e.g. ``1.3.1.dev4+gabc123``) are left unpinned: they only come from local
    git checkouts inside the uv workspace, where metahq-core is always supplied
    from source, and an exact pin there would break resolution whenever the two
    packages were built at different commits. PyPI rejects local versions, so
    an unpinned build can never be published.

    Args:
        version: The metahq-cli version computed from git.

    Returns:
        A PEP 508 requirement string for metahq-core.
    """
    if Version(version).local is not None:
        return "metahq-core"
    return f"metahq-core=={version}"


class CustomMetadataHook(MetadataHookInterface):
    """Fill in `project.dependencies`, including the metahq-core pin."""

    def update(self, metadata: dict[str, Any]) -> None:
        metadata["dependencies"] = [
            *BASE_DEPENDENCIES,
            core_requirement(metadata["version"]),
        ]
