"""Propagate the DQX version (source of truth: ``src/databricks/labs/dqx/__version__.py``) to the
places that must track it: versioned GitHub source URLs in the docs, and the ``dqx_version`` bundle
variable in the MCP server's ``databricks.yml`` (the derived ``databricks-labs-dqx==${{var.dqx_version}}``
pin and in-repo wheel filename follow from it). The DQX Studio app's ``dqx_version`` is deliberately
not synced: Studio moves to a published DQX in its own release, together with its Marketplace lock.

Runs as part of ``make fmt`` — bump ``__version__.py``, run ``make fmt``, and the new version
propagates everywhere. Idempotent: re-running with an unchanged version rewrites nothing.
"""

import re
from pathlib import Path

# Repository paths whose docs links always point at main instead of the release tag: DQX Studio ships
# separately from Core, and the contribution process applies to new pull requests. Directories end with "/".
MAIN_ONLY_PATHS = ("app/", "CONTRIBUTING.md")


def get_dqx_version(version_path: Path) -> str:
    """Extract the version string from the __version__.py file."""
    content = version_path.read_text(encoding="utf-8")
    match = re.search(r'__version__\s*=\s*"(?P<version>[\d.]+)"', content)
    if not match:
        raise ValueError(f"Version not found in {version_path}")
    return match.group("version")


def update_mdx_files(mdx_dir: Path, version: str) -> None:
    """Pin Core source URLs to its version and keep URLs of MAIN_ONLY_PATHS on main."""
    mdx_files = list(mdx_dir.rglob("*.mdx"))  # Recursive search

    if not mdx_files:
        return

    # A file entry must end there (e.g. CONTRIBUTING.md, not CONTRIBUTING.md.bak); a directory entry is a prefix.
    main_only = "|".join(
        re.escape(path) if path.endswith("/") else rf"{re.escape(path)}(?![\w.-])" for path in MAIN_ONLY_PATHS
    )
    pattern = re.compile(
        rf"(https://github.com/databrickslabs/dqx/blob/)(?:main|v\d+\.\d+\.\d+)/(?P<main_path>{main_only})?"
    )

    def replace_source_ref(match: re.Match[str]) -> str:
        main_path = match.group("main_path") or ""
        ref = "main" if main_path else f"v{version}"
        return f"{match.group(1)}{ref}/{main_path}"

    for mdx_file in mdx_files:
        content = mdx_file.read_text(encoding="utf-8")
        updated_content = pattern.sub(replace_source_ref, content)

        if updated_content != content:
            mdx_file.write_text(updated_content, encoding="utf-8")
            print(f"Updated GitHub source URLs in {mdx_file}")


def update_dqx_pins(version: str):
    """Bump the pinned ``databricks-labs-dqx`` version in the bundle files that track it.

    Running this as part of ``make fmt`` keeps those references in lockstep with __version__.py: bump
    __version__.py, run ``make fmt``, and the new version propagates. Any extras (e.g.
    ``[llm,datacontract]``) are preserved.

    The MCP server's ``databricks.yml`` expresses the version through a single ``dqx_version`` bundle
    variable: the ``==`` production pin and the in-repo wheel filename both derive from it via
    ``${var.dqx_version}``. So the literal ``==<version>`` pin regex below intentionally does NOT match
    there (it has no digits to rewrite); the ``dqx_version`` default is bumped instead, and DAB
    propagates it to the derived pin and wheel name.

    The DQX Studio app's ``databricks.yml`` uses the same variable but is NOT bumped here. Its Marketplace
    release pins that published DQX and ships a committed lock resolved for it
    (``app/marketplace_templates/uv.lock``), so the two must move together in a Studio release;
    bumping only the variable on ``make fmt`` left the lock behind.
    """
    # Match ``databricks-labs-dqx`` with optional extras, pinned with a LITERAL ``==<version>``. Only
    # the version digits are rewritten; the package name and any extras are kept verbatim. A pin that
    # derives its version (``==${var.dqx_version}``) has no digits here and is left untouched.
    pin_pattern = re.compile(r"(databricks-labs-dqx(?:\[[^\]]*\])?==)\d+\.\d+\.\d+")
    pin_replacement = rf"\g<1>{version}"

    # Match the ``dqx_version`` bundle variable's ``default:`` in an MCP-style databricks.yml. This is
    # the single source the derived pin + wheel filename hang off, so bumping it propagates the rest.
    var_pattern = re.compile(r'(dqx_version:\s*\n\s*default:\s*")\d+\.\d+\.\d+(")')
    var_replacement = rf"\g<1>{version}\g<2>"

    # Bundle files whose ``dqx_version`` variable is the single source the derived pin + wheel name
    # hang off. The app/tasks + app pyproject.toml deps are deliberately NOT listed: build_app.py pins
    # the task runner wheel to ``databricks-labs-dqx==dqx_version`` at build time, and the app's dep
    # resolves from the parent checkout via [tool.uv.sources] — so neither carries a version to rewrite.
    pin_files = [
        Path("mcp-server/databricks.yml"),
    ]

    for pin_file in pin_files:
        if not pin_file.exists():
            continue
        content = pin_file.read_text(encoding="utf-8")
        updated_content = var_pattern.sub(var_replacement, pin_pattern.sub(pin_replacement, content))

        if updated_content != content:
            pin_file.write_text(updated_content, encoding="utf-8")
            print(f"Updated databricks-labs-dqx version references in {pin_file} to {version}")


def main():
    version_file = Path("src/databricks/labs/dqx/__version__.py")
    mdx_dir = Path("docs/dqx/docs")

    version = get_dqx_version(version_file)
    update_mdx_files(mdx_dir, version)
    update_dqx_pins(version)


if __name__ == "__main__":
    main()
