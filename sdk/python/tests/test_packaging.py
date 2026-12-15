"""Tests of the metadata the package publishes on the Python Package Index."""

from email import message
from email.parser import BytesParser
from pathlib import Path

from build import ProjectBuilder

SDK_ROOT = Path(__file__).resolve().parents[1]

PROJECT_URLS = {
    "Homepage": "https://peers.zhanwei.wang/",
    "Documentation": "https://peers.zhanwei.wang/docs/guides/python-sdk/",
    "Source": "https://github.com/wangzw/peers/tree/main/sdk/python",
    "Issues": "https://github.com/wangzw/peers/issues",
    "Changelog": "https://github.com/wangzw/peers/blob/main/CHANGELOG.md",
}


def built_metadata(tmp_path: Path) -> message.Message:
    """The core metadata hatchling prepares for this project's wheel."""
    metadata_dir = Path(ProjectBuilder(str(SDK_ROOT)).metadata_path(str(tmp_path)))
    return BytesParser().parsebytes((metadata_dir / "METADATA").read_bytes())


def test_the_package_publishes_the_readme_and_project_urls(tmp_path: Path) -> None:
    metadata = built_metadata(tmp_path)
    problems: list[str] = []

    content_type = metadata.get("Description-Content-Type", "")
    if content_type.split(";", 1)[0].strip() != "text/markdown":
        problems.append(f"the long description has content type {content_type!r}")

    payload = metadata.get_payload(decode=True)
    description = payload.decode("utf-8") if isinstance(payload, bytes) else ""
    readme = (SDK_ROOT / "README.md").read_text(encoding="utf-8")
    if description != readme:
        problems.append("the long description is not README.md")

    published = {}
    for value in metadata.get_all("Project-URL") or []:
        label, _, url = value.partition(", ")
        published[label] = url
    for label, url in PROJECT_URLS.items():
        if published.get(label) != url:
            problems.append(
                f"project URL {label} is {published.get(label)!r}, want {url!r}"
            )

    assert not problems, "\n".join(problems)


def test_the_wheel_requires_pynacl_within_one_major_version(
    tmp_path: Path,
) -> None:
    metadata = built_metadata(tmp_path)
    requirements = list(metadata.get_all("Requires-Dist") or [])
    assert not [
        value for value in requirements if value.lower().startswith("cryptography")
    ]
    pynacl = [value for value in requirements if value.lower().startswith("pynacl")]
    assert len(pynacl) == 1, pynacl
    assert ">=1.6.2" in pynacl[0]
    assert "<2" in pynacl[0]
