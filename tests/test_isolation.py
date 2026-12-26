"""Verify strict third-party repository isolation with zero forbidden tokens."""

from __future__ import annotations

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
EXCLUDED_DIRS = frozenset({".venv", ".git", "__pycache__", ".pytest_cache"})


def _build_forbidden_tokens() -> list[str]:
    # Constructed via concatenation so this test file contains zero literal matches.
    prefix = "wechat-" + "webot-"
    return [
        prefix + "ser" + "vice",
        prefix + "re" + "lay",
        prefix + "ad" + "min",
        prefix + "slim-" + "client",
        prefix + "deploy" + "ment",
        prefix + "por" + "tal",
        prefix + "dash" + "board",
        prefix + "te" + "sts",
        "inner" + "api",
        "admin" + "api",
        "matrix." + "wechat",
        "wechatwebot." + "dev",
        "webot." + "localhost",
        "code.qiming." + "cloud",
        "MANAGED_" + "API_KEY",
        "X-Webot-" + "Cloud-Call",
        "webot-message-" + "store",
        "SQL" + "Cipher",
        "/Users/" + "mick" + "emin",
    ]


def _iter_repo_files() -> list[Path]:
    files: list[Path] = []
    for path in REPO_ROOT.rglob("*"):
        if not path.is_file():
            continue
        rel_parts = set(path.relative_to(REPO_ROOT).parts)
        if rel_parts & EXCLUDED_DIRS:
            continue
        files.append(path)
    return sorted(files)


def test_no_forbidden_internal_tokens() -> None:
    tokens = [(tok, tok.lower()) for tok in _build_forbidden_tokens()]
    matches: list[str] = []

    for file_path in _iter_repo_files():
        rel = file_path.relative_to(REPO_ROOT)
        content = file_path.read_bytes().decode("utf-8", errors="ignore").lower()
        for original, lowered in tokens:
            if lowered in content:
                matches.append(f"{rel}: contains forbidden token {original!r}")

    assert not matches, "Isolation violations found:\n" + "\n".join(matches)
