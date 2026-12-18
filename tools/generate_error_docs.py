"""Write the documents generated from the error catalog (src/lakefed_ingest/error_codes.py).

    python tools/generate_error_docs.py          # rewrite them
    python tools/generate_error_docs.py --check  # exit 1 when a file differs from what the catalog generates

docs/errors.md is for people and docs/errors.json for agents. The operations app is deployed from app/src alone, so it
reads its own copy of the json, app/src/error_catalog.json, and never imports the engine.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src" / "lakefed_ingest"))

import error_codes  # noqa: E402


def outputs() -> dict:
    """{path: the text the catalog generates for it}."""
    as_json = error_codes.catalog_json()
    return {ROOT / "docs" / "errors.md": error_codes.catalog_markdown(),
            ROOT / "docs" / "errors.json": as_json,
            ROOT / "app" / "src" / "error_catalog.json": as_json}


def _shown(path: Path) -> str:
    return str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path)


def main(argv) -> int:
    stale = [path for path, text in outputs().items() if not path.exists() or path.read_text() != text]
    if "--check" in argv:
        for path in stale:
            sys.stderr.write(f"{_shown(path)} differs from the catalog: run tools/generate_error_docs.py\n")
        return 1 if stale else 0
    for path, text in outputs().items():
        path.write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
