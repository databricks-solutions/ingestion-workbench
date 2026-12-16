"""The engine's error codes as the app explains them: a code's title, owner, whether a later run can succeed, its next
step and where it is documented.

The app is deployed from this folder alone and never imports the engine, so it reads ``error_catalog.json``, a copy of
docs/errors.json that ``tools/generate_error_docs.py`` writes from the engine's catalog (tests/error_codes_test.py
fails when it is out of date). A code the app's copy doesn't know (a newer engine) is shown as the bare code.
"""
import json
from functools import lru_cache
from pathlib import Path
from typing import Optional

CATALOG_FILE = Path(__file__).with_name("error_catalog.json")


@lru_cache(maxsize=1)
def catalog() -> dict:
    return {row["code"]: row for row in json.loads(CATALOG_FILE.read_text())["codes"]}


class _Placeholders(dict):
    def __missing__(self, key):
        return f"<{key}>"


def explain(code: Optional[str], params=None) -> Optional[dict]:
    """What the app shows for a failure's code: title, owner, retryable, next step (its placeholders filled in from
    the failure's params; a missing one shows as <name>) and doc. None when there is no code or it isn't in the
    catalog."""
    entry = catalog().get(code or "")
    if entry is None:
        return None
    values = _Placeholders({k: str(v) for k, v in params.items()} if isinstance(params, dict) else {})
    return {"code": entry["code"], "title": entry["title"], "owner": entry["owner"], "retryable": entry["retryable"],
            "action": entry["action"].format_map(values), "doc": entry["doc"]}
