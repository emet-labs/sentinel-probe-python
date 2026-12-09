"""The executed-vector report (#489).

With ``SENTINEL_CONFORMANCE_REPORT_DIR`` set, a conformance test writes
``<dir>/python/<suite kind>/<part>.json`` once every case it lists has passed;
``tools/check-probe-sdk-conformance.py --executed`` counts the ids. Unset, nothing is written.
"""

import json
import os
import re
from pathlib import Path

_MANIFEST = (
    Path(__file__).resolve().parents[1] / "testdata" / "probe-sdk-conformance" / "manifest-v1.json"
)
_PART = re.compile(r"^[A-Za-z0-9._-]+$")


def write_report(suite_kind, part, format_version, executed):
    root = os.environ.get("SENTINEL_CONFORMANCE_REPORT_DIR")
    if not root:
        return
    if not _PART.fullmatch(part):
        raise ValueError(f"bad report part {part!r}")
    manifest = json.loads(_MANIFEST.read_text(encoding="utf-8"))
    directory = Path(root) / "python" / suite_kind
    directory.mkdir(parents=True, exist_ok=True)
    body = json.dumps(
        {
            "manifest_version": manifest["format_version"],
            "format_version": format_version,
            "executed": list(executed),
        }
    )
    temporary = directory / f".{part}.{os.getpid()}.tmp"
    temporary.write_text(body, encoding="utf-8")
    os.replace(temporary, directory / f"{part}.json")
