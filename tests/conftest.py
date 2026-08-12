"""conftest — puts the BSR-generated proto tree on ``sys.path``.

Generated code lives in ``sdk/python/gen/`` (gitignored, produced by
``devbox run -- buf generate --template sdk/python/buf.gen.python.yaml``). protoc-gen-python
derives output paths and inter-file imports from the proto ``package`` directive, so the
generated files import ``from sentinel.model.v1 import ...`` — NOT from within
``sentinel_probe_sdk``. Putting ``gen/`` on ``sys.path`` here resolves those imports for
tests.
"""

import sys
from pathlib import Path

_gen_dir = Path(__file__).resolve().parent.parent / "gen"
if str(_gen_dir) not in sys.path:
    sys.path.insert(0, str(_gen_dir))
