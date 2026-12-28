from __future__ import annotations

import subprocess
import sys

ALIAS_FILTER = "error:The anyio.abc.BlockingPortal alias:DeprecationWarning"


def test_sync_bridge_does_not_use_the_deprecated_portal_alias() -> None:
    result = subprocess.run(
        [sys.executable, "-W", ALIAS_FILTER, "-c", "import bulkman.sync_bridge"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
