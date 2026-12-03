"""Runs the Node tests of what a job's Check compute saves and what the warehouse picker says
(app/tests/js/compute_choice.test.mjs), which read app/src/frontend/src/computeChoice.ts as it is. Skipped where Node is
not installed."""
import shutil
import subprocess
from pathlib import Path

import pytest

NODE_TESTS = Path(__file__).resolve().parents[1] / "tests" / "js" / "compute_choice.test.mjs"


@pytest.mark.skipif(shutil.which("node") is None, reason="Node is not installed")
def test_the_compute_choices_pass_their_node_tests():
    result = subprocess.run(["node", "--test", str(NODE_TESTS)], capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
