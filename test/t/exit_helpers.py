# Guards the regression where every call site named util_test.EXIT_PASS and
# util_test.EXIT_FAIL without calling them.  Python evaluated the attribute,
# discarded the function object and carried on, so no script ever terminated
# on its own verdict and runner.py -- which judges a case by its return code
# -- recorded a pass whatever had happened.
#
# Needs no cluster: it checks the helpers in a subprocess and then reads the
# other test scripts as text.

import glob
import os
import re
import subprocess  # nosec B404
import sys

import util_test

HERE = os.path.dirname(os.path.abspath(__file__))
SELF = os.path.basename(os.path.abspath(__file__))

print(f"Starting - {SELF}")

failures = []

# ----------------------------------------------------------------------
# 1. The helpers must end the process, and with the right status.
# ----------------------------------------------------------------------
for helper, expected in (("EXIT_PASS", 0), ("EXIT_FAIL", 1)):
    # check=False on purpose: a non-zero status is the thing being measured.
    proc = subprocess.run(  # nosec B603
        [
            sys.executable,
            "-c",
            (
                f"import sys; sys.path.insert(0, {HERE!r}); "
                f"import util_test; util_test.{helper}(); "
                "sys.exit(99)"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != expected:
        failures.append(
            f"util_test.{helper}() exited {proc.returncode}, expected {expected}"
            + (" - it returned instead of exiting" if proc.returncode == 99 else "")
        )
    else:
        print(f"util_test.{helper}() exits {expected}")

# ----------------------------------------------------------------------
# 2. No call site may name a helper without calling it.
# ----------------------------------------------------------------------
bare = re.compile(r"util_test\.(EXIT_PASS|EXIT_FAIL)(?!\s*\()")

for path in sorted(glob.glob(os.path.join(HERE, "*.py"))):
    name = os.path.basename(path)
    if name in ("util_test.py", SELF):
        continue
    with open(path) as handle:
        for lineno, line in enumerate(handle, 1):
            if bare.search(line):
                failures.append(f"{name}:{lineno}: {line.strip()} - missing ()")

if failures:
    for failure in failures:
        print(failure)
    # Not EXIT_FAIL(): a broken helper must not be able to hide its own failure.
    sys.exit(1)
else:
    print("every call site calls its helper")
    util_test.EXIT_PASS()
