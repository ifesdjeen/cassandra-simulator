#!/usr/bin/env bash
# Issue: InterceptingGlobalMethods.Binding.joiners breaks the package's `waiting` naming convention
#
# Expected: no main source in simulator-core uses the identifier `joiners`; the
#   threads parked on a Binding follow the package convention `waiting`
#   (InterceptedWait#waiting(), InterceptedConditionWait.waiting, CaptureSites.waiting,
#   InterceptingExecutor.waiting).
# Actual: InterceptingGlobalMethods.java:68 declares
#   `final List<Thread> joiners = new ArrayList<>();`, used at lines 133-143 and 192-214.
#
# Failure criterion (verbatim, phase 2):
#   Static check, no build or run: `grep -rnw 'joiners' simulator-core/src/main` must print
#   nothing and exit 1, so that no file under simulator-core/src/main uses the identifier
#   `joiners`. Matches under simulator-core/src/test are excluded from the check.
#
# TRIGGER: the identifier `joiners` present in simulator-core/src/main
# HARNESS: plain grep over main sources, run from the repository root (no build)
# ORACLE:  grep must find no match; any match => FAIL, exit 1
set -u
cd "$(dirname "$0")/.." || exit 2
hits=$(grep -rnw 'joiners' simulator-core/src/main)
rc=$?
if [ "$rc" -eq 0 ]; then
    echo "FAIL: identifier 'joiners' found in simulator-core/src/main (expected none; convention is 'waiting'):"
    echo "$hits"
    exit 1
elif [ "$rc" -eq 1 ]; then
    echo "PASS: no 'joiners' identifier in simulator-core/src/main"
    exit 0
else
    echo "ERROR: grep failed with exit $rc" >&2
    exit 2
fi
