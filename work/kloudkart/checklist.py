"""PASS / FAIL / ERROR lines for checks, defined once.

run() calls a test that returns (passed, detail) and prints the check's name
with its detail under it. A test that crashes is reported as ERROR with a
short reason, and the next test still runs, so one failure never hides the
others. result() records an outcome the caller has already worked out, on one
line. summary() prints the closing line, and exit_code is 1 if any check did
not pass.

tools/smoke_test.py keeps its own runner, because its steps can also be SKIP
(a step they need did not pass); it uses the same line layout from here.
"""
import traceback

from kloudkart.reports import error_summary

# The result word is padded to this width, and the detail line indented to start under the name.
RESULT_WIDTH = 6
DETAIL_INDENT = " " * (2 + RESULT_WIDTH + 1)


class Checklist:
    """Use as: checks = Checklist(report); checks.run("name", test); checks.summary(); sys.exit(checks.exit_code)"""

    def __init__(self, report):
        self.report = report
        self.failures = []

    def run(self, name, test):
        """Run one test; return whether it passed."""
        try:
            passed, detail = test()
            label = "PASS" if passed else "FAIL"
        except Exception as error:
            traceback.print_exc()
            passed, label, detail = False, "ERROR", error_summary(error)
        self.report.line(f"  {label:<{RESULT_WIDTH}} {name}")
        self.report.line(DETAIL_INDENT + detail)
        if not passed:
            self.failures.append(name)
        return passed

    def result(self, passed, message):
        """Record an outcome already worked out, on one line: PASS or FAIL, then the message."""
        self.report.line(("PASS  " if passed else "FAIL  ") + message)
        if not passed:
            self.failures.append(message)
        return passed

    def summary(self):
        self.report.line(f"\n{'All checks passed' if not self.failures else f'{len(self.failures)} check(s) did not pass'}")

    @property
    def exit_code(self):
        return 1 if self.failures else 0
