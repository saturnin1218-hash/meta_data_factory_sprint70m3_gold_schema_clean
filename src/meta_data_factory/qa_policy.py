from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Iterable


SEVERITY_FATAL = 'fatal'
SEVERITY_ERROR = 'error'
SEVERITY_WARNING = 'warning'
SEVERITY_INFO = 'info'


@dataclass(frozen=True)
class QAPolicy:
    name: str = 'strict'
    fail_on_fatal: bool = True
    fail_on_error: bool = True
    fail_on_warning: bool = False
    write_on_warning: bool = True
    write_on_error_if_forced: bool = False


@dataclass(frozen=True)
class QAPolicyDecision:
    policy_name: str
    passed: bool
    write_allowed: bool
    highest_severity: str | None
    severity_counts: dict[str, int]
    blocking_codes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def evaluate_policy(issues: Iterable[Any], policy: QAPolicy) -> QAPolicyDecision:
    severity_counts = {SEVERITY_FATAL: 0, SEVERITY_ERROR: 0, SEVERITY_WARNING: 0, SEVERITY_INFO: 0}
    codes_by_severity: dict[str, list[str]] = {k: [] for k in severity_counts}
    for issue in issues:
        sev = getattr(issue, 'severity', None)
        code = getattr(issue, 'code', 'UNKNOWN')
        if sev in severity_counts:
            severity_counts[sev] += 1
            codes_by_severity[sev].append(code)

    highest = None
    for sev in [SEVERITY_FATAL, SEVERITY_ERROR, SEVERITY_WARNING, SEVERITY_INFO]:
        if severity_counts[sev] > 0:
            highest = sev
            break

    blocking_codes: list[str] = []
    if policy.fail_on_fatal and severity_counts[SEVERITY_FATAL] > 0:
        blocking_codes.extend(codes_by_severity[SEVERITY_FATAL])
    if policy.fail_on_error and severity_counts[SEVERITY_ERROR] > 0:
        blocking_codes.extend(codes_by_severity[SEVERITY_ERROR])
    if policy.fail_on_warning and severity_counts[SEVERITY_WARNING] > 0:
        blocking_codes.extend(codes_by_severity[SEVERITY_WARNING])

    passed = len(blocking_codes) == 0
    if severity_counts[SEVERITY_FATAL] > 0:
        write_allowed = False
    elif severity_counts[SEVERITY_ERROR] > 0:
        write_allowed = policy.write_on_error_if_forced and not policy.fail_on_error
    elif severity_counts[SEVERITY_WARNING] > 0:
        write_allowed = policy.write_on_warning and not policy.fail_on_warning
    else:
        write_allowed = True

    return QAPolicyDecision(
        policy_name=policy.name,
        passed=passed,
        write_allowed=write_allowed,
        highest_severity=highest,
        severity_counts={k: v for k, v in severity_counts.items() if v > 0},
        blocking_codes=blocking_codes,
    )


def build_policy(name: str | None = None, *, fail_on_qa_error: bool = True) -> QAPolicy:
    if name == 'warnings_as_errors':
        return QAPolicy(name='warnings_as_errors', fail_on_warning=True, write_on_warning=False)
    if fail_on_qa_error:
        return QAPolicy(name='strict', fail_on_error=True, write_on_error_if_forced=False)
    return QAPolicy(name='degraded_allowed', fail_on_error=False, write_on_error_if_forced=True)
