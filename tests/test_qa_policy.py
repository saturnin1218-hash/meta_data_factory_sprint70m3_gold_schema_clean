from __future__ import annotations

from dataclasses import dataclass

from meta_data_factory.qa_policy import build_policy, evaluate_policy


@dataclass
class DummyIssue:
    severity: str
    code: str


def test_qa_policy_degraded_allows_write_on_error() -> None:
    issues = [DummyIssue(severity='error', code='E1')]
    decision = evaluate_policy(issues, build_policy(fail_on_qa_error=False))
    assert decision.passed is True
    assert decision.write_allowed is True


def test_qa_policy_warnings_as_errors_blocks() -> None:
    issues = [DummyIssue(severity='warning', code='W1')]
    decision = evaluate_policy(issues, build_policy(name='warnings_as_errors'))
    assert decision.passed is False
    assert 'W1' in decision.blocking_codes
