from dataclasses import dataclass


@dataclass
class CheckResult:
    layer: str
    check_name: str
    passed: bool
    observed: str
    expected: str
