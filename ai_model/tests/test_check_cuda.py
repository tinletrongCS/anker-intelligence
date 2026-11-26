import pytest

from scripts.check_cuda import evaluate, format_version, parse_version


@pytest.mark.parametrize(("text", "value"), [("13.0", 13000), ("12.9", 12090), ("12.6", 12060)])
def test_version_round_trip(text, value):
    assert parse_version(text) == value and format_version(value) == text


def test_driver_12_6_cannot_run_cuda_13():
    verdict = evaluate(driver_cuda=12060, required_cuda=13000)
    assert verdict.supported is False and verdict.mode == "unsupported"


def test_driver_12_6_runs_cuda_12_9_only_via_minor_version_compat():
    verdict = evaluate(driver_cuda=12060, required_cuda=12090)
    assert verdict.supported is True and verdict.mode == "minor_version_compat"


def test_driver_13_runs_cuda_13_natively():
    verdict = evaluate(driver_cuda=13000, required_cuda=13000)
    assert verdict.supported is True and verdict.mode == "native"
