"""Unit tests for RetryManager and proxy header helpers."""

from __future__ import annotations

import grpc

from danube.retry_manager import (
    DEFAULT_MAX_RETRIES,
    RetryManager,
    insert_proxy_header,
)


def test_exponential_backoff_bounds_and_cap() -> None:
    rm = RetryManager(max_retries=5, base_backoff_ms=100, max_backoff_ms=1000)

    for _ in range(25):
        b0 = rm.calculate_backoff(0)
        assert 0.05 <= b0 <= 0.1

        b1 = rm.calculate_backoff(1)
        assert 0.1 <= b1 <= 0.2

        b3 = rm.calculate_backoff(3)
        assert 0.4 <= b3 <= 0.8

        b10 = rm.calculate_backoff(10)
        assert 0.5 <= b10 <= 1.0

        b100 = rm.calculate_backoff(100)
        assert 0.5 <= b100 <= 1.0


def test_default_retry_values_and_proxy_header() -> None:
    rm = RetryManager()
    assert rm.max_retries == DEFAULT_MAX_RETRIES

    assert insert_proxy_header(None, "http://10.0.0.1:6650", False) is None
    assert insert_proxy_header(None, "http://10.0.0.1:6650", True) == [
        ("x-danube-broker-url", "http://10.0.0.1:6650")
    ]
    assert insert_proxy_header([("k", "v")], "http://10.0.0.1:6650", True) == [
        ("k", "v"),
        ("x-danube-broker-url", "http://10.0.0.1:6650"),
    ]


class _FakeRpcError(grpc.aio.AioRpcError):
    def __init__(self, code: grpc.StatusCode) -> None:
        self._code = code

    def code(self) -> grpc.StatusCode:
        return self._code


def test_is_retryable_status_codes() -> None:
    rm = RetryManager()
    assert rm.is_retryable(_FakeRpcError(grpc.StatusCode.UNAVAILABLE))
    assert rm.is_retryable(_FakeRpcError(grpc.StatusCode.DEADLINE_EXCEEDED))
    assert rm.is_retryable(_FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED))
    assert not rm.is_retryable(_FakeRpcError(grpc.StatusCode.INVALID_ARGUMENT))
    assert not rm.is_retryable(RuntimeError("boom"))

