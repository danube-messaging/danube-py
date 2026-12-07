"""Unit tests for MessageRouter and FNV-1a 64-bit key hashing."""

from __future__ import annotations

from danube.message_router import MessageRouter, _fnv1a_hash


def test_fnv1a_hash_reference_vectors() -> None:
    assert _fnv1a_hash("") == 0xCBF29CE484222325
    assert _fnv1a_hash("a") == 0xAF63DC4C8601EC8C
    assert _fnv1a_hash("foobar") == 0x85944171F73967E8


def test_round_robin_and_key_route() -> None:
    router = MessageRouter(3)
    assert [router.round_robin() for _ in range(6)] == [0, 1, 2, 0, 1, 2]

    for key in ("order-1", "user-42", "foobar", "alpha", "beta", "gamma"):
        part = router.key_route(key)
        assert part == _fnv1a_hash(key) % 3
        assert router.key_route(key) == part
        assert 0 <= part < 3

