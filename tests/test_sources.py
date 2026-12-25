import pytest

from solver_ledger import sources


class Response:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code, self.body, self.headers = status, body, headers or {}

    def json(self):
        return self.body

    def raise_for_status(self):
        assert self.status_code < 400


@pytest.fixture
def online(monkeypatch, tmp_path):
    """Replaces the network with a list of canned responses, and sleeping with a list of the waits."""
    monkeypatch.setenv("SOLVER_LEDGER_CACHE", str(tmp_path))
    monkeypatch.delenv("SOLVER_LEDGER_OFFLINE", raising=False)
    waits, responses = [], []
    monkeypatch.setattr(sources.time, "sleep", waits.append)
    monkeypatch.setattr(sources._session, "get", lambda *a, **k: responses.pop(0))
    monkeypatch.setattr(sources._session, "post", lambda *a, **k: responses.pop(0))
    monkeypatch.setattr(sources, "_finalized", lambda: 1000)
    return responses, waits


def test_429_waits_at_least_retry_after_then_succeeds_and_is_cached(online):
    responses, waits = online
    responses += [Response(429, headers={"Retry-After": "7"}), Response(503), Response(200, [{"trade": 1}])]
    assert sources.order_trades("0xuid") == [{"trade": 1}]
    assert max(waits) >= 7
    assert sources.order_trades("0xuid") == [{"trade": 1}]  # no response left: must come from disk


def test_missing_auction_is_none_and_not_retried(online):
    responses, _ = online
    responses.append(Response(404))
    assert sources.competition(5) is None


def test_block_range_past_the_finalized_block_is_refused(online):
    """A node answers such a range with the logs it has and no error, which would be cached as if complete."""
    responses, _ = online
    with pytest.raises(RuntimeError, match="not final"):
        sources.settlement_logs(990, 1001)
    responses.append(Response(200, {"result": []}))
    assert sources.settlement_logs(990, 1000) == []


def test_rpc_error_falls_over_to_the_other_node(online):
    responses, _ = online
    responses += [Response(200, {"error": {"code": 35}}), Response(200, {"result": "0x1"})]
    assert sources._rpc("eth_chainId", []) == "0x1"
    assert responses == []


def test_competition_is_trimmed_without_losing_counts(online):
    responses, _ = online
    order = {"id": "0xa", "sellAmount": "1", "buyAmount": "2", "sellToken": "0xs", "buyToken": "0xb"}
    responses.append(
        Response(
            200,
            {
                "auctionDeadlineBlock": 1000,
                "auction": {"orders": ["0xa", "0xb", "0xc"], "prices": {"0xs": "5", "0xz": "6"}},
                "solutions": [{"isWinner": True, "orders": [order]}, {"isWinner": False, "orders": [order, order]}],
            },
        )
    )
    c = sources.competition(1)
    assert c["orderCount"] == 3
    assert c["prices"] == {"0xs": "5"}
    assert c["solutions"] == [
        {"isWinner": True, "orders": [order], "orderCount": 1},
        {"isWinner": False, "orderCount": 2},
    ]


def test_offline_never_touches_the_network(monkeypatch, tmp_path):
    monkeypatch.setenv("SOLVER_LEDGER_CACHE", str(tmp_path))
    monkeypatch.setenv("SOLVER_LEDGER_OFFLINE", "1")
    monkeypatch.setattr(sources._session, "post", lambda *a, **k: pytest.fail("network used"))
    with pytest.raises(sources.OfflineMiss):
        sources.block(1)
