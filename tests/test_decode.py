import pytest

from solver_ledger.decode import auction_id, trade_log
from solver_ledger.sources import SETTLEMENT_TOPIC, TRADE_TOPIC

ID = 14_538_406
SETTLE = "13d79a0b" + "ab" * 100 + f"{ID:016x}"


def word(n: int) -> str:
    return f"{n:064x}"


def test_auction_id_from_a_direct_settle_call():
    assert auction_id("0x" + SETTLE) == ID


def test_auction_id_from_settle_calldata_forwarded_as_abi_bytes():
    # selector, offset, length, payload, zero padding: the last 8 bytes are padding, not the id
    payload = "e7c438c9" + word(32) + word(len(SETTLE) // 2) + SETTLE + "00" * 20
    assert auction_id("0x" + payload) == ID


def test_auction_id_from_packed_forwarding():
    assert auction_id("0x9008d19f58aabd9ed0d60971565aa8510560ab41" + SETTLE) == ID


@pytest.mark.parametrize("data", ["0x", "0xa9059cbb" + word(1), "0x13d79a0b" + word(5), "0x13d79a0b"])
def test_no_plausible_auction_id_is_none_not_a_guess(data):
    assert auction_id(data) is None


def test_trade_log_keeps_full_precision():
    big = 2**255 + 1  # would be rounded by a float
    uid = "11" * 32 + "22" * 20 + "33" * 4
    log = {
        "topics": [TRADE_TOPIC, "0x" + "0" * 24 + "aa" * 20],
        "data": "0x" + word(1) + word(2) + word(big) + word(7) + word(0) + word(192) + word(56) + uid + "0" * 16,
        "transactionHash": "0x1",
        "logIndex": "0x0",
    }
    assert trade_log(log) == {
        "owner": "0x" + "aa" * 20,
        "sell_token": "0x" + "0" * 39 + "1",
        "buy_token": "0x" + "0" * 39 + "2",
        "sell_amount": big,
        "buy_amount": 7,
        "fee_amount": 0,
        "order_uid": "0x" + uid,
    }
    with pytest.raises(ValueError):
        trade_log(log | {"topics": [SETTLEMENT_TOPIC, "0x0"]})
