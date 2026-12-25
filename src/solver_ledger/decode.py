"""Pure decoding of settlement logs and settle() calldata."""

from .sources import SETTLE_SELECTOR, TRADE_TOPIC


def _word(data: str, i: int) -> str:
    return data[2 + 64 * i : 2 + 64 * (i + 1)]


def trade_log(log: dict) -> dict:
    """Trade(address indexed owner, address sellToken, address buyToken, uint256 sellAmount, uint256 buyAmount,
    uint256 feeAmount, bytes orderUid)"""
    d = log["data"]
    if log["topics"][0] != TRADE_TOPIC or int(_word(d, 6), 16) != 56:
        raise ValueError(f"not a Trade log with a 56-byte order uid: {log['transactionHash']} {log['logIndex']}")
    return {
        "owner": "0x" + log["topics"][1][-40:],
        "sell_token": "0x" + _word(d, 0)[-40:],
        "buy_token": "0x" + _word(d, 1)[-40:],
        "sell_amount": int(_word(d, 2), 16),
        "buy_amount": int(_word(d, 3), 16),
        "fee_amount": int(_word(d, 4), 16),
        "order_uid": "0x" + d[2 + 64 * 7 : 2 + 64 * 7 + 112],
    }


def auction_id(calldata: str) -> int | None:
    """The auction id that solvers append to settle() calldata as 8 big-endian bytes.

    A solver's own account calls settle() directly, so the id is the last 8 bytes. Contracts that forward the call embed
    settle() calldata inside their own, either as ABI `bytes` (a 32-byte length right before the selector) or packed at
    the end. Returns None when the result is not a plausible id: some solver contracts encode calldata their own way.
    """
    data = calldata.removeprefix("0x")
    at = data.find(SETTLE_SELECTOR)
    while at >= 0:
        end = len(data)
        if at >= 64:
            length = int(data[at - 64 : at], 16) * 2
            if 8 < length <= len(data) - at:
                end = at + length
        found = int(data[end - 16 : end], 16)
        if 10_000_000 < found < 100_000_000:
            return found
        at = data.find(SETTLE_SELECTOR, at + 1)
    return None
