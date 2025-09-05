# services/ingestor/src/ingestor/schemas.py
from __future__ import annotations
from typing import Dict, Any


# JSON schema stubs (Avro optional later)


def normalize_trade(x: Dict[str, Any]) -> Dict[str, Any]:
    return {
    "t": x.get("T", "t"), # type
    "symbol": x.get("S"),
    "ts": x.get("t"), # RFC3339/epoch ns depending on provider
    "price": x.get("p"),
    "size": x.get("s"),
    "id": x.get("i"),
    "conditions": x.get("c", []),
    "tape": x.get("z"),
    }


def normalize_quote(x: Dict[str, Any]) -> Dict[str, Any]:
    return {
    "t": x.get("T", "q"),
    "symbol": x.get("S"),
    "ts": x.get("t"),
    "bid_px": x.get("bp"),
    "bid_sz": x.get("bs"),
    "ask_px": x.get("ap"),
    "ask_sz": x.get("as"),
    "condition": x.get("c"),
    "tape": x.get("z"),
    }


def normalize_bar(x: Dict[str, Any]) -> Dict[str, Any]:
    return {
    "t": x.get("T", "b"),
    "symbol": x.get("S"),
    "ts": x.get("t"),
    "o": x.get("o"),
    "h": x.get("h"),
    "l": x.get("l"),
    "c": x.get("c"),
    "v": x.get("v"),
    "n": x.get("n"),
    }