"""The attribution line for each verifying publisher (spec #639).

A committed record names its verifying ``publisher``, and the record is
refused when that key has no line here (``record._validate``) rather than
guessed. The accuracy ledger page (``app/accuracy_ledger.py``, AL2 #641)
prints the line beside every verifying value. Attribution is provenance, not a gate: every value is
committed (owner rule 2026-12-01, licensing never gates data).
"""

from __future__ import annotations

PUBLISHER_ATTRIBUTION: dict[str, str] = {
    "cme_bulletin": "CME Group daily settlement bulletin",
    "dce": "Dalian Commodity Exchange (DCE)",
    "cepea": "CEPEA (CC BY-NC 4.0)",
    "magyp": "MAGyP (Argentina)",
    "usda_ams": "USDA AMS",
    "ecb": "Source: ECB · derived cross",
    "bcb_ptax": "Banco Central do Brasil (PTAX)",
    "cfets": "CFETS",
    "sarb": "South African Reserve Bank (SARB)",
    "fbil": "FBIL",
    "grain_sa_jse": "Grain SA (JSE/SAFEX)",
}


def attribution(publisher: str) -> str:
    if publisher not in PUBLISHER_ATTRIBUTION:
        raise KeyError(f"no attribution recorded for verifying publisher {publisher!r}: refusing to guess")
    return PUBLISHER_ATTRIBUTION[publisher]
