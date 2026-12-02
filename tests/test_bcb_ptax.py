"""BRL/USD is the BCB PTAX closing rate (venda), not Yahoo BRLUSD=X (#701).

Fixture values are BCB's own published closing PTAX for 2026-11-23 → 2026-12-01
(Olinda ``CotacaoDolarPeriodo``, read 2026-12-01 18:25 UTC). 2026-11-20
(Consciência Negra, a national holiday) has no bulletin.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone

import pandas as pd
import pytest
import requests

import fetchers.bcb_ptax as bcb_ptax

LIVE_BODY = {
    "@odata.context": "https://was-p.bcnet.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata$metadata#_CotacaoDolarPeriodo",
    "value": [
        {"cotacaoCompra": 5.97020, "cotacaoVenda": 5.97080, "dataHoraCotacao": "2026-11-23 13:06:23.798289"},
        {"cotacaoCompra": 5.85670, "cotacaoVenda": 5.85730, "dataHoraCotacao": "2026-11-24 13:07:40.485706"},
        {"cotacaoCompra": 5.88190, "cotacaoVenda": 5.88250, "dataHoraCotacao": "2026-11-25 13:02:42.418138"},
        {"cotacaoCompra": 5.74400, "cotacaoVenda": 5.74460, "dataHoraCotacao": "2026-11-26 13:11:27.937451"},
        {"cotacaoCompra": 5.54240, "cotacaoVenda": 5.54300, "dataHoraCotacao": "2026-11-27 13:21:50.538969"},
        {"cotacaoCompra": 5.54950, "cotacaoVenda": 5.55010, "dataHoraCotacao": "2026-11-30 13:07:36.316876"},
        {"cotacaoCompra": 5.56800, "cotacaoVenda": 5.56860, "dataHoraCotacao": "2026-12-01 13:08:23.32688"},
    ],
}


class _Response:
    def __init__(self, body: object, status: int = 200) -> None:
        self.text = body if isinstance(body, str) else json.dumps(body)
        self.status_code = status

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")

    def json(self) -> object:
        return json.loads(self.text)


def _serve(monkeypatch, body: object, seen: list[dict] | None = None) -> None:
    def fake_get(url, params=None, timeout=None, **_):
        if seen is not None:
            seen.append({"url": url, **(params or {})})
        return _Response(body)

    monkeypatch.setattr(bcb_ptax.requests, "get", fake_get)


def _body(*rows: dict) -> dict:
    return {"value": list(rows)}


def _row(day: str, venda: float = 5.5, compra: float | None = None, time: str = "13:05:00.1") -> dict:
    return {"cotacaoCompra": venda - 0.0006 if compra is None else compra, "cotacaoVenda": venda,
            "dataHoraCotacao": f"{day} {time}"}


# ---------------------------------------------------------------------------
# The rate
# ---------------------------------------------------------------------------


def test_close_is_usd_per_brl_from_the_closing_ptax_venda(monkeypatch) -> None:
    _serve(monkeypatch, LIVE_BODY)
    frame = bcb_ptax.download_ptax(period="5d", today=date(2026, 12, 1))

    assert list(frame.index.strftime("%Y-%m-%d")) == [
        "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27", "2026-11-30", "2026-12-01",
    ]
    assert frame.index.name == "Date"
    # 27 Nov: PTAX venda 5.5430 BRL per USD, i.e. 0.180408 USD per BRL (the pair's convention).
    assert frame.loc["2026-11-27", "Close"] == pytest.approx(1 / 5.5430, rel=1e-12)
    assert 1 / frame.loc["2026-11-27", "Close"] == pytest.approx(5.5430)
    # One print per day: O = H = L = C, no volume observed.
    for column in ("Open", "High", "Low"):
        assert (frame[column] == frame["Close"]).all()
    assert (frame["Volume"] == 0).all()


def test_the_27_to_30_november_move_has_ptax_sign_brl_weaker(monkeypatch) -> None:
    """Yahoo printed BRL 1.64 % stronger over this session; PTAX says 0.13 % weaker."""
    _serve(monkeypatch, LIVE_BODY)
    frame = bcb_ptax.download_ptax(period="5d", today=date(2026, 12, 1))
    usd_per_brl_move = frame.loc["2026-11-30", "Close"] / frame.loc["2026-11-27", "Close"] - 1
    assert usd_per_brl_move == pytest.approx(5.5430 / 5.5501 - 1)
    assert usd_per_brl_move < 0


def test_a_holiday_has_no_row_and_nothing_is_carried_forward(monkeypatch) -> None:
    _serve(monkeypatch, _body(_row("2026-11-19", 5.8889), _row("2026-11-23", 5.9708)))
    frame = bcb_ptax.download_ptax(period="5d", today=date(2026, 11, 23))
    assert pd.Timestamp("2026-11-20") not in frame.index
    assert len(frame) == 2


# ---------------------------------------------------------------------------
# The request
# ---------------------------------------------------------------------------


def test_dates_are_sent_month_first_because_iso_dates_answer_200_and_empty(monkeypatch) -> None:
    seen: list[dict] = []
    _serve(monkeypatch, LIVE_BODY, seen)
    bcb_ptax.download_ptax(period="5d", today=date(2026, 12, 1))
    (call,) = seen
    assert call["@dataFinalCotacao"] == "'12-01-2026'"
    assert call["$format"] == "json"
    assert "CotacaoDolarPeriodo" in call["url"]


def test_the_window_always_reaches_back_to_yahoos_first_brl_bar(monkeypatch) -> None:
    """A seeded run asks 1mo; PTAX still re-reads every date a Yahoo BRL row can sit on."""
    seen: list[dict] = []
    _serve(monkeypatch, LIVE_BODY, seen)
    bcb_ptax.download_ptax(period="1mo", today=date(2026, 12, 1))
    assert seen[0]["@dataInicial"] == "'12-01-2003'"


def test_a_window_longer_than_the_floor_is_honoured_but_never_before_the_real(monkeypatch) -> None:
    seen: list[dict] = []
    _serve(monkeypatch, LIVE_BODY, seen)
    bcb_ptax.download_ptax(period="25y", today=date(2026, 12, 1))
    bcb_ptax.download_ptax(period="max", today=date(2026, 12, 1))
    assert seen[0]["@dataInicial"] == "'12-01-2001'"
    # The real replaced the cruzeiro real on 1994-07-01: an earlier PTAX is another currency.
    assert seen[1]["@dataInicial"] == "'07-01-1994'"


# ---------------------------------------------------------------------------
# Hard failures: a wrong number is worse than a gap
# ---------------------------------------------------------------------------


def test_an_empty_answer_over_the_whole_window_is_a_shape_error_not_a_holiday(monkeypatch) -> None:
    _serve(monkeypatch, _body())
    with pytest.raises(bcb_ptax.PtaxShapeError, match="no bulletin"):
        bcb_ptax.download_ptax(period="1mo", today=date(2026, 12, 1))


@pytest.mark.parametrize("body, match", [
    ("<html>maintenance</html>", "not JSON"),
    ({"error": {"code": "x"}}, "value"),
    ({"value": "nope"}, "value"),
    (_body({"cotacaoVenda": 5.5, "dataHoraCotacao": "2026-12-01 13:08:23.3"}), "cotacaoCompra"),
    (_body(_row("2026-12-01", venda=0.0, compra=0.0)), "positive"),
    (_body(_row("2026-12-01", venda=float("nan"))), "positive"),
    (_body(_row("2026-12-01", venda=5.5, compra=5.6)), "compra"),
    (_body({"cotacaoCompra": 5.5, "cotacaoVenda": 5.5006, "dataHoraCotacao": "01/12/2026 13:08"}), "dataHoraCotacao"),
    (_body(_row("2026-11-28")), "weekend"),
    (_body(_row("2026-12-02")), "after"),
])
def test_a_malformed_answer_raises(monkeypatch, body, match) -> None:
    _serve(monkeypatch, body)
    with pytest.raises(bcb_ptax.PtaxShapeError, match=match):
        bcb_ptax.download_ptax(period="5d", today=date(2026, 12, 1))


def test_a_reposted_identical_bulletin_is_one_observation(monkeypatch) -> None:
    """2025-04-23 is published twice, 27 ms apart, with the same compra and venda."""
    _serve(monkeypatch, _body(
        {"cotacaoCompra": 5.68740, "cotacaoVenda": 5.68800, "dataHoraCotacao": "2025-04-23 13:06:30.416"},
        {"cotacaoCompra": 5.68740, "cotacaoVenda": 5.68800, "dataHoraCotacao": "2025-04-23 13:06:30.443"},
    ))
    frame = bcb_ptax.download_ptax(period="5d", today=date(2025, 4, 24))
    assert len(frame) == 1
    assert frame["Close"].iloc[0] == pytest.approx(1 / 5.688)


def test_two_different_bulletins_for_one_day_raise(monkeypatch) -> None:
    _serve(monkeypatch, _body(_row("2026-12-01", 5.5686), _row("2026-12-01", 5.5806)))
    with pytest.raises(bcb_ptax.PtaxShapeError, match="two different"):
        bcb_ptax.download_ptax(period="5d", today=date(2026, 12, 1))


def test_a_transport_outage_returns_empty_after_retries(monkeypatch) -> None:
    def dead(*_, **__):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(bcb_ptax.requests, "get", dead)
    monkeypatch.setattr(bcb_ptax, "retry_sleep", lambda attempt: None)
    assert bcb_ptax.download_ptax(period="5d", today=date(2026, 12, 1)).empty


# ---------------------------------------------------------------------------
# Layer 7 wiring
# ---------------------------------------------------------------------------

import fetchers.yfinance as yf_module  # noqa: E402


def _no_yahoo_no_ecb(monkeypatch, asked: list[str]) -> None:
    def fake_fetch_one(ticker, period=None, rule=None):
        asked.append(ticker)
        return pd.DataFrame()

    monkeypatch.setattr(yf_module, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(yf_module, "download_ecb_cross", lambda *a, **k: pd.DataFrame())
    # 18:30 UTC on 1 Dec: PTAX for the day is out (13:08 BRT), the London day is still open.
    monkeypatch.setattr(yf_module, "_utc_now", lambda: datetime(2026, 12, 1, 18, 30, tzinfo=timezone.utc))


def test_layer_7_reads_brl_from_ptax_never_from_yahoo(monkeypatch) -> None:
    asked: list[str] = []
    _no_yahoo_no_ecb(monkeypatch, asked)
    _serve(monkeypatch, LIVE_BODY)
    frames = yf_module.fetch_currencies(period="5d")

    assert "BRLUSD=X" not in asked
    assert 1 / frames["BRL/USD"]["Close"].iloc[-1] == pytest.approx(5.5686)


def test_a_published_ptax_is_kept_before_london_midnight(monkeypatch) -> None:
    """The closing bulletin is final at publication: no London-day guard holds it back."""
    _no_yahoo_no_ecb(monkeypatch, [])
    _serve(monkeypatch, LIVE_BODY)
    frames = yf_module.fetch_currencies(period="5d")
    assert frames["BRL/USD"].index.max() == pd.Timestamp("2026-12-01")


def test_a_ptax_outage_leaves_brl_empty_with_no_yahoo_fallback(monkeypatch, caplog) -> None:
    asked: list[str] = []
    _no_yahoo_no_ecb(monkeypatch, asked)

    def dead(*_, **__):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(bcb_ptax.requests, "get", dead)
    monkeypatch.setattr(bcb_ptax, "retry_sleep", lambda attempt: None)
    frames = yf_module.fetch_currencies(period="5d")

    assert frames["BRL/USD"].empty
    assert "BRLUSD=X" not in asked
    assert "BRL/USD withheld" in caplog.text


def test_ptax_shape_drift_withholds_brl_and_says_why(monkeypatch, caplog) -> None:
    _no_yahoo_no_ecb(monkeypatch, [])
    _serve(monkeypatch, "<html>maintenance</html>")
    frames = yf_module.fetch_currencies(period="5d")
    assert frames["BRL/USD"].empty
    assert "not JSON" in caplog.text



# ---------------------------------------------------------------------------
# The one FX-date rule over PTAX (A1 #298, invariant 7)
# ---------------------------------------------------------------------------

from pricing.fx_alignment import FX_GAP_EXCEEDED, align_fx  # noqa: E402


def _ptax_rates(monkeypatch, body: dict, today: date) -> list[tuple[date, float]]:
    _serve(monkeypatch, body)
    frame = bcb_ptax.download_ptax(period="5d", today=today)
    return [(ts.date(), float(close)) for ts, close in frame["Close"].items()]


def test_a_brazil_leg_on_a_holiday_converts_at_the_prior_ptax_never_the_next(monkeypatch) -> None:
    rates = _ptax_rates(
        monkeypatch, _body(_row("2026-11-19", 5.8889), _row("2026-11-23", 5.9708)), date(2026, 11, 23)
    )
    res = align_fx("BRL/USD", rates, date(2026, 11, 20))  # Consciência Negra: no bulletin
    assert res.ok
    assert res.alignment.observed_on == date(2026, 11, 19)
    assert 1 / res.rate == pytest.approx(5.8889)
    assert res.alignment.aligned is True and "2026-11-19" in res.alignment.label


def test_carnival_tuesday_is_four_days_from_friday_and_withholds(monkeypatch) -> None:
    """Carnival 2027 (Mon 8, Tue 9 Feb) has no PTAX. Nothing is carried past the cap."""
    rates = _ptax_rates(
        monkeypatch, _body(_row("2027-02-05", 5.70), _row("2027-02-10", 5.72, time="15:38:10.1")), date(2027, 2, 10)
    )
    res = align_fx("BRL/USD", rates, date(2027, 2, 9))
    assert not res.ok and res.reason == FX_GAP_EXCEEDED
    # Ash Wednesday publishes late (~15:40 BRT) but on its own date.
    assert align_fx("BRL/USD", rates, date(2027, 2, 10)).alignment.observed_on == date(2027, 2, 10)


def test_a_leg_priced_before_the_days_bulletin_converts_at_d_minus_1_labelled(monkeypatch) -> None:
    """A run at 11:00 BRT on 1 Dec holds PTAX to 30 Nov; a 1 Dec leg says so."""
    rates = _ptax_rates(
        monkeypatch,
        {"value": [r for r in LIVE_BODY["value"] if not r["dataHoraCotacao"].startswith("2026-12-01")]},
        date(2026, 12, 1),
    )
    res = align_fx("BRL/USD", rates, date(2026, 12, 1))
    assert res.ok and res.alignment.observed_on == date(2026, 11, 30) and res.alignment.gap_days == 1


def test_an_unsupported_period_fails_before_any_request(monkeypatch) -> None:
    seen: list[dict] = []
    _serve(monkeypatch, LIVE_BODY, seen)
    with pytest.raises(ValueError, match="unsupported history period 'ytd'"):
        bcb_ptax.download_ptax(period="ytd", today=date(2026, 12, 1))
    assert seen == []


@pytest.mark.parametrize("utc_hour, expected", [
    (14, "not yet published"),   # 11:00 BRT
    (22, "no_publication"),      # 19:00 BRT
])
def test_a_weekday_without_its_bulletin_says_which_absence_it_is(monkeypatch, caplog, utc_hour, expected) -> None:
    import logging

    caplog.set_level(logging.INFO)
    _no_yahoo_no_ecb(monkeypatch, [])
    monkeypatch.setattr(yf_module, "_utc_now", lambda: datetime(2026, 11, 20, utc_hour, tzinfo=timezone.utc))
    _serve(monkeypatch, _body(_row("2026-11-19", 5.8889)))
    frames = yf_module.fetch_currencies(period="5d")
    assert frames["BRL/USD"].index.max() == pd.Timestamp("2026-11-19")
    assert expected in caplog.text
