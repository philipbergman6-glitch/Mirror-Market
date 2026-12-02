"""EMERGING MARKETS section — South Africa, India, Nigeria, Brazil deep dive.

Pulls structured data from `analysis.soy_analytics.emerging_markets_analysis`
(lazy import to avoid a cycle — soy_analytics imports loaders that are
shared with briefing). The India mandi sub-section is rendered inline at
the bottom of the block.
"""


def _format_india_domestic(em_countries: dict) -> str:
    """Inline India domestic bean price + CBOT premium block.

    Bean-only. Headline = NCDEX's polled Indore spot; Maharashtra = MSAMB's
    mandi median (Layer 16 since 2026-11-17; Agmarknet is captcha-gated, #449).
    """
    india = em_countries.get("India", {})
    dom = india.get("india_domestic", {})
    if not dom:
        return ""

    lines = ["INDIA — Domestic Price (NCDEX Indore spot · MSAMB Maharashtra mandis):"]

    soy_inr = dom.get("soybean_spot_inr")
    if soy_inr:
        soy_usd = dom.get("soybean_spot_usd")
        usd_str = f" / ${soy_usd:,.1f}/MT" if soy_usd else ""
        lines.append(f"  Soybean (NCDEX Indore spot): ₹{soy_inr:,.0f}/MT{usd_str}")

    mh_inr = dom.get("soybean_mandi_mh_inr")
    if mh_inr:
        mh_usd = dom.get("soybean_mandi_mh_usd")
        usd_str = f" / ${mh_usd:,.1f}/MT" if mh_usd else ""
        # #370: a median over few lots says so on the same line.
        thin = dom.get("soybean_mandi_mh_thin")
        thin_str = f" · {thin}" if thin else ""
        lines.append(f"  Soybean (MH mandi median):   ₹{mh_inr:,.0f}/MT{usd_str}{thin_str}")

    cbot_usd = dom.get("cbot_bean_usd")
    if cbot_usd is not None:
        lines.append(f"  CBOT Soybean:       ${cbot_usd:,.1f}/MT")

    premium = dom.get("bean_premium_usd")
    if premium is not None:
        direction = "premium" if premium > 0 else "discount"
        note = (
            "domestic crop tight, import appetite builds"
            if premium > 0
            else "domestic beans cheap, import demand fades"
        )
        lines.append(
            f"  India vs CBOT:      ${premium:+,.1f}/MT {direction} — {note}"
        )

    weekly = dom.get("weekly_chg_pct")
    if weekly is not None:
        lines.append(f"  Weekly Chg (Indore spot): {weekly:+.1f}%")

    vs_msp = dom.get("spot_vs_msp_pct")
    if vs_msp is not None:
        lines.append(
            f"  MSP {dom.get('msp_season', '')}: ₹{dom['msp_inr']:,.0f}/MT — "
            f"Indore spot {vs_msp:+.1f}% vs MSP"
        )

    arrivals = dom.get("arrivals_7d_mt")
    if arrivals is not None:
        chg = dom.get("arrivals_7d_chg_pct")
        chg_str = f" ({chg:+.1f}% vs prior 7d)" if chg is not None else ""
        lines.append(
            f"  MH arrivals (MSAMB), 7d to {dom.get('arrivals_7d_end')}: "
            f"{arrivals:,.0f} MT{chg_str}"
        )

    return "\n".join(lines)


def _format_sa_deliveries(info: dict) -> list[str]:
    """South Africa physical-flow lines — SAGIS weekly producer deliveries.

    The SA leg is a flow page as much as a price page: the SAFEX number above
    is the JSE's own MTM (Layer 18b, #706), the exchange's mark rather than a
    proven settlement, while these tonnages are the physical flow (#202). Comparisons are stated at the same
    *week number*, which is how SAGIS itself frames them.
    """
    deliveries = info.get("south_africa_deliveries", {})
    if not deliveries:
        return []

    lines: list[str] = []
    for key, label in (("soybeans", "Soybeans"), ("sunflower", "Sunflower Seed")):
        pace = deliveries.get(key)
        if not pace:
            continue
        week = pace.get("week_number")
        week_end = pace.get("week_end")
        lines.append(
            f"    SAGIS {label} Deliveries: {pace['week_total_mt']:,.0f} MT "
            f"(wk {week}, ending {week_end})"
        )

        prog_parts = [f"{pace['progressive_mt']:,.0f} MT season-to-date"]
        yoy = pace.get("yoy_pct")
        if yoy is not None:
            prog_parts.append(f"{yoy:+.1f}% YoY")
        avg = pace.get("vs_avg3_pct")
        if avg is not None:
            prog_parts.append(f"{avg:+.1f}% vs 3y avg")
        lines.append(
            f"      {pace.get('season_label', '')} "
            f"({pace.get('season_status', '').lower() or 'season'}): "
            + ", ".join(prog_parts)
            + " — same week number"
        )

    if lines:
        attribution = deliveries.get("attribution")
        if attribution:
            lines.append(f"      {attribution}")
    return lines


def _format_sa_supply_demand(info: dict) -> list[str]:
    """South Africa balance-sheet lines — SAGIS monthly supply & demand.

    Monthly, and stated as such: SAGIS publishes soybean trade only at this
    cadence (its weekly imports/exports and 8-week forward intentions are
    maize and wheat, #203), so these numbers are ~4 weeks behind the SAFEX
    print above them and must not read as this week's flow.

    Crush is a **volume** — tonnes of beans processed for oil and oilcake.
    South Africa has no honest crush *margin* (M7), and this line must never
    be labelled as one.
    """
    smd = info.get("south_africa_supply_demand", {})
    if not smd:
        return []

    lines = [
        f"    SAGIS S&D (monthly, {smd.get('month_label', '')}): "
        f"crush {smd['crush_mt']:,.0f} MT"
        if smd.get("crush_mt") is not None else
        f"    SAGIS S&D (monthly, {smd.get('month_label', '')}):"
    ]

    for key, label in (
        ("crush", "Crush"),
        ("imports", "Imports"),
        ("exports_whole", "Bean Exports"),
    ):
        total = smd.get(f"{key}_season_to_date_mt")
        if total is None:
            continue
        yoy = smd.get(f"{key}_yoy_pct")
        yoy_str = f", {yoy:+.1f}% YoY" if yoy is not None else ""
        lines.append(
            f"      {label} {smd.get('season_label', '')} season-to-date: "
            f"{total:,.0f} MT{yoy_str} — same {smd.get('month_number')} months"
        )

    stock = smd.get("closing_stock_mt")
    if stock is not None:
        share = smd.get("stock_processors_share_pct")
        share_str = f" ({share:.0f}% held by processors)" if share is not None else ""
        lines.append(f"      Closing stock: {stock:,.0f} MT{share_str}")

    attribution = smd.get("attribution")
    # Same reporter as the deliveries block directly above; print the
    # acknowledgement once, not twice.
    if attribution and not info.get("south_africa_deliveries"):
        lines.append(f"      {attribution}")
    return lines


def _format_sa_estimates(info: dict) -> list[str]:
    """South Africa official crop estimate lines — the CEC revision series.

    The USDA line is deliberately phrased as a lag, not a divergence: PSD
    carries the CEC's own final figure once a season closes, so the two are
    the same number at different points in time rather than two agencies'
    views (#204). Nothing here mirrors the CONAB-vs-USDA driver.
    """
    estimates = info.get("south_africa_estimates", {})
    if not estimates:
        return []

    lines: list[str] = []
    for key, label in (("soybeans", "Soybeans"), ("sunflower", "Sunflower Seed")):
        view = estimates.get(key)
        if not view:
            continue

        stage = view.get("forecast_label") or view.get("estimate_kind", "")
        headline = f"    CEC {label} ({view['season_year']} crop): "
        production = view.get("production_t")
        if production is not None:
            headline += f"{production:,.0f} MT"
        else:
            # January's preliminary area and October's intentions carry no
            # production number at all — say so rather than printing a gap.
            headline += "area only, no production forecast yet"
        headline += f" — {stage.lower()}, {view.get('release_date', '')}"
        lines.append(headline)

        detail = []
        area = view.get("area_ha")
        if area:
            detail.append(f"area {area:,.0f} ha")
        implied = view.get("yield_t_ha")
        if implied:
            detail.append(f"implied yield {implied:.2f} t/ha")
        revision = view.get("revision_pct")
        if revision is not None:
            detail.append(
                f"{revision:+.2f}% vs {view.get('prev_release_date', 'previous')}"
                if revision else "unchanged on the previous forecast"
            )
        yoy = view.get("yoy_pct")
        if yoy is not None:
            detail.append(
                f"{yoy:+.1f}% vs the {view['prior_season_year']} final "
                f"({view['prior_season_t']:,.0f} MT)"
            )
        if detail:
            lines.append("      " + "; ".join(detail))

        usda = view.get("usda_psd_t")
        if usda is not None:
            gap = view.get("vs_usda_pct")
            gap_str = f", CEC {gap:+.1f}%" if gap is not None else ""
            lines.append(
                f"      USDA PSD carries {usda:,.0f} MT for "
                f"{view['usda_psd_year']}/{str(view['usda_psd_year'] + 1)[-2:]}"
                f"{gap_str} — PSD has matched the CEC's final crop exactly "
                "for three seasons, so read this as lag, not disagreement"
            )

    if lines:
        attribution = estimates.get("attribution")
        if attribution:
            lines.append(f"      {attribution}")
    return lines


def format() -> str:  # noqa: A001
    lines = ["EMERGING MARKETS (Soybeans):"]

    try:
        from analysis.soy_analytics import emerging_markets_analysis
        data = emerging_markets_analysis()
    except Exception:
        return "EMERGING MARKETS: Analysis unavailable"

    countries = data.get("countries", {})
    if not countries:
        return "EMERGING MARKETS: No data"

    for country_name, info in countries.items():
        lines.append(f"  {country_name}:")

        psd = info.get("psd", {})
        year = info.get("psd_year", "")
        if psd:
            for attr, vals in psd.items():
                val = vals["value"]
                unit = vals.get("unit", "1000 MT")
                yoy = vals.get("yoy_pct")
                if yoy is not None:
                    lines.append(f"    {attr}: {val:,.0f} {unit} ({yoy:+.1f}% YoY)")
                else:
                    lines.append(f"    {attr}: {val:,.0f} {unit} ({year})")

        currency = info.get("currency", {})
        if currency:
            pair = currency["pair"]
            close = currency["close"]
            parts = [f"{pair}: {close:.4f}"]
            wk = currency.get("weekly_chg")
            if wk is not None:
                parts.append(f"week: {wk:+.1f}%")
            lines.append(f"    Currency: {', '.join(parts)}")

        for w in info.get("weather", []):
            for alert in w.get("alerts") or []:
                lines.append(f"    Weather: {w['region']} — {alert['text']}")
        for gap in info.get("weather_withheld") or []:
            lines.append(
                f"    Weather: {gap['label']} not assessed "
                f"({', '.join(gap['regions'])}) — {gap['reason']}"
            )

        dom_india = info.get("india_domestic", {})
        if dom_india:
            soy_inr = dom_india.get("soybean_spot_inr")
            premium = dom_india.get("bean_premium_usd")
            if soy_inr:
                soy_usd = dom_india.get("soybean_spot_usd")
                lines.append(
                    f"    Indore spot Soybean (NCDEX): ₹{soy_inr:,.0f}/MT"
                    + (f" / ${soy_usd:,.1f}/MT" if soy_usd else "")
                )
            if premium is not None:
                lines.append(f"    vs CBOT Beans: {premium:+.1f} USD/MT")

        dom_brazil = info.get("brazil_domestic", {})
        if dom_brazil:
            cepea_brl = dom_brazil.get("cepea_soy_brl")
            cepea_usd = dom_brazil.get("cepea_soy_usd")
            basis = dom_brazil.get("brazil_cbot_basis_usd")
            weekly = dom_brazil.get("weekly_chg_pct")
            if cepea_brl:
                usd_str = f" / ${cepea_usd:,.1f}/MT" if cepea_usd else ""
                lines.append(f"    CEPEA: R${cepea_brl:,.2f}/MT{usd_str}")
            if basis is not None:
                lines.append(
                    f"    Brazil-CBOT Basis: ${basis:+.1f}/MT"
                    + (" (premium)" if basis > 0 else " (discount)")
                )
            farmgate = dom_brazil.get("conab_farmgate_brl")
            if farmgate:
                wedge = dom_brazil.get("cepea_vs_farmgate_pct")
                wedge_str = (
                    f" (CEPEA {wedge:+.1f}% vs farmgate)" if wedge is not None else ""
                )
                lines.append(f"    CONAB PR Farmgate: R${farmgate:,.2f}/MT{wedge_str}")
            if weekly is not None:
                lines.append(f"    Weekly Chg: {weekly:+.1f}%")

        dom_sa = info.get("south_africa_domestic", {})
        if dom_sa:
            safex_zar = dom_sa.get("soybean_safex_zar")
            safex_usd = dom_sa.get("soybean_safex_usd")
            basis = dom_sa.get("safex_cbot_basis_usd")
            if safex_zar:
                usd_str = f" / ${safex_usd:,.1f}/MT" if safex_usd else ""
                month = dom_sa.get("soybean_safex_contract")
                month_str = f" {month}" if month else ""
                lines.append(f"    SAFEX Soybean (JSE MTM{month_str}): R{safex_zar:,.0f}/MT{usd_str}")
            if basis is not None:
                lines.append(
                    f"    SAFEX-CBOT Basis: ${basis:+.1f}/MT"
                    + (" (sub-Saharan premium)" if basis > 0 else " (import parity)")
                )

        lines.extend(_format_sa_deliveries(info))
        lines.extend(_format_sa_supply_demand(info))
        lines.extend(_format_sa_estimates(info))

    india_section = _format_india_domestic(countries)
    if india_section:
        lines.append("")
        lines.append(india_section)

    return "\n".join(lines)
