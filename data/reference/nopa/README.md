# NOPA monthly crush (hand-entered)

One row per NOPA monthly release, typed in by the desk. **Tracked and
public**: these are market figures, not client records.

## Why by hand

NOPA (National Oilseed Processors Association) does not publish its monthly
report: "Refinitiv is the sole distributor" (nopa.org, 2026-12-02). Its
headline numbers appear only in newswire and trade-press prose on per-article
URLs, and one outlet in three printed wrong September 2026 figures with no
correction. No parseable public source exists. See
`research/2026-12-02-issue-708-nopa-crush-source.md`.

The fetched government series, USDA NASS Fats & Oils (Layer 39), counts
**every** US crusher and lands two weeks later. It is a different measure and
is never written here or mixed with these rows.

## File: `releases.csv`

```csv
report_month,release_date,crush_bu,oil_stocks_lb,source_url
2026-10,2026-11-16,234191000,1171000000,https://…
```

| Column | Meaning |
|---|---|
| `report_month` | The month the report covers, `YYYY-MM`. |
| `release_date` | The day NOPA released it, `YYYY-MM-DD`. Must match NOPA's published calendar (`analysis/futures/release_schedule.py`) when that year is in it. |
| `crush_bu` | Soybeans crushed by NOPA members, **bushels**, a whole number (234.191 million → `234191000`). |
| `oil_stocks_lb` | Soybean oil stocks at NOPA members, end of month, **pounds**, a whole number (1.171 billion → `1171000000`). |
| `source_url` | Where you read the two numbers. `https://` only. |

Enter the figures at the precision the source printed: 234.191 million is
`234191000`, never a figure padded or rounded to look more exact.

## Rules: nothing is guessed

`analysis/us_crush_pace.py` reads this file on every site build and **hard-fails
the build** on:

* a header other than the one above;
* a blank, zero, decimal or non-numeric figure (a blank is never a zero);
* a malformed month or date;
* the same `report_month` twice;
* a `release_date` off NOPA's published calendar.

A NOPA release the calendar says is out and this file does not hold is shown on
the workstation as **not entered**, and nothing is shown in its place: an older
row is never carried forward as if it were the newest.

## Where it is rendered

* **Workstation, section "US crush pace"** (`app/workstation_page.py`
  `_crush_pace_section`): the newest three rows released on or before the
  page's date, beside — never merged with — the NASS table. Each row links to
  its `source_url`. Every NOPA release in that three-release window with no row
  here is named as not entered.
* **Workstation release calendar**, the NOPA row: links to the newest entered
  row ("October 2026: 234,191,000 bu crushed (entered)").

Nothing else reads this file: no briefing, no analysis, no history CSV.

## Cross-check before entering

Read each figure in at least two independent outlets (e.g. a newswire
syndication and a trade-press or co-op market note). If they disagree, enter
nothing until one is confirmed. The September 2026 release is deliberately
absent: Oklahoma Farm Report printed 196.1 Mbu / 1.506 bn lb against 196.3 /
1.053 elsewhere.

The 2026-10 row: 234.191 Mbu and 1.171 bn lb in Farmers Co-operative's Morning
Comments (16 Nov 2026, the `source_url`), and 234.19 Mbu and 1.171 bn lb at
UkrAgroConsult ("US soybean crush rises 19% month-on-month to a new record").

## Renewing the calendar

NOPA's 2026 dates end on 15 Dec 2026. When the 2027 calendar PDF appears on
nopa.org, add its dates to `PUBLISHED_DATES["nopa"]` in
`analysis/futures/release_schedule.py`. Until then a 2027 row is checked only
for being after its month ended.
