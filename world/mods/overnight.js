/* Mirror World mod: overnight. "What changed overnight": one ranked screen between Orbit and Prices.
   Renders only into #mod-overnight. Data: data/overnight.json (mods/export_overnight.py) plus the
   weather, river, storm and currency blocks already in MW.D. Nothing here converts a unit or invents
   a value: a missing number renders n/a with its reason. Every line opens the country room or the
   stop it concerns. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'overnight',
  async init(MW) {
    const el = document.getElementById('mod-overnight');
    if (!el) return;
    const { esc, tidy, dShort, monthName, f1, fx, ok, chip, age } = MW.h;
    const D = MW.D;

    let O;
    try { O = await MW.json('overnight'); } catch (e) {
      el.innerHTML = `<p class="reason">n/a: the overnight comparison was not exported (${esc(e.message)}).</p>`;
      return;
    }
    const prior = O.edition?.prior_date;
    // A move that rounds to 0.0 carries no sign and no colour (it is not a direction).
    const sgn = (v, dp) => (Math.abs(v) < 0.5 * 10 ** -dp ? 0 : Math.sign(v));
    const pct = v => { if (!ok(v)) return '<span class="num">n/a</span>'; const g = sgn(v, 1); return `<span class="num ${g > 0 ? 'up' : g < 0 ? 'down' : ''}">${g > 0 ? '+' : g < 0 ? '−' : ''}${f1(Math.abs(v))}%</span>`; };
    const delta = (v, unit, dp = 1) => { if (!ok(v)) return '<span class="num">n/a</span>'; const g = sgn(v, dp); return `<span class="num ${g > 0 ? 'up' : g < 0 ? 'down' : ''}">${g > 0 ? '+' : g < 0 ? '−' : ''}${fx(Math.abs(v), dp)}</span><span class="unit">${esc(unit)}</span>`; };
    // "27 vs 26 Nov" inside one month, "2 Dec vs 28 Nov" across months.
    const pair = (a, b) => { if (!b) return dShort(a); const A = dShort(a), B = dShort(b); return A.split(' ')[1] === B.split(' ')[1] ? `${A.split(' ')[0]} vs ${B}` : `${A} vs ${B}`; };
    // A line is a button: data-room opens a country (core handles it), data-go travels to a stop.
    const line = (target, main, meta) => `<li><button type="button" class="mod-overnight-row" ${target}>${main}<span class="mod-overnight-meta">${meta}</span></button></li>`;
    const room = iso => (iso && MW.country(iso) ? `data-room="${esc(iso)}"` : '');
    const go = id => `data-ongo="${esc(id)}"`;

    // ── 1. prices that moved ──────────────────────────────────────────────
    const legs = O.prices || [];
    const moved = legs.filter(r => ok(r.chg_pct));
    const priceLine = r => {
      // The home-unit move is printed where FX turned it the other way from the USD move.
      const flip = r.has_home_quote && r.home_unit !== 'USD/MT' && ok(r.home_chg_pct) && ok(r.chg_pct) && Math.sign(r.home_chg_pct) !== Math.sign(r.chg_pct);
      const home = flip ? ` · in ${esc(r.home_unit)} ${pct(r.home_chg_pct)}, the currency moved it` : '';
      const main = `<span class="mod-overnight-what"><b>${esc(r.market)}</b> ${esc(r.key)}</span>
        <span class="mod-overnight-val">${pct(r.chg_pct)} ${delta(r.usd_chg, 'USD/MT')}</span>`;
      const meta = ok(r.chg_pct)
        ? `${chip(r.kind_label)} ${f1(r.usd_mt)} USD/MT${home} · ${r.contract ? `${esc(r.contract)} · ` : ''}${pair(r.as_of, r.prior_as_of)} ${age(r.age_days)}${r.fx_label ? ` · ${esc(r.fx_label)}` : ''}${r.move_notes?.length ? `<span class="reason">${tidy(r.move_notes.join('; '))}</span>` : ''}`
        : `${chip(r.kind_label)} ${dShort(r.as_of)} ${age(r.age_days)}<span class="reason">n/a: ${tidy(r.reason || 'no session move recorded')}</span>`;
      return line(room(r.iso), main, meta);
    };
    const crushLine = c => {
      const main = `<span class="mod-overnight-what"><b>${esc(c.market)}</b> board crush${c.label ? `, ${esc(c.label)}` : ''}</span>
        <span class="mod-overnight-val">${delta(c.chg, c.unit)}</span>`;
      const now = `${f1(c.value)} ${esc(c.unit)}${c.unit !== 'USD/MT' && ok(c.usd_value) ? ` (${f1(c.usd_value)} USD/MT)` : ''}`;
      const meta = c.reason
        ? `${chip(c.kind_label)} ${now} · ${dShort(c.as_of)}<span class="reason">n/a: ${tidy(c.reason)}</span>`
        : `${chip(c.kind_label)} ${now} · ${pair(c.as_of, c.prior_as_of)} · ${esc((c.contracts || []).join(' / '))}, each side one session`;
      return line(room(c.iso), main, meta);
    };
    // Currencies in one convention: home currency per USD (d.quote, e.g. "BRL per USD"), its signed move
    // and the exporter's own words for it. A snapshot pair's one-session move is withheld at source
    // (d.chg_1_withheld): it shows n/a with that reason, never a blank or a zero, and sorts last.
    const fxRows = Object.entries(D.markets).map(([slug, m]) => ({ slug, iso: m.iso, b: m.blocks.currency }))
      .filter(x => x.b?.state === 'ok' && x.b.data).map(x => ({ ...x, d: x.b.data }))
      .sort((a, b) => (ok(b.d.home_per_usd_chg_1_pct) - ok(a.d.home_per_usd_chg_1_pct)) || Math.abs(b.d.home_per_usd_chg_1_pct ?? 0) - Math.abs(a.d.home_per_usd_chg_1_pct ?? 0));
    // The pairs whose stored close is an official fix (config.FX_REFERENCE_PAIRS via export_overnight): their
    // one-session move ships; every other pair's is withheld at source (world/edition_views.currency_quote).
    if (!O.fx_sources?.reference_pairs) throw new Error('overnight.json carries no fx_sources.reference_pairs: rebuild the edition');
    const refPairs = Object.entries(O.fx_sources.reference_pairs).map(([p, who]) => `${esc(p)} ${esc(who)}`).join('; ');
    const fxWithheld = [...new Set(fxRows.filter(x => !ok(x.d.home_per_usd_chg_1_pct)).map(x => x.d.chg_1_withheld).filter(Boolean))];
    // quote and rate_kind are always set by world/edition_views.currency_quote (it raises without them).
    const fxLine = x => {
      const d = x.d, v = d.home_per_usd_chg_1_pct;
      if (!d.quote || !d.rate_kind) throw new Error(`currency block ${d.pair}: no quote or rate_kind in world.json`);
      const main = `<span class="mod-overnight-what"><b>${esc(d.quote)}</b></span><span class="mod-overnight-val">${ok(v) ? pct(v) : '<span class="withheld"><b>n/a</b></span>'}</span>`;
      // No move and no withheld reason: the edition simply holds none, and says no more than that.
      const why = ok(v) ? (d.home_move_1 && sgn(v, 1) ? ` · ${esc(d.home_move_1)}` : '')
        : d.chg_1_withheld ? `<span class="reason">${fxWithheld.length === 1 ? 'n/a: one-session move withheld (note below)' : `n/a: ${tidy(d.chg_1_withheld)}`}</span>`
        : '<span class="reason">n/a: the edition records no one-session move for this pair</span>';
      const meta = `${chip(d.rate_kind)} ${fx(d.home_per_usd, d.home_per_usd >= 100 ? 1 : 4)} ${esc(d.quote)} · ${dShort(d.as_of)} ${age(d.age_days)}${why}`;
      return line(room(x.iso), main, meta);
    };

    // MATIF rapeseed (Euronext ECO), front month: last traded, in the venue's unit.
    const mt = O.matif;
    const matifLine = () => {
      if (!mt) return '';
      if (mt.state !== 'ok') return line(room('FR'), `<span class="mod-overnight-what"><b>MATIF</b> rapeseed</span>`, `<span class="reason">n/a: ${tidy(mt.reason)}</span>`);
      const main = `<span class="mod-overnight-what"><b>MATIF</b> rapeseed ${esc(mt.contract)} ${monthName(mt.contract_month + '-01')}</span>
        <span class="mod-overnight-val">${ok(mt.chg_pct) ? `${pct(mt.chg_pct)} ${delta(mt.chg, mt.unit, 2)}` : '<span class="num">n/a</span>'}</span>`;
      const meta = `${chip('board · last traded')} last ${fx(mt.value, 2)} ${esc(mt.unit)} · ${ok(mt.prior_as_of) ? pair(mt.as_of, mt.prior_as_of) : dShort(mt.as_of)} ${age(mt.age_days)} · ${MW.h.f0(mt.lots)} lots · ${ok(mt.usd_mt) && mt.eur_usd ? `${f1(mt.usd_mt)} USD/MT at the ECB ${fx(mt.eur_usd.usd_per_eur, 4)} USD per EUR of ${dShort(mt.eur_usd.observed_on)}, the same session` : `USD/MT n/a: ${tidy(mt.usd_reason || 'not converted')}`}${mt.reason ? `<span class="reason">n/a: ${tidy(mt.reason)}</span>` : ''}<span class="reason">Source: Euronext delayed trade data (MiFIR Art. 13), ESMA FIRDS for the instrument map. Last traded, not a settlement.</span>`;
      return line(room('FR'), main, meta);
    };

    // ── 2. technical signals (near-roll suppression already ran in the repo) ─
    const sig = O.signals || { rows: [] };
    const soySig = sig.rows.filter(s => s.scope !== 'other');
    const otherSig = sig.rows.filter(s => s.scope === 'other');
    const sigLine = s => line(go('hedge'),
      `<span class="mod-overnight-what">${esc(s.description)}</span>`,
      `${chip('technical signal')} ${chip(s.severity)} ${dShort(s.date)} · ${s.standing === true ? `also in the ${dShort(prior)} edition` : s.standing === false ? `<b>new since the ${dShort(prior)} edition</b>` : `<span class="reason">n/a: ${tidy(sig.standing_withheld || 'not compared with the prior edition')}</span>`}`);

    // ── 3. physical: rivers, storms, weather alert rules ──────────────────
    const regionInfo = {}, alerts = [], seen = new Set(), rivers = [], storms = [];
    const isoForRegion = (region, fallback) => {
      if (/^US\b/.test(region)) return 'US';
      const hit = Object.entries(D.countries).find(([, c]) => region.startsWith(c.name));
      return hit ? hit[0] : fallback;
    };
    for (const [slug, m] of Object.entries(D.markets)) {
      const wb = m.blocks.weather; if (wb?.state !== 'ok' || !wb.data) continue;
      for (const r of wb.data.regions || []) regionInfo[r.region] ||= r;
      for (const a of wb.data.alerts || []) {
        const k = a.region + '|' + a.rule; if (seen.has(k)) continue; seen.add(k);
        alerts.push({ ...a, iso: isoForRegion(a.region, m.iso) });
      }
      for (const r of wb.data.rivers || []) if (!rivers.some(x => x.gauge === r.gauge)) rivers.push({ ...r, iso: /Paran/.test(r.river || r.gauge) ? 'AR' : m.iso });
      if (wb.data.storms) storms.push(wb.data.storms);
    }
    const offSeason = a => /out of season/i.test(regionInfo[a.region]?.season_note || '');
    const ruleRank = { heavy_rain: 0, dry_spell: 1 };
    alerts.sort((a, b) => (offSeason(a) - offSeason(b)) || ((ruleRank[a.rule] ?? 5) - (ruleRank[b.rule] ?? 5)) || a.region.localeCompare(b.region));
    const alertLine = a => {
      const r = regionInfo[a.region];
      const rain = r && ok(r.precip_7d_mm) ? `<span class="num">${f1(r.precip_7d_mm)}</span><span class="unit">mm, 7 days</span>` : '<span class="num">n/a</span>';
      return line(room(a.iso),
        `<span class="mod-overnight-what"><b>${esc(a.region)}</b> ${tidy(a.text)}</span><span class="mod-overnight-val">${rain}</span>`,
        `${chip('weather rule')} ${chip(a.basis)} ${dShort(a.as_of)}${r?.season_note ? ` · ${tidy(r.season_note)}` : ''}`);
    };
    const riverLine = r => {
      if (r.state !== 'ok' || !ok(r.stage)) return line(room(r.iso), `<span class="mod-overnight-what"><b>${esc(r.gauge)}</b></span>`, `<span class="reason">n/a: ${tidy(r.reason || 'no reading')}</span>`);
      const flag = r.low_water_breach ? chip('below low-water mark', 'chip--bad') : r.low_water_outlook_breach ? chip('forecast below low water', 'chip--warn') : '';
      return line(room(r.iso),
        `<span class="mod-overnight-what"><b>${esc(r.gauge)}</b> ${flag}</span><span class="mod-overnight-val"><span class="num">${fx(r.stage)}</span><span class="unit">${esc(r.unit)}</span></span>`,
        `${chip('gauge reading')} ${dShort(r.as_of)} ${age(r.age_days)}${ok(r.change_7d) ? ` · ${r.change_7d > 0 ? '+' : r.change_7d < 0 ? '−' : ''}${fx(Math.abs(r.change_7d))} ${esc(r.unit)} in 7 days` : ''}${ok(r.low_water) ? ` · low-water mark ${fx(r.low_water)} ${esc(r.unit)}` : ''}${ok(r.forecast_stage) ? ` · forecast ${fx(r.forecast_stage)} ${esc(r.unit)} by ${dShort(r.forecast_date)}` : ''}`);
    };
    // Rivers that breach (now or forecast) lead; otherwise the gauge closest to its own low-water mark.
    const riverRank = r => r.low_water_breach ? -2 : r.low_water_outlook_breach ? -1 : ok(r.low_water) && ok(r.stage) ? r.stage - r.low_water : 1e9;
    rivers.sort((a, b) => riverRank(a) - riverRank(b));
    const flagged = storms.flatMap(s => [...(s.flagged || []), ...(s.watches || [])]);
    const stormFail = storms.flatMap(s => s.failures || []);
    const clearPorts = [...new Set(storms.flatMap(s => (s.ports || []).filter(p => p.state === 'clear').map(p => p.short)))];
    const notCovered = [...new Set(storms.flatMap(s => (s.not_covered || []).map(p => p.short)))];
    // One storm check time on the page: the cyclone layer's own retrieval (data/cyclones.json, the
    // same record the cyclone line shows), not the earlier check the edition's weather block carried.
    let checked = storms.find(s => s.checked_label)?.checked_label;
    try {
      const CY = await MW.json('cyclones');
      const t = (CY.sources || []).filter(s => s.layer_status === 'success' && s.checked_at).map(s => s.checked_at).sort()[0];
      if (t) { const d = new Date(t), p = n => String(n).padStart(2, '0'); checked = `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())} UTC ${d.getUTCDate()} ${d.toLocaleString('en-GB', { month: 'short', timeZone: 'UTC' })}`; }
    } catch (e) { /* keep the edition's own check time */ }
    const stormLine = () => {
      if (!storms.length) return line(go('flow'), `<span class="mod-overnight-what"><b>Tropical storms</b></span>`, `<span class="reason">n/a: no storm block in this edition</span>`);
      const n = flagged.length;
      return line(go('flow'),
        `<span class="mod-overnight-what"><b>Tropical storms</b> ${n ? chip(`${n} flagged`, 'chip--warn') : ''}</span><span class="mod-overnight-val"><span class="num">${n}</span><span class="unit">within 120 h</span></span>`,
        `${chip('agency forecast')} checked ${esc(checked || 'n/a')} · ${clearPorts.length} ports clear${notCovered.length ? ` · ${esc(notCovered.join(', '))} not covered (no publishable South Atlantic source)` : ''}${stormFail.length ? `<span class="reason">${stormFail.length} source failure(s) on this check</span>` : ''}`);
    };

    // ── 4. data health ───────────────────────────────────────────────────
    const H = O.health || [];
    const VERDICT = { failed: ['failed on this run', 'chip--bad'], stale: ['stale', 'chip--warn'], incomplete: ['incomplete keys', 'chip--warn'], never: ['never fetched', 'chip--bad'], past_budget: ['past its age budget', 'chip--warn'], no_publication: ['no publication', ''] };
    // One line: what failed or aged out, each with its last good date; the rest of the record is at Arrival.
    const hard = H.filter(h => h.verdict !== 'no_publication'), soft = H.filter(h => h.verdict === 'no_publication');
    const worst = hard.length ? VERDICT[hard[0].verdict] : null;
    // A layer never fetched has no age: it is said as "never", not counted as 0 days.
    const oldestVal = () => {
      if (!hard.length) return '';
      const aged = hard.map(h => h.fetch_age_days).filter(ok);
      if (aged.length) return `<span class="num">${Math.max(...aged)}</span><span class="unit">days, oldest last good${aged.length < hard.length ? `; ${hard.length - aged.length} never` : ''}</span>`;
      return `<span class="num">never</span><span class="unit">fetched</span>`;
    };
    const healthLine = () => line(go('arrival'),
      `<span class="mod-overnight-what"><b>${hard.length ? `${hard.length} of ${D.freshness.length} layers` : 'Every layer answered'}</b> ${worst ? chip(hard.every(h => h.verdict === hard[0].verdict) ? worst[0] : 'need attention', worst[1]) : chip('all answered', 'chip--ok')}</span><span class="mod-overnight-val">${oldestVal()}</span>`,
      `${chip('layer record')} ${hard.map(h => `${esc(MW.h?.layerName ? MW.h.layerName(h.layer) : h.layer)}, last good ${h.last_success ? dShort(h.last_success) : 'never'}${h.verdict !== hard[0].verdict ? ` (${VERDICT[h.verdict][0]})` : ''}`).join(' · ')}${soft.length ? `${hard.length ? ' · ' : ''}${soft.map(h => esc(MW.h?.layerName ? MW.h.layerName(h.layer) : h.layer)).join(', ')}: no publication, which is not a failure` : ''}${hard.length ? '<span class="reason">A failed layer keeps its last good data on the page, labelled with its date.</span>' : ''}`);

    // ── 5. flows news ────────────────────────────────────────────────────
    const flowLine = f => {
      const china = f.id === 'export_sales' && ok(f.china_mt) ? ` · China ${MW.h.f0(f.china_mt / 1000)} kt` : '';
      return line(go(f.id === 'export_sales' ? 'china' : 'flow'),
        `<span class="mod-overnight-what"><b>${esc(f.label)}</b> ${f.new ? chip('new week', 'chip--ok') : ''}</span><span class="mod-overnight-val"><span class="num">${ok(f.mt) ? MW.h.f0(f.mt / 1000) : 'n/a'}</span><span class="unit">kt${f.id === 'export_sales' ? ' net sales' : ''}</span></span>`,
        `${chip('USDA weekly')} week to ${dShort(f.week_ending)}${china}${f.new ? ` · new since the ${dShort(prior)} edition (was week to ${dShort(f.prior_week_ending)})` : f.withheld ? `<span class="reason">n/a: ${tidy(f.withheld)}</span>` : ` · same week as the ${dShort(prior)} edition`}`);
    };
    const flows = O.flows || [];
    const newFlows = flows.filter(f => f.new);

    // ── headline: one idea, then detail ──────────────────────────────────
    const top = moved[0];
    const up = moved.filter(r => r.chg_pct > 0).length, down = moved.filter(r => r.chg_pct < 0).length;
    const cbotAsOf = legs.find(r => r.slug === 'cbot')?.as_of;
    const sess = O.board_session?.same_as_prior === true
      ? `No new CBOT session since the ${dShort(prior)} edition: the board last printed on ${dShort(cbotAsOf)}. Below, each venue's latest print against its own prior print.`
      : O.board_session?.same_as_prior === false
        ? `The ${dShort(cbotAsOf)} CBOT session is new since the ${dShort(prior)} edition. Below, each venue's latest print against its own prior print.`
        : `Each venue's latest print against its own prior print.`;
    const lead = top ? `
      <button type="button" class="mod-overnight-lead" ${room(top.iso)}>
        <span class="mod-overnight-k">Largest price move</span>
        <span class="big ${top.chg_pct > 0 ? 'up' : 'down'}">${top.chg_pct > 0 ? '+' : '−'}${f1(Math.abs(top.chg_pct))}<span class="unit">% in USD/MT</span></span>
        <span class="mod-overnight-lead-what"><b>${esc(top.market)}</b> ${esc(top.key)} · ${delta(top.usd_chg, 'USD/MT')} to ${f1(top.usd_mt)} USD/MT</span>
        <span class="fine">${chip(top.kind_label)} ${pair(top.as_of, top.prior_as_of)}</span>
      </button>` : `<p class="reason">n/a: no venue has two prints to compare.</p>`;
    const tally = `<span class="num">${up}</span> of <span class="num">${moved.length}</span> legs higher in USD/MT, <span class="num">${down}</span> lower${moved.length - up - down ? `, <span class="num">${moved.length - up - down}</span> unchanged` : ''}.`;

    const TOP = 5;
    const restPrices = legs.slice(TOP);
    const physicalTop = [rivers.length ? riverLine(rivers[0]) : '', stormLine(), ...alerts.slice(0, 2).map(alertLine)].filter(Boolean);
    const physicalRest = [...rivers.slice(1).map(riverLine), ...alerts.slice(2).map(alertLine)];

    el.innerHTML = `
      <p class="mod-overnight-sess">${sess}</p>
      ${lead}
      <p class="fine mod-overnight-tally">${tally} Each chip says what kind of price it is; none is a settlement.</p>

      <h3>Next largest moves ${chip('latest print vs prior')}</h3>
      <ol class="mod-overnight-list" start="2">${legs.slice(1, TOP).map(priceLine).join('')}</ol>
      <details class="mod-overnight-more"><summary>Show the other ${restPrices.length} price legs${mt ? ', MATIF rapeseed' : ''}, ${(O.crush || []).length} crush margins and ${fxRows.length} currencies</summary>
        <ol class="mod-overnight-list" start="${TOP + 1}">${restPrices.map(priceLine).join('')}</ol>
        ${mt ? `<h4>Rapeseed, Euronext</h4><ul class="mod-overnight-list">${matifLine()}</ul>` : ''}
        <h4>Board crush</h4><ul class="mod-overnight-list">${(O.crush || []).map(crushLine).join('') || '<li class="reason">n/a: no crush margin in this edition</li>'}</ul>
        <h4>Currencies, latest vs prior ${chip('home currency per USD')}</h4><ul class="mod-overnight-list">${fxRows.map(fxLine).join('')}</ul>
        <p class="fine">A rise means more home currency per dollar: the home currency weakened. FX snapshot: Yahoo rate, not the official fix; can differ from the close by 1–2%.${refPairs ? ` Official fixes: ${refPairs}.` : ''} Each row's chip names its rate.${fxWithheld.length === 1 ? ` Snapshot pairs: ${tidy(fxWithheld[0])}.` : ''}</p>
      </details>

      <h3>Signals that fired ${chip('technical, not advice')}</h3>
      ${soySig.length ? `<ul class="mod-overnight-list">${soySig.map(sigLine).join('')}</ul>` : '<p class="fine">No technical signal on the soy complex or its competing crops.</p>'}
      <p class="fine">Read on the daily price series by the repo's signal rules${sig.suppressed_near_roll ? `; ${sig.suppressed_near_roll} withheld near an estimated contract roll (${esc(sig.suppressed_commodities.join(', '))})` : '; none withheld near a contract roll'}.${otherSig.length ? ` ${otherSig.length} more on contracts outside the soy complex (${esc([...new Set(otherSig.map(s => s.commodity))].join(', '))}) are left out.` : ''}</p>

      <h3>Physical ${chip('rivers, storms, weather rules')}</h3>
      <ul class="mod-overnight-list">${physicalTop.join('')}</ul>
      ${physicalRest.length ? `<details class="mod-overnight-more"><summary>${[alerts.length > 2 ? `${alerts.length - 2} more weather alerts` : '', rivers.length > 1 ? `${rivers.length - 1} more river gauges` : ''].filter(Boolean).join(' and ')}</summary><ul class="mod-overnight-list">${physicalRest.join('')}</ul></details>` : ''}

      <h3>Data health ${chip(`run of ${dShort(D.freshness.map(r => r.last_attempt).sort().at(-1))}`)}</h3>
      <ul class="mod-overnight-list">${healthLine()}</ul>

      <h3>Flows ${chip(newFlows.length ? `${newFlows.length} new week${newFlows.length > 1 ? 's' : ''}` : 'no new week', newFlows.length ? 'chip--ok' : '')}</h3>
      ${flows.length ? `<ul class="mod-overnight-list">${flows.map(flowLine).join('')}</ul>` : '<p class="reason">n/a: no USDA weekly flows in this edition.</p>'}
      <p class="fine">Compared with the archived ${dShort(prior)} edition.</p>`;

    el.addEventListener('click', e => {
      const b = e.target.closest('[data-ongo]'); if (!b) return;
      if (MW.go) MW.go(b.dataset.ongo); else document.querySelector(`#route a[data-go="${b.dataset.ongo}"]`)?.click();
    });

    // Camera: the pull-back in app.js rows 2 and 3 is the default. When a move ranks, row 3 turns
    // gently toward the country of the largest move (its centroid, for framing only): at most 75 deg
    // of longitude and 35 deg of latitude, so a far venue is turned toward, never spun to.
    el.dataset.cam = 'pullback';
    const c = top && MW.country(top.iso);
    if (c && ok(c.lat) && ok(c.lon) && typeof MW.setCamRow === 'function') {
      const FROM = [0.07, 15, -30, 2.05, 0.13, 0]; // core row 2, the pull-back start
      const d = ((c.lon - FROM[2] + 540) % 360) - 180;
      const lng = ((FROM[2] + Math.max(-75, Math.min(75, d)) + 540) % 360) - 180;
      const lat = FROM[1] + (Math.max(-35, Math.min(35, c.lat)) - FROM[1]) * 0.8;
      try { MW.setCamRow(3, [0.125, +lat.toFixed(2), +lng.toFixed(2), 2.35, 0.13, 0]); el.dataset.cam = `turn:${top.iso}`; }
      catch (err) { console.warn('overnight camera kept the pull-back:', err.message); }
    }
    el.querySelectorAll('details').forEach(d => d.addEventListener('toggle', () => MW.remeasure()));
    MW.remeasure();
  },
});
