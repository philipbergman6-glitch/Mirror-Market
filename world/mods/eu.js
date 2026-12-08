/* Mirror World mod: eu. Owned by the "eu" tab. Contract: mods/README.md.
   Europe in the Ring: EUR/USD (ECB), EU weekly meal and oil (EC agri-food), EU imports by origin
   (EC TAXUD surveillance) and the EUDR application date. Data: data/eu.json, written by
   mods/export_eu.py. Nothing here converts a unit: USD/MT figures arrive converted by the repo's
   Source.to_usd_mt at the ECB rate align_fx picked for the row's own week; tonnes arrive as Mt
   (pipeline.units.kg_to_million_metric_tons) and revisions as tonnes for the core kt formatter. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'eu',
  async init(MW) {
    const slot = document.getElementById('slot-eu');
    const { esc, tidy, dShort, dLong, f0, f1, fx, ok, usd, kt, chip, age } = MW.h;
    const NA = why => `<span class="reason">n/a: ${tidy(why)}</span>`;
    const gap = why => `<span class="withheld"><b>n/a</b> <span class="fine">(${tidy(why)})</span></span>`;
    const eur = v => `<span class="num">${fx(v, 2)}</span><span class="unit">EUR/t</span>`;
    const mt = v => `<span class="num">${fx(v, 2)}</span><span class="unit">Mt</span>`;
    const pct = (v, why) => (ok(v) ? `<span class="num">${f1(v)}%</span>` : gap(why));
    const pp = (v, why) => (ok(v) ? `${v > 0 ? '+' : ''}${f1(v)}%` : gap(why));
    const host = (tag, cls) => { const el = document.createElement(tag); el.className = cls; return el; };
    const isEuRoom = iso => !!iso && MW.marketFor(iso) === 'europe';

    // The room listener is registered before the data arrives, so a deep link (#country=NL), which
    // opens the room while mods are still loading, still gets its section once the data is in.
    const data = MW.json('eu');
    MW.on('room', iso => { if (isEuRoom(iso)) data.then(P => { if (MW.room === iso) addRoom(P, iso); }, () => {}); });

    let P;
    try { P = await data; } catch (e) {
      if (slot) { const d = host('div', 'mod-eu-eu'); d.innerHTML = NA(`the Europe edition did not load (${e.message})`); slot.append(d); MW.remeasure(); }
      return;
    }
    const V = views(P);
    if (slot) {
      const card = host('div', 'mod-eu-eu');
      card.innerHTML = V.card();
      slot.append(card);
      card.querySelector('details').addEventListener('toggle', () => MW.remeasure());
      MW.remeasure();
    }
    if (isEuRoom(MW.room)) addRoom(P, MW.room);

    function addRoom(P_, iso) {
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-eu-room')) return;
      const sec = host('section', 'mod-eu-room');
      sec.innerHTML = views(P_).room(iso);
      body.append(sec);
    }

    function views(D) {
      const fxB = D.fx, pr = D.prices, im = D.imports, ud = D.eudr;
      const series = id => (pr.state === 'ok' ? pr.series.find(s => s.id === id) : null);
      const imp = id => (im.state === 'ok' ? im.series.find(s => s.id === id) : null);
      const beans = imp('beans'), meal = imp('meal'), soyMeal = series('soy_meal_nl'), soyOil = series('soy_oil_de');

      const usdOf = s => (s.usd.state === 'ok'
        ? `${usd(s.usd.usd_mt)} <span class="fine">at ECB ${fx(s.usd.usd_per_eur, 4)} of ${dShort(s.usd.fx_observed_on)}</span>`
        : gap(s.usd.reason));
      const fxLine = () => (fxB.state === 'ok'
        ? `<span class="num">${fx(fxB.usd_per_eur, 4)}</span><span class="unit">USD per EUR</span> <span class="fine">${dShort(fxB.as_of)}</span> ${chip(fxB.kind)} ${age(fxB.age_days, 4)}`
        : NA(fxB.reason));
      const shareTxt = (s, c) => { const x = s.shares[c]; return `${pct(x.now, 'no tonnage recorded this season')} <span class="fine">(${ok(x.ly) ? f1(x.ly) + '%' : `n/a: ${tidy((s.why || {}).share_ly || 'no tonnage recorded last season')}`} last season)</span>`; };
      // A carried series is the last successful pull, kept with its own retrieval time after a gateway failure.
      const carriedChip = s => (s.carried ? ` ${chip(`pulled ${dShort(s.retrieved_at)}`, 'chip--warn')}` : '');
      const carriedNote = s => (s.carried ? `<span class="reason">Last successful pull ${dShort(s.retrieved_at)} ${String(s.retrieved_at).slice(11, 16)} UTC. The re-pull at ${dShort(s.checked_at)} ${String(s.checked_at).slice(11, 16)} UTC failed: ${tidy(s.carried_reason)}</span>` : '');
      const daysTo = d => Math.round((Date.parse(d) - Date.parse(new Date().toISOString().slice(0, 10))) / 864e5);

      // The one idea: how much Europe is buying, and from whom.
      function lede() {
        if (!beans || beans.state !== 'ok') return `<p class="mod-eu-lede">EU soybean imports: ${NA(beans ? beans.reason : im.reason)}</p>`;
        const us = beans.shares.US;
        return `<p class="mod-eu-lede">EU soybean imports are <b class="num">${mt(beans.mt)}</b> this season to ${dShort(beans.week_end)}, <b>${pp(beans.yoy_pct, (beans.why || {}).yoy_pct)}</b> on last season. The US share is <b>${pct(us.now, 'no tonnage recorded this season')}</b>, from ${ok(us.ly) ? f1(us.ly) + '%' : gap((beans.why || {}).share_ly || 'no tonnage recorded last season')} a year ago. ${chip(im.kind)} ${age(beans.age_days, 10)}${carriedChip(beans)}</p>`;
      }
      function eudrLine() {
        if (ud.state !== 'ok') return NA(ud.reason);
        const n = daysTo(ud.large_operators_from);
        return `soy must be deforestation-free for large operators from <b>${dLong(ud.large_operators_from)}</b> <span class="fine">${n > 0 ? `(in ${f0(n)} days)` : '(now applies)'}, ${esc(ud.regulation)}</span> ${chip(ud.kind)}`;
      }
      function cardLines() {
        // USD/MT beside EUR/t: the exporter's Source.to_usd_mt at the ECB rate aligned to the row's own week.
        const legUsd = s => (s.usd && s.usd.state === 'ok' ? ` <span class="fine">(</span>${usd(s.usd.usd_mt)}<span class="fine">)</span>` : ` <span class="fine">(USD/MT n/a: ${tidy(s.usd ? s.usd.reason : 'not converted')})</span>`);
        const leg = (s, name) => (s && s.state === 'ok' ? `${eur(s.eur_t)}${legUsd(s)} <span class="fine">${name}</span>` : `<span class="fine">${name}</span> <b>n/a</b>`);
        const week = [soyMeal, soyOil].find(s => s && s.state === 'ok');
        const missing = [soyMeal, soyOil].filter(s => !s || s.state !== 'ok').map(s => (s ? s.reason : pr.reason));
        const mealOil = `<dt>Meal, oil</dt><dd>${leg(soyMeal, 'soymeal NL')} · ${leg(soyOil, 'soy oil FOB Hamburg')}${week ? `<span class="fine">, week to ${dShort(week.week_end)}${week.usd && week.usd.state === 'ok' ? `, USD at ECB ${fx(week.usd.usd_per_eur, 4)} of ${dShort(week.usd.fx_observed_on)}` : ''}</span> ${chip(pr.kind)} ${age(week.age_days, 10)}` : ''}${missing.map(NA).join('')}</dd>`;
        return `<dl class="facts mod-eu-facts">${mealOil}<dt>EUR/USD</dt><dd>${fxLine()}</dd><dt>EUDR</dt><dd>${eudrLine()}</dd></dl>`;
      }
      function importsBlock(s, label) {
        if (!s) return '';
        if (s.state !== 'ok') return `<h4>${esc(label)}</h4>${NA(`${s.reason}${s.checked_at ? ` (checked ${dShort(s.checked_at)} ${String(s.checked_at).slice(11, 16)} UTC)` : ''}`)}`;
        const top = s.origins.slice(0, 4), max = top.length && top[0].mt > 0 ? top[0].mt : 1;
        const r = s.revision && ok(s.revision.delta_t) ? s.revision : null, why = s.why || {};
        const rev = r && r.delta_t !== 0
          ? `<p class="fine">Revised ${r.delta_t > 0 ? 'up' : 'down'} ${kt(Math.abs(r.delta_t))} through ${dShort(r.week_end)} since the pull of ${dShort(r.pulled_at)}.</p>`
          : r ? `<p class="fine">No revision through ${dShort(r.week_end)} since the pull of ${dShort(r.pulled_at)}.</p>` : '';
        return `<h4>${esc(label)} ${chip(im.kind)} <span class="chip">MY ${esc(s.marketing_year)}, to ${dShort(s.week_end)}</span> ${age(s.age_days, 10)}${carriedChip(s)}</h4>${carriedNote(s)}
          <p>${mt(s.mt)} <span class="fine">against ${fx(s.ly.mt, 2)} Mt to ${dShort(s.ly.week_end)} last season, ${pp(s.yoy_pct, why.yoy_pct)}</span></p>
          <ul class="bars mod-eu-bars">${top.map(o => `<li><span>${esc(o.code === 'US' ? 'United States' : o.name)}</span><span class="bar"><i class="${o.code === 'US' ? '' : 'bean'}" style="width:${(100 * o.mt / max).toFixed(1)}%"></i></span><span class="v">${ok(o.share_pct) ? f1(o.share_pct) + '%' : 'n/a'}</span></li>`).join('')}</ul>
          <p class="fine">Share of season-to-date tonnes. US ${shareTxt(s, 'US')} · Brazil ${shareTxt(s, 'BR')}${s.id === 'meal' ? ` · Argentina ${shareTxt(s, 'AR')}` : ''}</p>${rev}`;
      }
      function pricesList() {
        if (pr.state !== 'ok') return NA(pr.reason);
        const chg = s => (ok(s.chg_eur_t) ? `<span class="num ${s.chg_eur_t > 0 ? 'up' : s.chg_eur_t < 0 ? 'down' : ''}">${s.chg_eur_t > 0 ? '+' : ''}${fx(s.chg_eur_t, 2)}</span> <span class="fine">on the week to ${dShort(s.prev.week_end)}</span>` : '<span class="fine">n/a on the week: no prior week published</span>');
        const rows = pr.series.map(s => s.state !== 'ok'
          ? `<li><span class="mod-eu-k">${esc(s.label)}</span>${NA(s.reason)}</li>`
          : `<li><span class="mod-eu-k">${esc(s.label)} <span class="fine">${esc(s.product_type && s.product_type !== 'N.A.' ? s.product_type : 'spec not stated')}, week to ${dShort(s.week_end)}</span> ${age(s.age_days, 10)}</span>
              <span class="mod-eu-v">${eur(s.eur_t)} · ${chg(s)}</span>
              <span class="mod-eu-v">${usdOf(s)}</span></li>`).join('');
        return `<p class="mod-eu-chip">${chip(pr.kind)}</p><ul class="mod-eu-prices">${rows}</ul>
          <p class="fine">Member-state prices reported to the European Commission, in each state's own currency (EUR for NL and DE). The NL market is "Not Defined" at the source; reading it as Rotterdam is an inference. USD/MT uses the ECB rate on or just before the week's last day.</p>`;
      }
      function eudrBlock() {
        if (ud.state !== 'ok') return NA(ud.reason);
        return `<p>From <b>${dLong(ud.large_operators_from)}</b>, large and medium-sized companies${ud.also_from_then ? `, and ${esc(ud.also_from_then)},` : ''} placing soy on the EU market must show by due diligence that it is deforestation-free (not from land ${esc(ud.cutoff)})${ud.legal_quote ? ` and ${esc(ud.legal_quote.toLowerCase())}` : ''}. ${chip(ud.kind)}</p>
          <p class="fine">${esc(ud.regulation)}, as amended by ${esc(ud.amended_by)}, Art. 38: "${esc(ud.article_quote)}". Scope, per the Commission: "${esc(ud.scope_quote)}" ${ud.also_from_then ? 'Other micro' : 'Micro'} and small enterprises: ${dLong(ud.sme_from)}.</p>`;
      }
      const src = s => (s ? `<li>${esc(s.publisher)}: <span class="mod-eu-url">${esc(s.url)}</span>, retrieved ${dShort(s.retrieved_at)} ${esc(String(s.retrieved_at).slice(11, 16))} UTC</li>` : '');
      const sources = () => `<ul class="fine mod-eu-src">${[fxB.source, pr.source, im.source, ud.source].filter(Boolean).map(src).join('')}</ul>`;
      const note = () => (im.state === 'ok' ? `<p class="fine">${tidy(im.note)}</p>` : '');

      return {
        // Ring card: one idea and three lines; the rest behind a disclosure.
        card: () => `<h3>Europe this week</h3>${lede()}${cardLines()}
          <details class="mod-eu-more"><summary>Imports by origin, meal and oil, EUDR</summary>
            ${importsBlock(beans, 'Soybean imports')}${importsBlock(meal, 'Soymeal imports')}
            <h4>Meal and oil</h4>${pricesList()}
            <h4>EUDR</h4>${eudrBlock()}
            ${note()}<h4>Sources</h4>${sources()}
          </details>`,
        room: iso => {
          const fxRecent = fxB.state === 'ok' ? fxB.recent.slice(-5) : [];
          return `<h3>Europe: the soy buyer's view</h3>
            <p class="fine">EU-wide figures, not ${esc(MW.country(iso)?.name || iso)} alone.</p>
            ${lede()}
            <h4>EUR/USD</h4><p>${fxLine()}</p>
            ${fxRecent.length ? `<p class="fine">${fxRecent.map(r => `${dShort(r.d)} ${fx(r.v, 4)}`).join(' · ')}</p>` : ''}
            <h4>Meal and oil</h4>${pricesList()}
            ${importsBlock(beans, 'Soybean imports')}${importsBlock(meal, 'Soymeal imports')}
            <h4>EUDR</h4>${eudrBlock()}
            <details class="mod-eu-more"><summary>Sources and method</summary>${note()}${sources()}</details>`;
        },
      };
    }
  },
});
