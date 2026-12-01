/* Mirror World mod: argentina. Owned by the "argentina" tab. Contract: mods/README.md.
   Origins/Argentina depth: farmer selling (MAGyP Compras), export registrations (MAGyP DJVE),
   export duty (Decreto 423/2026), crush (MAGyP molienda) and crop estimates (BCR).
   Data: data/argentina.json, written by mods/export_argentina.py. Nothing here converts a unit:
   tonnes and thousand tonnes are only rescaled to kt / Mt for display, and duty stays % of FOB. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'argentina',
  async init(MW) {
    const slot = document.getElementById('slot-ar');
    if (!slot) return;
    const { esc, tidy, dShort, dLong, monthName, f0, f1, fx, ok, chip, age } = MW.h;
    const host = document.createElement('div');
    host.className = 'mod-argentina-ar';
    slot.append(host);

    let P;
    try { P = await MW.json('argentina'); } catch (e) {
      host.innerHTML = `<p class="reason">n/a: the Argentina edition did not load (${esc(e.message)}).</p>`;
      MW.remeasure(); return;
    }
    const K = P.kinds || {};
    const isOk = b => b && b.state === 'ok';
    const NA = why => `<span class="reason">n/a: ${tidy(why || 'no reason recorded')}</span>`;
    const gap = why => `<span class="withheld"><b>n/a</b>${why ? ` <span class="fine">(${tidy(why)})</span>` : ''}</span>`;
    // Tonnes (t) shown as kt or Mt; the Compras page publishes thousand t, shown as Mt. Display rescaling only.
    // Under 1,000 t a kt figure would round to a false zero, so it stays in tonnes.
    const ktT = (t, why) => !ok(t) ? gap(why) : Math.abs(t) < 1e3 ? `<span class="num">${f0(t)}</span><span class="unit">t</span>` : `<span class="num">${f0(t / 1e3)}</span><span class="unit">kt</span>`;
    const mtT = (t, why, dp = 2) => ok(t) ? `<span class="num">${fx(t / 1e6, dp)}</span><span class="unit">Mt</span>` : gap(why);
    const mtK = (k, why, dp = 1) => ok(k) ? `<span class="num">${fx(k / 1e3, dp)}</span><span class="unit">Mt</span>` : gap(why);
    const pct = (v, why, dp = 2) => ok(v) ? `<span class="num">${fx(v, dp)}</span><span class="unit">%</span>` : gap(why);
    // Duty rates as the decree prints them (24,00 / 22,50 / 23,75), without the padding zeros.
    const rateTxt = v => `${(+v).toLocaleString('en-US', { maximumFractionDigits: 2 })}%`;
    const rate = v => ok(v) ? `<span class="num">${rateTxt(v).slice(0, -1)}</span><span class="unit">%</span>` : gap();
    const chg = (a, b) => (ok(a) && ok(b) && b > 0 ? 100 * (a / b - 1) : null);
    const yoy = (a, b, what = 'y/y') => { const c = chg(a, b); return ok(c) ? `<span class="num ${c > 0 ? 'up' : c < 0 ? 'down' : ''}">${c > 0 ? '+' : ''}${f1(c)}%</span> <span class="fine">${what}</span>` : ''; };
    // Ages count to the masthead's edition date (core MW.edition when present, else world.json generated_at).
    const ED = String(MW.edition?.date || (typeof MW.edition === 'string' ? MW.edition : '') || MW.D.generated_at || '').slice(0, 10);
    const daysTo = iso => Math.round((Date.parse(ED) - Date.parse(iso)) / 864e5);
    // Planting moves several points a week in season, so a progress figure older than this is withheld.
    const PLANT_BUDGET_DAYS = 7;
    // DJVE registrations post every business day; a week without a new one is withheld (S2 budget).
    const DJVE_BUDGET_DAYS = 7;
    const daysOk = iso => Math.max(0, daysTo(iso));
    const planted = (v, why, iso, label) => {
      const d = daysOk(iso);
      if (ok(v) && d > PLANT_BUDGET_DAYS) return gap(`${label}, ${dShort(iso)}: ${d} days old, budget ${PLANT_BUDGET_DAYS} days`);
      return `${pct(v, why, 0)} <span class="fine">${label}, ${dShort(iso)}</span>`;
    };
    const monthEnd = ym => { const [y, m] = ym.split('-').map(Number); return new Date(Date.UTC(y, m, 0)).toISOString().slice(0, 10); };
    const range = (a, b) => (a.slice(0, 7) === b.slice(0, 7) ? `${+a.slice(8, 10)} to ${dShort(b)}` : `${dShort(a)} to ${dShort(b)}`);
    const fold = (sum, body, cls = '') => `<details class="mod-argentina-more ${cls}"><summary>${sum}</summary>${body}</details>`;
    const PROD = [['meal', 'Meal'], ['oil', 'Oil'], ['beans', 'Beans']];

    const C = P.compras, J = P.djve, X = P.dex, M = P.crush, Est = P.estimates || {};

    // ── the one idea: how much of the crop has been sold, against a year ago ──
    let lede;
    if (isOk(C)) {
      const t = C.sectors.total[C.current], a = t.now.bought, b = t.year_ago?.bought;
      const w = ok(a) && ok(b) && b > 0 ? Math.min(100, 100 * a / Math.max(a, b)) : null;
      const wb = ok(a) && ok(b) && b > 0 ? Math.min(100, 100 * b / Math.max(a, b)) : null;
      lede = `<h3 class="mod-argentina-h">Farmer selling ${chip(K.compras)} ${chip('to ' + dShort(C.cut))} ${age(C.age_days, 14)}</h3>
        <p class="mod-argentina-lede">Exporters and crushers have bought <b class="num">${ok(a) ? fx(a / 1e3, 1) : 'n/a'} Mt</b> of the ${esc(C.current)} soybean crop${ok(b) ? `, against <b class="num">${fx(b / 1e3, 1)} Mt</b> by the same date a year ago` : ''}.</p>
        ${ok(w) ? `<div class="mod-argentina-pair" role="img" aria-label="${esc(`${C.current} purchases ${fx(a / 1e3, 1)} Mt; a year ago ${fx(b / 1e3, 1)} Mt`)}">
          <div><span class="k">${esc(C.current)}</span><span class="bar"><i style="width:${w.toFixed(1)}%"></i></span><span class="v">${mtK(a)}</span></div>
          <div class="is-ya"><span class="k">a year ago</span><span class="bar"><i style="width:${wb.toFixed(1)}%"></i></span><span class="v">${mtK(b)}</span></div>
        </div>` : ''}
        ${fold('Priced, unpriced, who bought', sellingDetail(), 'is-first')}`;
    } else lede = `<h3 class="mod-argentina-h">Farmer selling</h3>${NA(C?.reason)}`;

    function sellingDetail() {
      const t = C.sectors.total[C.current], ex = C.sectors.exporters[C.current], ind = C.sectors.industry[C.current], nc = C.sectors.total[C.new_crop];
      const row = (lab, o, k) => `<dt>${lab}</dt><dd>${mtK(o.now[k])}${ok(o.year_ago?.[k]) ? ` <span class="fine">a year ago ${fx(o.year_ago[k] / 1e3, 1)} Mt</span>` : ''}</dd>`;
      return `<dl class="facts mod-argentina-facts">
        ${row('Bought with a price', t, 'priced')}
        ${row('Bought, price to fix', t, 'to_fix')}
        ${row('Still to fix', t, 'left_to_fix')}
        ${row('By crushers', ind, 'bought')}
        ${row('By exporters', ex, 'bought')}
        ${row('Last week', t, 'weekly')}
        ${nc ? row(`New crop ${esc(C.new_crop)}`, nc, 'bought') : ''}
      </dl>
      <p class="fine">MAGyP Compras y DJVE de Granos, Soja, cut ${dLong(C.cut)}. Published in thousand t; shown in Mt. "A year ago" is the same date in the prior campaign, as MAGyP prints it.${C.revised_cells?.length ? ` MAGyP marks ${C.revised_cells.length} cell(s) as revised.` : ''}</p>`;
    }

    // ── facts: duty, registrations, crush, crop ──
    const rows = [];
    if (isOk(X)) {
      const T = X.today, nb = T.beans.next, nm = T.meal.next;
      rows.push(`<dt>Export duty ${chip(K.dex)}</dt><dd>Beans ${rate(T.beans.pct)} · meal, crude oil ${rate(T.meal.pct)} <span class="fine">of FOB · ${esc(X.decree)}</span>
        ${fold('Schedule', `<p class="fine">${nb ? `From ${monthName(nb.from)} shipments: beans ${rateTxt(nb.pct)}` : 'No later step for beans'}${nm ? `, meal and crude oil ${rateTxt(nm.pct)}` : ''}. The rate follows the shipment start date on the DJVE, not the date it is registered. It steps down to beans ${rateTxt(lastPct('beans'))} from ${monthName(lastFrom('beans'))}, and meal and crude oil ${rateTxt(lastPct('meal_oil'))} from ${monthName(lastFrom('meal_oil'))}. Published ${dLong(X.published)}. ${dexStatus()}</p>`)}</dd>`);
    } else rows.push(`<dt>Export duty</dt><dd>${NA(X?.reason)}</dd>`);

    const djveAge = isOk(J) ? daysOk(J.last_registration) : null;
    if (isOk(J) && djveAge > DJVE_BUDGET_DAYS) {
      rows.push(`<dt>Sales registered ${chip(K.djve)}</dt><dd>${gap(`last registration ${dShort(J.last_registration)}: ${djveAge} days old, budget ${DJVE_BUDGET_DAYS} days`)}</dd>`);
    } else if (isOk(J)) {
      const W = J.week.products, CP = J.campaign;
      rows.push(`<dt>Sales registered ${chip(K.djve)}</dt><dd>${PROD.map(([k, l]) => `${l} ${ktT(W[k].t)}`).join(' · ')} <span class="fine">${range(J.week.from, J.week.to)}</span> ${age(daysOk(J.week.to), 4)}
        ${isOk(CP) ? `<br><span class="fine">Campaign ${esc(CP.current.replace(/\/20(\d\d)$/, '/$1'))} to date, against the same date a year ago:</span> ${PROD.map(([k, l]) => `${l} ${mtT(CP.products[k].t)} ${yoy(CP.products[k].t, CP.products[k].t_year_ago, '')}`).join(' · ')}` : ''}
        ${fold(`Last ${J.week.n_days} registration days, by shipment month`, weekByShip())}</dd>`);
    } else rows.push(`<dt>Sales registered</dt><dd>${NA(J?.reason)}</dd>`);

    if (isOk(M)) {
      rows.push(`<dt>Crush ${chip(K.crush)}</dt><dd>${mtT(M.latest.crush_t)} in ${monthName(M.month)} ${yoy(M.latest.crush_t, M.year_ago.crush_t)} ${age(daysTo(monthEnd(M.month)), 45)}
        ${fold('Meal, oil, year to date', `<dl class="facts mod-argentina-facts"><dt>Meal and pellets</dt><dd>${mtT(M.latest.meal_t)} ${yoy(M.latest.meal_t, M.year_ago.meal_t)}</dd><dt>Oil</dt><dd>${ktT(M.latest.oil_t)} ${yoy(M.latest.oil_t, M.year_ago.oil_t)}</dd><dt>Jan to ${monthName(M.month).split(' ')[0]}</dt><dd>${mtT(M.ytd.crush_t)} ${yoy(M.ytd.crush_t, M.ytd.crush_t_year_ago)}</dd></dl><p class="fine">MAGyP monthly oilseed crush, soybeans, tonnes. Provisional${M.revised ? `, corrected to ${dLong(M.revised)}` : ''}.</p>`)}</dd>`);
    } else rows.push(`<dt>Crush</dt><dd>${NA(M?.reason)}</dd>`);

    const MG = Est.magyp;
    if (isOk(MG)) {
      const d = daysOk(MG.report_date);
      rows.push(`<dt>Planting ${chip('official survey')}</dt><dd>${d > PLANT_BUDGET_DAYS ? gap(`MAGyP week to ${dShort(MG.report_date)}: ${d} days old, budget ${PLANT_BUDGET_DAYS} days`)
        : `${pct(MG.planted_pct, null, 0)} <span class="fine">of ${fx(MG.area_ha / 1e6, 1)} M ha · a year ago</span> ${pct(MG.year_ago.pct, null, 0)} <span class="fine">· MAGyP, week to ${dShort(MG.report_date)}</span>`}
        ${d > PLANT_BUDGET_DAYS ? '' : fold('Week by week', magypDetail())}</dd>`);
    } else rows.push(`<dt>Planting</dt><dd>${NA(MG?.reason || 'no MAGyP weekly report in this edition')}</dd>`);

    const N = Est.national;
    if (isOk(N)) {
      rows.push(`<dt>Crop ${chip(K.estimate)}</dt><dd>${ok(N.horizon_mt) ? `<span class="num">${fx(N.horizon_mt, 1)}</span><span class="unit">Mt</span> <span class="fine">BCR horizon ${esc(N.new.campaign.replace(/\/20(\d\d)$/, '/$1'))} · ${dShort(N.report_date)}</span>` : gap(N.why.horizon_mt)} ${age(daysTo(N.report_date), 35)}
        ${fold('BCR planting, area, last crop', cropDetail())}</dd>`);
    } else rows.push(`<dt>Crop</dt><dd>${NA(N?.reason || 'no BCR estimate')}</dd>`);

    function magypDetail() {
      const ser = MG.series.slice(-6);
      return `<ul class="bars mod-argentina-bars">${ser.map(x => `<li><span>${dShort(x.week)}</span><span class="bar"><i style="width:${Math.min(100, x.pct).toFixed(1)}%"></i></span><span class="v">${f0(x.pct)}%</span></li>`).join('')}</ul>
        <p class="fine">MAGyP Estimaciones Agrícolas, weekly report, TOTAL PAÍS row: % of the ${esc(MG.campaign)} area to sow (${f0(MG.area_ha)} ha). "A year ago" is MAGyP's ${esc(MG.year_ago.campaign)} row under the same week date (${f0(MG.year_ago.area_ha)} ha). Provisional figures.</p>`;
    }
    function lastPct(r) { const s = X.rows[r].schedule; return s[s.length - 1].pct; }
    // The start of the row's own final plateau: the first step of the trailing run at the last rate.
    function lastFrom(r) { const s = X.rows[r].schedule; let i = s.length - 1; while (i > 0 && s[i - 1].pct === s[i].pct) i--; return s[i].from; }
    function dexStatus() {
      const il = X.infoleg, bs = X.bora_scan;
      const a = isOk(il) ? (il.unamended ? `InfoLEG lists no amendment (checked ${dShort(il.source.retrieved_at)}).` : `InfoLEG reports amendments: check the current text.`) : `InfoLEG status ${tidy(il?.reason || 'not checked')}.`;
      const b = bs.complete ? (bs.hits.length ? `${bs.hits.length} export duty notice(s) in the Boletín Oficial since ${dShort(bs.days[bs.days.length - 1].date)}: check them.` : `No newer export duty notice in the Boletín Oficial over the last ${bs.days.length} business days.`) : `Boletín Oficial scan incomplete: ${tidy(bs.reason)}.`;
      return `${a} ${b}`;
    }
    function weekByShip() {
      const W = J.week.products, ships = [...new Set(PROD.flatMap(([k]) => W[k].by_ship.map(s => s.ship)))].sort();
      if (!ships.length) return `<p class="fine">No soy-complex registration in these days.</p>`;
      return `<div class="mod-argentina-tw"><table class="mod-argentina-t"><thead><tr><th>Shipment from</th>${PROD.map(([, l]) => `<th class="r">${l}</th>`).join('')}</tr></thead><tbody>${ships.map(s => `<tr><td>${monthName(s)}</td>${PROD.map(([k]) => { const v = W[k].by_ship.find(x => x.ship === s); return `<td class="r">${v ? ktT(v.t) : '<span class="fine">none</span>'}</td>`; }).join('')}</tr>`).join('')}</tbody></table></div>
        <p class="fine">Approved DJVE, kt, by the month the declared shipment window opens. ${PROD.map(([k, l]) => `${l}: ${W[k].n} declarations`).join(', ')}.</p>`;
    }
    function cropDetail() {
      const core = Est.core;
      return `<dl class="facts mod-argentina-facts">
        <dt>Planted, national</dt><dd>${planted(N.planted_pct, N.why.planted_pct, N.report_date, 'BCR')}</dd>
        <dt>Planted, core zone</dt><dd>${isOk(core) ? planted(core.first_soy_planted_pct, core.why.first_soy_planted_pct, core.week, 'first crop, BCR core zone') : gap(core?.reason)}</dd>
        <dt>Area intended</dt><dd>${ok(N.new.area_mha) ? `<span class="num">${fx(N.new.area_mha, 1)}</span><span class="unit">M ha</span>` : gap()} <span class="fine">${esc(N.new.campaign)}</span></dd>
        <dt>Last crop</dt><dd>${ok(N.old.prod_mt) ? `<span class="num">${fx(N.old.prod_mt, 1)}</span><span class="unit">Mt</span>` : gap()} <span class="fine">${esc(N.old.campaign)}</span></dd>
        <dt>Buenos Aires exchange</dt><dd>${gap(Est.bcba?.reason || 'not attempted in this edition')}</dd>
      </dl><p class="fine">The two planting figures cover different areas and dates and are not comparable.</p>`;
    }

    host.innerHTML = `<section class="mod-argentina-sec" aria-label="Argentina selling, sales, duty and crush">
      ${lede}
      <dl class="facts mod-argentina-list">${rows.join('')}</dl>
      <p class="fine mod-argentina-foot"><button type="button" class="mod-argentina-open" data-room="AR">Open the Argentina room</button> for the full tables and every source.</p>
    </section>`;
    MW.remeasure();
    host.addEventListener('toggle', () => MW.remeasure(), true);

    // ── the room: fuller tables ──
    function onRoom(iso) {
      if (iso !== 'AR') return;
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-argentina-room')) return;
      body.insertAdjacentHTML('beforeend', [roomSelling, roomDjve, roomDex, roomCrush, roomCrop, roomSources]
        .map(f => `<section class="mod-argentina-room">${f()}</section>`).join(''));
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room); // a room opened from the URL before this mod finished loading

    function roomSelling() {
      if (!isOk(C)) return `<h3>Farmer selling</h3>${NA(C?.reason)}`;
      const H = [C.current, C.new_crop, C.old_crop], cols = [['bought', 'Bought'], ['priced', 'Priced'], ['to_fix', 'To fix'], ['left_to_fix', 'Still to fix'], ['weekly', 'Week']];
      const lab = { total: 'All buyers', industry: 'Crushers', exporters: 'Exporters' };
      const body = ['total', 'industry', 'exporters'].flatMap(s => H.filter(h => C.sectors[s][h]).map(h => {
        const o = C.sectors[s][h];
        return `<tr${s === 'total' ? ' class="is-total"' : ''}><td>${lab[s]} <span class="fine">${esc(h)}</span></td>${cols.map(([k]) => `<td class="r">${ok(o.now[k]) ? `<span class="num">${f1(o.now[k])}</span>` : gap()}${ok(o.year_ago?.[k]) ? `<br><span class="fine">${f1(o.year_ago[k])}</span>` : ''}</td>`).join('')}</tr>`;
      })).join('');
      return `<h3>Farmer selling ${chip(K.compras)} ${chip('to ' + dShort(C.cut))} ${age(C.age_days, 14)}</h3>
        <div class="mod-argentina-tw"><table class="mod-argentina-t"><thead><tr><th>Soybeans, kt</th>${cols.map(([, l]) => `<th class="r">${l}</th>`).join('')}</tr></thead><tbody>${body}</tbody></table></div>
        <p class="fine">Thousand tonnes as MAGyP publishes them. Second line in each cell: the same date a year earlier. "To fix" was bought with the price left open; "still to fix" is the part not yet priced. Cut ${dLong(C.cut)}, weekly.</p>`;
    }
    function roomDjve() {
      if (!isOk(J)) return `<h3>Export sales registered</h3>${NA(J?.reason)}`;
      const st = J.stats, cur = st.campaigns[st.current], Y = J.ytd.products;
      const ships = [...new Set(PROD.flatMap(([k]) => cur[k].by_ship.map(b => b.ship)))].sort();
      const camp = `<div class="mod-argentina-tw"><table class="mod-argentina-t"><thead><tr><th>Shipment</th>${PROD.map(([, l]) => `<th class="r">${l}</th>`).join('')}</tr></thead><tbody>${ships.map(s => `<tr><td>${monthName(s)}</td>${PROD.map(([k]) => { const v = cur[k].by_ship.find(b => b.ship === s); return `<td class="r">${v ? ktT(v.t) : '<span class="fine">none</span>'}</td>`; }).join('')}</tr>`).join('')}<tr class="is-total"><td>Campaign ${esc(st.current)}</td>${PROD.map(([k]) => `<td class="r">${ktT(cur[k].total_t)}</td>`).join('')}</tr>${st.campaigns[st.previous] ? `<tr><td class="fine">Full ${esc(st.previous)} campaign</td>${PROD.map(([k]) => `<td class="r fine">${ktT(st.campaigns[st.previous][k]?.total_t)}</td>`).join('')}</tr>` : ''}</tbody></table></div>`;
      const firms = PROD.map(([k, l]) => { const f = J.week.products[k].firms; return `<dt>${l}</dt><dd>${f.length ? f.slice(0, 3).map(x => `${tidy(x.name)} ${ktT(x.t)}`).join(' · ') : '<span class="fine">none</span>'}${J.week.products[k].n_firms > 3 ? ` <span class="fine">and ${J.week.products[k].n_firms - 3} more</span>` : ''}</dd>`; }).join('');
      const bCamp = isOk(C) ? C.sectors.exporters[C.current] : null;
      const CP = J.campaign;
      const campTbl = isOk(CP) ? `<div class="mod-argentina-tw"><table class="mod-argentina-t"><thead><tr><th>Campaign to date</th><th class="r">${esc(CP.current)}<br><span class="fine">to ${dShort(CP.to)}</span></th><th class="r">${esc(CP.previous)}<br><span class="fine">to ${dShort(CP.year_ago_to)}</span></th><th class="r">Change</th></tr></thead><tbody>${PROD.map(([k, l]) => `<tr><td>${l}</td><td class="r">${mtT(CP.products[k].t)}</td><td class="r">${mtT(CP.products[k].t_year_ago)}</td><td class="r">${yoy(CP.products[k].t, CP.products[k].t_year_ago, '')}</td></tr>`).join('')}</tbody></table></div>
        <p class="fine">Shipments opening ${monthName(CP.window[0])} to ${monthName(CP.window[1])}, against ${monthName(CP.window_prev[0])} to ${monthName(CP.window_prev[1])} registered by the same date a year earlier. Summed from MAGyP's row-level DJVE files; against the campaign totals on MAGyP's statistics page the sums differ by ${PROD.map(([k, l]) => `${l.toLowerCase()} ${ktT(Math.abs(CP.products[k].check_gap_t))}`).join(', ')}.</p>` : `<p>${NA(CP?.reason || 'no campaign comparison in this edition')}</p>`;
      if (daysOk(J.last_registration) > DJVE_BUDGET_DAYS) return `<h3>Export sales registered ${chip(K.djve)}</h3>${gap(`last registration ${dShort(J.last_registration)}: ${daysOk(J.last_registration)} days old, budget ${DJVE_BUDGET_DAYS} days`)}`;
      return `<h3>Export sales registered ${chip(K.djve)} ${chip('to ' + dShort(st.stamp))}</h3>
        ${campTbl}
        <div class="mod-argentina-tw"><table class="mod-argentina-t"><thead><tr><th>Registered 1 Jan to ${dShort(J.ytd.to)}</th><th class="r">${esc(J.ytd.to.slice(0, 4))}</th><th class="r">${esc(J.ytd.year_ago_to.slice(0, 4))}</th><th class="r">Change</th></tr></thead><tbody>${PROD.map(([k, l]) => `<tr><td>${l}</td><td class="r">${mtT(Y[k].t)}</td><td class="r">${mtT(Y[k].t_year_ago)}</td><td class="r">${yoy(Y[k].t, Y[k].t_year_ago, '')}</td></tr>`).join('')}</tbody></table></div>
        ${bCamp && ok(bCamp.now.djve) ? `<p class="fine">Beans, ${esc(C.current)} campaign: ${mtK(bCamp.now.djve, null, 2)} registered to ${dShort(C.cut)}, against ${mtK(bCamp.year_ago?.djve, 'not printed', 2)} at the same date a year ago (MAGyP Compras page, DJVE Acumulado).</p>` : ''}
        ${fold(`Campaign ${esc(st.current)} by shipment month`, camp + `<p class="fine">MAGyP DJVE statistics at ${dLong(st.stamp)}. The ${esc(st.previous)} row is that whole campaign, not the same date. ${tidy(st.source.note.split('Page footnote: ')[1] || '')}</p>`)}
        ${fold(`Who registered, ${range(J.week.from, J.week.to)}`, `<dl class="facts mod-argentina-facts">${firms}</dl>${weekByShip()}`)}`;
    }
    function roomDex() {
      if (!isOk(X)) return `<h3>Export duty</h3>${NA(X?.reason)}`;
      const b = X.rows.beans.schedule, m = X.rows.meal_oil.schedule;
      const lab = f => (f === '2026' ? 'Now (2026 base)' : monthName(f));
      const today = X.today.beans.column;
      return `<h3>Export duty ${chip(K.dex)} ${chip(X.decree)}</h3>
        <p>Beans ${rate(X.today.beans.pct)} and meal and crude oil ${rate(X.today.meal.pct)} of FOB for shipments starting now. ${esc(X.basis)}</p>
        ${fold('Full schedule to December 2028', `<div class="mod-argentina-tw"><table class="mod-argentina-t"><thead><tr><th>Shipment from</th><th class="r">Beans</th><th class="r">Meal, crude oil</th></tr></thead><tbody>${b.map((s, i) => `<tr${s.from === today ? ' class="is-total"' : ''}><td>${lab(s.from)}</td><td class="r">${rate(s.pct)}</td><td class="r">${rate(m[i]?.pct)}</td></tr>`).join('')}</tbody></table></div>
          <p class="fine">Anexo II, NCM ${esc(X.rows.beans.ncm)} (beans) and the row with 1507.10.00, 2304.00.10 and 2304.00.90 (crude oil, meal and cake), % of FOB. Published ${dLong(X.published)}. ${dexStatus()}</p>`)}`;
    }
    function roomCrush() {
      if (!isOk(M)) return `<h3>Crush</h3>${NA(M?.reason)}`;
      const ms = M.months.slice(-13), max = Math.max(...ms.map(x => x.crush_t));
      return `<h3>Crush ${chip(K.crush)} ${chip(monthName(M.month))}</h3>
        <p>${mtT(M.latest.crush_t)} of soybeans crushed in ${monthName(M.month)} ${yoy(M.latest.crush_t, M.year_ago.crush_t)}, giving ${mtT(M.latest.meal_t)} of meal and pellets and ${ktT(M.latest.oil_t)} of oil. Jan to ${monthName(M.month).split(' ')[0]}: ${mtT(M.ytd.crush_t)} ${yoy(M.ytd.crush_t, M.ytd.crush_t_year_ago)}.</p>
        ${fold('Last 13 months', `<ul class="bars mod-argentina-bars">${ms.map(x => `<li><span>${monthName(x.m)}</span><span class="bar"><i style="width:${(100 * x.crush_t / max).toFixed(1)}%"></i></span><span class="v">${f0(x.crush_t / 1e3)} kt</span></li>`).join('')}</ul>
        <p class="fine">MAGyP monthly oilseed crush, soybeans, tonnes. Provisional${M.revised ? `, corrected to ${dLong(M.revised)}` : ''}.</p>`)}`;
    }
    function roomCrop() {
      if (!isOk(N)) return `<h3>Crop estimates</h3>${NA(N?.reason || 'no BCR estimate')}`;
      return `<h3>Crop estimates ${chip(K.estimate)}</h3>
        <dl class="facts mod-argentina-facts">
          <dt>Planted, MAGyP</dt><dd>${isOk(MG) ? (daysOk(MG.report_date) > PLANT_BUDGET_DAYS ? gap(`week to ${dShort(MG.report_date)}: ${daysOk(MG.report_date)} days old, budget ${PLANT_BUDGET_DAYS} days`) : `${pct(MG.planted_pct, null, 0)} ${chip('official survey')} <span class="fine">of ${fx(MG.area_ha / 1e6, 2)} M ha to sow, week to ${dShort(MG.report_date)}; a year ago ${f0(MG.year_ago.pct)}% of ${fx(MG.year_ago.area_ha / 1e6, 2)} M ha</span>`) : gap(MG?.reason)}</dd>
          <dt>BCR, ${esc(N.new.campaign)}</dt><dd>${ok(N.horizon_mt) ? `<span class="num">${fx(N.horizon_mt, 1)}</span><span class="unit">Mt</span> <span class="fine">production horizon at current plantings</span>` : gap(N.why.horizon_mt)} <span class="fine">${dLong(N.report_date)}</span></dd>
          <dt>BCR table, ${esc(N.new.campaign)}</dt><dd>${ok(N.new.area_mha) ? `<span class="num">${fx(N.new.area_mha, 1)}</span><span class="unit">M ha</span>` : gap()} · yield ${ok(N.new.yield_qq_ha) ? `<span class="num">${fx(N.new.yield_qq_ha, 1)}</span><span class="unit">qq/ha</span>` : gap(N.why.yield_qq_ha)} · production ${ok(N.new.prod_mt) ? `<span class="num">${fx(N.new.prod_mt, 1)}</span><span class="unit">Mt</span>` : gap(N.why.prod_mt)}</dd>
          <dt>BCR, ${esc(N.old.campaign)}</dt><dd>${ok(N.old.prod_mt) ? `<span class="num">${fx(N.old.prod_mt, 1)}</span><span class="unit">Mt</span>` : gap()} · ${ok(N.old.area_mha) ? `<span class="num">${fx(N.old.area_mha, 1)}</span><span class="unit">M ha</span>` : gap()} · ${ok(N.old.yield_qq_ha) ? `<span class="num">${fx(N.old.yield_qq_ha, 1)}</span><span class="unit">qq/ha</span>` : gap()}</dd>
          <dt>Planted, national</dt><dd>${planted(N.planted_pct, N.why.planted_pct, N.report_date, 'BCR')}</dd>
          <dt>Planted, core zone</dt><dd>${isOk(Est.core) ? planted(Est.core.first_soy_planted_pct, Est.core.why.first_soy_planted_pct, Est.core.week, 'first crop, BCR core zone') : gap(Est.core?.reason)}</dd>
          <dt>Buenos Aires exchange</dt><dd>${NA(Est.bcba?.reason)}</dd>
        </dl><p class="fine">qq/ha is quintals (100 kg) per hectare, as BCR prints it. The national and core-zone planting figures cover different areas and dates.</p>`;
    }
    function linkLabel(u) {
      let d; try { d = decodeURIComponent(u); } catch (e) { d = u; }
      const m = d.match(/^https?:\/\/(?:www\.)?([^/]+)(\/.*)?$/); if (!m) return d;
      const seg = (m[2] || '').split('/').filter(Boolean);
      return seg.length > 2 ? `${m[1]} / ... / ${seg[seg.length - 1].replace(/^\d{6}_/, '')}` : `${m[1]}${m[2] || ''}`;
    }
    function roomSources() {
      const list = [];
      const add = (name, s) => { if (s && s.url) list.push(`<li><b>${esc(name)}</b> <span class="fine">fetched ${dShort(s.retrieved_at)} ${esc(String(s.retrieved_at).slice(11, 16))} UTC</span><br><a href="${esc(s.url)}" target="_blank" rel="noopener">${esc(linkLabel(s.url))}</a><br><q>${tidy(s.snippet)}</q></li>`); };
      if (isOk(C)) add('MAGyP Compras y DJVE de Granos', C.source);
      if (isOk(J)) { add('MAGyP DJVE statistics', J.stats.source); add('MAGyP DJVE, latest day', J.sources.latest_day); add('MAGyP DJVE, this year', J.sources.year); add('MAGyP DJVE, last year', J.sources.year_ago); if (J.sources.two_years_ago) add('MAGyP DJVE, year before last', J.sources.two_years_ago); }
      if (isOk(X)) { add(`Boletín Oficial, ${X.decree} Anexo II`, X.source); if (isOk(X.infoleg)) add('InfoLEG amendment status', X.infoleg.source); }
      if (isOk(M)) add('MAGyP monthly oilseed crush', M.source);
      if (isOk(Est.magyp)) add('MAGyP Estimaciones Agrícolas, weekly report', Est.magyp.source);
      if (isOk(Est.national)) add('BCR GEA national estimate', Est.national.source);
      if (isOk(Est.core)) add('BCR GEA weekly core zone', Est.core.source);
      if (Est.bcba?.source) add('Bolsa de Cereales (blocked)', Est.bcba.source);
      return `<h3>Sources</h3>` + fold('Every source, with a verbatim snippet', `<ul class="mod-argentina-src">${list.join('')}</ul><p class="fine">Fetched ${dLong(P.edition_date)} for the edition of ${dLong(ED)}. Each figure above comes from the page or file named here, unconverted.</p>`);
    }
  },
});
