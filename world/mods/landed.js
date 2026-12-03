/* Mirror World mod: landed. Owned by the "landed" tab. Contract: mods/README.md.
   "Where it lands cheapest", from data/landed.json (mods/export_landed.py).
   Every CFR total and verdict is the repo engine's (compute_landed_cost / build_ranking); the order and
   the winner come from the exporter. Nothing here adds, converts or ranks. A blocked row renders n/a
   with its reason. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'landed',
  async init(MW) {
    const el = document.getElementById('mod-landed');
    if (!el) return;
    const { esc, tidy, dShort, dLong, monthName, f0, f1, ok, chip, age } = MW.h;
    let L;
    try { L = await MW.json('landed'); } catch (e) { el.innerHTML = `<p class="reason">n/a: the landed-cost edition did not load (${esc(e.message)}).</p>`; return; }

    // Where each origin sits on the globe (core map places only; no invented coordinates).
    const P = MW.D.places || {};
    const SPOT = {
      us_gulf: P['P-NOLA'] && { lat: P['P-NOLA'].lat, lng: P['P-NOLA'].lon },
      us_pnw: MW.D.us_regions?.PACIFIC && { lat: MW.D.us_regions.PACIFIC.lat, lng: MW.D.us_regions.PACIFIC.lon },
      br_paranagua: P['P-PNG'] && { lat: P['P-PNG'].lat, lng: P['P-PNG'].lon },
      ar_up_river: P['P-UPR'] && { lat: P['P-UPR'].lat, lng: P['P-UPR'].lon },
    };
    const SHORT = { us_gulf: 'US Gulf', us_pnw: 'US PNW', br_paranagua: 'Paranaguá', ar_up_river: 'Up-River', ua: 'Ukraine' };
    const nm = k => SHORT[k] || k;
    const f2 = v => (+v).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    const fp = v => (+v).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 3 }); // as published
    const NA = '<span class="withheld"><b>n/a</b></span>';
    // Every stored number goes through ok(): a null never prints as 0.00 and a missing route never as NaN.
    const naWhy = why => `<span class="withheld"><b>n/a</b> <span class="fine">(${tidy(why)})</span></span>`;
    const n2 = (v, why) => ok(v) ? f2(v) : naWhy(why);
    const np = (v, why) => ok(v) ? fp(v) : naWhy(why);
    const n1 = (v, why) => ok(v) ? f1(v) : naWhy(why);
    const val = (v, d = 1) => ok(v) ? `<span class="num">${d === 2 ? f2(v) : f1(v)}</span>` : NA;
    const usdmt = (v, d = 1) => ok(v) ? `${val(v, d)}<span class="unit">USD/MT</span>` : NA;
    const place = s => String(s || '').replace(/\s*\(.*\)/, '');
    const span = s => esc(place(s)).replace(/(\d)-(\d)/g, '$1\u2011$2'); // keep "4-19 Dec" on one line
    const pct = v => `${(v * 100).toLocaleString('en-US', { maximumFractionDigits: 1 })}%`;
    const link = (u, t = 'source') => u ? ` <a class="fine" href="${esc(u)}" target="_blank" rel="noopener">${esc(t)}</a>` : '';
    const ordinal = n => ['first', 'second', 'third', 'fourth', 'fifth'][n - 1] || `#${n}`;
    const EC = L.ec, FR = L.freight;
    // Freight withheld (past its issue-age budget, #742). The full reason prints once, in the footer; the lead
    // says it short with the issue linked, and every leg or line it blocks reads "n/a · freight past budget".
    const FW = FR.state === 'n/a' ? FR.reason : null;
    // Why WP is withheld: past its age budget, a listed issue with no public PDF, or the source itself
    // (unreachable, format changed: the reason says which).
    const PAST = !!FR.issue_date && FR.age_days > FR.max_issue_age_days;
    const NO_PDF = !FR.issue_date && !!FR.listed_date;
    const FW_SHORT = PAST ? 'freight past budget' : NO_PDF ? 'no public freight PDF' : 'freight source withheld';
    // A leg the second source (Shanghai CDFI, #742) covers but cannot price says WP's reason, then its own.
    const SECOND = '; second source: ';
    const isFw = why => !!FW && (why === FW || String(why || '').startsWith(FW + SECOND));
    const secondWhy = why => (isFw(why) && why !== FW ? why.slice(FW.length + SECOND.length) : null);
    const fwLead = () => PAST
      ? `freight is past its budget (World Perspectives, ${FR.url ? `<a href="${esc(FR.url)}" target="_blank" rel="noopener">${dShort(FR.issue_date)} issue</a>` : `${dShort(FR.issue_date)} issue`}, ${f0(FR.age_days)} days old; budget ${f0(FR.max_issue_age_days)})`
      : NO_PDF ? `World Perspectives lists a ${dShort(FR.listed_date)} issue but no public PDF of it was found`
      : `World Perspectives freight is withheld (${tidy(String(FW).replace(/^freight withheld: /, ''))})`;
    // The second freight source, used only while World Perspectives is withheld.
    const FB = L.freight_fallback || null;
    const FB_ON = FB?.state === 'ok' && (FB.applied || []).length > 0;
    const srcShort = s => /CDFI/.test(s?.publisher || '') ? 'Shanghai CDFI' : 'World Perspectives';
    const routeWords = ([o, d]) => `${nm(o)} to ${d === 'cn_north' ? 'North China' : d === 'eu_rotterdam' ? 'Rotterdam' : d}`;
    const fbLine = () => {
      if (!FW || !FB) return '';
      if (FB_ON) return `${FB.applied.map(routeWords).map(esc).join(', ')} ${FB.applied.length === 1 ? 'is' : 'are'} priced from the second source, the <a href="${esc(FB.url)}" target="_blank" rel="noopener">Shanghai CDFI</a> of ${dShort(FB.date)} (${f0(FB.age_days)} ${FB.age_days === 1 ? 'day' : 'days'} old; budget ${f0(FB.max_age_days)}).`;
      if (FB.state === 'n/a') return `Second source n/a: ${tidy(FB.reason)}.`;
      return 'The second source, the Shanghai CDFI, covers no ranked route today.';
    };
    const fwFull = () => FR.url ? tidy(FW).replace(esc(FR.url), `<a href="${esc(FR.url)}" target="_blank" rel="noopener">PDF</a>`) : tidy(FW);
    const fwNa = `${NA} <span class="fine">· ${FW_SHORT}</span>`;
    // The masthead's edition date (core MW.edition when present, else world.json generated_at). A mod's own
    // run time is a fetch time and is labelled "fetched", never "edition".
    const ED = String(MW.edition?.date || (typeof MW.edition === 'string' ? MW.edition : '') || MW.D.generated_at || '').slice(0, 10);
    const daysOld = iso => (ED && iso ? Math.round((Date.parse(ED) - Date.parse(String(iso).slice(0, 10))) / 864e5) : null);

    // ---- one ranked or unranked row -------------------------------------------------------------
    const freightLeg = row => row.legs.find(g => g.component === 'ocean_freight');
    function legGrid(row) {
      const f = row.fob_leg, g = freightLeg(row);
      const fob = `<dt>FOB vessel</dt><dd>${usdmt(f.usd_mt, 2)} ${chip(f.kind_label)} <span class="fine">${dShort(f.observed)}</span> ${age(f.age_days, f.max_age_days)}</dd>`;
      let fr;
      if (g?.step) fr = `${usdmt(g.step.amount_usd_mt, 2)} ${chip('freight assessment')} <span class="fine">${esc(srcShort(g.source))}, ${dShort(g.source.as_of)} · ${g.source.window ? `loading ${span(g.source.window)}` : 'no loading window named'}</span>`;
      else if (isFw(g?.miss?.why)) fr = fwNa;
      else fr = `${NA} <span class="fine">${tidy(missWhy(row))}</span>`;
      return `<dl class="mod-landed-grid">${fob}<dt><span class="mod-landed-op">+</span>Freight</dt><dd>${fr}</dd></dl>`;
    }
    function missWhy(row) {
      const g = freightLeg(row);
      if (row.origin === 'br_paranagua') return 'no Paranaguá rate published';
      if (row.origin === 'ua' && row.destination !== 'eu_rotterdam') return 'no Ukraine to China rate published';
      if (isFw(g?.miss?.why)) return FW_SHORT;
      return g?.miss?.code ? 'no rate published for this route' : 'not sourced';
    }
    function sourcesHtml(row) {
      const f = row.fob_leg, g = freightLeg(row), out = [];
      out.push(`<li><b>FOB vessel: ${esc(f.label)}</b> ${chip(f.kind_label)} ${chip(dShort(f.observed))}<br><span class="fine">${esc(EC.publisher)}. File updated ${dShort(EC.update)}; no shipment month is named. Fetched ${dShort(EC.retrieved_at)}.</span>${link(EC.url, 'xlsx')}</li>`);
      if (g?.source) {
        const s = g.source;
        out.push(`<li><b>Freight: ${esc(s.route)}</b> ${chip(dShort(s.as_of))} ${chip('entered assumption')}<br><span class="fine">${esc(String(s.publisher || '').replace(/\.$/, ''))}. Published line: "${esc(s.published)}". ${esc(s.method || '')} Fetched ${dShort(s.entered_at)}, usable to ${dShort(s.expires_on)}.</span>${link(s.citation, /\.pdf$/i.test(s.citation || '') ? 'PDF' : 'source')}${s.caveat ? `<span class="reason">${tidy(s.caveat)}</span>` : ''}</li>`);
      } else if (isFw(g?.miss?.why)) {
        const two = secondWhy(g.miss.why);
        out.push(`<li><b>Freight</b> ${fwNa}${two ? `<span class="reason">Second source: ${tidy(two)}.</span>` : ''}</li>`);
      } else if (g?.miss) {
        out.push(`<li><b>Freight</b> ${NA}<span class="reason">${tidy(g.miss.why || g.miss.engine_reason)}</span></li>`);
      }
      if (row.cross_checks?.length) out.push(crossHtml(row.cross_checks));
      return `<ul class="mod-landed-legs">${out.join('')}</ul>`;
    }
    function crossHtml(xs) {
      return `<li><b>Other published freight, not applied</b><br>${xs.map(x => `<span class="fine">${esc(x.route)}: <span class="num">${np(x.value, 'no value stored for this route')}</span> ${esc(x.unit)}, ${dShort(x.as_of)}, ${esc(x.publisher)}${x.not_applied_why ? ` (${esc(x.not_applied_why)})` : ''}.</span>`).join('<br>')}</li>`;
    }
    function reasonLine(row, B) {
      if (row.rank) return '';
      if (row.origin === 'br_paranagua' && B.what_if) {
        const w = B.what_if;
        return `<span class="reason">Not ranked: no Paranaguá freight is published. At the Santos rate (${f2(w.freight_usd_mt)} USD/MT, a different port) it would land at ${f1(w.cfr_usd_mt)} USD/MT CFR, ${ordinal(w.would_place)} of ${w.of}.</span>`;
      }
      if (row.same_basis_block === 'missing_input' && isFw(freightLeg(row)?.miss?.why)) return ''; // the leg says it
      if (row.same_basis_block === 'missing_input') return `<span class="reason">Not ranked: ${tidy(missWhy(row))}.</span>`;
      if (row.same_basis_block === 'stale') return `<span class="reason">Not ranked: the EC quote is past its age budget.</span>`;
      return `<span class="reason">Not ranked: ${esc(row.comparability_words)}.</span>`;
    }
    function rowHtml(row, B) {
      row.destination = B.destination;
      const best = B.winner === row.origin;
      return `<li class="mod-landed-row${best ? ' is-best' : ''}${row.rank ? '' : ' is-out'}">
        <div class="mod-landed-head">
          <span class="mod-landed-rank num">${row.rank || '·'}</span>
          <span class="mod-landed-name">${esc(nm(row.origin))}</span>
          <span class="mod-landed-cfr">${usdmt(row.cfr_usd_mt)}<span class="mod-landed-cfrk">CFR</span></span>
        </div>
        ${legGrid(row)}
        ${reasonLine(row, B)}
        <details><summary>Sources</summary>${sourcesHtml(row)}</details>
      </li>`;
    }
    function unavailableHtml(u) {
      const fr = (u.freight || []).filter(x => ok(x.value));
      return `<li class="mod-landed-row is-out"><div class="mod-landed-head"><span class="mod-landed-rank num">·</span><span class="mod-landed-name">${esc(nm(u.origin))}</span><span class="mod-landed-cfr">${NA}</span></div><span class="reason">Not ranked: no FOB quote on this basis (${tidy(u.reason)}).</span>${fr.length ? `<details><summary>Freight on this route</summary><ul class="mod-landed-legs">${crossHtml(fr)}</ul></details>` : ''}</li>`;
    }

    // ---- the headline ----------------------------------------------------------------------------
    // Why a row is not ranked, in a few words (the panel's reason line says it in full).
    const outWhy = row => row.same_basis_block === 'missing_input' ? (freightLeg(row)?.step ? 'an input is missing' : FW ? FW_SHORT : 'no freight rate')
      : row.same_basis_block === 'stale' ? 'FOB quote past its age budget' : 'not on one basis';
    // No route can be costed: the stop still answers, on FOB alone. Every FOB leg is the same EC weekly
    // file, so the order is one basis; it is the exporter's numbers in ascending order, nothing added.
    function fobOnly(B) {
      const dest = place(B.destination_name);
      const why = B.rows.map(r => `${nm(r.origin)}: ${outWhy(r)}`);
      let fob = B.rows.filter(r => ok(r.fob_leg?.usd_mt)).sort((a, b) => a.fob_leg.usd_mt - b.fob_leg.usd_mt);
      if (new Set(fob.map(r => r.fob_leg.observed)).size > 1) fob = []; // not one week: no order is drawn
      const lead = `<p class="mod-landed-lead">${FW ? `Landed cost withheld today: ${fwLead()}.` : `Landed cost to ${esc(dest)} is withheld today: ${tidy(why.join('; ') || 'no route can be costed')}.`}${fob.length > 1 ? ` On FOB alone, before freight, <b>${esc(nm(fob[0].origin))}</b> is cheapest at ${usdmt(fob[0].fob_leg.usd_mt, 2)}.` : ''}</p>`;
      if (fob.length < 2) return lead;
      return `${lead}<p class="mod-landed-basis">FOB vessel, European Commission (EC) file ${chip(fob[0].fob_leg.kind_label)} of ${dShort(fob[0].fob_leg.observed)}. Freight decides the landed order, so this is not a landed ranking.</p>
        <ol class="mod-landed-fob">${fob.map(r => `<li><span class="mod-landed-name">${esc(nm(r.origin))}</span><span class="num">${f2(r.fob_leg.usd_mt)}</span><span class="unit">USD/MT FOB</span></li>`).join('')}</ol>`;
    }
    function headline(B) {
      const dest = place(B.destination_name);
      const w = B.rows.find(r => r.origin === B.winner), r2 = B.rows.find(r => r.origin === B.runner_up);
      if (!(B.decisive && w && r2)) {
        const one = B.rows.find(r => r.rank === 1);
        if (!one) return fobOnly(B) + (FW && FB ? `<p class="mod-landed-basis">${fbLine()}</p>` : '');
        const s1 = freightLeg(one).source;
        return `<p class="mod-landed-lead">No winner named today. Only <b>${esc(nm(one.origin))}</b> can be costed to ${esc(dest)} on one basis (${usdmt(one.cfr_usd_mt)} CFR), and a ranking of one is not a ranking.</p>
        ${FW ? `<p class="mod-landed-basis">Freight from World Perspectives is withheld: ${fwLead()}. ${fbLine()}</p>` : `<p class="mod-landed-basis">EC weekly FOB, Wednesday ${dShort(EC.week)}, plus ${esc(srcShort(s1))} freight of ${dShort(s1.as_of)}.</p>`}`;
      }
      const ws = freightLeg(w).source;
      const holds = B.robust && B.robust.origin === w.origin && B.robust.order_holds
        ? ` It still leads at the top of the up-river freight range (${n1(B.robust.cfr_high, 'no high-range CFR')} USD/MT CFR).` : '';
      return `<p class="mod-landed-lead"><b>${esc(nm(w.origin))}</b> lands cheapest in ${esc(dest)}: ${usdmt(w.cfr_usd_mt)} CFR, ${val(B.advantage_usd_mt)}<span class="unit">USD/MT</span> under ${esc(nm(r2.origin))}.</p>
        <p class="mod-landed-basis">Same basis for every origin: ${B === L.boards[0] ? 'European Commission (EC)' : 'EC'} weekly FOB, Wednesday ${dShort(EC.week)}, plus ${esc(srcShort(ws))} freight of ${dShort(ws.as_of)}${ws.window ? ` for ${esc(place(ws.window))} loading` : ', no loading window named'}.${holds}${FW ? ` ${fbLine()}` : ''}</p>`;
    }
    function boardHtml(B) {
      return `<section class="mod-landed-dest">
        ${headline(B)}
        <ol class="mod-landed-rows">${B.rows.map(r => rowHtml(r, B)).join('')}${B.unavailable.map(unavailableHtml).join('')}</ol>
        <p class="fine">${tidy(B.rule)}</p>
      </section>`;
    }

    // ---- checks -----------------------------------------------------------------------------------
    const verdict = a => a ? chip('agrees') : chip('disagrees', 'chip--warn');
    function fobChecksHtml() {
      const items = (L.fob_checks || []).map(c => {
        if (c.state === 'n/a' || !c.reading) return `<li><b>${esc(nm(c.origin))}</b> ${NA}<span class="reason">${tidy(c.reason || 'no check available')}</span></li>`;
        if (c.origin === 'br_paranagua') {
          return `<li><b>${esc(nm(c.origin))}</b> ${verdict(c.agree)}<br><span class="fine">EC ${n2(c.ec_usd_t, 'no EC value stored')} USD/MT less CBOT ${esc(monthName(c.cbot_contract + '-01'))} ${n2(c.cbot_usd_mt, 'no CBOT close stored')} USD/MT (${dShort(c.cbot_date)}) is ${n2(c.implied_premium_usd_mt, 'not derived without both legs')} USD/MT, the premium the EC level implies. CMA premiums of ${dShort(c.requested_month?.prev_date)}: ${c.months.filter(m => m.month >= L.requested_window.start.slice(0, 7)).slice(0, 3).map(m => `${esc(monthName(m.month + '-01'))} ${ok(m.prev_cents_bu) ? `${m.prev_cents_bu > 0 ? '+' : ''}${m.prev_cents_bu}` : naWhy('no prior premium stored')} US cents/bu (${n2(m.prev_usd_mt, 'no prior value stored')} USD/MT)`).join(', ')}. The EC level sits closest to the ${esc(monthName(c.closest_month + '-01'))} premium.</span><span class="reason">${tidy(c.caveat)}</span>${link(c.faep?.url, 'CMA via FAEP')}</li>`;
        }
        return `<li><b>${esc(nm(c.origin))}</b> ${verdict(c.agree)}<br><span class="fine">EC ${n2(c.ec_usd_t, 'no EC value stored')} USD/MT (${dShort(c.ec_week)}) against ${esc(c.check)}: ${n2(c.check_usd_mt, 'no check value stored')} USD/MT (${dShort(c.check_date)}, ${esc(winText(c.check_window))}). ${tidy(c.reading)}</span></li>`;
      });
      return `<details class="mod-landed-more"><summary>Checks on the FOB legs</summary><ul class="mod-landed-legs">${items.join('')}</ul><p class="fine">Not applied. They test whether the EC figures sit where dated quotes put them.</p></details>`;
    }
    const winText = w => {
      if (!w) return 'no window';
      const m = /^(\d{4})-(\d{2})\.\.(\d{4})-(\d{2})$/.exec(w);
      return m ? `${monthName(`${m[1]}-${m[2]}-01`)} to ${monthName(`${m[3]}-${m[4]}-01`)}` : w;
    };
    function freightChecksHtml() {
      const X = L.freight_checks || {}, out = [];
      const U = X.usgc;
      if (U?.state === 'ok') {
        // The exporter sets state ok only when every expected route line was found on both sides.
        const off = U.routes.filter(r => !r.agree);
        out.push(`<li><b>US Grains Council reprint, ${dShort(U.table_date)}</b> ${verdict(U.all_agree)}<br><span class="fine">${U.routes.map(r => `${esc(r.label)} ${n2(r.usgc, 'not in the USGC PDF')}${r.agree ? '' : ` (table ${n2(r.wp, 'not in the table')})`}`).join(', ')} USD/MT: ${off.length ? `${off.length} of ${U.routes.length} rates differ from the World Perspectives table` : 'the same rates as the World Perspectives table'}.</span>${link(U.url, 'PDF')}</li>`);
        if (ok(U.baltic?.P7) || ok(U.baltic?.P8)) out.push(`<li><b>Baltic P7 and P8 trial routes, ${dShort(U.table_date)}</b><br><span class="fine">Mississippi to Qingdao ${n2(U.baltic.P7, 'P7 not in the USGC PDF')}, Santos to Qingdao ${n2(U.baltic.P8, 'P8 not in the USGC PDF')} USD/MT, against the table's Gulf ${n2(gulfRate(), 'no Gulf route in the table')} and Santos ${n2(santosRate(), 'no Santos route in the table')} USD/MT (reprinted by USGC).</span></li>`);
      } else if (U && isFw(U.reason)) out.push(`<li><b>US Grains Council reprint</b> ${fwNa}</li>`);
      else if (U) out.push(`<li><b>US Grains Council reprint</b> ${NA}<span class="reason">${tidy(U.reason)}</span></li>`);
      const G = X.gtr;
      if (G?.state === 'ok') {
        const fx = ['us_gulf', 'br_paranagua'].map(k => G.newest_china_fixture[k]).filter(Boolean);
        out.push(`<li><b>USDA AMS GTR, Table 20 fixtures</b><br><span class="fine">${fx.map(f => `${esc(f.export)} to ${esc(f.import)} ${n2(f.usd_mt, 'no rate on this fixture')} USD/MT, loading ${esc(f.loading)}, entered ${dShort(f.entry)}`).join('; ')}. ${tidy(G.note)}</span>${link(G.url, 'PDF')}</li>`);
      } else if (G) out.push(`<li><b>USDA AMS GTR</b> ${NA}<span class="reason">${tidy(G.reason)}</span></li>`);
      const C = X.cdfi;
      if (C?.state === 'ok') {
        out.push(`<li><b>Shanghai CDFI, ${dShort(C.date)}</b> ${age(C.age_days, C.max_age_days)}<br><span class="fine">${C.routes.map(r => `${esc(r.cdfi_route)} <span class="num">${np(r.cdfi, 'no CDFI value')}</span> against ${esc(r.wp_route)} ${n2(r.wp, 'not in the table')} (${dShort(r.wp_date)})${ok(r.gap_usd_mt) ? `: ${r.gap_usd_mt >= 0 ? '+' : '−'}${fp(Math.abs(r.gap_usd_mt))}` : ''}`).join('; ')} USD/MT. ${tidy(C.note)}${C.stale_reason ? ` ${tidy(C.stale_reason)}.` : ''}</span>${link(C.url)}</li>`);
      } else if (C && FB_ON) out.push(`<li><b>Shanghai CDFI</b> ${chip('applied')}<br><span class="fine">No World Perspectives table to compare today; it prices ${FB.applied.map(routeWords).map(esc).join(', ')} instead.</span></li>`);
      else if (C) out.push(`<li><b>Shanghai CDFI</b> ${isFw(String(C.reason || '').replace(/^no World Perspectives table to compare: /, '')) ? fwNa : `${NA}<span class="reason">${tidy(C.reason)}</span>`}</li>`);
      for (const m of X.manual || []) out.push(`<li><b>${esc(m.publisher)}</b> ${chip(dShort(m.as_of))}<br><span class="fine">${esc(m.route)}: ${np(m.value, 'no value entered')} ${esc(m.unit)}.</span>${link(m.url)}</li>`);
      const S = X.bpi_since_table;
      if (S) out.push(`<li><b>Baltic Panamax index since the table</b> ${S.pct > 3 ? chip('freight firmer', 'chip--warn') : ''}<br><span class="fine">${ok(S.from) ? Math.round(S.from).toLocaleString('en-US') : naWhy('no USGC index level')} points on ${dShort(S.from_date)} (USGC), ${ok(S.to) ? Math.round(S.to).toLocaleString('en-US') : naWhy('no reprinted index level')} on ${dShort(S.to_date)} (${(X.bpi.reprints || []).filter(r => r.bpi).map(r => esc(r.publisher)).join(' and ')}): ${ok(S.pct) ? `${S.pct > 0 ? 'up' : 'down'} ${f1(Math.abs(S.pct))}%` : naWhy('change not derived')}. An index level in points, not USD/MT; the table's rates may now understate freight.</span></li>`);
      return `<details class="mod-landed-more"><summary>Checks on freight</summary><ul class="mod-landed-legs">${out.join('')}</ul><p class="fine">Not applied. One freight method is used for every ranked route: World Perspectives, or the Shanghai CDFI on the routes it covers while World Perspectives is withheld.</p></details>`;
    }
    const routeVal = (o, d) => (FR.routes || []).find(r => r.origin === o && r.destination === d)?.value;
    const gulfRate = () => routeVal('us_gulf', 'cn_north');
    const santosRate = () => routeVal('br_paranagua', 'cn_north');

    function datedHtml() {
      const R = L.dated;
      if (!R) return '';
      const items = R.rows.map(r => {
        const miss = r.legs.filter(g => g.miss), fw = FW && miss.some(g => g.component === 'ocean_freight');
        const rest = miss.filter(g => !(fw && g.component === 'ocean_freight'));
        const why = r.rank ? '' : r.comparability === 'missing_input'
          ? [fw ? FW_SHORT : '', rest.length ? `no sourced ${rest.map(g => g.label.replace(/\s*\(.*\)/, '').toLowerCase()).join(' or ')} leg` : ''].filter(Boolean).join('; ')
          : r.comparability_words;
        return `<li><b>${r.rank ? `${r.rank}. ` : ''}${esc(nm(r.origin))}</b> ${usdmt(r.cfr_usd_mt)} CFR<br><span class="fine">${esc(r.fob_leg.label)}, ${n1(r.fob_leg.usd_mt, 'no FOB value stored')} USD/MT ${chip(r.fob_leg.kind_label)} ${dShort(r.fob_leg.observed)}, ${esc(winText(r.fob_leg.window))}.</span>${why ? `<span class="reason">Not ranked: ${tidy(why)}.</span>` : ''}</li>`;
      });
      const one = R.rows.filter(r => r.rank).length === 1;
      return `<details class="mod-landed-more"><summary>On dated quotes for ${esc(R.window)} loading</summary>
        <p class="fine">The repo's own ranking, on the quotes it ingests with a named shipment month.${one ? ' Only one origin can be costed, so it names no winner.' : ''}</p>
        <ul class="mod-landed-legs">${items.join('')}${R.unavailable.map(u => `<li><b>${esc(nm(u.origin))}</b> ${NA}<span class="reason">${tidy(String(u.reason).split(/\s+—\s+/)[0])}.</span></li>`).join('')}</ul></details>`;
    }
    function comexHtml() {
      const c = L.comex_china;
      if (!c || c.state !== 'ok') return `<h3>Reality check</h3><span class="reason">n/a: ${tidy(c?.reason || 'no customs data')}</span>`;
      const png = L.boards[0]?.rows.find(r => r.origin === 'br_paranagua');
      return `<h3>Reality check: Brazil to China <span class="chip">customs unit value</span> <span class="chip">${esc(monthName(c.month_end))}</span> ${age(c.age_days, c.budget_days)}</h3>
        <p>${usdmt(c.unit_value_usd_mt)} <span class="fine">FOB, realised on soybeans that cleared customs for China in ${esc(monthName(c.month_end))}${png ? `. Against this week's EC Paranaguá FOB, ${n2(png.fob_leg.usd_mt, 'no FOB value stored')} USD/MT (${dShort(png.fob_leg.observed)})` : ''}.</span></p>
        <p class="fine">${tidy(c.caveat)} ${esc(c.publisher)}.</p>`;
    }
    function dutyHtml() {
      const d = L.duty_cn || [], us = d.find(x => x.origin === 'us_gulf'), rest = d.filter(x => x.origin !== 'us_gulf');
      if (!d.length) return '';
      const usTxt = us && ok(us.rate) ? `US Gulf ${pct(us.rate)} assuming China's tariff exclusion for US soybeans applies${ok(us.rate_without_exclusion) ? `, ${pct(us.rate_without_exclusion)} without it` : ''}` : 'US Gulf n/a';
      const same = rest.filter(x => ok(x.rate));
      const rates = [...new Set(same.map(x => x.rate))];
      const restTxt = rates.length === 1 ? `${same.map(x => esc(nm(x.origin))).join(', ')} ${pct(rates[0])}` : same.map(x => `${esc(nm(x.origin))} ${pct(x.rate)}`).join(', ');
      return `<p class="mod-landed-duty"><b>Not in CFR: China import duty</b>, on CIF value. ${usTxt}; ${restTxt}. <span class="fine">The repo's published policy rates (US rate usable to ${dShort(us?.expires_on)}).</span></p>${dutyPaidHtml()}`;
    }
    // CFR plus duty, from the repo engine (exporter duty_paid). Context only: the ranking stays CFR.
    function dutyPaidHtml() {
      const P = L.duty_paid;
      if (!P) return '';
      if (P.state !== 'ok') return `<p class="mod-landed-duty"><b>With China import duty</b> ${isFw(P.reason) ? fwNa : naWhy(P.reason)}</p>`;
      const us = P.rows.find(r => r.origin === 'us_gulf' && ok(r.usd_mt_without_exclusion));
      return `<p class="mod-landed-duty"><b>With China import duty:</b> ${P.rows.map(r => `${esc(nm(r.origin))} ${ok(r.usd_mt) ? `<span class="num">${f1(r.usd_mt)}</span>` : naWhy(r.reason)}`).join(', ')} <span class="unit">USD/MT</span>${us ? ` <span class="fine">(US Gulf ${f1(us.usd_mt_without_exclusion)} without the exclusion)</span>` : ''}. <span class="fine">Charged on CFR, as no insurance is sourced. The ranking stays CFR.</span></p>`;
    }
    // Brazil CNF implied by the China premium (exporter china_cnf_check): a different basis, shown so the gap reads.
    function cnfHtml() {
      const X = L.china_cnf_check;
      if (!X) return '';
      if (X.state !== 'ok') return `<p class="mod-landed-duty"><b>Brazil, from the China premium</b> ${naWhy(X.reason)}</p>`;
      return `<p class="mod-landed-duty"><b>Brazil, from the China premium:</b> ${usdmt(X.cnf_usd_mt)} CFR China, ${esc(monthName(X.ship_month + '-01'))} loading ${chip('different basis')}<br><span class="fine">${dShort(X.date)}: +${f0(X.premium_cents_bu)} over CBOT ${esc(monthName(X.cbot_contract + '-01'))} at ${f2(X.cbot_cents_bu)}, US cents/bu, same day (board month not named; first contract at or after loading). A quoted premium for a named month, not EC FOB plus freight.</span></p>`;
    }

    // ---- render ----------------------------------------------------------------------------------
    const lead = L.boards?.[0];
    if (!lead) { el.innerHTML = '<p class="reason">n/a: the landed-cost edition holds no destination.</p>'; return; }
    const more = (L.boards || []).slice(1);
    el.innerHTML = `
      <p class="sub__place">${esc(lead.destination_name)} · CFR</p>
      ${boardHtml(lead)}
      ${dutyHtml()}
      ${cnfHtml()}
      ${more.map(B => `<details class="mod-landed-more"><summary>Also costed: ${esc(place(B.destination_name))}${B.decisive ? `, ${esc(nm(B.winner))} cheapest` : ''}</summary>${boardHtml(B)}</details>`).join('')}
      ${fobChecksHtml()}
      ${freightChecksHtml()}
      ${datedHtml()}
      ${comexHtml()}
      <p class="fine">${tidy(L.cfr_note)} ${FW ? `Freight ${NA}: ${fwFull()}. ${fbLine()}` : `Freight: the newest World Perspectives table (${dShort(FR.issue_date)}, ${ok(daysOld(FR.issue_date)) ? daysOld(FR.issue_date) : FR.age_days} days old at the edition), fetched ${dShort(L.edition_date)}, usable to ${dShort(FR.expires_on)}.`} Edition of ${dLong(ED)}.</p>`;
    MW.remeasure();

    // ---- globe tags: each American origin's ranked CFR, or why it is not ranked, only on this stop ----------
    // HTML tags on core's mod layer (MW.globe.setHtml), not 3D text: 3D text scaled with the globe and read
    // about 6 px on a phone, and it ran under the stop list at 1024 px. A tag keeps 11-12 px type at every
    // width and sits on whichever side of its dot is clear (placeTags() below); with no clear side it fades.
    const anyRanked = lead.rows.some(r => r.rank);
    const tagText = r => {
      const n = esc(nm(r.origin)); // the panel's own row name, so a tag and its row read alike
      if (r.rank && ok(r.cfr_usd_mt)) return [`${r.rank}. ${n}`, `<span class="num">${f1(r.cfr_usd_mt)}</span> USD/MT CFR · ${dShort(EC.week)}`];
      if (!r.fob_leg) return [n, 'not ranked: no FOB quote'];
      // Nothing ranked: the stop reads on FOB, so the tag carries the same FOB figure the panel orders.
      if (!anyRanked && ok(r.fob_leg.usd_mt)) return [n, `<span class="num">${f2(r.fob_leg.usd_mt)}</span> USD/MT FOB · ${dShort(r.fob_leg.observed)}`];
      return [n, `not ranked: ${esc(outWhy(r))}`];
    };
    // Ranked origins are placed first, in rank order: a ranked figure never gives up its side to an unranked note.
    const tags = lead.rows.concat(lead.unavailable.map(u => ({ origin: u.origin, cfr_usd_mt: null, rank: null })))
      .filter(r => SPOT[r.origin])
      .sort((a, b) => (a.rank || 99) - (b.rank || 99))
      .map(r => {
        const [head, line] = tagText(r);
        const el = document.createElement('div');
        el.className = `mod-landed-tag${lead.winner === r.origin ? ' is-best' : ''}${r.rank ? '' : ' is-out'}`;
        el.innerHTML = `<i class="mod-landed-tag__dot"></i><span class="mod-landed-tag__box"><b>${head}</b><small>${line}</small></span>`;
        el.setAttribute('aria-hidden', 'true'); // the panel carries the same words
        return { ...SPOT[r.origin], el, alt: 0.012 };
      });
    const globeApi = MW.globe && typeof MW.globe.setHtml === 'function' ? MW.globe : null;
    if (!globeApi) return;
    // Each tag takes the first side whose box clears the screen edge, the stop list, the text card, the
    // masthead, the phone's sheet handle and the tags placed before it. East first: the text card is west.
    const SIDES = ['e', 'w', 'ne', 'se', 'nw', 'sw', 'n', 's'];
    const hit = (a, b) => a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top;
    function placeTags() {
      const block = ['.route', '.wp.is-on', '.mast', '.sheet-handle.is-on', '.more-cue.is-on']
        .map(q => document.querySelector(q)?.getBoundingClientRect()).filter(r => r && r.width && r.height);
      const done = [];
      for (const t of tags) {
        const box = t.el.querySelector('.mod-landed-tag__box');
        if (!t.el.isConnected) continue;
        let fit = null;
        for (const s of SIDES) {
          t.el.dataset.side = s;
          const r = box.getBoundingClientRect();
          if (!r.width) break; // far side of the globe: nothing to place
          const clear = r.left >= 4 && r.top >= 4 && r.right <= innerWidth - 4 && r.bottom <= innerHeight - 4 && !block.some(b => hit(r, b)) && !done.some(b => hit(r, b));
          if (clear) { fit = r; break; }
        }
        if (!fit) t.el.dataset.side = SIDES[0];
        t.el.classList.toggle('is-hid', !fit);
        if (fit) done.push(fit);
      }
    }
    let timer = 0, on = false;
    const sync = () => {
      const want = MW.wp === 'landed' && !MW.room;
      if (want === on) return;
      on = want;
      globeApi.setHtml('landed', want ? tags : []);
      clearInterval(timer);
      if (want) { tags.forEach(t => t.el.classList.add('is-hid')); timer = setInterval(placeTags, 150); }
    };
    MW.on('wp', sync); MW.on('room', sync); sync();
  },
});
