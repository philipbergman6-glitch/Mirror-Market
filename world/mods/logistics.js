/* Mirror World mod: logistics. Owned by the "logistics" tab. Contract: mods/README.md.
   "Will it load on time?": port line-ups (Paranaguá, Santos, ANEC, NABSA), US barge rates, Mississippi and
   Illinois locks, Panama Canal draft. Renders a compact block into #slot-us, #slot-br, #slot-ar and appends a
   full table to the US, BR and AR rooms. Data: data/logistics.json, written by mods/export_logistics.py.
   Nothing here converts a unit or computes a figure the exporter did not store; tonnes are shown as kt by the
   core kt() formatter. No globe layers are touched. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'logistics',
  async init(MW) {
    const { esc, tidy, dShort, f0, f1, fx, ok, kt, chip, age } = MW.h;
    const slot = (sub, cls) => {
      const host = document.getElementById(`slot-${sub}`);
      if (!host) return null;
      const el = document.createElement('div');
      el.className = `mod-logistics-${sub} mod-logistics-blk`;
      host.append(el);
      return el;
    };
    const els = { us: slot('us'), br: slot('br'), ar: slot('ar') };
    let L;
    try { L = await MW.json('logistics'); } catch (e) {
      for (const el of Object.values(els)) if (el) el.innerHTML = `<p class="reason">n/a: the logistics edition did not load (${esc(e.message)}).</p>`;
      MW.remeasure(); return;
    }
    const K = L.kinds;
    const NA = why => `<span class="reason">n/a: ${tidy(why)}</span>`;
    const gap = why => `<span class="withheld"><b>n/a</b>${why ? ` <span class="fine">(${tidy(why)})</span>` : ''}</span>`;
    const t = v => ok(v) ? `<span class="num">${f0(v)}</span><span class="unit">t</span>` : gap('tonnes not printed');
    const pct = (v, why) => ok(v) ? `<span class="num">${f1(v)}</span><span class="unit">%</span>` : gap(why);
    const ft = v => ok(v) ? `<span class="num">${f1(v)}</span><span class="unit">ft</span>` : gap();
    const ftx = v => ok(v) ? `<span class="num">${fx(v, 2)}</span><span class="unit">ft</span>` : gap();
    const dd = v => ok(v) ? `<span class="num">${f1(v)}</span><span class="unit">days</span>` : '';
    const pts = v => ok(v) ? `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : ''}${f1(v)}</span><span class="unit">pts</span>` : '';
    const hm = s => (s && s.length >= 16 ? `${dShort(s)} ${s.slice(11, 16)}` : dShort(s));
    const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    const PROD = { beans: 'soybeans', meal: 'meal', oil: 'oil' };
    const ADJ = { beans: 'soybean', meal: 'meal', oil: 'oil' };
    const host = u => esc(String(u || '').replace(/^https?:\/\//, '').split('/')[0]);
    const safe = u => (/^https:\/\//.test(String(u || '')) ? esc(u) : '#');
    const src = (b, extra = '') => `<p class="fine mod-logistics-src">Source: <a href="${safe(b.source.url)}" target="_blank" rel="noopener">${host(b.source.url)}</a>, retrieved ${hm(b.source.retrieved_at)} UTC${extra}. <span class="mod-logistics-snip">"${tidy(b.source.snippet)}"</span></p>`;
    const cap = s => s.charAt(0).toUpperCase() + s.slice(1);
    const title = s => String(s || '').toLowerCase().replace(/\b\w/g, c => c.toUpperCase());
    const wrap = html => `<div class="tablewrap mod-logistics-tw">${html}</div>`;
    const fold = (sum, body) => `<details class="mod-logistics-more"><summary>${sum}</summary>${body}</details>`;
    // Ages count to the masthead's edition date (core MW.edition when present, else world.json generated_at).
    const ED = String(typeof MW.edition === 'string' && /^\d{4}-\d{2}-\d{2}/.test(MW.edition) ? MW.edition : MW.D.generated_at || '').slice(0, 10);
    const ageAt = iso => (ED && iso ? Math.round((Date.parse(ED) - Date.parse(String(iso).slice(0, 10))) / 864e5) : null);

    // ── US: barge freight, locks, canal ───────────────────────────────────────────────────────
    const B = L.us.barge, LK = L.us.locks, P = L.us.panama;
    function bargeLine() {
      if (B.state !== 'ok') return `<p>${NA(B.reason)}</p>`;
      const s = B.st_louis;
      return `<p class="mod-logistics-lede">St. Louis barge freight ${pct(s.spot_pct, s.spot_why)} of tariff${ok(s.usd_per_ton) ? `, <span class="num">${fx(s.usd_per_ton, 2)}</span><span class="unit">USD/ton</span>` : ''}${ok(s.chg_pts) ? `, ${pts(s.chg_pts)} on the week` : ''}. ${ok(s.fwd1m_pct) ? `${MON[s.fwd1m_month - 1]} forward ${pct(s.fwd1m_pct)}.` : ''}</p>`;
    }
    function lockLine() {
      if (LK.state !== 'ok') return `<p class="fine">Locks: ${NA(LK.reason)}</p>`;
      const r = LK.rivers.map(v => `${esc(v.river.replace(/ River| Waterway/, ''))} ${ok(v.pending) ? `<span class="num">${f0(v.pending)}</span>` : gap(v.pending_why)} waiting at ${f0(v.pending_locks)} of ${f0(v.locks)} locks${v.worst ? `, longest 24-hour average delay <span class="num">${f0(v.worst.delay_min)}</span><span class="unit">min</span> at ${esc(v.worst.lock)}` : ''}`).join('; ');
      if (LK.alert) return `<p class="alert"><b>Lock notice.</b> ${LK.alerts.map(a => `${esc(a.lock)} (${esc(a.river)}): "${tidy(a.note)}"`).join(' ')} <span class="fine">${chip(K.locks)} ${hm(LK.as_of)}</span></p><p class="fine">${r}.</p>`;
      return `<p class="fine">Locks ${chip(K.locks)} ${hm(LK.as_of)}: no closure in the lock notes. ${r}. ${age(LK.age_days, LK.age_budget_days)}</p>`;
    }
    function canalLine() {
      if (P.state !== 'ok') return `<p class="fine">Panama: ${NA(P.reason)}</p>`;
      const pr = P.projection, low = pr.low;
      const txt = `Max Neopanamax draft ${ft(pr.first.neo_ft)} on ${dShort(pr.first.date)}${low.neo_ft < pr.first.neo_ft ? `, ACP projects ${ft(low.neo_ft)} by ${dShort(low.date)}` : ', flat through the projection'}. Gatun Lake ${ftx(P.lake.ft)} on ${dShort(P.lake.date)}.`;
      if (P.alert) return `<p class="alert"><b>Panama draft notice.</b> ${P.alerts.map(a => `"${tidy(a.title)}" (${dShort(a.date)})`).join(' ')}</p><p class="fine">${txt} ${chip(K.canal)}</p>`;
      return `<p class="fine">Panama ${chip(K.canal)}: ${txt}</p>`;
    }
    function bargeTable() {
      if (B.state !== 'ok') return '';
      const m = n => (ok(n) ? MON[n - 1] : '');
      const f = B.locations[0];
      return wrap(`<table class="mod-logistics-t"><thead><tr><th>Spot, week to ${dShort(B.week_ending)}</th><th class="r">Spot</th><th class="r">On week</th><th class="r">${m(f.fwd1m_month)} fwd</th><th class="r">${m(f.fwd3m_month)} fwd</th></tr></thead><tbody>
        ${B.locations.map(r => `<tr><td>${esc(r.location)}</td><td class="r">${pct(r.spot_pct, r.spot_why)}</td><td class="r">${ok(r.chg_pts) ? pts(r.chg_pts) : '<span class="withheld"><b>n/a</b></span>'}</td><td class="r">${ok(r.fwd1m_pct) ? pct(r.fwd1m_pct) : '<span class="withheld"><b>n/a</b></span>'}</td><td class="r">${ok(r.fwd3m_pct) ? pct(r.fwd3m_pct) : '<span class="withheld"><b>n/a</b></span>'}</td></tr>`).join('')}
      </tbody></table>`) + `<p class="fine">Percent of the 1976 tariff benchmark, the unit USDA AMS publishes. A forward n/a is an empty source cell (${tidy(B.locations.find(r => r.fwd1m_why)?.fwd1m_why || 'no rate record')}). Forwards quoted the week to ${dShort(B.fwd_quoted)}. ${tidy(B.unit_ton_note)}</p>`;
    }
    const lockUnit = LK.state === 'ok' ? `<p class="fine">Lock delays: the LPMS feed prints no unit for its 24-hour average delay; it is read as minutes, the unit of the USACE lock queue report.</p>${src(LK)}` : '';
    function usBlock() {
      if (!els.us) return;
      els.us.innerHTML = `<h3>Barge, locks, canal ${chip(K.barge)} ${B.state === 'ok' ? `${chip(`week to ${dShort(B.week_ending)}`)} ${age(B.age_days, B.age_budget_days)}` : ''}</h3>
        ${bargeLine()}${lockLine()}${canalLine()}
        <details class="mod-logistics-more"><summary>Rates by river, units</summary>${bargeTable()}${B.state === 'ok' ? src(B) : ''}${lockUnit}</details>`;
    }
    function usRoom() {
      const parts = [`<h3>Will it load on time ${chip(K.barge)} ${B.state === 'ok' ? chip(`week to ${dShort(B.week_ending)}`) : ''}</h3>`, bargeLine(), bargeTable()];
      if (B.state === 'ok') parts.push(`<details class="mod-logistics-more"><summary>USD/ton by river segment (${B.segments.length})</summary>${wrap(`<table class="mod-logistics-t"><thead><tr><th>Segment, week to ${dShort(B.per_ton_week)}</th><th class="r">USD/ton</th></tr></thead><tbody>${B.segments.map(s => `<tr><td>${esc(s.segment)}</td><td class="r"><span class="num">${fx(s.usd_per_ton, 2)}</span></td></tr>`).join('')}</tbody></table>`)}<p class="fine">${tidy(B.unit_ton_note)}</p></details>${src(B)}`);
      parts.push(`<h3>Locks ${chip(K.locks)}</h3>${lockLine()}`);
      if (LK.state === 'ok') {
        const lk = [];
        for (const rv of LK.rivers) {
          const busy = rv.rows.filter(r => r.pending || r.delay_min || r.flag.length);
          lk.push(busy.length ? wrap(`<table class="mod-logistics-t"><thead><tr><th>${esc(rv.river)}</th><th class="r">Waiting</th><th class="r">Avg delay, 24 h</th><th class="r">Read</th></tr></thead><tbody>${busy.map(r => `<tr><td>${esc(r.lock)}${r.flag.length ? ` ${chip('notice', 'chip--warn')}` : ''}</td><td class="r num">${ok(r.pending) ? f0(r.pending) : 'n/a'}</td><td class="r">${ok(r.delay_min) ? `<span class="num">${f0(r.delay_min)}</span><span class="unit">min</span>` : 'n/a'}</td><td class="r fine">${r.read_at ? hm(r.read_at) : 'n/a'}</td></tr>`).join('')}</tbody></table>`) : `<p class="fine">${esc(rv.river)}: no vessel waiting and no delay at any of ${f0(rv.locks)} locks.</p>`);
        }
        lk.push(`<p class="fine">Waiting is LPMS "pending arrivals"; the delay is the lock's average over the past 24 hours. Lock times are local. LPMS prints no unit for the delay; it is read as minutes, the unit of the USACE lock queue report. Flag rule: ${tidy(LK.flag_rule)}.</p>${src(LK)}`);
        parts.push(fold('Lock by lock', lk.join('')));
      }
      parts.push(`<h3>Panama Canal ${chip(K.canal)}</h3>${canalLine()}`);
      if (P.state === 'ok') {
        const pr = P.projection;
        parts.push(`<dl class="facts"><dt>Gatun Lake, ${dShort(P.lake.date)}</dt><dd>${ftx(P.lake.ft)}${ok(P.lake.chg_ft) ? ` <span class="fine">${P.lake.chg_ft > 0 ? '+' : ''}${fx(P.lake.chg_ft, 2)} ft since ${dShort(P.lake.ago_date)}</span>` : ''}</dd>
          <dt>Neopanamax max draft</dt><dd>${ft(pr.first.neo_ft)} ${dShort(pr.first.date)}${pr.first_cut ? ` · ${ft(pr.first_cut.neo_ft)} from ${dShort(pr.first_cut.date)}` : ''}${pr.low.neo_ft < (pr.first_cut ? pr.first_cut.neo_ft : pr.first.neo_ft) ? ` · ${ft(pr.low.neo_ft)} by ${dShort(pr.low.date)}` : ''}</dd>
          <dt>Panamax max draft</dt><dd>${ft(pr.first.panamax_ft)} ${dShort(pr.first.date)}${pr.last.panamax_ft !== pr.first.panamax_ft ? ` · ${ft(pr.last.panamax_ft)} ${dShort(pr.last.date)}` : ', flat to ' + dShort(pr.last.date)}</dd></dl>
          ${fold('Notices, rule, source', `<p class="fine">ACP: "${esc(pr.disclaimer)}"</p>
          ${P.notices.length ? `<ul class="mod-logistics-notes">${P.notices.slice(0, 4).map(n => `<li><span class="fine">${dShort(n.date)} ${esc(n.type)}</span> <a href="${safe(n.url)}" target="_blank" rel="noopener">${tidy(n.title)}</a></li>`).join('')}</ul>` : (P.notices_why ? NA(P.notices_why) : '')}
          <p class="fine">Flag rule: ${tidy(P.flag_rule)}. No public queue or waiting-time figure exists for the canal.</p>${src(P)}`)}`);
      }
      return parts.join('');
    }

    // ── Brazil: Paranaguá, Santos, ANEC ───────────────────────────────────────────────────────
    const PG = L.br.paranagua, SA = L.br.santos, AN = L.br.anec;
    // ANEC past its own age budget is withheld, not shown with a chip: a weekly schedule that old is not this week's.
    const anAge = AN.state === 'ok' ? ageAt(AN.as_of) : null;
    const anStale = AN.state === 'ok' && ok(anAge) && anAge > AN.age_budget_days;
    const anWhy = () => `newest report, week ${AN.week} (${esc(AN.current_week.period.label)}), is ${anAge} days old against its ${AN.age_budget_days}-day budget`;
    const prodPhrase = (tal, word) => ['beans', 'meal', 'oil'].filter(p => tal[p].vessels).map(p => `<span class="num">${f0(tal[p].vessels)}</span> ${ADJ[p]} ${tal[p].vessels === 1 ? 'vessel' : 'vessels'} (${ok(tal[p].tonnes) ? kt(tal[p].tonnes) : gap('a row has no tonnage')})`).join(', ') || `no soy vessel ${word}`;
    function pgLine() {
      if (PG.state !== 'ok') return `<p>Paranaguá: ${NA(PG.reason)}</p>`;
      const w = PG.wait, berthedN = PG.berthed.beans.vessels + PG.berthed.meal.vessels + PG.berthed.oil.vessels;
      return `<p class="mod-logistics-lede"><b>Paranaguá</b> ${prodPhrase(PG.queue, 'queued')} queued or announced${berthedN ? `; ${f0(berthedN)} berthed` : ''}.${ok(w.median_days) ? ` Arrived vessels have waited a median ${dd(w.median_days)}, longest ${dd(w.max_days)}.` : ''} <span class="fine">${hm(PG.as_of)} local</span> ${age(PG.age_days, PG.age_budget_days)}</p>`;
    }
    function saLine() {
      if (SA.state !== 'ok') return `<p class="fine">Santos: ${NA(SA.reason)}</p>`;
      return `<p><b>Santos</b> ${prodPhrase(SA.expected, 'listed')} listed to load${SA.arrival_passed ? `, ${f0(SA.arrival_passed)} with the arrival date already passed` : ''}. <span class="fine">Retrieved ${hm(SA.as_of)} UTC</span> ${age(SA.age_days, SA.age_budget_days)}</p>`;
    }
    function anLine() {
      if (AN.state !== 'ok') return `<p class="fine">ANEC: ${NA(AN.reason)}</p>`;
      if (anStale) return `<p class="fine">All ports ${chip(K.anec)} ${chip(`${anAge} days old`, 'chip--warn')}: ${NA(anWhy())}</p>`;
      const c = AN.current_week;
      return `<p class="fine">All ports ${chip(K.anec)} ${age(AN.age_days, AN.age_budget_days)}: ${kt(c.beans_t)} soybeans and ${kt(c.meal_t)} meal scheduled ${esc(c.period.label)} (ANEC week ${AN.week}, ${tidy(c.note).replace(/ \(.*\)/, '').toLowerCase()}).</p>`;
    }
    const chinaBR = () => `<p class="fine">China share: n/a, ${tidy(PG.state === 'ok' ? PG.china.reason : 'Paranaguá did not load')}${SA.state === 'ok' ? `; ${tidy(SA.china.reason)}` : ''}.</p>`;
    function pgTable() {
      if (PG.state !== 'ok') return '';
      return wrap(`<table class="mod-logistics-t"><thead><tr><th>Paranaguá vessel</th><th>Stage</th><th>Cargo</th><th class="r">Tonnes</th><th class="r">Arrived</th><th class="r">Waited</th></tr></thead><tbody>
        ${PG.vessels.map(v => `<tr><td>${esc(v.vessel)}</td><td class="fine">${esc(v.stage_words)}</td><td>${esc(PROD[v.product])}</td><td class="r">${t(v.tonnes)}</td><td class="r fine">${v.arrived ? dShort(v.arrived) : v.eta ? `ETA ${dShort(v.eta)}` : 'n/a'}</td><td class="r">${ok(v.wait_days) ? dd(v.wait_days) : '<span class="fine">n/a</span>'}</td></tr>`).join('')}
      </tbody></table>`) + `<p class="fine">Export corridor (grain berths) line-up, issued ${hm(PG.as_of)} local. Waited: ${tidy(PG.wait.how)}; for berthed vessels, arrival to berthing; for sailed vessels, arrival to sailing. Tonnes are APPA's planned cargo. Soybean oil loads at other berths and is not in this report.</p>`;
    }
    function saTable() {
      if (SA.state !== 'ok') return '';
      return wrap(`<table class="mod-logistics-t"><thead><tr><th>Santos vessel</th><th>Cargo</th><th class="r">Tonnes</th><th class="r">Arrival</th><th>Terminal</th></tr></thead><tbody>
        ${SA.vessels.map(v => `<tr><td>${esc(v.vessel)}</td><td>${esc(PROD[v.product])}</td><td class="r">${t(v.tonnes)}</td><td class="r fine">${dShort(v.arrival)}</td><td class="fine">${esc(v.terminal)}</td></tr>`).join('')}
      </tbody></table>`) + `<p class="fine">${tidy(SA.report)}. ${cap(tidy(SA.as_of_note))}. Waiting time: n/a, ${tidy(SA.wait.reason)}.</p>`;
    }
    function brBlock() {
      if (!els.br) return;
      els.br.innerHTML = `<h3>Line-ups ${chip(K.lineup)}</h3>${pgLine()}${saLine()}${anLine()}
        <details class="mod-logistics-more"><summary>Sections, sources, China</summary>
          ${PG.state === 'ok' ? `<p class="fine">Paranaguá report sections: ${Object.entries(PG.sections).map(([k, n]) => `${esc(k.toLowerCase())} ${f0(n)}`).join(', ')} (all cargoes). Sailed in the last 72 hours: ${prodPhrase(PG.sailed_72h, 'sailed')}.</p>${src(PG)}` : ''}
          ${SA.state === 'ok' ? src(SA, `; ${tidy(SA.as_of_note)}`) : ''}
          ${AN.state === 'ok' && !anStale ? `<p class="fine">ANEC ${esc(AN.month.name)} to date: ${kt(AN.month.beans_t)} soybeans, ${kt(AN.month.meal_t)} meal (${tidy(AN.month.note).toLowerCase()}). Prior week ${esc(AN.last_week.period.label)}: ${kt(AN.last_week.beans_t)} soybeans. ${tidy(AN.basis)}. ${tidy(AN.lag_note)}.</p>${src(AN)}` : ''}
          ${chinaBR()}
        </details>`;
    }
    const brRoom = () => `<h3>Line-ups ${chip(K.lineup)}</h3>${pgLine()}${PG.state === 'ok' ? fold(`Paranaguá, every vessel (${PG.vessels.length})`, pgTable() + src(PG)) : ''}${saLine()}${SA.state === 'ok' ? fold(`Santos, every vessel (${SA.vessels.length})`, saTable() + src(SA)) : ''}${anLine()}${AN.state === 'ok' ? fold('ANEC source', src(AN)) : ''}${chinaBR()}`;

    // ── Argentina: NABSA Up-River ─────────────────────────────────────────────────────────────
    const N = L.ar.nabsa;
    function arLine() {
      if (N.state !== 'ok') return `<p>${NA(N.reason)}</p>`;
      const U = N.up_river;
      const one = p => `<span class="num">${f0(U[p].vessels)}</span> ${ADJ[p]} ${U[p].vessels === 1 ? 'vessel' : 'vessels'}, ${kt(U[p].tonnes)}${p === 'beans' && U[p].rows ? `, ${U[p].china_rows === U[p].rows ? (U[p].rows === 1 ? 'to China' : 'all to China') : `${f0(U[p].china_rows)} of ${f0(U[p].rows)} loadings to China`}` : ''}`;
      const order = ['meal', 'oil', 'beans'].filter(p => U[p].rows);
      const st = p => { const s = U[p].by_state; return `${cap(PROD[p])}: ${kt(s.loading.tonnes)} loading, ${kt(s.waiting.tonnes)} waiting, ${kt(s.expected.tonnes)} expected${s.etf_only.rows ? `, ${kt(s.etf_only.tonnes)} with only an ETF printed` : ''}`; };
      return `<p class="mod-logistics-lede">${order.length ? order.map(one).join('; ') : 'No soy loading listed Up-River'}.</p>
        ${order.length ? `<p class="fine">${st(order[0])}.${ok(N.wait.max_days) ? ` Longest wait ${N.wait.place_named ? `since reaching ${esc(N.wait.max_place)}` : `since the arrival NABSA prints as "AT ${esc(N.wait.max_where)}"`}: ${dd(N.wait.max_days)}.` : ''}${N.departed.up_river_rows ? ` ${f0(N.departed.up_river_rows)} Up-River ${N.departed.up_river_rows === 1 ? 'row' : 'rows'} already past ETF left out.` : ''}</p>` : ''}`;
    }
    function arTable(all) {
      if (N.state !== 'ok') return '';
      const rows = all ? N.vessels : N.vessels.filter(v => N.up_river_ports.includes(v.port));
      return wrap(`<table class="mod-logistics-t"><thead><tr><th>Vessel</th><th>Port</th><th>Cargo</th><th class="r">Tonnes</th><th>Status</th><th>To</th></tr></thead><tbody>
        ${rows.map(v => `<tr><td>${esc(v.vessel)}</td><td>${esc(title(v.port))}<span class="mod-logistics-sub fine">${esc(v.terminal)}</span></td><td>${esc(PROD[v.product])}</td><td class="r">${t(v.tonnes)}</td><td class="fine">${esc(v.state)} <span class="mod-logistics-raw">${esc(v.status_raw)}</span></td><td>${v.dest && v.dest !== 'NOT AVAILABLE' ? esc(v.dest) : '<span class="fine">not named</span>'}</td></tr>`).join('')}
      </tbody></table>`);
    }
    const arNotes = () => N.state !== 'ok' ? '' : `<p class="fine">Up-River here is the NABSA port column ${N.up_river_ports.map(p => esc(title(p))).join(', ')}. States: loading is ${tidy(N.states.loading)}; ETF only is ${tidy(N.states.etf_only)}; waiting is ${tidy(N.states.waiting)}; expected is ${tidy(N.states.expected)}. Departed is ${tidy(N.states.departed)} (${f0(N.departed.rows)} soy ${N.departed.rows === 1 ? 'row' : 'rows'}, ${kt(N.departed.tonnes)}${N.departed.vessels.length ? `: ${N.departed.vessels.map(v => `${esc(v.vessel)} ETF ${dShort(v.etf)}`).join(', ')}` : ''}). Wait: ${tidy(N.wait.how)}. ${cap(tidy(N.year_note))}. Soy hull pellets (${f0(N.hulls_rows)} rows) and Uruguay ports are left out. ${f0(N.parse.unparsed)} of ${f0(N.parse.rows + N.parse.unparsed)} PDF rows could not be read.</p>${src(N)}`;
    function arBlock() {
      if (!els.ar) return;
      const U = N.state === 'ok' ? N.up_river : null;
      els.ar.innerHTML = `<h3>Up-River line-up ${chip(K.agency)} ${N.state === 'ok' ? `${chip(`${dShort(N.as_of)}, circular ${N.circular}`)} ${age(N.age_days, N.age_budget_days)}` : ''}</h3>${arLine()}
        ${U ? `<details class="mod-logistics-more"><summary>By product and destination</summary>
          ${wrap(`<table class="mod-logistics-t"><thead><tr><th>Up-River</th><th class="r">Loading</th><th class="r">ETF only</th><th class="r">Waiting</th><th class="r">Expected</th></tr></thead><tbody>${['beans', 'meal', 'oil'].map(p => `<tr><td>${cap(PROD[p])}</td>${['loading', 'etf_only', 'waiting', 'expected'].map(s => `<td class="r">${kt(U[p].by_state[s].tonnes)}</td>`).join('')}</tr>`).join('')}</tbody></table>`)}
          <p class="fine">Top named destinations: ${['meal', 'oil', 'beans'].map(p => `${PROD[p]} ${U[p].top_dest.length ? U[p].top_dest.map(([d, v]) => `${esc(title(d))} ${kt(v)}`).join(', ') : 'none named'}`).join('; ')}.</p>
          ${N.other_ports.filter(o => o.product === 'beans').length ? `<p class="fine">Soybeans at other Argentine ports: ${N.other_ports.filter(o => o.product === 'beans').map(o => `${esc(title(o.port))} ${kt(o.tonnes)}`).join(', ')}.</p>` : ''}
          ${arNotes()}</details>` : ''}`;
    }
    const arStates = () => { const U = N.up_river; return wrap(`<table class="mod-logistics-t"><thead><tr><th>Up-River</th><th class="r">Loading</th><th class="r">ETF only</th><th class="r">Waiting</th><th class="r">Expected</th></tr></thead><tbody>${['beans', 'meal', 'oil'].map(p => `<tr><td>${cap(PROD[p])}</td>${['loading', 'etf_only', 'waiting', 'expected'].map(s => `<td class="r">${kt(U[p].by_state[s].tonnes)}</td>`).join('')}</tr>`).join('')}</tbody></table>`); };
    const arRoom = () => `<h3>Line-up ${chip(K.agency)} ${N.state === 'ok' ? `${chip(`${dShort(N.as_of)}, circular ${N.circular}`)} ${age(N.age_days, N.age_budget_days)}` : ''}</h3>${arLine()}${N.state === 'ok' ? arStates() + fold(`Every vessel, all ports (${N.vessels.length})`, arTable(true)) + fold('States, wait rule, source', arNotes()) : ''}`;

    const blocks = [['us', usBlock], ['br', brBlock], ['ar', arBlock]];
    for (const [k, fn] of blocks) {
      try { fn(); } catch (e) { console.error(`logistics ${k}:`, e); if (els[k]) els[k].innerHTML = `<p class="reason">n/a: this block failed to render (${esc(e.message)}).</p>`; }
    }
    MW.remeasure();

    const ROOMS = { US: usRoom, BR: brRoom, AR: arRoom };
    function onRoom(iso) {
      if (!iso || !ROOMS[iso]) return;
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-logistics-room')) return;
      const sec = document.createElement('section');
      sec.className = 'mod-logistics-room';
      try { sec.innerHTML = ROOMS[iso](); } catch (e) { console.error('logistics room:', e); sec.innerHTML = `<h3>Line-ups</h3><p class="reason">n/a: this section failed to render (${esc(e.message)}).</p>`; }
      body.append(sec);
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room); // a room opened from the URL before this mod finished loading
  },
});
