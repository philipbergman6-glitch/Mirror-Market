/* Mirror World mod: policy. "Policy clock": dated deadlines that change what a cargo is worth or
   whether it can land. Owned by the "policy" tab. Renders only into #mod-policy (Arrival stop) and
   appends .mod-policy-room to #room-body for CN and US. Contract: mods/README.md.
   Data: data/policy.json, written by mods/export_policy.py, which checks each publisher live and
   keeps the URL, retrieval time and a verbatim snippet. Days to go are the exporter's, counted
   from the day it checked (P.as_of); this file computes no date and converts no unit. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'policy',
  async init(MW) {
    const el = document.getElementById('mod-policy');
    if (!el) return;
    const { esc, tidy, dShort, dLong, chip, ok, withheldLine, DOW } = MW.h;
    const H = '<h3 class="mod-policy-h">Policy clock</h3>';
    const na = reason => { el.innerHTML = `${H}${withheldLine({ reason })}`; MW.remeasure(); };

    let P;
    try { P = await MW.json('policy'); } catch (e) { return na(`the policy file did not load (${e.message})`); }
    if (P.state !== 'ok' || !Array.isArray(P.items)) return na(P.reason || 'the policy file has no item list');

    const NEAR = P.near_days || 21;
    const edition = String(MW.D.generated_at || '').slice(0, 10);
    const day = iso => `${DOW[new Date(iso + 'T00:00:00Z').getUTCDay()]} ${dShort(iso)}`;
    // "29 Nov 21:43 UTC" from an ISO timestamp, as the exporter recorded it. A date-only value stays a date.
    const when = ts => {
      const s = String(ts || '');
      const m = s.match(/^(\d{4}-\d\d-\d\d)T(\d\d:\d\d)/);
      return m ? `${dShort(m[1])} ${m[2]} UTC` : s ? esc(s) : 'n/a';
    };
    const pct = v => (ok(v) ? `<span class="num">${(+v).toLocaleString('en-US', { maximumFractionDigits: 2 })}</span><span class="unit">%</span>` : '<span class="withheld"><b>n/a</b></span>');
    const mt = v => (ok(v) ? `<span class="num">${(v / 1e6).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}</span><span class="unit">Mt</span>` : '<span class="withheld"><b>n/a</b></span>');
    const togo = d => d === 0 ? 'today' : d === 1 ? 'tomorrow' : d > 1 ? `${d} days` : `${-d} days ago`;
    const host = u => { try { return new URL(u).hostname.replace(/^www\./, ''); } catch { return u; } };
    const link = u => /^https?:\/\//.test(u || '') ? `<a href="${esc(u)}" target="_blank" rel="noopener">${esc(host(u))}</a>` : `<span class="mod-policy-path">${esc(u)}</span>`;

    const live = P.items.filter(i => i.state === 'ok');
    const dated = live.filter(i => ok(i.days_to_go)).sort((a, b) => a.days_to_go - b.days_to_go || a.id.localeCompare(b.id));
    const undated = live.filter(i => !ok(i.days_to_go));
    const down = P.items.filter(i => i.state !== 'ok');

    // ── the status line under each title: what today's check found, with its time ──
    function status(i) {
      const s = i.status || {};
      const at = `checked ${when(s.checked_at)}`;
      if (i.id === 'gmo') {
        if (s.state === 'renewal_posted') {
          const part = s.not_renewed && s.not_renewed.length ? `; not yet renewed: ${s.not_renewed.map(esc).join(', ')}` : '';
          return `${chip('renewal posted', 'chip--ok')} Renewal posted on ${dLong(s.date)}${part}. <span class="mod-policy-at">${at}</span>`;
        }
        return `No renewal posted yet <span class="mod-policy-at">(${at})</span>`;
      }
      if (s.state === 'new_notice') {
        const lc = s.last_change || {};
        const what = lc.new_titles && lc.new_titles.length ? `: ${lc.new_titles.slice(0, 2).map(esc).join('; ')}` : '';
        return `${chip('new notice', 'chip--warn')} The publisher's list changed${lc.at ? ` (seen ${when(lc.at)})` : ''}${what}. Read it before relying on this line. <span class="mod-policy-at">${at}</span>`;
      }
      if (s.state === 'newer_action' && s.newer && s.newer.length) {
        const n = s.newer[0];
        return `${chip('newer action', 'chip--warn')} ${esc(n.type)}, ${dLong(n.date)}: ${esc(n.title)}. <span class="mod-policy-at">${at}</span>`;
      }
      const quiet = { tariff: 'No new notice on the tariff list', mfn: 'No 2027 schedule posted yet', rfs: 'No newer Federal Register action',
        deal: 'No newer China fact sheet', ar_dex: 'InfoLEG lists no amendment', eudr: 'Key dates unchanged' }[i.id] || 'No change';
      return `${quiet} <span class="mod-policy-at">(${at})</span>`;
    }

    // ── what sits behind the disclosure: verbatim snippet, figures, sources ──
    function detail(i) {
      const parts = [];
      if (i.why) parts.push(`<p class="mod-policy-why"><b>Why it matters</b> <span class="fine">(our reading)</span> ${tidy(i.why)}</p>`);
      if (i.id === 'gmo') {
        parts.push(`<p>${tidy(i.context)}</p>`);
        parts.push(`<p class="fine">Certificates valid to 16 Dec 2026: ${i.certs.map(c => `<span class="mod-policy-ev">${esc(c.event)}</span>`).join(', ')}.</p>`);
        parts.push(`<p class="fine">Newest list on the MARA column: ${esc(i.newest_list.title)}, posted ${dLong(i.newest_list.posted)}.</p>`);
      }
      if (i.rate) {
        parts.push(`<dl class="facts mod-policy-facts"><dt>Rate in force${i.rate.build ? `, ${esc(i.rate.build)}` : ''}</dt><dd>${pct(i.rate.pct)} <span class="fine">${esc(String(i.rate.unit).replace(/^%\s*/, ''))}</span> ${chip(i.rate.kind)} <span class="fine">repo entry to ${dShort(i.rate.expires_on)}</span></dd></dl>`);
        if (i.rate.caveat) parts.push(`<p class="fine">${tidy(i.rate.caveat)}.</p>`);
      }
      if (i.id === 'tariff') parts.push(`<p class="fine">The end time is two months from the stated start; the notice gives the period, not the end date. MOF list hash ${esc(i.list.hash)}, newest item ${esc(i.list.newest.title)} (${dShort(i.list.newest.date)}).</p>`);
      if (i.canada) parts.push(`<p class="fine">Same date: ${esc(i.canada.number)} keeps China's 100% tariff on Canadian rapeseed meal and cake (油渣饼) off until ${dLong(i.canada.until)}.</p>`);
      if (i.progress) {
        const g = i.progress;
        parts.push(`<dl class="facts mod-policy-facts">
          <dt>Shipped to China, weeks ending ${dShort(g.first_week)} to ${dShort(g.last_week)}</dt><dd>${ok(g.shipped_mt) ? mt(g.shipped_mt) : `<span class="reason">n/a: ${tidy(g.why.shipped_mt)}</span>`} ${chip(g.kind)}</dd>
          <dt>Sold, not yet shipped, week to ${dShort(g.outstanding_week)}</dt><dd>${mt(g.outstanding_mt)} ${chip(g.kind)}</dd>
        </dl><p class="fine">${tidy(g.note)} The two figures are not added here.</p>`);
      }
      if (i.rates) {
        const r = i.rates;
        parts.push(`<p class="fine">Beans ${pct(r.beans_now)} now, ${pct(r.beans_jan27)} from Jan 2027, ${pct(r.beans_dec27)} from Dec 2027, ${pct(r.beans_dec28)} from Dec 2028; meal and crude oil ${pct(r.meal_oil_now)}, ${pct(r.meal_oil_jan27)}, ${pct(r.meal_oil_dec27)}, ${pct(r.meal_oil_dec28)}. All ${esc(r.unit)}, by the shipment start date declared on the DJVE.</p>`);
        if (i.status.annex_note) parts.push(`<p class="reason">${tidy(i.status.annex_note)}</p>`);
        if (i.modified && i.modified.state === 'n/a') parts.push(withheldLine(i.modified));
      }
      if (i.status && i.status.reg_note) parts.push(`<p class="reason">${tidy(i.status.reg_note)}</p>`);
      if (i.status && i.status.china_sheets && i.status.china_sheets.length) parts.push(`<p class="fine">Newest China fact sheet: ${esc(i.status.china_sheets[0].title)} (${dShort(i.status.china_sheets[0].date)}${i.status.china_sheets[0].soy ? '' : ', sets no soybean tonnage'}).</p>`);
      parts.push(`<ul class="mod-policy-srcs">${(i.sources || []).map(s => `<li><span class="mod-policy-sn">${esc(s.name)}</span> ${link(s.url)} <span class="fine">retrieved ${when(s.retrieved_at)}</span><q${s.lang ? ` lang="${esc(s.lang)}"` : ''}>${esc(s.snippet)}</q></li>`).join('')}</ul>`);
      parts.push(`<p class="fine">Watched daily: ${esc(i.watch)}.</p>`);
      return parts.join('');
    }

    const row = i => {
      const near = i.days_to_go >= 0 && i.days_to_go <= NEAR;
      const extra = i.id === 'ar_dex' && document.querySelector('#route a[data-go="origins"]')
        ? ' <button type="button" class="mod-policy-go" data-policy-go="origins">Full table in Origins</button>' : '';
      return `<li class="mod-policy-item${near ? ' is-near' : ''}" data-policy="${esc(i.id)}">
        <p class="mod-policy-when"><span class="mod-policy-date">${day(i.date)}</span><span class="mod-policy-togo">${togo(i.days_to_go)}</span>${i.time_note ? `<span class="mod-policy-tn">${esc(i.time_note)}</span>` : ''}</p>
        <div class="mod-policy-body">
          <p class="mod-policy-title">${esc(i.title)} ${chip(i.kind)}${near ? ` ${chip(`within ${NEAR} days`, 'chip--warn')}` : ''}</p>
          <p class="mod-policy-line">${tidy(i.line)}${extra}</p>
          <p class="mod-policy-status">${status(i)}</p>
          <details class="mod-policy-more"><summary>Source and detail</summary>${detail(i)}</details>
        </div>
      </li>`;
    };

    const near = dated.filter(i => i.days_to_go >= 0 && i.days_to_go <= NEAR);
    const first = dated.find(i => i.days_to_go >= 0);
    const lead = first
      ? `Next, ${first.days_to_go === 0 ? 'today' : `in ${togo(first.days_to_go)}`} (${day(first.date)}): ${esc(first.title)}. ${near.length} of ${dated.length} deadlines fall within ${NEAR} days.`
      : 'No dated deadline is ahead.';
    const ageNote = edition && P.as_of !== edition ? ` ${chip(`checked ${dShort(P.as_of)}, edition ${dShort(edition)}`, 'chip--warn')}` : '';

    el.innerHTML = `${H.replace('</h3>', ` <span class="chip">checked ${when(P.checked_at)}</span>${ageNote}</h3>`)}
      <p class="mod-policy-lead">${lead}</p>
      <ol class="mod-policy-list">${dated.map(row).join('')}</ol>
      ${undated.map(i => `<p class="reason">${esc(i.title)}: n/a: ${tidy(i.date_why || 'no date in the source')}.</p>`).join('')}
      ${down.map(i => `<p class="reason">${esc(i.title || i.id)}: n/a: ${tidy(i.reason)}${i.last_ok ? `. Last good check ${when(i.last_ok.status?.checked_at)}${i.last_ok.date ? `, when the date read ${dLong(i.last_ok.date)}` : ''}` : ''}.</p>`).join('')}
      <p class="fine mod-policy-foot">Days to go count from ${dLong(P.as_of)}, the day of the check. Dates are the publisher's calendar date in its own country. Each line is re-read from its publisher on every edition.</p>`;
    el.addEventListener('click', e => { const b = e.target.closest('[data-policy-go]'); if (b) MW.go(b.dataset.policyGo); });
    el.addEventListener('toggle', () => MW.remeasure(), true);
    MW.remeasure();

    // ── country rooms: CN and US get their own deadlines ──
    function onRoom(iso) {
      if (iso !== 'CN' && iso !== 'US') return;
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-policy-room')) return;
      const mine = dated.filter(i => (i.countries || []).includes(iso));
      if (!mine.length) return;
      body.insertAdjacentHTML('beforeend', `<section class="mod-policy-room"><h3>Policy clock</h3>
        <ul class="mod-policy-rlist">${mine.map(i => `<li${i.days_to_go >= 0 && i.days_to_go <= NEAR ? ' class="is-near"' : ''}>
          <span class="mod-policy-rdate">${day(i.date)} · ${togo(i.days_to_go)}</span>
          <span class="mod-policy-rtitle">${esc(i.title)}</span> ${chip(i.kind)}
          <span class="mod-policy-rstatus">${status(i)}</span>
        </li>`).join('')}</ul>
        <p class="fine">Sources and verbatim text in the policy clock at Arrival.</p></section>`);
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room); // a room opened from the URL before this mod finished loading
  },
});
