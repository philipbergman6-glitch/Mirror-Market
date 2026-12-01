/* Mirror World mod: intraday. Owned by the "intraday" tab. Contract: mods/README.md.
   A delayed intraday board strip in the masthead, beside the edition stamp. A labelled add-on:
   it never touches a core number, and the edition stays the daily edition.
   Data: data/intraday.json, written every 5 min by mods/intraday_feed.py (Yahoo 15-minute bars).
   The page re-reads it every 60 s. A missing, failed or stale (> 30 min) file hides the whole strip:
   the edition is daily, not live. When fresh it is labelled as trade after this edition, not part of it.
   Hosted (the site's front page marks #world-front data-intraday-feed="none"): no feed runs beside the
   page (MW.hosted) and the edition bundle ships no data/intraday.json, so the strip stays off and no
   request is made (QA m1: it only ever 404ed). The hosted wording below (retrieval time, "feed not
   running on this site", no growing delay counter) is kept for the day a bundle ships a frozen file
   and this guard is lifted. Standalone (no marker) is unchanged. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'intraday',
  async init(MW) {
    const el = document.getElementById('mod-intraday');
    if (!el) return;
    const { esc, tidy, fx, ok, chip, dShort } = MW.h;
    const POLL_MS = 60e3, STALE_MS = 30 * 60e3;
    const HOSTED = MW.hosted;
    const DP = { beans: 2, meal: 1, oil: 2, corn: 2, palm: 2, BRL: 4, CNY: 4 };
    const TZ = { CBOT: ['America/Chicago', 'CT'], CME: ['America/Chicago', 'CT'], FX: ['UTC', 'UTC'] };
    const parts = (iso, tz) => Object.fromEntries(new Intl.DateTimeFormat('en-GB', { timeZone: tz, weekday: 'short', day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).formatToParts(new Date(iso)).map(p => [p.type, p.value]));
    // "12:04 CT", with the day added when it is not today on that clock.
    const when = (iso, venue = 'CBOT') => {
      const [tz, ab] = TZ[venue] || TZ.CBOT, p = parts(iso, tz), n = parts(new Date().toISOString(), tz);
      const day = p.day === n.day && p.month === n.month ? '' : ` ${p.weekday} ${p.day} ${p.month}`;
      return `${p.hour}:${p.minute} ${ab}${day}`;
    };
    const num = (v, dp) => `<span class="num">${fx(v, dp)}</span>`;
    const sgn = (v, dp) => ok(v) ? `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : v < 0 ? '−' : ''}${fx(Math.abs(v), dp)}</span>` : '';
    const unitOf = r => `<span class="unit">${esc(r.unit)}</span>`;
    const conOf = r => r.contract?.yahoo_front ? ` <span class="mod-intraday-con">${esc(r.contract.yahoo_front.replace(/-20(\d\d)$/, '-$1'))}</span>` : '';
    const mins = iso => Math.max(0, Math.round((Date.now() - Date.parse(iso)) / 60e3));

    el.innerHTML = `<div class="mod-intraday-strip"><span class="mod-intraday-tag">Overnight<span class="mod-intraday-tr"> trade</span><span class="mod-intraday-not"> · not part of this edition</span></span><span class="mod-intraday-line" data-line>Loading the intraday strip…</span>
      <button type="button" class="mod-intraday-more" aria-expanded="false" aria-controls="mod-intraday-panel" hidden>More</button></div>
      <div class="mod-intraday-panel" id="mod-intraday-panel" role="region" aria-label="Overnight trade, delayed, not part of this edition" hidden></div>`;
    el.hidden = true;  // shown only once a fresh file has been read
    const line = el.querySelector('[data-line]'), btn = el.querySelector('.mod-intraday-more'), panel = el.querySelector('.mod-intraday-panel');
    btn.addEventListener('click', () => { const open = panel.hidden; panel.hidden = !open; btn.setAttribute('aria-expanded', String(open)); });
    document.addEventListener('keydown', e => { if (e.key === 'Escape' && !panel.hidden) { panel.hidden = true; btn.setAttribute('aria-expanded', 'false'); btn.focus(); } });
    document.addEventListener('click', e => { if (!panel.hidden && !el.contains(e.target)) { panel.hidden = true; btn.setAttribute('aria-expanded', 'false'); } });

    // One instrument → { head: short strip text, cells: panel row }
    function read(r) {
      const dp = DP[r.short] ?? 2, v = r.venue;
      if (r.state === 'no_bars' || r.state === 'error' || !ok(r.last)) {
        return { live: false, head: `${esc(r.label)}: <b class="mod-intraday-na">n/a</b>`, price: '<span class="withheld"><b>n/a</b></span>', status: `<span class="reason">n/a: ${tidy(r.reason || 'no bar')}</span>` };
      }
      const chg = ok(r.change) ? `${sgn(r.change, dp)} <span class="fine">vs ${esc(dShort(r.base.date))}</span>` : '';
      const t = when(r.as_at_utc, v);
      // Hosted: no age counter; the bar's own time is the fact, the read time is said once.
      const status = r.state === 'open' ? (HOSTED ? `last bar ${esc(t)}` : `${esc(t)} · delayed ~${mins(r.as_at_utc)} min`)
        : r.state === 'no_new_bar' ? `no new bar since ${esc(t)}`
        : `closed, last at ${esc(t)}`;
      const tShort = t.replace(/ (\d+) \w{3}$/, '');  // "12:04 CT Fri" for the phone line
      const short = r.state === 'open' ? (HOSTED ? `last bar ${esc(tShort)}` : `${esc(tShort)} · ~${mins(r.as_at_utc)} min late`)
        : r.state === 'no_new_bar' ? `no bar since ${esc(tShort)}` : `closed ${esc(tShort)}`;
      return { live: !HOSTED && r.state === 'open', price: `${num(r.last, dp)}${unitOf(r)}`, chg, status, short };
    }
    function rowHtml(r) {
      const x = read(r), c = r.contract;
      const notes = [];
      if (r.change_reason) notes.push(tidy(r.change_reason));
      if (c && c.same_as_edition_leg === false) notes.push(`Yahoo's front is ${esc(c.yahoo_front)}; the edition's leg is ${esc(c.edition_leg)}.`);
      if (r.base && r.base.is_edition_leg === false) notes.push(`Roll: the edition's continuous ${esc(dShort(r.base.date))} close was ${r.base.edition_leg_contract ? esc(r.base.edition_leg_contract) : 'another contract'}, so this compares ${esc(c?.yahoo_front || 'the same contract')} with itself.`);
      if (r.session && ok(r.session.low) && ok(r.session.high)) notes.push(`${esc(dShort(r.session.date))} range ${fx(r.session.low, DP[r.short] ?? 2)} to ${fx(r.session.high, DP[r.short] ?? 2)}${r.session.ticker && r.session.ticker !== r.ticker ? ` (${esc(r.session.ticker)} bars)` : ''}.`);
      else if (r.session?.reason) notes.push(`Session range n/a: ${tidy(r.session.reason)}.`);
      return `<tr><th scope="row">${esc(r.label)}${conOf(r)}<small>${esc(r.ticker)}</small></th>
        <td class="mod-intraday-px">${x.price}${x.chg ? `<br>${x.chg}` : ''}</td>
        <td class="mod-intraday-st"><span class="mod-intraday-dot${x.live ? ' is-live' : ''}" aria-hidden="true"></span>${x.status}${notes.length ? `<span class="fine mod-intraday-note">${notes.join(' ')}</span>` : ''}</td></tr>`;
    }

    function render(J, err) {
      const gen = J && Date.parse(J.generated_at);
      // Missing, failed or stale: the strip is not shown at all (no message, no old number).
      // Hosted: never hidden for age (the read time is shown instead); standalone: hidden after 30 min.
      if (!J || J.feed?.state !== 'ok' || !ok(gen) || (!HOSTED && Date.now() - gen > STALE_MS)) {
        el.hidden = true; panel.hidden = true; btn.setAttribute('aria-expanded', 'false');
        el.dataset.state = !J || J.feed?.state !== 'ok' ? 'off' : 'stale';
        if (err) console.info('intraday strip hidden:', err);
        return;
      }
      el.hidden = false;
      const rows = J.instruments || [], lead = rows.find(r => r.short === 'beans') || rows[0];
      const x = read(lead);
      const gotAt = esc(when(J.generated_at, 'CBOT'));  // the feed's own retrieval time (mods/README: "retrieved")
      // Phones keep two lines: the bar time moves to the panel and the note shortens.
      const hostedNote = HOSTED ? ` <span class="mod-intraday-st mod-intraday-long">· retrieved ${gotAt} · feed not running on this site</span><span class="mod-intraday-st mod-intraday-short">· retrieved ${gotAt} · feed not running here</span>` : '';
      line.innerHTML = x.head ? x.head
        : `<span><span class="mod-intraday-dot${x.live ? ' is-live' : ''}" aria-hidden="true"></span><span class="mod-intraday-name"><span class="mod-intraday-venue">${esc(lead.venue)} </span>${esc(lead.short)}</span>${conOf(lead)}</span> <span>${x.price}</span> ${ok(lead.change) ? `<span title="vs ${esc(dShort(lead.base.date))} stored close">${sgn(lead.change, DP[lead.short] ?? 2)}</span>` : ''} <span class="mod-intraday-st mod-intraday-long">· ${x.status}</span>${HOSTED ? '' : `<span class="mod-intraday-st mod-intraday-short">· ${x.short}</span>`}`;
      line.innerHTML += hostedNote;
      el.dataset.state = HOSTED ? 'snapshot' : x.live ? 'open' : 'closed';
      btn.hidden = false;
      btn.innerHTML = `<span class="mod-intraday-count">${rows.length - 1} more</span><span class="mod-intraday-caret" aria-hidden="true">▾</span>`;
      btn.setAttribute('aria-label', `Show ${rows.length - 1} more instruments`);
      panel.innerHTML = `<div class="mod-intraday-head"><b>Overnight trade, delayed</b> ${chip('not part of this edition')} ${chip(J.kind_label)} ${chip(J.feed.interval + ' bars')}</div>
        <div class="mod-intraday-scroll"><table class="mod-intraday-table"><tbody>${rows.map(rowHtml).join('')}</tbody></table></div>
        <p class="fine">${tidy(J.caveat)} Prices in each venue's own unit. Change is against the same contract's stored daily close (FX: the same source). ${HOSTED
          ? `Retrieved by the feed once, at ${gotAt}. The feed does not run on this site, so this is that one retrieval and it is never refreshed.`
          : `Refreshed by the feed every ${Math.round(J.feed.every_s / 60)} min, last at ${gotAt}; this page checks every minute.`} Source: ${esc(J.feed.source)}.</p>`;
    }

    // Hosted: nothing ships data/intraday.json to the site (world.build skips the intraday step, and no
    // feed runs beside the page), so a request could only 404 into the console. The strip stays off.
    if (HOSTED) { el.dataset.state = 'off'; return; }
    let last = null, lastErr = null;
    async function poll() {
      try {
        const r = await fetch(`${MW.base}data/intraday.json`, { cache: 'no-store' });
        if (!r.ok) throw new Error(`data/intraday.json ${r.status}`);
        last = await r.json(); lastErr = null;
      } catch (e) { last = null; lastErr = e.message; }
      render(last, lastErr);
    }
    await poll();
    if (!HOSTED) setInterval(poll, POLL_MS);
  },
});
