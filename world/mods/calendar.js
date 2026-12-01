/* Mirror World mod: calendar. "Coming up": the next release of each source within 14 days.
   Contract: see mods/README.md. Data: data/calendar.json, written by mods/export_calendar.py from
   analysis.futures.events.build_calendar / events_within. Nothing here computes a release date.
   "Today" is the viewer's own local date (browser clock, local time zone); the edition date
   (MW.D.generated_at) stays separate and only checks that the calendar file matches the edition. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'calendar',
  async init(MW) {
    const el = document.getElementById('mod-calendar');
    if (!el) return;
    const { esc, tidy, dShort, dLong, chip, withheldLine, DOW } = MW.h;
    const day = iso => `${DOW[new Date(iso + 'T00:00:00Z').getUTCDay()]} ${dShort(iso)}`;
    const addDays = (iso, n) => new Date(Date.parse(iso + 'T00:00:00Z') + n * 864e5).toISOString().slice(0, 10);
    const na = reason => { el.innerHTML = `<h3 class="mod-calendar-h">Coming up</h3>${withheldLine({ reason })}`; MW.remeasure(); };

    let C;
    try { C = await MW.json('calendar'); } catch (e) { return na(`the release calendar did not load (${e.message})`); }
    if (!Array.isArray(C.events)) return na('the calendar file has no event list');
    const edition = String(MW.D.generated_at || '').slice(0, 10);
    if (!edition) return na('the edition has no date');
    if (C.as_of !== edition) return na(`the calendar was built for ${dLong(C.as_of)}, the edition is ${dLong(edition)}; rebuild it before reading the dates`);
    // The viewer's local calendar day (en-CA formats as YYYY-MM-DD), never earlier than the edition.
    const local = new Intl.DateTimeFormat('en-CA', { year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
    const today = local > edition ? local : edition;
    const tomorrow = addDays(today, 1), end = addDays(edition, C.window_days);
    if (today > end) return na(`this calendar covers ${dShort(edition)} to ${dShort(end)}; it needs a newer edition`);
    const past = C.events.filter(e => e.expected_date < today);
    const events = C.events.filter(e => e.expected_date >= today);

    // Where each report's data shows on the globe. Labels are read from core's own route,
    // so a renamed or removed stop drops the link instead of pointing nowhere; MW.go travels there.
    const STOP = { inspections: 'flow', export_sales: 'flow', cot: 'hedge', ec_oilseeds: 'ring' };
    const routeLink = go => document.querySelector(`#route a[data-go="${go}"]`);
    const link = k => {
      if (k === 'wasde') return '<button type="button" class="mod-calendar-go" data-room="US" title="USDA PSD balance-sheet lines, in every country room">Balance sheets in the rooms</button>';
      const a = STOP[k] && routeLink(STOP[k]);
      return a ? `<button type="button" class="mod-calendar-go" data-calendar-go="${esc(STOP[k])}">${esc(a.textContent.trim())}</button>` : '';
    };
    const conf = c => String(c || 'n/a').replace(/_/g, ' '); // the module's own value, as the workstation prints it
    const item = e => `<li class="mod-calendar-ev" title="${esc(e.cadence)}">
        <span class="mod-calendar-name">${esc(e.name)}</span>
        <span class="mod-calendar-pub">${esc(e.agency)}</span>
        ${chip(conf(e.confidence))}
        ${e.stale && e.observed_age_days != null ? chip(`our newest data ${e.observed_age_days} days old`, 'chip--warn') : ''}
        ${e.external_only ? chip('external, values not ingested') : ''}
        ${link(e.key)}
        ${e.seasonal_note ? `<span class="mod-calendar-note">${tidy(e.seasonal_note)}</span>` : ''}
      </li>`;

    const byDay = {};
    for (const e of events) (byDay[e.expected_date] ||= []).push(e);
    const days = [];
    for (let i = 0; addDays(today, i) <= end; i++) {
      const d = addDays(today, i);
      if (byDay[d] || d === today || d === tomorrow) days.push(d);
    }
    const dayRow = d => {
      const tag = d === today ? 'Today' : d === tomorrow ? 'Tomorrow' : '';
      const list = byDay[d] || [];
      return `<li class="mod-calendar-day${tag ? ' is-' + tag.toLowerCase() : ''}">
        <p class="mod-calendar-date">${tag ? `<b>${tag}</b> ` : ''}${day(d)}</p>
        ${list.length ? `<ul>${list.map(item).join('')}</ul>` : '<p class="mod-calendar-none">No release scheduled.</p>'}
      </li>`;
    };

    // One headline idea: what lands tomorrow (or next), and the dates set by their publisher.
    const tmr = byDay[tomorrow] || [];
    const next = events.find(e => e.expected_date > today);
    const pubs = events.filter(e => e.confidence === 'published_schedule');
    const lead = [
      tmr.length ? `Tomorrow: ${tmr.map(e => esc(e.name)).join(', ')}.`
        : next ? `Next: ${esc(next.name)}, ${day(next.expected_date)}.` : 'No release falls in the window.',
      pubs.length === 1 ? `${esc(pubs[0].name)} ${day(pubs[0].expected_date)} is the only date here set by its publisher; the rest are cadence estimates.`
        : pubs.length > 1 ? `Set by their publishers: ${pubs.map(e => `${esc(e.name)} ${day(e.expected_date)}`).join(', ')}; the rest are cadence estimates.` : '',
    ].filter(Boolean).join(' ');

    const later = (C.later || []).map(l => `${esc(l.name)}, ${esc(l.agency)}, ${dShort(l.expected_date)} (${esc(conf(l.confidence))})`);
    const undated = (C.no_date_within_lookahead || []).map(s => `${esc(s.name)}, ${esc(s.agency)}`);
    const unconfirmed = (C.unconfirmed || []).map(u => `${esc(u.name)}, ${esc(u.agency)}: ${esc(u.reason)}${u.context ? ` (${esc(u.context)})` : ''}`);
    const present = [...new Set(events.map(e => e.confidence))];
    // Layers the exporter refreshed for the "our newest data" check. A failure, or a file that
    // does not record the refresh at all, is an n/a line with its reason, never silence. ok null
    // is "not asked" (a --no-refresh build): nothing failed, the dates are the edition DB's own.
    const refreshNa = !Array.isArray(C.refresh)
      ? [withheldLine({ reason: 'this calendar file does not record whether its observation layers were refreshed' })]
      : C.refresh.filter(r => r.ok === false).map(r => withheldLine({ reason: `the refresh of ${r.layer} failed on this export (${r.reason || 'no reason recorded'}), so its observation dates and stale flags are from the older snapshot` }));
    const legend = present.filter(c => C.legend?.[c]).map(c => `${chip(conf(c))} ${tidy(C.legend[c])}`).join(' ');

    el.innerHTML = `
      <h3 class="mod-calendar-h">Coming up <span class="chip">${day(today)} to ${dShort(end)}</span></h3>
      <p class="mod-calendar-lead">${lead}</p>
      <ol class="mod-calendar-days">${days.map(dayRow).join('')}</ol>
      ${unconfirmed.length ? `<p class="fine mod-calendar-later">${unconfirmed.join('; ')}.</p>` : ''}
      <p class="fine mod-calendar-later">${today !== edition ? `Today is your local date; dates are from the ${dShort(edition)} edition${past.length ? `, so ${past.length} earlier release${past.length > 1 ? 's are' : ' is'} not shown` : ''}. ` : ''}The next release of each source.${later.length ? ` After ${dShort(end)}: ${later.join('; ')}.` : ''}${undated.length ? ` No date in the next ${esc(String(C.lookahead_days))} days: ${undated.join('; ')}.` : ''}</p>
      ${refreshNa.join('')}
      ${legend ? `<p class="fine mod-calendar-legend">${legend}</p>` : ''}
      <p class="fine mod-calendar-legend">A schedule is not evidence of publication. Exchange closures and holidays: n/a, ${tidy(C.closures?.reason || 'not in this calendar')}.</p>`;

    el.addEventListener('click', ev => {
      const b = ev.target.closest('[data-calendar-go]'); if (b) MW.go(b.dataset.calendarGo);
    });
    MW.remeasure();
  },
});
