/* Mirror World mod: paraguay. A Paraguay soybean price in the PY room, or the reason there is none.
   Data: data/paraguay.json, written by mods/export_paraguay.py. BCR prints USD/MT; nothing is converted. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'paraguay',
  async init(MW) {
    const { esc, tidy, dShort, dLong, f0, f1, ok, chip, age } = MW.h;
    let P = null, loadErr = null;
    try { P = await MW.json('paraguay'); } catch (e) { loadErr = e.message; }
    const NA = why => `<span class="reason">n/a: ${tidy(why || 'no reason recorded')}</span>`;
    const usd = v => ok(v) ? `<span class="num">${f1(v)}</span><span class="unit">USD/MT</span>` : '<span class="fine">none</span>';
    const host = u => { try { return new URL(u).host.replace(/^www\./, ''); } catch (e) { return u; } };

    function price(X) {
      if (!X || X.state !== 'ok') return `<p>${NA(X ? X.reason : 'no price block in this edition')}</p>`;
      if (ok(X.age_days) && X.age_days > X.age_budget_days)
        return `<p>${NA(`BCR table of ${dShort(X.as_of)}: ${X.age_days} days old, budget ${X.age_budget_days} days`)}</p>`;
      return `<div class="tablewrap"><table class="mod-paraguay-t"><thead><tr><th>Shipment</th><th class="r">FOB bid</th><th class="r">FOB offer</th></tr></thead><tbody>${X.cells.map(c => `<tr><td>${esc(c.ship_label || 'n/a')}</td><td class="r">${usd(c.bid_usd_mt)}</td><td class="r">${usd(c.offer_usd_mt)}</td></tr>`).join('')}</tbody></table></div>
        <p class="fine">${tidy(X.note)} Table of ${dLong(X.as_of)}.</p>`;
    }
    function checks() {
      const X = P.price, list = [];
      if (X && X.source) list.push(`<li><b>${esc(X.source.name)}</b>: ${X.state === 'ok' ? 'Paraguay quote printed' : 'Paraguay column blank'} on the table of ${dShort(X.source.table_date)}. <span class="fine">Fetched ${dShort(X.source.retrieved_at)}</span><br><a href="${esc(X.source.url)}" target="_blank" rel="noopener">${esc(host(X.source.url))}</a> <q>${esc(X.source.snippet)}</q></li>`);
      (P.checks || []).forEach(c => list.push(`<li><b>${esc(c.name)}</b>: ${tidy(c.finding)}. <span class="fine">Fetched ${dShort(c.retrieved_at)}</span><br><a href="${esc(c.url)}" target="_blank" rel="noopener">${esc(host(c.url))}</a></li>`));
      return `<details class="mod-paraguay-more"><summary>What is checked each edition</summary><ul class="mod-paraguay-src">${list.join('')}</ul>
        <p class="fine">Also tried once and not repeated: UN Comtrade monthly (no 2026 rows for Paraguay), Agrofy Paraguay (host does not resolve), Valor Agro, ABC and 5Días (articles only, no dated price series). News articles are one-off and are not used as a price.</p></details>`;
    }
    function onRoom(iso) {
      if (iso !== 'PY') return;
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-paraguay-room')) return;
      const sec = document.createElement('section');
      sec.className = 'mod-paraguay-room'; sec.dataset.place = 'price';
      try {
        if (loadErr) sec.innerHTML = `<h3>Soybean price</h3><p>${NA(`the Paraguay edition did not load (${loadErr})`)}</p>`;
        else {
          const X = P.price, okX = X && X.state === 'ok';
          sec.innerHTML = `<h3>Soybean price ${okX ? `${chip(X.kind)} ${chip(dShort(X.as_of))} ${age(X.age_days, X.age_budget_days)}` : ''}</h3>${price(X)}${checks()}`;
        }
      } catch (e) {
        sec.innerHTML = `<h3>Soybean price</h3><p>${NA(`could not render (${e.message})`)}</p>`;
        console.error('mod paraguay:', e);
      }
      body.append(sec);
      sec.addEventListener('toggle', () => MW.remeasure(), true);
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room);
  },
});
