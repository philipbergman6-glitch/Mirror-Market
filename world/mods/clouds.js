/* Mirror World mod: clouds (#710). The day's NASA satellite clouds over the real Earth, dated, or why not.
   Renders only into #mod-clouds and one cloud shell over the globe (a child of the globe mesh; no globe.gl
   data layer). Data: data/clouds.json + data/clouds.webp, written by mods/export_clouds.py from NASA GIBS
   during the morning build (world/clouds.py). The page never calls NASA: it draws the bundle's texture or
   says why there is none. The drawn globe (?earth=drawn) is a map, not a photograph: no clouds there. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'clouds',
  async init(MW) {
    const el = document.getElementById('mod-clouds');
    if (!el) return;
    if (!MW.REAL) { el.hidden = true; return; }
    const { esc, tidy } = MW.h;
    const withheld = why => {
      const line = `Clouds withheld: ${why}. The Earth below is the cloud-free Blue Marble.`;
      el.innerHTML = `<p class="mod-clouds-line mod-clouds-withheld" title="${esc(line)}"><b>Clouds withheld:</b> ${tidy(why)}. The Earth below is the cloud-free Blue Marble.</p>`;
      MW.remeasure();
    };

    let C;
    try { C = await MW.json('clouds'); } catch (err) { withheld(err.message); return; }
    if (!C.texture || !C.label || !C.valid_date) { withheld('the cloud file names no texture or date'); return; }

    const img = new Image();
    img.crossOrigin = 'anonymous'; // three.js uploads it as a texture: same-origin, but say so
    img.src = `${MW.base}data/${C.texture}`;
    let shell;
    try {
      await img.decode();
      shell = await cloudShell(MW.G, img);
    } catch (err) { withheld(`the texture did not draw (${err.message})`); return; }

    // Only once the clouds are on the globe does the page say they are.
    el.innerHTML = `<p class="mod-clouds-line"><span class="mod-clouds-label">${esc(C.label)}</span>`
      + `<button type="button" class="mod-clouds-toggle" aria-pressed="true">Hide</button></p>`
      + `<details class="mod-clouds-more"><summary>What the clouds show</summary>`
      + `<p>${esc(C.method)}</p><p>${esc(C.credit)}. Daily, not live: one UTC day's passes, retrieved ${tidy(String(C.retrieved_at || 'n/a').slice(0, 10))} for this edition.</p></details>`;
    const btn = el.querySelector('.mod-clouds-toggle');
    btn.addEventListener('click', () => {
      shell.visible = !shell.visible;
      btn.textContent = shell.visible ? 'Hide' : 'Show';
      btn.setAttribute('aria-pressed', String(shell.visible));
    });
    MW.remeasure();

    // The cloud shell: the globe's own sphere, a hair above it, the day's opacity texture as its alpha.
    // globe.gl ships three.js without exposing it, so every three object here is made by the constructor
    // of one the globe already has (its material, its mesh, its colour map's texture).
    async function cloudShell(G, image) {
      const mat = await earthMap(G);
      let globe = null;
      G.scene().traverse(o => { if (!globe && o.isMesh && o.material === mat) globe = o; });
      if (!globe) throw new Error('the globe mesh was not found');
      const tex = mat.map.clone();
      tex.image = image;
      tex.colorSpace = ''; // NoColorSpace: opacity is data, not a colour
      tex.needsUpdate = true;
      const m = new mat.constructor({ color: 0xffffff, alphaMap: tex, transparent: true, opacity: 0.94, depthWrite: false, shininess: 0 });
      const s = new globe.constructor(globe.geometry, m);
      s.scale.setScalar(1.004);
      s.renderOrder = -1;       // first of the see-through layers: country caps, arcs and storm tracks draw over it
      s.raycast = () => {};     // never takes a hover or a click from the countries beneath
      globe.add(s);
      return s;
    }
    // The Earth colour map on the globe material, once globe.gl has loaded it.
    function earthMap(G, ms = 30000) {
      const t0 = performance.now();
      return new Promise((resolve, reject) => {
        (function poll() {
          const mat = G.globeMaterial();
          if (mat && mat.map && mat.map.image) return resolve(mat);
          if (performance.now() - t0 > ms) return reject(new Error('the Earth texture never loaded'));
          setTimeout(poll, 150);
        })();
      });
    }
  },
});
