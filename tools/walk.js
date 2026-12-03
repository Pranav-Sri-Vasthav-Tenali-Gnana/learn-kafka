// Browser walk-through check (dev only). In the preview console on dev.html:
//   (await import('/tools/walk.js')).walk('m02')
// Steps through every lesson of a module, checks that the step panel renders,
// that no visible node leaves the 1000×520 canvas, and collects page errors.
export async function walk(mod, delay = 160) {
  const { MODULES } = await import('/js/course.js');
  const L = (await import('/js/lessons/' + mod + '.js')).default;
  const m = MODULES.find(x => x.id === mod), out = [], errs = [];
  const onErr = e => errs.push(e.message);
  window.addEventListener('error', onErr);
  const wait = ms => new Promise(r => setTimeout(r, ms));
  for (const [id] of m.ls) {
    const les = L[id]; if (!les) { out.push(id + ': MISSING'); continue; }
    for (let i = 1; i <= les.steps.length; i++) {
      location.hash = `#/${id}/${i}`; await wait(delay);
      if (!document.querySelector('#stepPanel h2')?.textContent) out.push(`${id} ${i}: no panel`);
      await new Promise(r => requestAnimationFrame(() => setTimeout(r, 30)));
      document.querySelectorAll('#svg .n-g:not(.hid)').forEach(g => {
        const b = g.getBBox(), t = g._d; if (!t) return;
        const x0 = t.x + b.x, x1 = x0 + b.width, y0 = t.y + b.y, y1 = y0 + b.height;
        if (x0 < -2 || x1 > 1002 || y0 < -2 || y1 > 522) out.push(`${id} ${i}: overflow ${t.l || ''} [${x0 | 0},${y0 | 0},${x1 | 0},${y1 | 0}]`);
      });
    }
    out.push(`${id}: ${les.steps.length} steps walked`);
  }
  window.removeEventListener('error', onErr);
  return out.concat(errs.map(e => 'ERR ' + e));
}
