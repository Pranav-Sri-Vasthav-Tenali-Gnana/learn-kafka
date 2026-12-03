// Validates the Test yourself banks: node tools/checktests.mjs [m01 m02 …]
// - structure and counts per lesson (20 m / 12 o / 10 t / 3 c)
// - answer index in range, no duplicate options
// - every 'o' (estimate) has a calc expression; its value must match the marked option within 25%,
//   and no other option may also match (so the arithmetic decides the answer unambiguously).
//   Optional q[6] = relative tolerance for exact answers. Values between 90 and 100 are compared as 100 − x (nines).
import { MODULES, files } from '../js/course.js';

const only = process.argv.slice(2);
const WANT = { m: 20, o: 12, t: 10, c: 3 };
// First number in an option: "~1,200/s" → 1200 · "12k" → 12000 · "1.5M" → 1.5e6 · "55 PB" → 55 · "5.8" → 5.8
function num(s) {
  const m = String(s).replace(/,/g, '').match(/(-?\d+(?:\.\d+)?)(?:e(-?\d+))?\s*(thousand|million|billion|trillion|[kKMB](?![a-zA-Z]))?/);
  if (!m) return null;
  let v = parseFloat(m[1]) * (m[2] ? Math.pow(10, +m[2]) : 1);
  if (m[3]) v *= { k: 1e3, K: 1e3, M: 1e6, B: 1e9, thousand: 1e3, million: 1e6, billion: 1e9, trillion: 1e12 }[m[3]];
  return v;
}
let total = 0, problems = 0, lessonsWithBanks = 0, calcs = 0;
const bad = (id, i, msg) => { problems++; console.log(`${id} Q${i + 1}: ${msg}`); };
for (const m of MODULES) {
  if (only.length && !only.includes(m.id)) continue;
  const bank = {};
  for (const f of files(m)) { try { Object.assign(bank, (await import(`../js/tests/${f}.js`)).default); } catch (e) { if (e.code !== 'ERR_MODULE_NOT_FOUND') { console.log(f, 'LOAD ERROR', e.message); problems++; } } }
  for (const id of Object.keys(bank)) if (!m.ls.some(([x]) => x === id)) { console.log(`${m.id}: bank for unknown lesson ${id}`); problems++; }
  for (const [id] of m.ls) {
    const qs = bank[id]; if (!qs) continue;
    lessonsWithBanks++; total += qs.length;
    const cnt = { m: 0, o: 0, t: 0, c: 0 };
    qs.forEach((q, i) => {
      if (!(q[0] in cnt)) return bad(id, i, `unknown kind ${q[0]}`);
      cnt[q[0]]++;
      if (q[0] === 'm' || q[0] === 'o') {
        if (!Array.isArray(q[2]) || q[2].length < 3) bad(id, i, 'needs at least 3 options');
        if (!(q[3] >= 0 && q[3] < q[2].length)) bad(id, i, 'answer index out of range');
        if (new Set(q[2]).size !== q[2].length) bad(id, i, 'duplicate options');
        if (!q[4]) bad(id, i, 'missing explanation');
      }
      if (q[0] === 'o') {
        if (!q[5]) return bad(id, i, 'estimate without calc');
        let v; try { v = Function(`return (${q[5]})`)(); } catch (e) { return bad(id, i, 'calc error ' + e.message); }
        calcs++;
        const ans = num(q[2][q[3]]);
        if (ans === null) return bad(id, i, `cannot read a number from the answer “${q[2][q[3]]}”`);
        // availability-style answers (all values between 90 and 100): compare the unavailability 100 − x
        const vals = q[2].map(num), nines = [v, ...vals].every(x => x !== null && x >= 90 && x <= 100);
        const T = x => nines ? 100 - x : x, tol = q[6] ?? 0.25;
        const near = (a, b) => Math.abs(T(a) - T(b)) <= tol * Math.max(Math.abs(T(a)), Math.abs(T(b)), 1e-12);
        if (!near(v, ans)) bad(id, i, `calc ${q[5]} = ${+v.toPrecision(4)} does not match answer “${q[2][q[3]]}”`);
        q[2].forEach((o, j) => { if (j !== q[3]) { const x = vals[j]; if (x !== null && near(v, x)) bad(id, i, `option “${o}” also matches calc ${+v.toPrecision(4)}`); } });
      }
      if (q[0] === 't' && (typeof q[2] !== 'string' || q[2].length < 80)) bad(id, i, 'theory model answer too short');
      if (q[0] === 'c' && (!Array.isArray(q[3]) || q[3].length < 4 || typeof q[4] !== 'string')) bad(id, i, 'design task needs ≥4 rubric points and a model answer');
      for (const part of q.flat()) if (typeof part === 'string' && /\bundefined\b/.test(part)) bad(id, i, 'contains “undefined”');
    });
    for (const k in WANT) if (cnt[k] !== WANT[k]) { console.log(`${id}: ${cnt[k]} × ${k} (want ${WANT[k]})`); problems++; }
  }
}
console.log(`${total} questions in ${lessonsWithBanks} lessons, ${calcs} estimates recomputed, ${problems} problems`);
process.exitCode = problems ? 1 : 0;
