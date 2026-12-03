// "Test yourself": per-lesson question banks (js/tests/mXX.js) with four kinds of questions.
//   ['m', question, options, answerIndex, explanation]                      multiple choice
//   ['o', question, options, answerIndex, explanation, calc]                estimate: back-of-envelope numbers; `calc` is the
//                                                                           arithmetic behind the answer (checked by tools/checktests.mjs)
//   ['t', question, modelAnswer]                                            theory: reveal + self-grade
//   ['c', title, brief, rubric[], modelAnswer, templateId?]                 design task: sketch on the Design Board, then grade
//                                                                           yourself against the rubric
import { MODULES, byId, files } from './course.js';

const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const KEY = 'offset:test';
const load = () => { try { return JSON.parse(localStorage.getItem(KEY) || '{}'); } catch { return {}; } };
const save = s => { try { localStorage.setItem(KEY, JSON.stringify(s)); } catch { /* storage full or blocked */ } };
const KIND = { m: 'Multiple choice', o: 'Estimate', t: 'Theory', c: 'Design task' };
const cache = {};

async function bank(m) {
  const all = {};
  for (const f of files(m)) {
    if (!(f in cache)) { try { cache[f] = (await import(`./tests/${f}.js`)).default; } catch { cache[f] = {}; } }
    Object.assign(all, cache[f]);
  }
  return all;
}
function scoreOf(id, qs, st = load()) {
  const s = st[id] || {}, answered = Object.keys(s).length, right = Object.values(s).filter(v => v === 1).length;
  return { total: qs.length, answered, right };
}
// Readable arithmetic for estimate answers: "1e8 / 86400" → "10⁸ ÷ 86,400 = 1,157"
const SUP = { '-': '⁻', 0: '⁰', 1: '¹', 2: '²', 3: '³', 4: '⁴', 5: '⁵', 6: '⁶', 7: '⁷', 8: '⁸', 9: '⁹' };
function pretty(expr) {
  let v; try { v = Function(`return (${expr})`)(); } catch { v = null; }
  const big = n => Number(n).toLocaleString('en-US', { maximumFractionDigits: 6 });
  const e = String(expr)
    .replace(/Math\.pow\(([^,]+),\s*([^)]+)\)/g, '$1^$2').replace(/Math\.ceil/g, 'ceil').replace(/Math\.floor/g, 'floor').replace(/Math\.log2/g, 'log₂').replace(/Math\.log10/g, 'log₁₀').replace(/Math\.sqrt/g, '√')
    .replace(/(\d+(?:\.\d+)?)e(-?\d+)/g, (_, a, b) => (a === '1' ? '' : a + ' × ') + '10' + [...b].map(c => SUP[c]).join(''))
    .replace(/\b\d{4,}(?:\.\d+)?\b/g, big).replace(/\s\*\s/g, ' × ').replace(/\s\/\s/g, ' ÷ ');
  if (v === null || !isFinite(v)) return e;
  const r = Math.abs(v) >= 100 ? Math.round(v) : +v.toPrecision(3);
  return /^[\d.]+$/.test(String(expr).trim()) ? e : `${e} = ${Math.abs(v) < 1e-3 && v ? v.toExponential(2) : big(r)}`;
}

// Stable per-question shuffle of options, so the answer position carries no pattern.
function order(n, seedText) {
  let h = 2166136261; for (const ch of seedText) { h ^= ch.charCodeAt(0); h = Math.imul(h, 16777619); }
  const idx = [...Array(n).keys()];
  for (let i = n - 1; i > 0; i--) { h = Math.imul(h ^ (h >>> 15), 2246822507) >>> 0; const j = h % (i + 1); [idx[i], idx[j]] = [idx[j], idx[i]]; }
  return idx;
}

export async function renderTest(view, id, { md, renderSide }) {
  renderSide(null);
  if (!id || !byId[id]) return overview(view);
  const L = byId[id], qs = (await bank(L.m))[id] || [];
  const st = load(); st[id] ||= {};
  let filter = sessionStorage.getItem('offset:tfilter') || 'all';
  const counts = { m: 0, o: 0, t: 0, c: 0 }; qs.forEach(q => counts[q[0]]++);
  const idx = L.m.ls.findIndex(([x]) => x === id), prev = L.m.ls[idx - 1], next = L.m.ls[idx + 1];

  const card = (q, i) => {
    const k = q[0], done = st[id][i], badge = `<span class="tq-kind k-${k}">${KIND[k]}</span>`;
    const state = done === 1 ? 'ok' : done === 0 ? 'miss' : '';
    if (k === 'm' || k === 'o') {
      return `<div class="card tq ${state}" data-i="${i}"><div class="tq-top"><b>Q${i + 1}</b>${badge}</div><p class="tq-q">${md(q[1])}</p>
        <div class="tq-opts">${order(q[2].length, id + ':' + i).map(j => `<button data-o="${j}" class="${done !== undefined && j === q[3] ? 'right' : ''}">${md(q[2][j])}</button>`).join('')}</div>
        <div class="tq-why" ${done === undefined ? 'hidden' : ''}>${md(q[4] || '')}${k === 'o' && q[5] ? `<div class="tq-calc"><small>THE ARITHMETIC</small><code>${esc(pretty(q[5]))}</code></div>` : ''}</div></div>`;
    }
    if (k === 't') return `<div class="card tq ${state}" data-i="${i}"><div class="tq-top"><b>Q${i + 1}</b>${badge}</div><p class="tq-q">${md(q[1])}</p>
        <button class="btn" data-act="reveal">${done === undefined ? 'Think it through, then show the model answer' : 'Model answer'}</button>
        <div class="tq-ans" ${done === undefined ? 'hidden' : ''}>${q[2].split('\n').map(p => `<p>${md(p)}</p>`).join('')}
          <div class="tq-self">How did you do? <button class="btn" data-g="1">✓ I had it</button><button class="btn" data-g="0">✗ Missed parts</button></div></div></div>`;
    return `<div class="card tq tq-c ${state}" data-i="${i}"><div class="tq-top"><b>Q${i + 1}</b>${badge}<span class="tq-title">${esc(q[1])}</span></div><p class="tq-q">${md(q[2])}</p>
        <textarea class="tq-ed" spellcheck="true" placeholder="Sketch your answer: requirements, topics and keys, partitions, configs, failure handling, the trade-offs you chose. (Saved on this device.)">${esc(localStorage.getItem(`offset:ans:${id}:${i}`) || '')}</textarea>
        <div class="tq-acts"><button class="btn" data-act="board">⧉ Sketch it on the Design Board</button><button class="btn primary" data-act="rubric">Compare with the rubric</button></div>
        <div class="tq-ans" hidden><p><b>A strong answer covers:</b></p><ul class="tq-rub">${q[3].map((r, j) => `<li><label><input type="checkbox" data-r="${j}"> ${md(r)}</label></li>`).join('')}</ul>
          <details><summary>Model answer</summary>${q[4].split('\n').map(p => `<p>${md(p)}</p>`).join('')}</details>
          <div class="tq-self">Tick what you covered, then: <button class="btn" data-g="1">✓ Covered most of it</button><button class="btn" data-g="0">✗ Missed key parts</button></div></div></div>`;
  };

  const draw = () => {
    const sc = scoreOf(id, qs, st);
    view.innerHTML = `<div class="page wide test-page">
      <div class="crumb"><a href="#/test">Test yourself</a> / ${esc(L.m.t)}</div>
      <div class="tq-head"><div><h1 style="font-size:28px;margin:4px 0">${esc(L.t)}</h1><p class="note">${qs.length} questions: ${counts.m} multiple choice, ${counts.o} estimates, ${counts.t} theory, ${counts.c} design tasks. <a href="#/${id}/1" style="color:var(--acc)">Open the lesson</a></p></div>
        <div class="tq-score"><b>${sc.right}</b><small>correct of ${sc.answered} answered · ${qs.length} total</small><div class="bar"><i style="width:${qs.length ? sc.answered / qs.length * 100 : 0}%"></i></div></div></div>
      <div class="chips tq-filter">${[['all', 'All'], ['m', 'Multiple choice'], ['o', 'Estimates'], ['t', 'Theory'], ['c', 'Design tasks'], ['miss', 'To review']].map(([f, t]) => `<a data-f="${f}" class="${f === filter ? 'on' : ''}">${t}</a>`).join('')}<span class="sep"></span><a data-f="reset">Reset answers</a></div>
      <div class="tq-list">${qs.map((q, i) => (filter === 'all' || q[0] === filter || (filter === 'miss' && st[id][i] === 0)) ? card(q, i) : '').join('') || '<p class="note">Questions for this lesson are being written. Every lesson gets the same bank of 45.</p>'}</div>
      <div class="step-nav" style="margin-top:18px">${prev ? `<a class="btn" href="#/test/${prev[0]}">← ${esc(prev[1])}</a>` : '<span></span>'}${next ? `<a class="btn primary" href="#/test/${next[0]}">${esc(next[1])} →</a>` : `<a class="btn" href="#/test">All topics</a>`}</div></div>`;
  };
  const mark = (i, v) => { st[id][i] = v; save(st); };

  view.oninput = e => { const c = e.target.closest('.tq-c'); if (c && e.target.classList.contains('tq-ed')) localStorage.setItem(`offset:ans:${id}:${c.dataset.i}`, e.target.value); };
  view.onclick = async e => {
    const f = e.target.closest('[data-f]');
    if (f) {
      if (f.dataset.f === 'reset') { if (confirm('Clear your answers for this lesson?')) { st[id] = {}; save(st); draw(); } return; }
      filter = f.dataset.f; sessionStorage.setItem('offset:tfilter', filter); draw(); return;
    }
    const c = e.target.closest('.tq'); if (!c) return;
    const i = +c.dataset.i, q = qs[i];
    const opt = e.target.closest('[data-o]');
    if (opt && (q[0] === 'm' || q[0] === 'o')) {
      const j = +opt.dataset.o, ok = j === q[3];
      if (st[id][i] === undefined) mark(i, ok ? 1 : 0);
      c.querySelectorAll('[data-o]').forEach(b => { const k = +b.dataset.o; b.classList.toggle('right', k === q[3]); b.classList.toggle('wrong', k === j && !ok); });
      c.querySelector('.tq-why').hidden = false;
      c.classList.toggle('ok', st[id][i] === 1); c.classList.toggle('miss', st[id][i] === 0);
      return;
    }
    const act = e.target.closest('[data-act]')?.dataset.act, g = e.target.closest('[data-g]');
    if (act === 'reveal' || act === 'rubric') { c.querySelector('.tq-ans').hidden = false; return; }
    if (g) { mark(i, +g.dataset.g); c.classList.toggle('ok', +g.dataset.g === 1); c.classList.toggle('miss', +g.dataset.g === 0); return; }
    if (act === 'board') {
      const b = { id: 'b' + Math.random().toString(36).slice(2, 9), name: 'Task: ' + q[1], notes: q[2] + '\n\nMy notes:\n' + (c.querySelector('.tq-ed').value || ''), view: null, challenge: null,
        nodes: [{ id: 'brief', type: 'note', x: 0, y: -200, w: 340, h: 150, label: q[2].replace(/\*\*|`/g, ''), sub: '', props: {} }, { id: 'u', type: 'users', x: -260, y: 0, label: 'Producers', sub: '', props: { qps: 1000 } }, { id: 'k', type: 'stream', x: 0, y: 0, label: 'Kafka topic', sub: '', props: {} }], edges: [] };
      localStorage.setItem('offset:board:' + b.id, JSON.stringify({ ...b, updated: Date.now() }));
      const x = JSON.parse(localStorage.getItem('offset:boards') || '{"list":[]}'); x.list.unshift({ id: b.id, name: b.name, updated: Date.now() }); x.cur = b.id; localStorage.setItem('offset:boards', JSON.stringify(x));
      location.hash = '#/board';
    }
  };
  draw();
}

async function overview(view) {
  const st = load();
  const banks = await Promise.all(MODULES.map(bank));
  let total = 0, answered = 0, right = 0;
  const rows = MODULES.map((m, mi) => {
    const lis = m.ls.map(([id, t]) => {
      const qs = banks[mi][id] || [], sc = scoreOf(id, qs, st);
      total += sc.total; answered += sc.answered; right += sc.right;
      const pct = sc.answered ? Math.round(sc.right / sc.answered * 100) : null;
      return `<a class="tq-row" href="#/test/${id}"><span>${esc(t)}</span><small>${sc.total ? sc.total + ' questions' : 'coming soon'}</small><small>${sc.answered ? `${sc.answered} done · ${pct}%` : sc.total ? 'not started' : ''}</small><span class="bar"><i style="width:${sc.total ? sc.answered / sc.total * 100 : 0}%"></i></span></a>`;
    }).join('');
    return `<div class="card tq-mod"><div class="hd"><span class="num">MODULE ${String(mi + 1).padStart(2, '0')}</span><span class="badge" style="border-color:${m.c};color:${m.c}">${m.lv}</span></div><h3>${esc(m.t)}</h3>${lis}</div>`;
  }).join('');
  view.innerHTML = `<div class="page wide"><h1 style="font-size:30px">Test yourself</h1>
    <p class="note">${total} questions so far: multiple choice, back-of-the-envelope estimates (every number is worked out and shown), open theory questions with model answers, and design tasks you sketch on the Design Board and grade against a rubric. Your answers are saved on this device.</p>
    <div class="tq-sum"><div><b>${total}</b><small>questions</small></div><div><b>${answered}</b><small>answered</small></div><div><b>${answered ? Math.round(right / answered * 100) : 0}%</b><small>accuracy</small></div></div>
    <div class="tq-grid">${rows}</div></div>`;
}
