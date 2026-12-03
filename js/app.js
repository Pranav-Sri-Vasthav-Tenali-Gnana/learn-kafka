import { MODULES, LESSONS, byId, files, READY } from './course.js';
import { Scene } from './scene.js';
import { renderBoard, boardFromLesson } from './board.js';
import { renderTest } from './test.js';
import { GUIDES } from './guides.js';

const $ = (s, r = document) => r.querySelector(s);
const view = $('#view'), side = $('#side');
const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
// Code spans are protected first so `*` inside them (cron, globs) is not read as italics.
export const md = s => { const cs = []; return esc(s).replace(/`(.+?)`/g, (_, c) => `\u0000${cs.push(c) - 1}\u0000`).replace(/\[([^\]]+)\]\((https:\/\/[^\s)]+)\)/g, '<a href="$2" target="_blank" rel="noopener">$1</a>').replace(/\*\*(.+?)\*\*/g, '<b>$1</b>').replace(/\*(.+?)\*/g, '<i>$1</i>').replace(/\u0000(\d+)\u0000/g, (_, i) => `<code>${cs[i]}</code>`); };
const plain = s => String(s ?? '').replace(/\*\*|`|\*/g, '');

/* ---------- progress ---------- */
const KEY = 'offset:v1';
const store = JSON.parse(localStorage.getItem(KEY) || '{"done":{}}');
const save = () => localStorage.setItem(KEY, JSON.stringify(store));
const isDone = id => !!store.done[id];

/* ---------- content loading ---------- */
const cache = {};
async function loadFile(f) {
  if (!(f in cache)) {
    try { cache[f] = (await import(`./lessons/${f}.js`)).default; } catch (e) { console.warn('content missing', f); cache[f] = {}; }
  }
  return cache[f];
}
async function loadModule(m) {
  const parts = await Promise.all(files(m).map(loadFile));
  return Object.assign({}, ...parts);
}
async function loadLesson(id) {
  const meta = byId[id]; if (!meta) return null;
  const mod = await loadModule(meta.m);
  return mod[id] ? { ...meta, ...mod[id] } : { ...meta, stub: true };
}

/* ---------- theme ---------- */
const theme = localStorage.getItem('offset:theme') || 'dark';
document.documentElement.dataset.theme = theme;
$('#themeBtn').onclick = () => {
  const t = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
  document.documentElement.dataset.theme = t; localStorage.setItem('offset:theme', t);
};
$('#menuBtn').onclick = () => side.classList.toggle('open');

/* ---------- sidebar ---------- */
let openMods = new Set(JSON.parse(localStorage.getItem('offset:open') || '["m01"]'));
function renderSide(curId) {
  const cur = byId[curId];
  if (cur) openMods.add(cur.m.id);
  const total = LESSONS.length, done = LESSONS.filter(l => isDone(l.id)).length;
  side.innerHTML = `<div class="side-head">Course <small>${total} lessons</small></div>` +
    MODULES.map((m, i) => {
      const d = m.ls.filter(([id]) => isDone(id)).length;
      const head = m.g !== MODULES[i - 1]?.g ? `<div class="grp">${esc(m.g)}</div>` : '';
      return head + `<div class="mod ${openMods.has(m.id) ? 'open' : ''}" data-m="${m.id}">
        <button class="mod-btn"><span class="car">›</span><span class="dot" style="background:${m.c}"></span>${String(i + 1).padStart(2, '0')}. ${esc(m.t)}<span class="cnt">${d}/${m.ls.length}</span></button>
        <ul>${m.ls.map(([id, t]) => `<li><a href="#/${id}/1" class="${id === curId ? 'on' : ''}"><span class="ck ${isDone(id) ? 'done' : ''}"></span>${esc(t)}</a></li>`).join('')}</ul></div>`;
    }).join('') +
    `<div class="progress-card"><div class="row"><span>PROGRESS</span><span>${done} / ${total}</span></div><div class="bar"><i style="width:${done / total * 100}%"></i></div></div>`;
  side.querySelectorAll('.mod-btn').forEach(b => b.onclick = () => {
    const m = b.parentElement; m.classList.toggle('open');
    m.classList.contains('open') ? openMods.add(m.dataset.m) : openMods.delete(m.dataset.m);
    localStorage.setItem('offset:open', JSON.stringify([...openMods]));
  });
  side.querySelectorAll('a').forEach(a => a.addEventListener('click', () => side.classList.remove('open')));
}

/* ---------- step state (inherits from previous steps) ---------- */
function stateAt(L, idx) {
  let st = { show: Object.keys(L.nodes || {}), n: {}, f: [], m: [] };
  for (let i = 0; i <= idx; i++) {
    const s = L.steps[i];
    if (s.show) st.show = s.show;
    if (s.add) st.show = [...new Set([...st.show, ...s.add])];
    if (s.hide) st.show = st.show.filter(x => !s.hide.includes(x));
    if (s.o) { st.n = { ...st.n }; for (const k in s.o) st.n[k] = s.o[k] === null ? {} : { ...(st.n[k] || {}), ...s.o[k] }; }
    if (s.f) st.f = s.f;
    if (s.m) st.m = s.m;
  }
  return st;
}

/* ---------- lesson view ---------- */
let scene = null, curL = null, curIdx = 0, paused = false;

function lessonShell(L) {
  const crumb = `${String(L.mi + 1).padStart(2, '0')}. ${esc(L.m.t)} / Lesson ${L.li + 1} of ${L.m.ls.length}`;
  return `<div class="lesson">
    <div class="lesson-main">
      <div class="lhead"><div><div class="crumb">${crumb}</div><h1>${esc(L.t)}</h1><p>${esc(L.sub)}</p></div>
        <div class="lhr"><div class="badges"><span class="badge">⏱ ${L.min || 10} min</span><span class="badge lv">${esc(L.lv || L.m.lv)}</span><span class="badge st">${L.steps.length} steps</span></div>${L.m.r ? `<div class="ref" title="Further reading (chapters to read next)">📖 ${esc(L.ref || L.m.r)}</div>` : ''}</div></div>
      <div class="card stage" id="stage">
        <div class="stage-top"><div class="metrics" id="metrics"></div>
          <div class="stage-ctl">${L.code ? '<button class="btn" id="codeBtn">&lt;/&gt; Build it</button>' : ''}<button class="btn" id="boardBtn" title="Copy this diagram onto the Design Board and edit it">⧉ Open on board</button><button class="btn" id="replayBtn">↻ Replay</button><button class="btn" id="pauseBtn">❚❚ Pause</button></div></div>
        <div class="svgwrap"><svg id="svg"></svg></div>
        <div class="legend"><span><i style="background:var(--acc)"></i>data flow</span><span><i style="background:var(--warn)"></i>busy</span><span><i style="background:var(--bad)"></i>failure</span><span><i style="background:var(--acc2)"></i>request</span></div>
        ${L.code ? `<div class="codeview"><h4>BUILD IT · ${esc(L.code.title || 'PYTHON')}</h4><pre>${hl(L.code.src, L.code.title)}</pre></div>` : ''}
      </div>
      <div class="card timeline"><div class="tl-head"><span>IN THIS LESSON</span><span id="tlCount"></span></div><div class="tl" id="tl">
        ${L.steps.map((s, i) => `<button data-i="${i}"><span class="n">${i + 1}</span><span class="t">${esc(s.n)}</span></button>`).join('')}</div></div>
    </div>
    <div class="rcol">
      <div class="card step" id="stepPanel"></div>
      <div class="card learn"><h3>YOU'LL LEARN</h3><ul id="learnList">${(L.learn || []).map(x => `<li><i>✓</i><span>${md(x)}</span></li>`).join('')}</ul></div>
      <a class="card learn testlink" href="#/test/${L.id}"><h3>TEST YOURSELF</h3><span>Practice questions for this lesson: multiple choice, estimates, theory and design tasks →</span></a>
      ${L.quiz?.length ? `<div class="card quiz" id="quiz"><h3>CHECK YOURSELF</h3>${L.quiz.map((q, qi) => `<div class="q" data-q="${qi}"><p>${md(q[0])}</p>${q[1].map((o, oi) => `<button data-o="${oi}">${md(o)}</button>`).join('')}<div class="why" hidden>${md(q[3] || '')}</div></div>`).join('')}</div>` : ''}
    </div></div>`;
}

export function hl(src, title = '') {
  const T = String(title).toUpperCase();
  const py = T.includes('PYTHON'), sql = T.includes('SQL'), java = /JAVA|XML|YAML|JS|GO|TYPESCRIPT|PSEUDO|PROTO|LUA/.test(T);
  const PY = /\b(from|import|def|return|class|async|await|for|in|if|else|with|as|lambda|None|True|False|while|yield|try|except|finally|raise)\b/g;
  const SQLK = /\b(SELECT|FROM|WHERE|JOIN|INNER|LEFT|RIGHT|FULL|OUTER|CROSS|ON|USING|GROUP|BY|ORDER|HAVING|LIMIT|OFFSET|INSERT|INTO|VALUES|UPDATE|SET|DELETE|CREATE|TABLE|INDEX|VIEW|PRIMARY|KEY|FOREIGN|REFERENCES|NOT|NULL|UNIQUE|CHECK|DEFAULT|AND|OR|IN|IS|AS|DISTINCT|UNION|ALL|INTERSECT|EXCEPT|WITH|RECURSIVE|CASE|WHEN|THEN|ELSE|END|EXISTS|BETWEEN|LIKE|OVER|PARTITION|ROWS|RANGE|BEGIN|COMMIT|ROLLBACK|ALTER|DROP|ADD|CONSTRAINT|EXPLAIN|ANALYZE|ASC|DESC|TRIGGER|PROCEDURE|FUNCTION|RETURNS|RETURN|FOR|EACH|ROW|START|TRANSACTION|ENGINE|AUTO_INCREMENT|GRANT|REVOKE)\b/g;
  const JV = /\b(public|private|protected|class|interface|extends|implements|return|new|import|package|static|final|void|if|else|for|while|try|catch|finally|throws|throw|var|null|true|false|this)\b/g;
  const kw = sql && !py ? SQLK : java ? JV : PY;
  return esc(src).split('\n').map(line => {
    const t = line.trim();
    let ci;
    if (java) ci = t.startsWith('#') || t.startsWith('&lt;!--') ? line.length - line.trimStart().length : line.indexOf('//');
    else if (sql && !py) ci = line.indexOf('--');
    else ci = line.indexOf('#');
    const code = ci >= 0 ? line.slice(0, ci) : line, cm = ci >= 0 ? line.slice(ci) : '';
    const out = code.split(/(&quot;.*?&quot;|'.*?')/).map((pt, i) => i % 2 ? `<span class="str">${pt}</span>` : pt.replace(kw, '<span class="kw">$1</span>')).join('');
    return out + (cm ? `<span class="cm">${cm}</span>` : '');
  }).join('\n');
}

function renderStep(instantPrev = false) {
  const L = curL, i = curIdx, s = L.steps[i];
  const st = stateAt(L, i);
  const sc = scene;
  if (instantPrev && i > 0) sc.render(L.nodes, stateAt(L, i - 1), true);
  // Only render if this lesson's scene is still the active one (fast navigation can leave stale frames queued).
  requestAnimationFrame(() => { if (sc === scene && curL === L) sc.render(L.nodes, st); });
  // metrics
  const mEl = $('#metrics'), old = mEl.dataset.vals ? JSON.parse(mEl.dataset.vals) : [];
  mEl.innerHTML = (L.met || []).map((lab, k) => {
    let v = st.m[k] ?? '–', cls = '';
    if (String(v)[0] === '!') { cls = 'bad'; v = v.slice(1); } else if (String(v)[0] === '+') { cls = 'good'; v = v.slice(1); }
    const fl = old.length && old[k] !== st.m[k] ? ' flash' : '';
    return `<div class="metric ${cls}${fl}"><small>${esc(lab)}</small><b>${esc(v)}</b></div>`;
  }).join('');
  mEl.dataset.vals = JSON.stringify(st.m);
  // timeline
  $('#tl').querySelectorAll('button').forEach((b, k) => b.className = k < i ? 'past' : k === i ? 'cur' : '');
  $('#tlCount').textContent = `Step ${i + 1} of ${L.steps.length}`;
  // learn checklist
  const items = $('#learnList').children, n = items.length;
  [...items].forEach((li, k) => li.classList.toggle('ok', i >= Math.ceil((k + 1) * (L.steps.length - 1) / n)));
  // panel
  const next = L.steps[i + 1], nextLesson = LESSONS[LESSONS.findIndex(x => x.id === L.id) + 1];
  const callIco = { key: '✦', warn: '!', tip: '✓' }, callName = { key: 'KEY IDEA', warn: 'WATCH OUT', tip: 'GOOD TO KNOW' };
  const ch = (s.d || []).map(x => { const t = x[0], cls = t === '+' ? 'p' : t === '-' ? 'm' : 'c'; return `<li class="${cls}"><i>${t === '-' ? '−' : t}</i><span>${md(x.slice(1).trim())}</span></li>`; }).join('');
  $('#stepPanel').innerHTML = `
    <div class="step-top"><span>STEP ${i + 1} / ${L.steps.length}</span><span class="tag ${s.tag}">${s.tag}</span></div>
    <h2>${md(s.h)}</h2>
    ${(s.p || []).filter(Boolean).map(p => `<p>${md(p)}</p>`).join('')}
    ${s.table ? `<table class="rtable"><tr>${s.table[0].map(h => `<th>${md(h)}</th>`).join('')}</tr>${s.table.slice(1).map(r => `<tr>${r.map(c => `<td>${md(c)}</td>`).join('')}</tr>`).join('')}</table>` : ''}
    ${s.notes ? `<div class="foot">${s.notes.map(md).join('<br>')}</div>` : ''}
    ${s.c ? `<div class="callout ${s.c[0]}"><span class="ci">${callIco[s.c[0]]}</span><div><small>${callName[s.c[0]]}</small>${md(s.c[1])}</div></div>` : ''}
    ${ch ? `<div class="changed"><small>WHAT CHANGED</small><ul>${ch}</ul></div>` : ''}
    <div class="step-nav"><button class="btn" id="backBtn" ${i === 0 ? 'disabled' : ''}>← Back</button>
      <button class="btn primary" id="nextBtn">${next ? `Next: ${esc(next.n)}` : nextLesson ? `Next lesson: ${esc(nextLesson.t)}` : 'Finish course'} <span>→</span></button></div>
    <div class="hint">← → step · R replay · Space pause</div>`;
  $('#backBtn').onclick = () => go(i - 1);
  $('#nextBtn').onclick = () => next ? go(i + 1) : (location.hash = nextLesson ? `#/${nextLesson.id}/1` : '#/');
  if (i === L.steps.length - 1 && !isDone(L.id)) { store.done[L.id] = Date.now(); save(); renderSide(L.id); }
}

function go(i) {
  if (!curL || i < 0 || i >= curL.steps.length) return;
  history.replaceState(null, '', `#/${curL.id}/${i + 1}`);
  curIdx = i; renderStep();
}

function renderStub(L) {
  view.innerHTML = `<div class="page"><div class="crumb">${String(L.mi + 1).padStart(2, '0')}. ${esc(L.m.t)} / Lesson ${L.li + 1}</div>
    <h1 style="font-size:30px;margin:6px 0">${esc(L.t)}</h1><p class="note">${esc(L.sub)}</p>
    <div class="card" style="padding:18px;margin-top:16px"><b>Coming soon: this lesson’s animated walkthrough and its 45 practice questions are being written.</b>
      <p class="note">Every lesson gets the same treatment: 10+ animated steps, a Build it tab, a quiz and a Test yourself bank.${L.m.r ? ` Meanwhile, the matching reading is <b>${esc(L.m.r)}</b>.` : ''}</p>
      <p class="note">You can already sketch this topic on the <a href="#/board" style="color:var(--acc)">Design Board</a>.</p>
    <p>${L.m.ls.map(([id, t]) => `<a class="btn" style="margin:3px" href="#/${id}/1">${esc(t)}</a>`).join('')}</p></div></div>`;
}

let navToken = 0;
async function showLesson(id, step) {
  const token = ++navToken;
  const L = await loadLesson(id);
  if (token !== navToken) return;              // a newer navigation started while this lesson was loading
  if (!L) return showHome();
  renderSide(id);
  if (L.stub || !L.steps) return renderStub(L);
  curL = L; curIdx = Math.min(Math.max(0, step - 1), L.steps.length - 1); paused = false;
  view.innerHTML = lessonShell(L);
  view.scrollTop = 0;
  scene = new Scene($('#svg'));
  scene.render(L.nodes, stateAt(L, Math.max(0, curIdx - 1)), true);
  renderStep();
  $('#tl').onclick = e => { const b = e.target.closest('button'); if (b) go(+b.dataset.i); };
  $('#replayBtn').onclick = replay;
  $('#boardBtn').onclick = () => { boardFromLesson(L, stateAt(L, curIdx)); location.hash = '#/board'; };
  $('#pauseBtn').onclick = togglePause;
  const cb = $('#codeBtn'); if (cb) cb.onclick = () => { $('#stage').classList.toggle('code'); cb.classList.toggle('on'); };
  const quiz = $('#quiz');
  if (quiz) quiz.onclick = e => {
    const b = e.target.closest('button'); if (!b) return;
    const q = b.closest('.q'), ans = L.quiz[+q.dataset.q][2];
    q.querySelectorAll('button').forEach((x, k) => { x.classList.remove('right', 'wrong'); if (k === ans) x.classList.add('right'); });
    if (+b.dataset.o !== ans) b.classList.add('wrong');
    q.querySelector('.why').hidden = false;
  };
}
function replay() { if (curL) renderStep(true); }
function togglePause() {
  if (!scene) return; paused = !paused;
  paused ? scene.svg.pauseAnimations() : scene.svg.unpauseAnimations();
  $('#pauseBtn').innerHTML = paused ? '▶ Play' : '❚❚ Pause';
}

/* ---------- home ---------- */
function showHome() {
  curL = null; renderSide(null);
  const done = LESSONS.filter(l => isDone(l.id)).length;
  const nextL = LESSONS.find(l => !isDone(l.id)) || LESSONS[0];
  view.innerHTML = `<div class="page">
    <div class="hero"><div><div class="crumb">INTERACTIVE COURSE · ${MODULES.length} MODULES · ${LESSONS.length} LESSONS</div>
      <h1>Learn Apache Kafka<br><em>one offset at a time.</em></h1>
      <p>From the first record on a partition to exactly-once pipelines in production. Segments and indexes, KRaft, replication and the high watermark, producers and consumers inside out, transactions, schemas, Connect, Streams, security, operations and multi-cluster recovery. Every concept is an animated story, with runnable Python, a recap and 45 practice questions.</p>
      <p class="note" style="font-size:13px">Built on the ideas in <i>Kafka: The Definitive Guide</i> (Shapira, Palino, Sivaram, Petty), <i>Designing Event-Driven Systems</i> (Stopford), <i>Designing Data-Intensive Applications</i> (Kleppmann) and the Apache Kafka documentation and KIPs. Each lesson lists the chapter to read next.</p>
      <div class="cta"><a class="btn primary" href="#/${nextL.id}/1">${done ? 'Continue' : 'Start learning'}: ${esc(nextL.t)} →</a><a class="btn" href="#/test">Test yourself</a><a class="btn" href="#/board">Design Board</a><a class="btn" href="#/cheatsheets">Cheatsheets</a></div></div>
      <div class="stats"><div><b>${LESSONS.length}</b><small>lessons</small></div><div><b>${done}</b><small>completed</small></div><div><b>${MODULES.length}</b><small>modules</small></div></div></div>
    ${[...new Set(MODULES.map(m => m.g))].map(g => `<div class="section-title">${esc(g.toUpperCase())}</div>
    <div class="grid">${MODULES.map((m, i) => m.g !== g ? '' : `<div class="card mcard"><div class="hd"><span class="num">MODULE ${String(i + 1).padStart(2, '0')}</span><span class="badge" style="border-color:${m.c};color:${m.c}">${m.lv}</span></div>
      <h3>${esc(m.t)}${READY.has(m.id) ? '' : ' <span class="soon">coming soon</span>'}</h3><p>${esc(m.d)}</p>${m.r ? `<p class="mref">📖 ${esc(m.r)}</p>` : ''}<ol>${m.ls.map(([id, t]) => `<li class="${isDone(id) ? 'done' : ''}"><a href="#/${id}/1">${esc(t)}</a></li>`).join('')}</ol></div>`).join('')}</div>`).join('')}</div>`;
}

/* ---------- cheatsheets (built from lesson content) ---------- */

async function showCheats(mid) {
  curL = null; renderSide(null);
  const g = GUIDES[mid];
  const m = g ? null : MODULES.find(x => x.id === mid) || MODULES[0];
  const content = g ? {} : await loadModule(m);
  const chips = `<div class="chips">${MODULES.map(x => `<a href="#/cheatsheets/${x.id}" class="${m && x.id === m.id ? 'on' : ''}">${esc(x.t)}</a>`).join('')}<span class="sep"></span>${Object.entries(GUIDES).map(([k, [t]]) => `<a href="#/cheatsheets/${k}" class="guide ${k === mid ? 'on' : ''}">${esc(t)}</a>`).join('')}</div>`;
  if (g) {
    view.innerHTML = `<div class="page"><h1 style="font-size:30px">Cheatsheets</h1><p class="note">One page per module, plus how-to guides for the interactive tools.</p>${chips}
      <div class="card cheat guide-card"><h2>${esc(g[0])}</h2>${g[1]}</div></div>`;
    return;
  }
  view.innerHTML = `<div class="page"><h1 style="font-size:30px">Cheatsheets</h1><p class="note">One page per module, built from the key ideas in each lesson, plus a guide to the Design Board. Use your browser's print option to save as PDF.</p>
    ${chips}
    <div class="card cheat"><h2>${esc(m.t)}</h2><div class="sub">${esc(m.d)}</div><div class="cheat-grid">
    ${m.ls.map(([id, t, sub]) => {
      const L = content[id];
      const pts = L ? (L.cheat || L.steps.filter(s => s.c).map(s => s.c[1])) : [];
      return `<div class="cheat-item"><h4><a href="#/${id}/1">${esc(t)}</a></h4><p>${esc(sub)}</p><ul>${pts.map(p => `<li>${md(p)}</li>`).join('')}</ul></div>`;
    }).join('')}</div></div></div>`;
}

/* ---------- search ---------- */
const pop = $('#searchPop'), input = $('#searchInput'), results = $('#searchResults');
let sel = 0;
function openSearch() { pop.hidden = false; input.value = ''; doSearch(); input.focus(); }
function closeSearch() { pop.hidden = true; }
function doSearch() {
  const q = input.value.trim().toLowerCase();
  const hits = LESSONS.filter(l => !q || (l.t + ' ' + l.sub + ' ' + l.m.t).toLowerCase().includes(q)).slice(0, 30);
  sel = 0;
  results.innerHTML = hits.map((l, i) => `<a href="#/${l.id}/1" class="${i ? '' : 'sel'}">${esc(l.t)}<small>${esc(l.m.t)} · ${esc(l.sub)}</small></a>`).join('') || '<div style="padding:14px" class="note">No matches</div>';
}
$('#searchBtn').onclick = openSearch;
pop.onclick = e => { if (e.target === pop || e.target.closest('a')) closeSearch(); };
input.oninput = doSearch;
input.onkeydown = e => {
  const as = results.querySelectorAll('a');
  if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); sel = (sel + (e.key === 'ArrowDown' ? 1 : -1) + as.length) % as.length; as.forEach((a, i) => a.classList.toggle('sel', i === sel)); as[sel]?.scrollIntoView({ block: 'nearest' }); }
  if (e.key === 'Enter' && as[sel]) { location.hash = as[sel].getAttribute('href'); closeSearch(); }
  if (e.key === 'Escape') closeSearch();
};

document.addEventListener('keydown', e => {
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); openSearch(); return; }
  if (!pop.hidden || /INPUT|TEXTAREA|SELECT/.test(document.activeElement?.tagName)) return;
  if (!curL || document.body.classList.contains('full')) return;
  if (e.key === 'ArrowRight') go(curIdx + 1);
  else if (e.key === 'ArrowLeft') go(curIdx - 1);
  else if (e.key.toLowerCase() === 'r') replay();
  else if (e.key === ' ') { e.preventDefault(); togglePause(); }
});

/* ---------- router ---------- */
function route() {
  navToken++;                                   // invalidate any lesson still loading from a previous route
  const parts = location.hash.replace(/^#\/?/, '').split('/');
  const tab = ['board', 'cheatsheets', 'test'].includes(parts[0]) ? parts[0] : 'learn';
  document.querySelectorAll('.tabs a').forEach(a => a.classList.toggle('on', a.dataset.tab === tab));
  side.classList.remove('open');
  document.body.classList.toggle('full', tab === 'board');
  if (tab !== 'board') window.__boardCleanup?.();
  if (parts[0] === 'board') { curL = null; renderBoard(view, parts[1]); }
  else if (parts[0] === 'cheatsheets') showCheats(parts[1]);
  else if (parts[0] === 'test') { curL = null; renderTest(view, parts[1], { md, renderSide, hl }).then(() => { view.scrollTop = 0; }); }
  else if (parts[0] && byId[parts[0]]) {
    if (curL && curL.id === parts[0]) { const i = (+parts[1] || 1) - 1; if (i !== curIdx) { curIdx = Math.min(i, curL.steps.length - 1); renderStep(); } }
    else showLesson(parts[0], +parts[1] || 1);
  } else showHome();
}
window.addEventListener('hashchange', route);
route();
