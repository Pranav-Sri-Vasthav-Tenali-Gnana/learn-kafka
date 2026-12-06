// Shared sign-in gate for the Learning Hub and every course (same login everywhere).
// Usage in index.html <head>:  <script type="module" src="js/gate.js" data-app="./app.js"></script>
// data-app: module to load after sign-in (courses). Without it (hub), the page is simply revealed.
// The login is checked by decrypting gate.json (AES-256-GCM, key = PBKDF2-SHA-256(user + "\n" + password)).
// The derived key is remembered under one shared key name, so one sign-in unlocks every site on this origin.
const KEY = 'hub:key';
const appPath = document.querySelector('script[src*="gate.js"]')?.dataset.app;
const gateUrl = new URL('gate.json', import.meta.url).href;
const b64 = s => Uint8Array.from(atob(s), c => c.charCodeAt(0));
const style = document.createElement('style');
style.textContent = `html.locked body>*:not(#gate){display:none!important}
#gate{position:fixed;inset:0;z-index:9999;display:flex;align-items:center;justify-content:center;background:var(--bg,#0d1016);font-family:Inter,system-ui,sans-serif}
#gate .gbox{width:min(400px,92vw);background:var(--panel,#141821);border:1px solid var(--line,#283044);border-radius:14px;padding:24px;color:var(--text,#e8eaf0)}
#gate h1{font:700 24px 'Space Grotesk',Inter,sans-serif;margin:0 0 6px}#gate p{margin:0 0 16px;font-size:13px;color:var(--muted,#8a93a8);line-height:1.5}
#gate input[type=text],#gate input[type=password]{width:100%;box-sizing:border-box;margin:0 0 10px;padding:9px 10px;border-radius:8px;border:1px solid var(--line2,#323b52);background:var(--panel2,#1a1f2b);color:inherit;font:14px Inter,sans-serif}
#gate label{display:block;font-size:13px;color:var(--muted,#8a93a8);margin:0 0 12px}
#gate button{width:100%;padding:10px;border:0;border-radius:8px;background:var(--acc,#2dd4bf);color:#04201c;font:600 14px Inter,sans-serif;cursor:pointer}
#gate .gmsg{min-height:18px;margin-top:10px;font-size:13px;color:#f87171}
#lockBtn{position:fixed;left:10px;bottom:10px;z-index:50;background:var(--panel2,#1a1f2b);color:var(--muted,#8a93a8);border:1px solid var(--line2,#323b52);border-radius:8px;padding:4px 9px;font:12px Inter,sans-serif;cursor:pointer;opacity:.75}
#lockBtn:hover{opacity:1}`;
document.head.appendChild(style);
document.documentElement.classList.add('locked');

async function derive(user, pass, salt, iter) {
  const base = await crypto.subtle.importKey('raw', new TextEncoder().encode(`${user.trim().toLowerCase()}\n${pass}`), 'PBKDF2', false, ['deriveKey']);
  return crypto.subtle.deriveKey({ name: 'PBKDF2', hash: 'SHA-256', salt: b64(salt), iterations: iter }, base, { name: 'AES-GCM', length: 256 }, true, ['decrypt']);
}
// gate.json holds one {iv, ct} per login (the owner's and any friends'), all with the shared salt; a key is valid if it opens any of them.
const check = async (g, key) => {
  for (const e of g.keys || [{ iv: g.iv, ct: g.ct }]) {
    try { if (new TextDecoder().decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: b64(e.iv) }, key, b64(e.ct))) === 'ok') return true; } catch { /* not this login */ }
  }
  return false;
};

async function unlock() {
  document.getElementById('gate')?.remove();
  document.documentElement.classList.remove('locked');
  const b = document.createElement('button'); b.id = 'lockBtn'; b.textContent = '🔒 Lock'; b.title = 'Sign out of all courses on this device';
  b.onclick = () => { localStorage.removeItem(KEY); sessionStorage.removeItem(KEY); location.reload(); };
  document.body.appendChild(b);
  if (appPath) await import(new URL(appPath, import.meta.url).href);
}

function form(g) {
  const d = document.createElement('div'); d.id = 'gate';
  d.innerHTML = `<form class="gbox"><h1>Sign in</h1><p>These courses are private for now. Sign in once to unlock the Learning Hub and every course on this device.</p>
    <input type="text" name="u" placeholder="User ID" autocomplete="username" required>
    <input type="password" name="p" placeholder="Password" autocomplete="current-password" required>
    <label><input type="checkbox" name="r" checked> Remember me on this device</label>
    <button type="submit">Unlock</button><div class="gmsg"></div></form>`;
  document.body.appendChild(d);
  const f = d.querySelector('form'), msg = d.querySelector('.gmsg');
  f.onsubmit = async e => {
    e.preventDefault(); msg.style.color = '#8a93a8'; msg.textContent = 'Unlocking…'; f.querySelector('button').disabled = true;
    try {
      const key = await derive(f.u.value, f.p.value, g.salt, g.iter);
      if (!(await check(g, key))) throw 0;
      const raw = btoa(String.fromCharCode(...new Uint8Array(await crypto.subtle.exportKey('raw', key))));
      (f.r.checked ? localStorage : sessionStorage).setItem(KEY, `${g.salt}:${raw}`);
      await unlock();
    } catch { msg.style.color = '#f87171'; msg.textContent = 'Wrong user ID or password.'; f.querySelector('button').disabled = false; }
  };
}

(async () => {
  if (document.readyState === 'loading') await new Promise(r => document.addEventListener('DOMContentLoaded', r, { once: true }));
  let g; try { g = await (await fetch(gateUrl, { cache: 'no-store' })).json(); } catch { document.body.insertAdjacentHTML('beforeend', '<div id="gate"><p>Could not load sign-in.</p></div>'); return; }
  const saved = localStorage.getItem(KEY) || sessionStorage.getItem(KEY);
  if (saved?.startsWith(g.salt + ':')) {
    try { const key = await crypto.subtle.importKey('raw', b64(saved.split(':')[1]), 'AES-GCM', false, ['decrypt']); if (await check(g, key)) return unlock(); } catch { /* fall through to form */ }
  }
  form(g);
})();
