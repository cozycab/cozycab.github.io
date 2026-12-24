// COZYCAB PWA – talks MQTT over WebSocket to the box (contract: COZYCAB/doku/mqtt-schema.md)
// or runs a built-in demo box without any broker.
'use strict';
(() => {
  const APP_VERSION = '1.14.1';
  const CONTRACT = 1;
  const LIB = {
    mqtt: 'https://cdn.jsdelivr.net/npm/mqtt@5.10.1/dist/mqtt.min.js',
    jsqr: 'https://cdn.jsdelivr.net/npm/jsqr@1.4.0/dist/jsQR.js',
  };
  const SEND_DELAY = 700; // command goes out 700 ms after the last tap
  const ACK_TIMEOUT = 90000; // no cmd_seq echo within 90 s -> "not confirmed"
  const APPLY_TIMEOUT = 100000; // box accepted the command, but the CP plus does not report it within 100 s
  const STALE_MS = 180000; // no state for 3 min -> treat the box as offline
  const K_CFG = 'cozycab.cfg';
  const K_PREFS = 'cozycab.prefs';
  const K_MODE = 'cozycab.mode';
  const K_RAMP = 'cozycab.ramp'; // length of the wedges' slope in cm, only kept on this device
  const K_BATT = 'cozycab.batt'; // id of the box that last reported a battery

  const $ = (id) => document.getElementById(id);
  const store = {
    get(k) {
      try {
        return JSON.parse(localStorage.getItem(k));
      } catch {
        return null;
      }
    },
    set(k, v) {
      try {
        localStorage.setItem(k, JSON.stringify(v));
      } catch {
        /* private mode: keep it in memory only */
      }
    },
    del(k) {
      try {
        localStorage.removeItem(k);
      } catch {
        /* ignore */
      }
    },
  };

  // ---------- helpers ----------
  const de1 = (v) => (v == null || Number.isNaN(v) ? '–' : (Math.round(v * 10) / 10).toLocaleString('de-DE', { minimumFractionDigits: 1, maximumFractionDigits: 1 }));
  const hhmm = (ms) => new Date(ms).toLocaleTimeString('de-DE', { hour: '2-digit', minute: '2-digit' });
  // Day + time for "last received" stamps: "heute 19:40", "gestern 22:06", otherwise "12.12. 19:40"
  // (with year if it is not the current one).
  function when(ms) {
    const d = new Date(ms);
    const day = (x) => new Date(x.getFullYear(), x.getMonth(), x.getDate()).getTime();
    const diff = Math.round((day(new Date()) - day(d)) / 86400000);
    let date;
    if (diff === 0) date = 'heute';
    else if (diff === 1) date = 'gestern';
    else
      date = d.toLocaleDateString('de-DE', d.getFullYear() === new Date().getFullYear()
        ? { day: '2-digit', month: '2-digit' }
        : { day: '2-digit', month: '2-digit', year: 'numeric' });
    return date + '\u00a0' + hhmm(ms);
  }
  function ago(ms, since) {
    const m = Math.max(0, Math.round((Date.now() - ms) / 60000));
    if (m < 1) return since ? 'seit eben' : 'gerade eben';
    if (m < 60) return (since ? 'seit ' : 'vor ') + m + ' Min.';
    const h = Math.round(m / 60);
    if (h < 48) return (since ? 'seit ' : 'vor ') + h + ' Std.';
    return (since ? 'seit ' : 'vor ') + Math.round(h / 24) + ' Tagen';
  }
  const num = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : null);
  function loadScript(src) {
    return new Promise((ok, fail) => {
      if (document.querySelector(`script[src="${src}"]`)) return ok();
      const s = document.createElement('script');
      s.src = src;
      s.crossOrigin = 'anonymous';
      s.onload = () => ok();
      s.onerror = () => fail(new Error('load ' + src));
      document.head.appendChild(s);
    });
  }
  function el(tag, attrs, text) {
    const e = document.createElement(tag);
    Object.entries(attrs || {}).forEach(([k, v]) => e.setAttribute(k, v));
    if (text != null) e.textContent = text;
    return e;
  }
  function kvList(dl, rows) {
    dl.replaceChildren(
      ...rows.map(([k, v]) => {
        const d = el('div');
        d.append(el('dt', {}, k), el('dd', {}, v));
        return d;
      }),
    );
  }

  // ---------- state ----------
  let cfg = store.get(K_CFG); // {v,id,n,b,u,p}
  const prefs = Object.assign({ kg: 11, theme: 'auto' }, store.get(K_PREFS));

  // theme: 'auto' follows the phone, 'light'/'dark' force it (CSS reads data-theme on <html>)
  const THEME_BAR = { light: '#f7f9fb', dark: '#121921' };
  function applyTheme() {
    const t = prefs.theme;
    const root = document.documentElement;
    if (t === 'light' || t === 'dark') root.dataset.theme = t;
    else delete root.dataset.theme;
    document.querySelectorAll('meta[name="theme-color"]').forEach((m) => {
      const own = (m.media || '').includes('dark') ? 'dark' : 'light';
      m.content = THEME_BAR[t === 'light' || t === 'dark' ? t : own];
    });
  }
  applyTheme();
  let mode = null; // 'demo' | 'live' | null (setup screen)
  let link = null;
  const box = { conn: 'idle', status: null, state: null, hist: null, scan: null, seenAt: 0 };
  let want = null; // locally chosen heater state while a command is on its way
  let pendSeq = 0;
  let accepted = false; // box echoed cmd_seq, but may still report the old heater values
  // box settings (camper name, bottle names, active bottle) live in the box, shared by all phones
  let wantCfg = null;
  let cfgSeq = 0;
  let cfgTimer = null;
  let cfgMsg = null; // null | 'busy' | 'ok' | error text
  let cfgPre = false; // the last change was a quick button: show its result there
  // gas sensor pairing (cmd "pair", list on topic scan)
  let pairSeq = 0;
  let pairTimer = null;
  let pairMsg = '';
  let pairOk = '';
  let pairMore = false;
  let sendTimer = null;
  let ackTimer = null;
  let sync = { kind: 'idle', at: 0 };
  let lastT = 21;
  let lastFan = 1;
  let tab = location.hash === '#gas' ? 'gas' : 'heizung';
  let autoTab = tab !== 'gas'; // start on the battery view (if there is one), until the user picks a view or the box has reported

  // ---------- derived ----------
  function lastSeen() {
    const ts = num(box.state && box.state.ts);
    return ts && ts > 1e9 ? ts * 1000 : box.seenAt;
  }
  function boxOnline() {
    if (mode === 'live' && box.conn !== 'up') return false;
    if (box.status === 'offline' || !box.state) return false;
    return Date.now() - lastSeen() < STALE_MS;
  }
  const truma = () => (box.state && box.state.truma) || {};
  const cpOk = () => truma().cp_plus === 1;
  const locked = () => !boxOnline() || !cpOk();

  // map the box's reported Truma values to the UI model (see contract, section 3)
  function reported() {
    const t = truma();
    const set = num(t.room_set);
    const on = t.room_on === 1 || (t.room_on !== 0 && set != null && set >= 5);
    if (set != null && set >= 5) lastT = Math.round(set);
    const ws = num(t.water_set);
    let water = 0;
    if (t.water_on !== 0 && ws != null) water = ws >= 100 ? 200 : ws >= 55 ? 60 : ws >= 35 ? 40 : 0;
    if (t.fan === 1 || t.fan === 10 || t.fan === 11) lastFan = t.fan;
    return { on, t: lastT, water, fan: lastFan, energy: t.energy || null };
  }
  const ui = () => want || reported();
  // does the box report what was asked for? (temperature and fan only matter while heating)
  function applied(withFan) {
    if (!want) return true;
    const r = reported();
    if (r.on !== want.on || r.water !== want.water) return false;
    if (want.energySet && r.energy !== want.energy) return false;
    return !want.on || (r.t === want.t && (!withFan || truma().fan === (want.fan || 1)));
  }

  // settings reported by the box (state.cfg), overlaid with a change that is on its way
  const hasBoxCfg = () => !!(box.state && box.state.cfg && typeof box.state.cfg === 'object');
  const boxCfg = () => Object.assign({}, hasBoxCfg() ? box.state.cfg : {}, wantCfg || {});
  const gasNames = () => {
    const c = boxCfg();
    return [c.ga || 'Links', c.gb || 'Rechts'];
  };
  // energy source: needs firmware A-0.6.0+ and a Combi E (set in the settings or detected by the box)
  const canEnergy = () => truma().energy !== undefined;
  const hasElectric = () => canEnergy() && num(boxCfg().e) === 1;
  // quick buttons (frost protection, economy, comfort): stored in the box from firmware A-0.8.0 on, fixed values before
  const PRESETS = { p1: 5, p2: 18, p3: 21 };
  const canPresets = () => hasBoxCfg() && num(box.state.cfg.p1) != null;
  const preset = (k) => num(boxCfg()[k]) || PRESETS[k];
  // bottle size: stored in the box from firmware A-0.11.0 on, before (or never set there) each phone has its own
  const bottleKg = () => num(boxCfg().kg) || prefs.kg;
  const activeGas = () => (hasBoxCfg() ? (num(boxCfg().act) === 1 ? 1 : 0) : null);
  const esc = (t) => String(t).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
  const level = (p) => (p == null ? 'none' : p <= 20 ? 'crit' : p <= 40 ? 'low' : 'ok');
  function gasLevels() {
    const s = box.state || {};
    return [num(s.gas_a && s.gas_a.level), num(s.gas_b && s.gas_b.level)];
  }
  // gas sensors that stay silent although the box has run long enough to hear them
  const GAS_GRACE_S = 300;
  function gasMissing() {
    if (!box.state || !boxOnline()) return [];
    const up = num(box.state.uptime);
    if (up != null && up < GAS_GRACE_S) return [];
    const [a, b] = gasLevels();
    const nm = gasNames();
    const un = gasUnpaired();
    return [[nm[0], a, un[0]], [nm[1], b, un[1]]].filter(([, v, u]) => v == null && !u).map(([n]) => n);
  }
  // ---------- battery (firmware A-0.9.0+, contract section 10) ----------
  // state.bat.p has one entry per battery (null = not read lately); several batteries are wired in parallel and
  // therefore shown as one: sum of Ah and A, mean voltage, coldest (or too hot) temperature.
  const batPacks = () => (box.state && box.state.bat && Array.isArray(box.state.bat.p) ? box.state.bat.p : []);
  const hasBat = () => batPacks().length > 0;
  // Until the first state arrives, go by what this box reported last time: the app then opens on the battery view at once.
  const boxId = () => (mode === 'demo' ? 'demo' : cfg && cfg.id);
  const showBat = () => (box.state ? hasBat() : !!boxId() && store.get(K_BATT) === boxId());
  function rememberBat() {
    const known = store.get(K_BATT) === boxId();
    if (hasBat() && !known) store.set(K_BATT, boxId());
    else if (!hasBat() && known) store.del(K_BATT);
  }
  const BAT_STALE_MIN = 5;
  const spread = (p) => (Array.isArray(p.c) && p.c.length ? Math.max(...p.c) - Math.min(...p.c) : 0);
  // LFP cells drift apart by themselves when nearly full or nearly empty, a small gap only means something in between.
  // Outside that range only a big gap counts. Limits are ASSUMED.
  const cellsMid = (p) => p.soc >= 20 && p.soc <= 90;
  const cellsBad = (p) => spread(p) >= (cellsMid(p) ? 50 : 300);
  function batTotal() {
    const all = batPacks();
    const p = all.filter(Boolean);
    if (!p.length) return null;
    const sum = (k) => p.reduce((x, y) => x + (num(y[k]) || 0), 0);
    const ts = p.map((x) => num(x.t)).filter((v) => v != null);
    const hot = Math.max(...ts);
    const cap = sum('cap');
    const at = Math.min(...p.map((x) => lastSeen() - (num(x.age) || 0) * 1000));
    return { n: p.length, of: all.length, cap, rest: sum('rest'), soc: cap > 0 ? Math.round((100 * sum('rest')) / cap) : 0, a: sum('a'), v: sum('v') / p.length, t: !ts.length ? null : hot >= 50 ? hot : Math.min(...ts), at };
  }
  // Lithium batteries must not be charged at 0 °C or less, nor when very hot. Back to normal with some distance, so
  // the hint does not flicker. The limits are those of Leopold's battery, ASSUMED for MOLL.
  let batTemp = 'ok';
  function tempState(t) {
    if (t == null) return 'ok';
    if (t <= 0) batTemp = 'cold';
    else if (t >= 50) batTemp = 'hot';
    else if ((batTemp === 'cold' && t >= 5) || (batTemp === 'hot' && t <= 45)) batTemp = 'ok';
    return batTemp;
  }
  // what is worth saying about the single batteries, most important first
  function duoState() {
    const p = batPacks();
    const miss = p.findIndex((x) => !x);
    if (miss >= 0) {
      const up = num(box.state.uptime);
      if (up != null && up < GAS_GRACE_S) return ['', 'wird gerade ausgelesen …'];
      return ['c-warn', p.every((x) => !x) ? (p.length > 1 ? 'antworten nicht' : 'antwortet nicht') : `Batterie ${miss + 1} antwortet nicht`];
    }
    const c = p.findIndex(cellsBad);
    if (c >= 0) return ['c-warn', (p.length > 1 ? `Batterie ${c + 1}: ` : '') + 'Zellen ungleich'];
    if (p.length < 2) return ['c-ok', 'Zellen in Ordnung'];
    const socs = p.map((x) => num(x.soc) || 0);
    if (Math.max(...socs) - Math.min(...socs) >= 10) return ['c-warn', 'unterschiedlich voll'];
    const a = batTotal().a;
    if (Math.abs(a) >= 3 && p.some((x) => x.a / a > 0.7)) return ['c-warn', 'teilen sich den Strom ungleich'];
    return ['c-ok', 'Alles gleichmäßig'];
  }
  // ---------- gas sensor pairing (firmware A-0.4.0+, contract section 9) ----------
  // only boxes that report gas_x.mac can pair; mac null = slot not paired
  const canPair = () => !!(box.state && box.state.gas_a && typeof box.state.gas_a === 'object' && 'mac' in box.state.gas_a);
  // firmware A-0.12.0+ also reads Mopeka sensors; gas_x.k = kind of the paired sensor
  const canMopeka = () => canPair() && 'k' in box.state.gas_a;
  // a Mopeka that is heard but gets no usable echo: not attached well, or the bottle is nearly empty
  const noEcho = (g) => !!g && g.k === 'mopeka' && num(g.level) == null && num(g.batt) != null;
  const wrongSensor = () => `passt nicht, ist das ein LevelControl${canMopeka() ? ' oder Mopeka' : ''}?`;
  const pairedMacs = () => {
    const s = box.state || {};
    return [(s.gas_a && s.gas_a.mac) || null, (s.gas_b && s.gas_b.mac) || null];
  };
  const gasUnpaired = () => (canPair() ? pairedMacs().map((m) => !m) : [false, false]);
  const WEAK_RSSI = -90; // weaker candidates only behind "show more"
  const sigBars = (r) => (r >= -65 ? 4 : r >= -75 ? 3 : r >= -85 ? 2 : 1);
  const sigText = (r) => ['', 'schwach', 'mittel', 'stark', 'sehr stark'][sigBars(r)];
  // exactly two sensors clearly stronger than all others -> suggest them (owner still confirms)
  function pairSuggestion(list) {
    const pressed = (list || []).filter((c) => c.sync); // Mopeka: the owner pressed the button on the sensor
    if (pressed.length === 2) return pressed.map((c) => c.mac);
    const ok = (list || []).filter((c) => num(c.rssi) != null && c.seen >= 2);
    if (ok.length < 2) return null;
    const [x, y, z] = ok;
    if (y.rssi < -85) return null;
    if (z && y.rssi - z.rssi < 15) return null;
    return [x.mac, y.mac];
  }
  const searching = () => !!(box.scan && !box.scan.done && scanLeft() > 0);
  const scanLeft = () => (box.scan ? Math.max(0, Math.round(num(box.scan.left) - (Date.now() - box.scan.at) / 1000)) : 0);
  // desk test firmware: the Truma values are simulated by the box itself
  const simulated = () => !!(box.state && box.state.sim === 1);
  const GAS_MAX_KG_H = 0.6; // a Combi 6 burns up to about 0.5 kg/h
  // days left from the consumption of the last up to 3 days of hourly history
  function reach() {
    const h = box.hist;
    const [a, b] = gasLevels();
    if (a == null && b == null) return null;
    if (!h || !Array.isArray(h.gas_a) || !Array.isArray(h.gas_b) || !h.gas_step) return null;
    // per bottle: hours without a value (box off) are skipped, rises are bottle swaps or noise,
    // drops below 1 % are noise until they add up. A drop faster than any heater can burn is the sensor correcting
    // itself (seen: 100 -> 88 -> 100 -> 88 % with the heater off), not consumption.
    const maxDrop = (GAS_MAX_KG_H * 100 * h.gas_step) / 3600 / bottleKg();
    let used = 0;
    let steps = 0;
    for (const vals of [h.gas_a, h.gas_b]) {
      let ref = null;
      let refAt = 0;
      let first = null;
      vals.forEach((x, i) => {
        const v = num(x);
        if (v == null) return;
        if (first == null) first = i;
        steps = Math.max(steps, i - first);
        if (ref == null || v > ref + 5) ref = v;
        else if (v <= ref - 1) {
          if (ref - v <= Math.max(2, maxDrop * (i - refAt))) used += ref - v;
          ref = v;
        }
        // every reading near the reference confirms it, so a later jump cannot hide behind a long quiet time
        if (Math.abs(v - ref) < 2) refAt = i;
      });
    }
    const span = steps * h.gas_step;
    if (span < 24 * 3600) return null;
    const kgPerDay = ((used * bottleKg()) / 100) * (86400 / span);
    const left = (((a || 0) + (b || 0)) * bottleKg()) / 100;
    if (used < 3 || kgPerDay < 0.05) return { low: true }; // too little to calculate with, resolution is 1 %
    return { days: left / kgPerDay, over: Math.max(1, Math.round(span / 86400)) };
  }

  // ---------- rendering ----------
  const displayName = () => boxCfg().n || (mode === 'demo' ? 'Demo-Camper' : (cfg && cfg.n) || 'Mein Camper');
  function showScreen(which) {
    const main = which === 'main';
    $('setup').hidden = main;
    ['top', 'views', 'tabs'].forEach((id) => ($(id).hidden = !main));
    layout();
  }

  // ---------- tablet layout ----------
  // Decided by the window width, not by the device: phone = one view + tabs, from 700 px on all views side by side.
  // Landscape additionally moves the temperature chart above the gas facts (third column), so everything fits on one page.
  const mqWide = matchMedia('(min-width:700px)');
  const mqLand = matchMedia('(min-width:900px) and (orientation:landscape)');
  const isWide = () => document.body.classList.contains('wide');
  // temperature sensors: only the demo has them so far, the boxes cannot read any yet
  const hasTemp = () => !!(box.state && Array.isArray(box.state.temps) && box.state.temps.length);
  function layout() {
    const wide = mqWide.matches && !$('views').hidden;
    const land = wide && mqLand.matches;
    document.body.classList.toggle('wide', wide);
    document.body.classList.toggle('land', land);
    const batt = showBat();
    document.body.classList.toggle('batt', batt);
    $('tabbatt').hidden = !batt;
    $('peek-batt').hidden = $('peek-batt2').hidden = !batt;
    const temp = hasTemp();
    document.body.classList.toggle('temp', temp);
    $('tabtemp').hidden = !temp;
    if ((!batt && tab === 'batt') || (!temp && tab === 'temp')) showTab('heizung');
    if (batt && autoTab) showTab('batt');
    // the tablet shows an overview; charts and rarely used settings open in the details sheet (openMore)
    if ($('dlg-more').open) $('dlg-more').close();
    moreBack();
    $('view-heizung').append($('roomcard'));
    $('view-temp').append($('t-card'), $('t-chartcard'));
    $('t-card').hidden = $('t-chartcard').hidden = !temp;
    tickClock();
    if (wide && batt && box.state) requestAnimationFrame(() => renderBat());
    showViews();
    keepAwake();
  }
  // ---------- tablet: details sheet ----------
  // The card's own elements are moved into the sheet and back afterwards, so their handlers and rendering stay as they are.
  const MORE = {
    heat: { title: 'Heizung', ids: ['planrow', 'heat-more', 'roomcard'] },
    gas: { title: 'Gas', ids: ['factscard', 'pair-entry'] },
    temp: { title: 'Temperatur', ids: ['t-chartcard', 't-edit'] },
  };
  var moreMoved = []; // var: layout() may run before this line
  function moreBack() {
    moreMoved.forEach(([n, mark]) => { mark.replaceWith(n); });
    moreMoved = [];
  }
  var moreKind = '';
  function openMore(kind) {
    moreBack();
    moreKind = kind;
    $('more-chips').hidden = true;
    const m = MORE[kind];
    $('more-h').textContent = kind === 'temp' && box.state && box.state.temps && box.state.temps[tempSel] ? box.state.temps[tempSel].n : m.title;
    m.ids.forEach((id) => {
      const n = $(id);
      const mark = document.createComment(id);
      n.replaceWith(mark);
      $('more-body').append(n);
      moreMoved.push([n, mark]);
    });
    if (!$('dlg-more').open) $('dlg-more').showModal();
    if (kind === 'temp') renderTemp();
    if (kind === 'heat') renderChart();
  }
  $('dlg-more').addEventListener('close', moreBack);
  $('heat-more-btn').addEventListener('click', () => openMore('heat'));
  $('gas-more-btn').addEventListener('click', () => openMore('gas'));
  $('temp-more-btn').addEventListener('click', () => openMore('temp'));
  // Seasonal decoration on the logo. One entry per occasion: first and last day as [month, day], both
  // included, may run over new year. ort: own place instead of the one on the "c". viewBox + drawing sit on the "c"; purely decorative, never a status.
  const ANLAESSE = [
    { name: 'silvester', von: [12, 31], bis: [1, 3], box: '0 0 140 110', ort: 'left:3.67em;top:-.3em;width:1.3em;height:1.02em;transform:none',
      bild: '<g transform="translate(44 62) rotate(28) scale(1.05)"><path d="M0 24V62" stroke="#c99a63" stroke-width="5" stroke-linecap="round"/><path d="M-7 28q-3 12-9 18M7 28q3 12 9 18" stroke="#f5b53d" stroke-width="5" stroke-linecap="round" fill="none"/><rect x="-12" y="-20" width="24" height="44" rx="4" fill="#ffe9c9"/><path d="M-12-8l24-9v11l-24 9zM-12 11l24-9v11l-24 9z" fill="#dc3a32"/><path d="M-17-18 0-46 17-18Z" fill="#dc3a32" stroke="#dc3a32" stroke-width="4" stroke-linejoin="round"/></g><path d="M112.8 37.8L128.5 41.0M102.2 44.8L99.0 60.5M95.2 34.2L79.5 31.0M105.8 27.2L109.0 11.5" stroke="#f5b53d" stroke-width="7" stroke-linecap="round" fill="none"/><path d="M109.0 43.5L114.8 52.3M96.5 41.0L87.7 46.8M99.0 28.5L93.2 19.7M111.5 31.0L120.3 25.2" stroke="#e1702f" stroke-width="7" stroke-linecap="round" fill="none"/>' },
    { name: 'weihnachten', von: [12, 1], bis: [12, 28], box: '0 0 140 110',
      bild: '<path d="M18 82C20 50 34 14 66 8c30-5 53 17 61 45l-13 7c-6-12-13-19-22-22 6 14 9 28 10 44Z" fill="#dc3a32"/><path d="M92 38c-8-4-18-2-26 4 13 3 22 18 23 40h13c-1-16-4-30-10-44Z" fill="#b0262a"/><path d="M18 84q42 9 84 0" fill="none" stroke="#ffe9c9" stroke-width="22" stroke-linecap="round"/><circle cx="123" cy="62" r="13" fill="#ffe9c9"/>' },
  ];
  const anlassAm = (d) => {
    const t = (d.getMonth() + 1) * 100 + d.getDate();
    return ANLAESSE.find(({ von, bis }) => {
      const a = von[0] * 100 + von[1], b = bis[0] * 100 + bis[1];
      return a <= b ? t >= a && t <= b : t >= a || t <= b;
    });
  };
  function showAnlass() {
    const el = $('deko'), a = anlassAm(new Date()), name = a ? a.name : '';
    if (el.dataset.name === name) return;
    el.dataset.name = name;
    el.toggleAttribute('hidden', !a);
    el.style.cssText = (a && a.ort) || '';
    el.setAttribute('viewBox', a ? a.box : '0 0 1 1');
    el.innerHTML = a ? a.bild : '';
  }
  showAnlass();
  setInterval(showAnlass, 60000);   // a wall tablet runs for weeks

  // tablet header: time and date, as on a wall display
  function tickClock() {
    if (!isWide()) return;
    const d = new Date();
    $('clock-t').textContent = d.toLocaleTimeString('de-DE', { hour: '2-digit', minute: '2-digit' });
    $('clock-d').textContent = d.toLocaleDateString('de-DE', { weekday: 'long', day: 'numeric', month: 'long' });
  }
  setInterval(tickClock, 15000);

  function showViews() {
    $('view-batt').hidden = !showBat() || (!isWide() && tab !== 'batt');
    $('view-heizung').hidden = !isWide() && tab !== 'heizung';
    $('view-gas').hidden = !isWide() && tab !== 'gas';
    $('view-temp').hidden = !hasTemp() || (!isWide() && tab !== 'temp');
  }
  [mqWide, mqLand].forEach((m) =>
    m.addEventListener('change', () => {
      layout();
      render();
    }),
  );

  // Keep the screen on (tablet on the wall). Default on for tablets; phones and PCs never hold the lock.
  const isTablet = () => 'wakeLock' in navigator && Math.min(screen.width, screen.height) >= 600 && matchMedia('(pointer:coarse)').matches;
  const wantAwake = () => 'wakeLock' in navigator && document.visibilityState === 'visible' && (!!lv || (isTablet() && prefs.awake !== false && !$('views').hidden));
  let wakeLock = null;
  let wakeBusy = false;
  async function keepAwake() {
    if (wakeBusy) return;
    wakeBusy = true;
    try {
      if (wantAwake() && !wakeLock) {
        const l = await navigator.wakeLock.request('screen');
        wakeLock = l;
        // the browser releases the lock when the app goes to the background
        l.addEventListener('release', () => wakeLock === l && (wakeLock = null));
      }
      if (!wantAwake() && wakeLock) await wakeLock.release();
    } catch {
      /* refused, e.g. battery saver: the 15 s timer tries again */
    }
    wakeBusy = false;
  }

  function showTab(t) {
    tab = t;
    showViews();
    document.querySelectorAll('.tab').forEach((b) => b.toggleAttribute('aria-current', false));
    document.querySelector(`.tab[data-tab="${t}"]`).setAttribute('aria-current', 'page');
    window.scrollTo(0, 0);
  }

  function pickTab(t) {
    autoTab = false;
    showTab(t);
  }

  function connPill() {
    const pill = $('pill');
    let cls = '';
    let txt;
    if (mode === 'live' && box.conn === 'auth') (cls = 'bad'), (txt = 'Zugang abgelehnt');
    else if (mode === 'live' && box.conn === 'down') (cls = 'bad'), (txt = 'Keine Verbindung');
    else if (mode === 'live' && box.conn !== 'up') (cls = 'warn'), (txt = 'Verbinde …');
    else if (!box.state) (cls = 'warn'), (txt = 'Warte auf Box …');
    else if (!boxOnline()) (cls = 'bad'), (txt = 'Offline');
    else txt = 'Online';
    pill.className = 'pill ' + cls;
    $('pilltxt').textContent = txt;
  }

  function banner(kind, title, text) {
    const d = el('div', { class: 'banner' + (kind === 'warn' ? ' warn' : ''), role: 'status' });
    const t = el('span');
    t.append(el('b', {}, title), document.createTextNode(' ' + text));
    d.append(el('span', { 'aria-hidden': 'true' }, '⚠'), t);
    return d;
  }
  // general = messages about the whole box, own = messages about this view only (the tablet shows both views at once
  // and therefore the general ones just once, on top)
  function banners(forGas, general = true, own = true) {
    const name = displayName();
    const out = [];
    if (!general) {
      /* shown on top */
    } else if (mode === 'live' && box.conn === 'auth') out.push(banner('bad', 'Zugang abgelehnt.', 'Der Server kennt diese Zugangsdaten nicht. Bitte den QR-Code der Box neu scannen.'));
    else if (mode === 'live' && box.conn === 'down') out.push(banner('bad', 'Keine Verbindung zum Server.', 'Hat dein Gerät Internet? Die App versucht es weiter, die Bedienung ist so lange gesperrt.'));
    else if (box.state && !boxOnline()) out.push(banner('bad', name + ' ist offline.', `Letzter Stand ${when(lastSeen())} Uhr (${ago(lastSeen())}). ${forGas ? 'Die Füllstände sind nicht aktuell.' : 'Die angezeigten Werte sind nicht aktuell, die Bedienung ist gesperrt.'}`));
    else if (!box.state && (mode === 'demo' || box.conn === 'up')) out.push(banner('warn', 'Noch kein Stand von der Box.', 'Ist sie eingeschaltet und im WLAN?'));
    if (own && !forGas && box.state && boxOnline()) {
      const t = truma();
      if (simulated()) out.push(banner('warn', 'Testmodus.', 'Diese Box ist mit keiner echten Heizung verbunden. Werte und Bestätigungen sind nur simuliert.'));
      if (t.cp_plus !== 1) out.push(banner('warn', 'Heizung nicht erreichbar.', 'Die Box erreicht das Truma-Bedienteil (CP plus) gerade nicht, Heizbefehle sind gesperrt.'));
      else if (t.error === 1) out.push(banner('bad', 'Die Heizung meldet einen Fehler.', (num(t.err_code) ? 'Code ' + t.err_code + '. ' : '') + 'Details stehen am Truma-Bedienteil (CP plus).'));
    }
    // gas: a nearly empty bottle gets a clear call to action
    if (own && forGas && box.state) {
      const miss = gasMissing();
      const weak = miss.length ? [box.state.gas_a, box.state.gas_b].map((g, i) => (noEcho(g) ? gasNames()[i] : null)).filter(Boolean) : [];
      if (weak.length) out.push(banner('warn', `Gassensor „${weak.join('“ und „')}“ misst gerade nicht.`, 'Er meldet sich, bekommt aber kein klares Signal. Sitzt er fest und mittig unter der Flasche? Auch eine fast leere Flasche kann der Grund sein.'));
      const dead = miss.filter((n) => !weak.includes(n));
      if (dead.length === 2) out.push(banner('bad', 'Keine Gassensoren gefunden.', 'Die Box empfängt keinen Sensor. Sind die Sensoren montiert, nah genug an der Box und die Batterien in Ordnung?'));
      else if (dead.length) out.push(banner('warn', 'Gassensor „' + dead[0] + '“ meldet sich nicht.', 'Ist er montiert, nah genug an der Box und die Batterie in Ordnung?'));
      const [a, b] = gasLevels();
      const nm = gasNames();
      const crit = [[nm[0], a], [nm[1], b]].filter(([, v]) => level(v) === 'crit').map(([n]) => n);
      if (crit.length === 2) out.push(banner('bad', 'Beide Flaschen fast leer.', 'Bitte bald Gas besorgen.'));
      else if (crit.length) out.push(banner('bad', 'Flasche „' + crit[0] + '“ ist fast leer.', 'Bitte bald wechseln.'));
    }
    return out;
  }

  function renderHeat() {
    const u = ui();
    const t = truma();
    const lk = locked();
    const known = !!(box.state || want); // without any state nothing is shown as set
    $('heat').classList.toggle('off', !known || !u.on);
    $('heat').classList.toggle('locked', lk);
    document.querySelectorAll('#heat .ctl button').forEach((b) => b.setAttribute('aria-disabled', String(lk)));
    $('setv').textContent = known ? u.t : '–';
    $('power').setAttribute('aria-checked', String(known && u.on));
    $('pwtxt').textContent = !known ? '–' : u.on ? 'An' : 'Aus';
    $('setcap').textContent = !known || u.on ? 'Solltemperatur' : 'Heizung aus';
    document.querySelectorAll('.chip').forEach((c) => {
      const v = preset(c.dataset.p);
      c.querySelector('small').textContent = v + '\u00a0°C';
      c.setAttribute('aria-pressed', String(known && u.on && v === u.t));
    });
    document.querySelectorAll('#water button').forEach((b) => b.setAttribute('aria-pressed', String(known && +b.dataset.v === u.water)));
    document.querySelectorAll('#fan button').forEach((b) => b.setAttribute('aria-pressed', String(known && +b.dataset.v === u.fan)));
    $('energy-box').hidden = !hasElectric();
    // ask once per phone, otherwise nobody finds the setting; "no" can be changed in the settings
    $('elec-ask').hidden = !canEnergy() || hasElectric() || !hasBoxCfg() || prefs.noElec === true;
    document.querySelectorAll('#energy button').forEach((b) => b.setAttribute('aria-pressed', String(known && b.dataset.v === u.energy)));
    const el2 = /2$/.test(u.energy || '');
    $('energy-hint').textContent =
      !u.on && !u.water ? 'Gilt, sobald Heizung oder Warmwasser läuft.'
        : u.energy && u.energy !== 'gas' ? `Braucht Landstrom und zieht dort bis zu ${el2 ? '7,8' : '3,9'} A.`
          : '';
    const room = num(t.room);
    $('roomnow').textContent = room == null ? '–' : de1(room) + ' °C';
    ['peekheat', 'peekheat2'].forEach((id) => {
      const ph = $(id);
      ph.replaceChildren();
      if (box.state && boxOnline() && !cpOk()) ph.append(el('span', { class: 'crit' }, 'nicht erreichbar'));
      else if (!known) ph.append('noch kein Stand');
      else ph.append((u.on ? 'an · ' + u.t + ' °C' : 'aus') + (room == null ? '' : ' · innen ' + de1(room) + ' °C'));
      if (simulated() && boxOnline()) ph.append(el('span', { class: 'low' }, ' · Testmodus'));
    });

    const s = $('sync');
    let kind = sync.kind;
    let txt;
    if (sync.lock && !lk) kind = 'idle'; // lock hint is only valid while locked
    if (kind === 'busy') txt = 'Wird an den CP plus übertragen …';
    else if (kind === 'err' && !(sync.lock && !lk)) txt = sync.msg || 'Nicht bestätigt – bitte erneut versuchen';
    else if (kind === 'ok') txt = 'Vom CP plus bestätigt · ' + when(sync.at) + ' Uhr';
    else if (box.state && cpOk()) (kind = 'ok'), (txt = 'Stand vom CP plus · ' + when(lastSeen()) + ' Uhr');
    else (kind = 'idle'), (txt = box.state ? 'CP plus nicht erkannt' : 'Noch kein Stand');
    s.className = 'sync ' + kind;
    $('synctxt').textContent = txt;
  }

  function renderChart() {
    const h = box.hist;
    const room = num(truma().room);
    $('chartnow').textContent = room == null ? '' : de1(room) + ' °C';
    const host = $('chart');
    if (!h || !Array.isArray(h.room) || h.room.filter((v) => num(v) != null).length < 2) {
      host.replaceChildren(el('p', { class: 'empty' }, h ? 'Der Verlauf beginnt gerade. Die erste Linie kommt nach etwa einer Stunde.' : 'Der Verlauf kommt, sobald die Box ihn liefert.'));
      return;
    }
    const vals = h.room.map(num);
    const n = vals.length - 1;
    const step = h.room_step || 1800;
    const end = (num(h.ts) || Date.now() / 1000) * 1000;
    const valid = vals.filter((v) => v != null);
    const lo = Math.min(0, Math.floor((Math.min(...valid) - 2) / 5) * 5);
    const hi = Math.max(20, Math.ceil((Math.max(...valid) + 2) / 5) * 5);
    const W = 300, H = 150, L = 30, R = 6, T = 14, B = 26;
    const xs = (i) => L + ((W - L - R) * i) / n;
    const ys = (v) => T + (H - T - B) * (1 - (v - lo) / (hi - lo));
    let line = '';
    let pen = false;
    vals.forEach((v, i) => {
      if (v == null) return (pen = false);
      line += (pen ? 'L' : 'M') + xs(i).toFixed(1) + ' ' + ys(v).toFixed(1) + ' ';
      pen = true;
    });
    const last = vals.length - 1 - [...vals].reverse().findIndex((v) => v != null);
    const area = vals.every((v) => v != null) ? line + `L${xs(n).toFixed(1)} ${ys(lo)} L${xs(0).toFixed(1)} ${ys(lo)} Z` : '';
    let grid = '';
    const tick = hi - lo <= 20 ? 5 : 10;
    for (let v = Math.ceil(lo / tick) * tick; v <= hi; v += tick)
      grid += `<line x1="${L}" x2="${W - R}" y1="${ys(v)}" y2="${ys(v)}" style="stroke:var(--line)" stroke-width="1"/><text x="${L - 5}" y="${ys(v) + 4}" text-anchor="end" font-size="12" style="fill:var(--faint);font-family:var(--f-mono)">${v}°</text>`;
    const tAt = (i) => end - (n - i) * step * 1000;
    [[0, hhmm(tAt(0)).slice(0, 2) + ' Uhr', 'start'], [Math.round(n / 2), hhmm(tAt(Math.round(n / 2))).slice(0, 2) + ' Uhr', 'middle'], [n, 'jetzt', 'end']].forEach(
      ([i, lbl, anc]) => (grid += `<text x="${xs(i)}" y="${H - 6}" text-anchor="${anc}" font-size="12" style="fill:var(--faint);font-family:var(--f-mono)">${lbl}</text>`),
    );
    const mn = Math.min(...valid);
    const label = `Innentemperatur der letzten ${Math.round((n * step) / 3600)} Stunden: tiefster Wert ${de1(mn)} Grad, zuletzt ${de1(vals[last])} Grad`;
    host.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img">${grid}
      ${area ? `<path d="${area}" style="fill:var(--ember)" opacity=".14"/>` : ''}
      <path d="${line}" fill="none" style="stroke:var(--ember)" stroke-width="2.4" stroke-linejoin="round" stroke-linecap="round"/>
      <circle cx="${xs(last)}" cy="${ys(vals[last])}" r="4.5" style="fill:var(--ember);stroke:var(--card)" stroke-width="2"/></svg>`;
    host.firstElementChild.setAttribute('aria-label', label);
  }

  function bottle(id, name, pct, inUse, unpaired) {
    const lv = level(pct);
    const col = lv === 'crit' ? 'var(--bad)' : lv === 'low' ? 'var(--warn)' : 'var(--ok)';
    const p = pct == null ? 0 : Math.max(0, Math.min(100, pct));
    const top = 62, bottom = 262, h = ((bottom - top) * p) / 100, y = bottom - h;
    const body = 'M20 92 Q20 56 60 54 L100 54 Q140 56 140 92 L140 250 Q140 266 124 266 L36 266 Q20 266 20 250 Z';
    const svg = `<svg viewBox="0 0 160 300" aria-hidden="true">
      <defs><clipPath id="c${id}"><path d="${body}"/></clipPath></defs>
      <path d="M46 52 L46 22 Q46 16 52 16 L108 16 Q114 16 114 22 L114 52" fill="none" style="stroke:var(--faint)" stroke-width="8" stroke-linejoin="round"/>
      <rect x="62" y="26" width="36" height="14" rx="7" style="fill:var(--glass);stroke:var(--faint)" stroke-width="3"/>
      <path d="${body}" style="fill:var(--glass)"/>
      <g clip-path="url(#c${id})">
        <rect x="0" y="${y.toFixed(1)}" width="160" height="${(h + 10).toFixed(1)}" style="fill:${col}" opacity=".9"/>
        <rect x="30" y="60" width="10" height="196" rx="5" fill="#ffffff" opacity=".14"/>
      </g>
      <path d="${body}" fill="none" style="stroke:var(--faint)" stroke-width="4"/>
      <rect x="30" y="266" width="100" height="18" rx="3" style="fill:var(--line)"/>
    </svg>`;
    const r = Math.round(p);
    const kg = ((bottleKg() * p) / 100).toFixed(1).replace('.', ',');
    const flag = unpaired ? '<span class="flag">nicht gekoppelt</span>' : lv === 'crit' ? '<span class="flag crit">fast leer</span>' : lv === 'low' ? '<span class="flag low">wird knapp</span>' : lv === 'none' ? '<span class="flag">kein Signal</span>' : '';
    const txtCol = lv === 'crit' ? 'var(--bad-text)' : lv === 'low' ? 'var(--warn-text)' : lv === 'none' ? 'var(--faint)' : 'var(--fg)';
    name = esc(name);
    const aria = (pct == null ? `Flasche ${name}: kein Messwert` : `Flasche ${name}: ${r} Prozent, ca. ${kg} Kilo`) + (inUse ? ', in Benutzung' : '');
    // the bottle in use gets a frame instead of an extra line, so switching does not move anything
    return `<div class="bottle${inUse ? ' inuse' : ''}" role="group" aria-label="${aria}">${svg}
      <div><div class="pct" style="color:${txtCol}">${pct == null ? '–' : r}<small>&nbsp;%</small></div>
      <div class="bname">${name}</div><div class="kg">${unpaired ? 'kein Sensor zugeordnet' : pct == null ? 'Füllstand unbekannt' : `ca.&nbsp;${kg}&nbsp;kg von&nbsp;${bottleKg()}`}</div>${flag}</div></div>`;
  }

  function renderGas() {
    const [a, b] = gasLevels();
    const nm = gasNames();
    const act = activeGas();
    const un = gasUnpaired();
    $('bottles').innerHTML = bottle('l', nm[0], a, act === 0, un[0]) + bottle('r', nm[1], b, act === 1, un[1]);
    $('pair-entry').hidden = !canPair();
    // tablet: the pairing button stays on the overview only while no sensor is paired at all
    $('pair-entry').classList.toggle('need', !!(un[0] && un[1]));
    $('btn-pair').textContent = un[0] && un[1] ? 'Gassensoren jetzt koppeln' : 'Gassensoren koppeln oder ändern';
    $('btn-pair').classList.toggle('primary', un[0] && un[1]);
    $('gas-act-box').hidden = act == null;
    document.querySelectorAll('#gas-act button').forEach((btn) => {
      btn.textContent = nm[+btn.dataset.v];
      btn.setAttribute('aria-pressed', String(act === +btn.dataset.v));
    });
    $('gas-act-msg').textContent = cfgText('Zum Umschalten antippen, z. B. nach dem Flaschenwechsel.');
    const known = [a, b].filter((v) => v != null);
    const minG = known.length ? Math.min(...known) : null;
    const miss = gasMissing();
    $('tabgas').classList.toggle('alert', level(minG) === 'crit' || miss.length > 0);
    $('gascard').classList.toggle('alarm', level(minG) === 'crit');

    const r = reach();
    const reachEl = $('reach');
    reachEl.classList.toggle('soft', !r || !r.days);
    let reachTxt = '';
    if (un[0] && un[1]) reachEl.innerHTML = 'Noch keine Gassensoren gekoppelt<small>Tippe unten auf „Gassensoren jetzt koppeln“, die Box sucht dann deine Sensoren.</small>';
    else if (miss.length === 2 && [box.state.gas_a, box.state.gas_b].some(noEcho)) reachEl.innerHTML = 'Gerade kein Füllstand<small>Ein Sensor meldet sich, misst aber nicht.</small>';
    else if (miss.length === 2) reachEl.innerHTML = 'Keine Gassensoren gefunden<small>Die Box empfängt keinen Sensor.</small>';
    else if (!known.length) reachEl.innerHTML = 'Noch keine Füllstände<small>Die Sensoren melden sich nach dem Start der Box.</small>';
    else if (!r) reachEl.innerHTML = `Verbrauch wird noch ermittelt<small>dafür braucht die App mindestens 24${NB}Stunden Verlauf</small>`;
    else if (r.low) reachEl.innerHTML = 'Zuletzt kaum Gas verbraucht<small>Wie lange es reicht, zeigt die App, sobald sie genug Verbrauch gemessen hat.</small>';
    else {
      const d = r.days < 1.5 ? 'ca. 1 Tag' : r.days > 60 ? 'über 60 Tage' : 'ca. ' + Math.round(r.days) + ' Tage';
      reachEl.innerHTML = `Reicht ${d}<small>beide Flaschen zusammen, wenn du so viel verbrauchst wie ${r.over > 1 ? `in den letzten ${r.over}${NB}Tagen` : 'am letzten Tag'}</small>`;
      reachTxt = 'reicht ' + d;
    }
    const pk = $('peekgas');
    pk.replaceChildren();
    if (un[0] && un[1]) pk.append('Sensoren nicht gekoppelt');
    else if (miss.length === 2) pk.append(el('span', { class: 'crit' }, 'Sensoren nicht gefunden'));
    else if (!known.length) pk.append('noch keine Werte');
    else [a, b].forEach((v, i) => {
      if (i) pk.append(' · ');
      pk.append(el('span', { class: level(v) === 'crit' || level(v) === 'low' ? level(v) : '' }, v == null ? '–' : Math.round(v) + ' %'));
    });
    const critSide = [[nm[0], a], [nm[1], b]].filter(([, v]) => level(v) === 'crit').map(([n]) => n);
    if (miss.length === 1) pk.append(el('span', { class: 'low' }, ' · Sensor ' + miss[0] + ' fehlt'));
    else if (critSide.length) pk.append(el('span', { class: 'crit' }, ' · ' + (critSide.length === 2 ? 'beide' : critSide[0]) + ' fast leer'));
    else if (reachTxt) pk.append(' · ' + reachTxt);

    const s = box.state || {};
    const ga = s.gas_a || {};
    const gb = s.gas_b || {};
    const temps = [num(ga.temp), num(gb.temp)].filter((v) => v != null);
    const rows = [];
    if (temps.length) rows.push(['Gaskasten-Temperatur', de1(temps.reduce((x, y) => x + y, 0) / temps.length) + ' °C']);
    if (num(ga.batt) != null) rows.push(['Sensor-Batterie ' + nm[0], Math.round(ga.batt) + ' %']);
    if (num(gb.batt) != null) rows.push(['Sensor-Batterie ' + nm[1], Math.round(gb.batt) + ' %']);
    rows.push(['Letzte Messung', box.state ? when(lastSeen()) + ' Uhr' : '–']);
    kvList($('gasfacts'), rows);
  }

  // ---------- battery ----------
  const NB = '\u00a0';
  const deN = (v, d) => v.toLocaleString('de-DE', { minimumFractionDigits: d, maximumFractionDigits: d }).replace('-', '−');
  const sign = (v, eps) => (v > eps ? '+' : v < -eps ? '−' : '');
  const fillCol = (p) => ({ crit: 'var(--bad)', low: 'var(--warn)', ok: 'var(--ok)', none: 'var(--faint)' })[level(p)];
  const txtCol = (p) => ({ crit: 'c-bad', low: 'c-warn' })[level(p)] || ''; // number coloured only when yellow/red
  function packSvg(p) {
    const h = (64 * Math.max(0, Math.min(100, p || 0))) / 100;
    return `<svg viewBox="0 0 60 90" aria-hidden="true"><rect x="22" y="4" width="16" height="8" rx="2" style="fill:var(--faint)"/><rect x="10" y="12" width="40" height="74" rx="7" fill="none" style="stroke:var(--faint)" stroke-width="3"/><rect x="15" y="${(82 - h).toFixed(1)}" width="30" height="${h.toFixed(1)}" rx="3" style="fill:${fillCol(p)}" opacity=".9"/></svg>`;
  }
  function hours(h) {
    if (h >= 48) return `ca.${NB}${Math.round(h / 24)}${NB}Tage`;
    if (h >= 1) return `ca.${NB}${Math.round(h)}${NB}Std.`;
    return `ca.${NB}${Math.max(5, Math.round(h * 12) * 5)}${NB}Min.`;
  }
  function renderBat() {
    $('b-duo').hidden = !hasBat();
    if (!hasBat()) return void ($('peekbatt').textContent = 'noch kein Stand');
    const packs = batPacks();
    const d = batTotal();
    const [dc, dt] = duoState();
    const reachEl = $('b-reach');
    const many = packs.length > 1;
    const pk = $('peekbatt');
    $('b-duo').innerHTML = `<span class="ico">${packs.map((p) => packSvg(p && p.soc)).join('')}</span><span class="tx"><b>${
      !many ? 'Details zur Batterie' : !d || d.n < d.of ? `${packs.length} Batterien · ` + packs.map((p) => (p ? Math.round(p.soc) + NB + '%' : '–')).join(' und ') : `${packs.length} Batterien · ${packs.map((p) => Math.round(p.soc)).join(' und ')}${NB}%`
    }</b><small class="${dc}">${dt}</small></span><span class="go" aria-hidden="true">›</span>`;
    renderBatSheet(d);
    renderBatChart(d);
    const flag = $('b-flag');
    if (!d) {
      $('b-ring').setAttribute('stroke-dashoffset', '270.18');
      $('b-soc').textContent = '–';
      $('b-led').className = 'led';
      ['b-flow', 'b-a', 'b-cap', 'b-ts', 'b-now'].forEach((id) => ($(id).textContent = ''));
      ['b-w', 'b-v', 'b-ah', 'b-t'].forEach((id) => ($(id).textContent = '–'));
      const wait = !dc;
      reachEl.innerHTML = wait ? 'Wird ausgelesen<small>Die ersten Werte kommen gleich.</small>' : `${many ? 'Batterien antworten' : 'Batterie antwortet'} nicht<small>Ist die MOLL-App noch verbunden?</small>`;
      flag.hidden = true;
      $('b-card').classList.remove('alarm', 'stale');
      $('tabbatt').classList.remove('alert');
      pk.textContent = wait ? 'wird ausgelesen …' : 'keine Werte';
      kvList($('b-facts'), [['Letzte Messung', '–']]);
      return;
    }
    const half = d.n < d.of;
    const ts = tempState(d.t);
    const flow = d.a > 0.5 ? 'chg' : d.a < -0.5 ? 'dis' : 'rest';
    const avg = num(box.state.bat.avg) == null ? d.a : box.state.bat.avg;
    const stale = (Date.now() - d.at) / 60000 >= BAT_STALE_MIN;
    const crit = level(d.soc) === 'crit';
    $('b-ring').style.stroke = fillCol(d.soc);
    $('b-ring').setAttribute('stroke-dashoffset', (270.18 * (1 - Math.min(100, d.soc) / 100)).toFixed(1));
    $('b-soc').innerHTML = `<span class="${txtCol(d.soc)}">${d.soc}</span><small>%</small>`;
    $('b-led').className = 'led ' + (ts === 'ok' ? 'ok' : 'orng');
    $('b-flow').textContent = { chg: 'lädt', dis: 'entlädt', rest: 'Ruhe' }[flow];
    $('b-flow').className = 'f ' + { chg: 'c-ok', dis: 'c-warn', rest: 'c-dim' }[flow];
    const tempTxt = ts === 'cold' ? 'zu kalt zum Laden' : ts === 'hot' ? 'zu heiß zum Laden' : '';
    let r;
    if (half) r = `Nur ${d.n} von ${d.of} Batterien lesbar<small>Ist die MOLL-App noch verbunden?</small>`;
    else if (flow === 'chg') r = d.soc >= 97 || avg < 0.5 ? (d.soc >= 97 ? 'Gleich voll' : 'Lädt<small>Dauer wird noch ermittelt</small>') : `Voll in ${hours((d.cap - d.rest) / avg)}<small>bei Ladestrom wie zuletzt</small>`;
    else if (avg > -0.5) r = d.soc >= 95 ? `${Math.round(d.soc) >= 100 ? 'Voll geladen' : 'Fast voll'}<small>gerade kaum Verbrauch</small>` : `Verbrauch gering<small>${tempTxt ? 'Batterie ist ' + tempTxt : 'kaum Strom entnommen'}</small>`;
    else r = `<span class="${txtCol(d.soc)}">Reicht noch ${hours(d.rest / -avg)}</span><small>${crit ? 'Verbraucher sparen oder Batterie laden' : 'bei Verbrauch wie zuletzt'}</small>`;
    reachEl.innerHTML = r;
    const w = d.a * d.v;
    $('b-w').innerHTML = `<span class="${flow === 'chg' ? 'c-ok' : ''}">${sign(w, 0.5)}${Math.round(Math.abs(w))}</span><small>${NB}W</small>`;
    $('b-a').textContent = sign(d.a, 0.04) + deN(Math.abs(d.a), 1) + NB + 'A';
    $('b-v').innerHTML = `${deN(d.v, 2)}<small>${NB}V</small>`;
    $('b-ah').innerHTML = `${Math.round(d.rest)}<small>${NB}Ah</small>`;
    $('b-cap').textContent = `von ${Math.round(d.cap)}${NB}Ah`;
    $('b-t').innerHTML = d.t == null ? '–' : `<span class="${ts === 'ok' ? 'c-ok' : 'c-orng'}">${deN(d.t, 0)}</span><small>${NB}°C</small>`;
    $('b-ts').textContent = ts === 'cold' ? 'zu kalt' : ts === 'hot' ? 'zu heiß' : '';
    $('b-ts').className = 'sub c-orng';
    const f = crit ? ['crit', 'fast leer'] : stale ? ['low', 'Stand ' + ago(d.at)] : half ? ['low', `${d.n} von ${d.of}`] : tempTxt ? ['use', tempTxt] : null;
    flag.hidden = !f;
    if (f) (flag.className = 'flag ' + f[0]), (flag.textContent = f[1]);
    $('b-card').classList.toggle('alarm', crit);
    $('b-card').classList.toggle('stale', stale);
    $('tabbatt').classList.toggle('alert', crit);
    $('b-now').textContent = d.soc + ' %';
    pk.replaceChildren(el('span', { class: txtCol(d.soc) }, d.soc + ' %'), ` · ${{ chg: 'lädt', dis: 'entlädt', rest: 'Ruhe' }[flow]}`);
    if (dc === 'c-warn') pk.append(el('span', { class: 'low' }, ' · ' + dt));
    const rows = [[many ? 'Batterien' : 'Batterie', `${packs.length} × MOLL${many ? ', parallel' : ''}`], ['Letzte Messung', when(d.at) + ' Uhr']];
    // meaning of the status bytes still unknown: shown as a code, so it can be looked up later
    packs.forEach((p, i) => p && p.st && !/^0+$/.test(p.st) && rows.push([`Status-Code${many ? ' Batterie ' + (i + 1) : ''}`, p.st]));
    kvList($('b-facts'), rows);
  }
  // the single batteries side by side
  function renderBatSheet(t) {
    const P = batPacks();
    const many = P.length > 1;
    $('bat-h').textContent = many ? 'Beide Batterien' : 'Batterie';
    let h = '';
    if (t && t.n === 2 && Math.abs(t.a) >= 1 && P.every((p) => p.a * t.a >= 0)) {
      const q = Math.round((100 * P[0].a) / t.a);
      h += `<div class="share"><p class="hint" style="margin:0">So teilen sie sich den ${t.a > 0 ? 'Ladestrom' : 'Verbrauch'}</p><div class="bar"><i style="flex:${q}">${q}${NB}%</i><i style="flex:${100 - q}">${100 - q}${NB}%</i></div></div>`;
    } else if (t && t.n === P.length) h += '<p class="hint" style="margin:0">Gerade fließt kaum Strom.</p>';
    if (!t || t.n < P.length) h += '<p class="hint" style="margin:0">Die Box versucht es alle 2 Minuten erneut. Solange die MOLL-App mit einer Batterie verbunden ist, kommt die Box dort nicht dran.</p>';
    const row = (n, f) => `<tr><th scope="row">${n}</th>${P.map((p) => `<td>${p ? f(p) : '–'}</td>`).join('')}</tr>`;
    h += `<table class="cmp"><colgroup><col class="k">${P.map(() => '<col>').join('')}</colgroup><thead><tr><td></td>${P.map((p, i) => `<th scope="col">${packSvg(p && p.soc)}<div class="pct ${p ? txtCol(p.soc) : ''}">${p ? Math.round(p.soc) + `<small>${NB}%</small>` : '–'}</div><div class="bname">Batterie${many ? ' ' + (i + 1) : ''}</div></th>`).join('')}</tr></thead><tbody>
      ${row('Strom', (p) => sign(p.a, 0.04) + deN(Math.abs(p.a), 1) + NB + 'A')}${row('Spannung', (p) => deN(p.v, 2) + NB + 'V')}${row('Rest', (p) => `${Math.round(p.rest)} <small>von ${Math.round(p.cap)}${NB}Ah</small>`)}
      ${row('Temperatur', (p) => `<span class="${p.t <= 0 || p.t >= 50 ? 'c-orng' : ''}">${deN(p.t, 0)}${NB}°C</span>`)}${row('Ladezyklen', (p) => Math.round(p.cyc))}
      ${row('Zellen', (p) => {
        const c = (p.c || []).map(Number);
        const dv = spread(p);
        const lo = Math.min(...c);
        const bad = cellsBad(p);
        const txt = bad ? 'ungleich' : dv < 50 ? 'gleich' : 'noch ok';
        return `<div class="cb">${c.map((x) => `<i title="${deN(x / 1000, 3)} V"><b style="height:${Math.max(8, Math.min(100, (x - 2900) / 7)).toFixed(0)}%;background:${bad && x === lo ? 'var(--warn)' : 'var(--ok)'}"></b></i>`).join('')}</div><small class="${bad ? 'c-warn' : ''}">${txt}, ${dv}${NB}mV</small>`;
      })}</tbody></table>`;
    $('bat-body').innerHTML = h;
  }
  function renderBatChart(d) {
    const h = box.hist;
    const host = $('b-chart');
    const vals = h && Array.isArray(h.bat) ? h.bat.map(num) : [];
    const idx = vals.map((v, i) => (v == null ? -1 : i)).filter((i) => i >= 0);
    $('b-saldo').textContent = '';
    if (idx.length < 2) {
      host.replaceChildren(el('p', { class: 'empty' }, 'Der Verlauf beginnt gerade. Die erste Linie kommt nach etwa einer Stunde.'));
      return;
    }
    const n = vals.length - 1;
    const step = h.room_step || 1800;
    let H = 124;
    if (isWide()) {
      // as high as the battery card beside it (measured on that card, so the chart cannot grow its own row)
      const card = host.closest('.card'), cr = card.getBoundingClientRect(), hr = host.getBoundingClientRect();
      const free = $('b-card').getBoundingClientRect().height - (hr.top - cr.top) - 16 - 30;
      if (hr.width > 0 && free > 0) H = Math.max(124, Math.min(320, Math.round((300 * free) / hr.width)));
    }
    const W = 300, L = 30, R = 6, T = 8, B = 22;
    const xs = (i) => L + ((W - L - R) * i) / n;
    const ys = (v) => T + (H - T - B) * (1 - v / 100);
    let g = '';
    for (const v of [0, 50, 100]) g += `<line x1="${L}" x2="${W - R}" y1="${ys(v)}" y2="${ys(v)}" style="stroke:var(--line)"/><text x="${L - 5}" y="${ys(v) + 4}" text-anchor="end" font-size="12" style="fill:var(--faint);font-family:var(--f-mono)">${v}</text>`;
    const end = (num(h.ts) || Date.now() / 1000) * 1000;
    [[0, 'start'], [Math.round(n / 2), 'middle'], [n, 'end']].forEach(([i, a]) => (g += `<text x="${xs(i)}" y="${H - 5}" text-anchor="${a}" font-size="12" style="fill:var(--faint);font-family:var(--f-mono)">${i === n ? 'jetzt' : hhmm(end - (n - i) * step * 1000).slice(0, 2) + ' Uhr'}</text>`));
    // separate pieces, so a time without values stays a gap
    let area = '';
    let line = '';
    let run = [];
    const flush = () => {
      if (run.length) {
        const pts = run.map((i) => `${xs(i).toFixed(1)} ${ys(vals[i]).toFixed(1)}`).join(' L');
        line += 'M' + pts + ' ';
        area += `M${xs(run[0]).toFixed(1)} ${ys(0)} L${pts} L${xs(run[run.length - 1]).toFixed(1)} ${ys(0)} Z `;
      }
      run = [];
    };
    vals.forEach((v, i) => (v == null ? flush() : run.push(i)));
    flush();
    const first = idx[0];
    const last = idx[idx.length - 1];
    const c = fillCol(vals[last]);
    host.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img">${g}<path d="${area}" style="fill:${c}" opacity=".14"/><path d="${line}" fill="none" style="stroke:${c}" stroke-width="2.4" stroke-linejoin="round" stroke-linecap="round"/><circle cx="${xs(last)}" cy="${ys(vals[last])}" r="4" style="fill:${c};stroke:var(--card)" stroke-width="2"/></svg>`;
    host.firstElementChild.setAttribute('aria-label', `Ladestand der letzten 24 Stunden, zuletzt ${Math.round(vals[last])} Prozent`);
    if (d && d.n === d.of) {
      const ah = Math.round(((vals[last] - vals[first]) * d.cap) / 100);
      $('b-saldo').textContent = `${Math.round(((last - first) * step) / 3600)} Std.: ${ah > 0 ? '+' : ah < 0 ? '−' : '±'}${Math.abs(ah)} Ah`;
    }
  }

  // ---------- temperature sensors ----------
  let tempSel = -1; // -1 = not chosen yet: start with the first sensor that watches for frost, usually outside
  let tempMac = null;
  const deg = (v) => (Math.abs(v) < 0.5 ? 0 : Math.round(v)).toLocaleString('de-DE').replace('-', '−');
  const TEMP_QUIET = 300; // s without a reading: "Kein Empfang"
  const TEMP_LOW_BAT = 15; // %
  const agoText = (sec) => (sec < 3600 ? `${Math.max(1, Math.round(sec / 60))}${NB}Min.` : sec < 172800 ? `${Math.round(sec / 3600)}${NB}Std.` : `${Math.round(sec / 86400)}${NB}Tagen`);
  function renderTemp() {
    if (!hasTemp()) return;
    const L = box.state.temps;
    const H = (box.hist && box.hist.temps) || [];
    // the choice follows the sensor, not its place in the list
    const at = L.findIndex((s) => s.mac && s.mac === tempMac);
    if (at >= 0) tempSel = at;
    if (tempSel < 0 || tempSel >= L.length || (tempMac && at < 0)) tempSel = Math.max(0, L.findIndex((s) => s.w));
    tempMac = L[tempSel].mac;
    $('banners-t').replaceChildren(...(isWide() ? [] : banners(false, true, false)));
    $('t-count').textContent = L.length === 1 ? '1 Sensor' : L.length + ' Sensoren';
    const list = $('t-list');
    list.style.setProperty('--n', Math.max(8, ...L.map((s) => String(s.n || '').length)));
    while (list.children.length > L.length) list.lastChild.remove();
    L.forEach((s, i) => {
      const t = num(s.t);
      const v = (H[i] || []).map(num).filter((x) => x != null);
      const sub = [];
      if (v.length > 1) sub.push(`24${NB}Std.: ${deg(Math.min(...v))} bis ${deg(Math.max(...v))}${NB}°C`);
      if (num(s.rh) != null) sub.push(`${Math.round(s.rh)}${NB}%${NB}Feuchte`);
      // quiet for 5 min (age from A-0.13.1; older boxes only send null values after 30 min): no reception
      const age = num(s.age);
      const quiet = t == null || (age != null && age >= TEMP_QUIET);
      const bat = num(s.b);
      const info = [];
      if (bat != null && !quiet) info.push(bat <= TEMP_LOW_BAT ? `<span class="lowb">Batterie ${bat}${NB}% · bald wechseln</span>` : `Batterie ${bat}${NB}%`);
      if (quiet) info.push(age == null ? 'Kein Empfang seit dem Start der Box' : `Zuletzt gehört vor ${agoText(age)}`);
      else if (age != null) info.push(age < 60 ? 'gemeldet gerade eben' : `gemeldet vor ${agoText(age)}`);
      // w = keep an eye on frost (outside, water tank), not in the fridge
      const flag = quiet ? 'Kein Empfang' : !s.w ? '' : t <= 0 ? 'Frost' : t <= 4 ? 'Frostgefahr' : '';
      let b = list.children[i];
      if (!b) {
        b = el('button', { class: 'trow', type: 'button' });
        b.addEventListener('click', () => {
          tempSel = i;
          tempMac = box.state.temps[i] && box.state.temps[i].mac;
          if (isWide() && !$('dlg-more').open) openMore('temp');
          else renderTemp();
        });
        list.append(b);
      }
      b.setAttribute('aria-pressed', i === tempSel);
      b.classList.toggle('quiet', quiet);
      // tablet tile: one line only
      const tl = quiet ? (age == null ? 'noch nie gehört' : `vor ${agoText(age)}`) : [num(s.rh) != null ? `<span>${Math.round(s.rh)}${NB}% Feuchte</span>` : '', bat != null && bat <= TEMP_LOW_BAT ? `<span class="lowb">Akku ${bat}${NB}%</span>` : ''].join('');
      b.innerHTML = `<span class="tx"><b><span>${esc(s.n)}</span>${flag ? `<span class="flag">${flag}</span>` : ''}</b><small>${sub.join(' · ')}</small>${info.length ? `<small>${info.join(' · ')}</small>` : ''}<small class="tl">${tl}</small></span><span class="tf">${flag ? `<span class="flag">${flag}</span>` : ''}</span><span class="tv${flag && !quiet ? ' cold' : ''}">${t == null ? '–' : de1(t).replace('-', '−')}<small>°C</small></span><i class="dot" aria-hidden="true"></i>`;
    });
    const s = L[tempSel];
    $('t-title').textContent = `${s.n} · 24${NB}Std.`;
    $('t-now').textContent = num(s.t) == null ? '' : de1(num(s.t)).replace('-', '−') + ' °C';
    tempChart($('t-chart'), H[tempSel], s.n);
    // tablet details sheet: switch between the sensors without closing it
    if ($('dlg-more').open && moreKind === 'temp') {
      $('more-h').textContent = 'Temperaturverlauf';
      const chips = $('more-chips');
      chips.hidden = false;
      chips.replaceChildren(...L.map((x, i) => {
        const c = el('button', { class: 'chip', type: 'button', 'aria-pressed': String(i === tempSel) }, x.n);
        c.addEventListener('click', () => { tempSel = i; tempMac = x.mac; renderTemp(); });
        return c;
      }));
    }
  }
  function tempChart(host, raw, name) {
    const vals = (raw || []).map(num);
    const valid = vals.filter((v) => v != null);
    if (valid.length < 2) return void host.replaceChildren(el('p', { class: 'empty' }, 'Der Verlauf beginnt gerade. Die erste Linie kommt nach etwa einer Stunde.'));
    const n = vals.length - 1;
    const step = box.hist.room_step || 1800;
    const end = (num(box.hist.ts) || Date.now() / 1000) * 1000;
    const span = Math.max(...valid) - Math.min(...valid);
    const tick = span > 14 ? 10 : span > 6 ? 5 : 2;
    let lo = Math.floor(Math.min(...valid) / tick) * tick;
    let hi = Math.ceil(Math.max(...valid) / tick) * tick;
    if (hi - lo < 2 * tick) hi = lo + 2 * tick;
    const W = 300, H = 124, Lf = 30, R = 6, T = 8, B = 22;
    const xs = (i) => Lf + ((W - Lf - R) * i) / n;
    const ys = (v) => T + (H - T - B) * (1 - (v - lo) / (hi - lo));
    let g = '';
    for (let v = lo; v <= hi; v += tick) g += `<line x1="${Lf}" x2="${W - R}" y1="${ys(v)}" y2="${ys(v)}" style="stroke:${v === 0 ? '#4a9bd6' : 'var(--line)'}"${v === 0 ? ' stroke-dasharray="3 3"' : ''}/><text x="${Lf - 5}" y="${ys(v) + 4}" text-anchor="end" font-size="12" style="fill:var(--faint);font-family:var(--f-mono)">${String(v).replace('-', '−')}°</text>`;
    [[0, 'start'], [Math.round(n / 2), 'middle'], [n, 'end']].forEach(([i, a]) => (g += `<text x="${xs(i)}" y="${H - 5}" text-anchor="${a}" font-size="12" style="fill:var(--faint);font-family:var(--f-mono)">${i === n ? 'jetzt' : hhmm(end - (n - i) * step * 1000).slice(0, 2) + ' Uhr'}</text>`));
    let line = '';
    let pen = false;
    let last = 0;
    vals.forEach((v, i) => {
      if (v == null) return (pen = false);
      line += (pen ? 'L' : 'M') + xs(i).toFixed(1) + ' ' + ys(v).toFixed(1) + ' ';
      pen = true;
      last = i;
    });
    host.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img">${g}<path d="${line}" fill="none" style="stroke:var(--ember)" stroke-width="2.4" stroke-linejoin="round" stroke-linecap="round"/><circle cx="${xs(last)}" cy="${ys(vals[last])}" r="4" style="fill:var(--ember);stroke:var(--card)" stroke-width="2"/></svg>`;
    host.firstElementChild.setAttribute('aria-label', `${name}: Temperatur der letzten 24 Stunden, zuletzt ${de1(vals[last])} Grad`);
  }

  // demo inside the device frame on the website: visitors have no box yet, so no way to the setup
  const FRAMED = window.self !== window.top;
  // the same for the direct demo link of the website (?demo=web); kept for this tab because the address is cleaned
  const VISITOR = (() => {
    const web = new URLSearchParams(location.search).get('demo') === 'web';
    try {
      if (web) sessionStorage.setItem('cozy-visitor', '1');
      return web || sessionStorage.getItem('cozy-visitor') === '1';
    } catch (e) {
      return web;
    }
  })();
  const noSetup = () => FRAMED || (VISITOR && !cfg);
  const leaveText = () => (cfg ? 'Zurück zu meiner Box' : 'Echte Box einrichten');
  function render() {
    if (!mode) return;
    if (document.body.classList.contains('batt') !== showBat() || document.body.classList.contains('temp') !== hasTemp()) layout();
    if (box.state) {
      autoTab = false;
      rememberBat();
    }
    $('name').textContent = displayName();
    // line below the logo: camper name only; the age is in the sync line and the offline banner
    $('demobar').hidden = mode !== 'demo';
    $('demo-setup').textContent = leaveText();
    $('demo-setup').hidden = noSetup();
    connPill();
    $('btn-level').hidden = !canLevel();
    document.body.classList.toggle('lvl', canLevel());
    const wide = isWide();
    $('banners-top').replaceChildren(...(wide ? banners(false, true, false) : []));
    $('banners-h').replaceChildren(...banners(false, !wide));
    $('banners-b').replaceChildren(...(wide ? [] : banners(false, true, false)));
    $('banners-g').replaceChildren(...banners(true, !wide));
    renderHeat();
    renderPlan();
    renderGas();
    renderBat();
    renderTemp();
    // the same summary lines are shown in two views
    ['peekgas', 'peekbatt'].forEach((id) => $(id + '2').replaceChildren(...$(id).cloneNode(true).childNodes));
    renderChart();
    renderTodo();
    wizCheck();
  }

  // ---------- commands ----------
  function setSync(kind, extra) {
    sync = Object.assign({ kind, at: Date.now() }, extra);
  }
  function change(mut) {
    if (locked()) {
      // controls stay tappable so the user learns why nothing happens
      setSync('err', { lock: true, msg: !boxOnline() ? 'Gesperrt – die Box ist gerade nicht erreichbar' : 'Gesperrt – Heizung (CP plus) nicht erreichbar' });
      return render();
    }
    const cur = Object.assign({}, ui());
    mut(cur);
    want = cur;
    pendSeq = 0; // an echo of the previous command must not end the wait for this one
    accepted = false;
    setSync('busy');
    clearTimeout(sendTimer);
    clearTimeout(ackTimer);
    sendTimer = setTimeout(send, SEND_DELAY);
    render();
  }
  function send() {
    if (!want) return;
    if (locked()) return fail('Box nicht erreichbar – nichts gesendet');
    const cmd = { seq: Date.now(), room: want.on ? want.t : 0, water: want.water, fan: want.fan || 1, src: 'app' };
    if (want.energySet) cmd.energy = want.energy; // only when chosen here, otherwise the box leaves it alone
    pendSeq = cmd.seq;
    if (!link || !link.sendCmd(cmd)) return fail('Senden fehlgeschlagen – bitte erneut versuchen');
    ackTimer = setTimeout(() => fail(), ACK_TIMEOUT);
  }
  function confirmed() {
    clearTimeout(ackTimer);
    accepted = false;
    want = null;
    setSync('ok');
  }
  function applyTimeout() {
    // only the fan differs: the Truma refused Boost and the box fell back to High
    if (!applied(false)) return fail('Von der Heizung nicht übernommen – bitte am CP plus prüfen');
    confirmed();
    render();
  }
  function fail(msg) {
    want = null;
    pendSeq = 0;
    accepted = false;
    clearTimeout(ackTimer);
    setSync('err', { msg });
    render();
  }

  function cfgText(idle) {
    if (cfgMsg === 'busy') return 'Wird in der Box gespeichert …';
    if (cfgMsg === 'ok') return 'In der Box gespeichert, gilt auf allen Geräten.';
    return cfgMsg || idle;
  }
  // Tell the box once per start which app version is in use (firmware A-0.8.1+, shown in the customer overview).
  // Only once, so two devices with different versions do not keep overwriting each other.
  let verSent = false;
  function reportVersion() {
    if (verSent || !link || !boxOnline() || typeof box.state.app !== 'string') return;
    verSent = box.state.app === APP_VERSION || !!link.sendCmd({ seq: Date.now(), app: APP_VERSION, src: 'app' });
  }
  function sendSet(obj) {
    cfgPre = Object.keys(obj).some((k) => k in PRESETS);
    if (!boxOnline() || !link) {
      cfgMsg = 'Box nicht erreichbar, nichts gespeichert.';
      return render();
    }
    const seq = Date.now();
    wantCfg = Object.assign({}, wantCfg, obj);
    cfgSeq = seq;
    cfgMsg = 'busy';
    clearTimeout(cfgTimer);
    if (!link.sendCmd({ seq, set: obj, src: 'app' })) {
      wantCfg = null;
      cfgSeq = 0;
      cfgMsg = 'Senden fehlgeschlagen, bitte erneut versuchen.';
      return render();
    }
    cfgTimer = setTimeout(() => {
      wantCfg = null;
      cfgSeq = 0;
      cfgMsg = 'Nicht bestätigt, bitte erneut versuchen.';
      render();
      if ($('dlg-settings').open) renderSettings();
    }, ACK_TIMEOUT);
    render();
  }

  // ---------- schedule ("Zeitplan") ----------
  // Plan and engine live in the box (firmware A-0.10.0+); the app shows and edits them. Contract: mqtt-schema.md.
  // Entry: days = bit mask (bit 0 = Monday), from/to = minutes, room 0 = heater not used, after 0 = off, water 0 = not used
  const PLAN_MAX = 6;
  const PLAN_ACK = 30000;
  const WEEK = 10080;
  const DAY = ['Mo', 'Di', 'Mi', 'Do', 'Fr', 'Sa', 'So'];
  const DAYL = ['Montag', 'Dienstag', 'Mittwoch', 'Donnerstag', 'Freitag', 'Samstag', 'Sonntag'];
  const PFAN = { 1: 'Eco', 10: 'High', 11: 'Boost' };
  const PWAT = { 40: `Eco 40${NB}°C`, 60: `Hot 60${NB}°C`, 200: 'Boost' };
  let planWant = null; // plan on its way to the box: { on, list }
  let planSeq = 0;
  let planTimer = 0;
  let planMsg = '';
  let planOkMsg = '';
  const mod = (a, b) => ((a % b) + b) % b;
  const hm = (m) => String(Math.floor((m % 1440) / 60)).padStart(2, '0') + ':' + String(m % 60).padStart(2, '0');
  const toEntry = (a) => ({ id: a[0], days: a[1], from: a[2], to: a[3], room: a[4], fan: a[5], after: a[6], water: a[7], on: !!a[8] });
  const toRow = (e) => [e.id, e.days, e.from, e.to, e.room, e.fan, e.room ? e.after : 0, e.water, e.on ? 1 : 0];
  const boxPlan = () => {
    const p = box.state && box.state.plan;
    return p && Array.isArray(p.e) ? p : null;
  };
  const planList = () => (planWant ? planWant.list : boxPlan().e.map(toEntry));
  const planOn = () => (planWant ? planWant.on : num(boxPlan().on) === 1);
  // The box works in German time, no matter where the phone is
  const berlin = new Intl.DateTimeFormat('en-GB', { timeZone: 'Europe/Berlin', weekday: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' });
  function weekMin() {
    const p = {};
    berlin.formatToParts(new Date()).forEach((x) => (p[x.type] = x.value));
    return ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'].indexOf(p.weekday) * 1440 + +p.hour * 60 + +p.minute;
  }
  const otherZone = () => {
    const d = new Date();
    return d.getHours() * 60 + d.getMinutes() !== weekMin() % 1440;
  };
  const entLen = (e) => mod(e.to - e.from, 1440) || 1440; // same time = 24 hours
  const entStarts = (e) => DAY.map((_, d) => d).filter((d) => e.days & (1 << d)).map((d) => d * 1440 + e.from);
  const inside = (e, m) => entStarts(e).some((s) => mod(m - s, WEEK) < entLen(e));

  // What the box is doing: st 1 as planned, 2 changed by hand, 3 not started after a power loss, 4 not confirmed yet
  function planRun() {
    const p = boxPlan();
    const list = p.e.map(toEntry);
    const get = (x) => (Array.isArray(x) && x[1] ? { e: list.find((e) => e.id === x[0]), st: x[1] } : {});
    const h = get(p.h);
    const w = get(p.w);
    return { h: h.e ? h : null, w: w.e ? w : null };
  }
  const inUse = (e) => {
    const r = planRun();
    return !!e.id && ((r.h && r.h.e.id === e.id) || (r.w && r.w.e.id === e.id));
  };
  function planNext() {
    const now = weekMin();
    let best = null;
    planList().filter((e) => e.on).forEach((e) =>
      entStarts(e).forEach((s) => {
        const d = mod(s - now - 1, WEEK) + 1;
        if (!best || d < best.d) best = { d, e, at: s };
      }),
    );
    return best;
  }
  function dayWord(at, d) {
    const t = Math.floor(weekMin() / 1440);
    const x = Math.floor(at / 1440);
    if (x === t && d < 1440) return 'heute';
    return x === (t + 1) % 7 ? 'morgen' : DAYL[x];
  }
  const entWhat = (e) => [e.room && `${e.room}${NB}°C`, e.water && 'Warmwasser'].filter(Boolean).join(' · ');
  function nextTxt() {
    const n = planNext();
    return n ? `Ab ${dayWord(n.at, n.d)} ${hm(n.at)} · ${entWhat(n.e)}` : 'Kein Eintrag eingeschaltet';
  }
  function runTxt({ h, w }) {
    const by = (st) => [h, w].find((x) => x && x.st === st);
    const one = by(2) || by(4) || by(3) || h || w;
    if (one.st === 2) return `Von Hand geändert, gilt bis ${hm(one.e.to)}`;
    if (one.st === 4) return `Wird gerade geschaltet · ${entWhat(one.e)}`;
    if (one.st === 3) return `Nach Stromausfall nicht gestartet. ${nextTxt()}`;
    return `Läuft bis ${hm(one.e.to)} · ${entWhat(one.e)}`;
  }
  function daysTxt(m) {
    if (m === 127) return 'Täglich';
    if (m === 31) return 'Montag bis Freitag';
    if (m === 96) return 'Samstag und Sonntag';
    const d = DAY.filter((_, i) => m & (1 << i));
    return d.length === 1 ? DAYL[DAY.indexOf(d[0])] : d.join(', ');
  }
  const overTxt = (e) => (e.to < e.from ? 'Endet am nächsten Tag' : e.to === e.from ? 'Rund um die Uhr (24 Stunden)' : '');
  const entDetail = (e) => [e.room && `${e.room}${NB}°C · ${PFAN[e.fan] || 'Eco'} · danach ${e.after ? e.after + NB + '°C' : 'aus'}`, e.water && `Warmwasser ${PWAT[e.water] || ''}`, overTxt(e)].filter(Boolean).join('<br>');

  let planHtml = '';
  function renderPlan() {
    const p = boxPlan();
    $('planrow').hidden = !p;
    if (!p) return;
    const list = planList();
    const on = planOn();
    const off = !boxOnline();
    const cut = !off && !cpOk();
    const run = planRun();
    const busy = on && (run.h || run.w);
    const none = !list.length;
    $('planrow').className = 'planrow' + (off || (cut && on && !none) ? ' warn' : busy ? ' run' : '');
    $('plan-txt').textContent = none ? 'Heizung zu festen Zeiten schalten'
      : off ? 'Box offline, gerade nicht änderbar'
        : !on ? 'Schaltet nichts von selbst'
          : cut ? 'Kann nicht schalten, Heizung nicht erreichbar'
            : busy ? runTxt(run) : nextTxt();
    $('plan-flag').hidden = none;
    $('plan-flag').textContent = on ? 'An' : 'Aus';
    $('plan-flag').classList.toggle('on', on);
    if (!$('dlg-plan').open) return;
    const lock = off || !!planSeq;
    $('p-sw').setAttribute('aria-checked', String(on));
    $('p-sw').setAttribute('aria-disabled', String(lock));
    $('p-main').hidden = $('p-day').hidden = none;
    $('p-main').classList.toggle('on', on);
    $('p-state').textContent = on ? 'Eingeschaltet' : 'Ausgeschaltet';
    $('p-next').textContent = off ? 'Box offline. Der Plan läuft dort nur weiter, solange die Box Strom hat. Nach einem Stromausfall braucht sie erst wieder Internet für die Uhrzeit.'
      : !on ? 'Die Box schaltet nichts von selbst.'
        : cut ? 'Die Box erreicht die Heizung nicht und kann nichts schalten.'
          : busy ? runTxt(run) : nextTxt();
    renderDay(list, on);
    const now = weekMin();
    const html = none ? '<div class="pempty"><b>Noch kein Eintrag</b><span class="muted">Zum Beispiel: täglich von 17 bis 22 Uhr auf 20 °C heizen.</span></div>'
      : [...list].sort((a, b) => a.from - b.from).map((e) => `<div class="ent${e.on ? '' : ' no'}${on && inUse(e) && inside(e, now) ? ' run' : ''}"><button class="o" data-e="${list.indexOf(e)}" type="button"><span><b>${hm(e.from)} – ${hm(e.to)}</b><span class="d">${daysTxt(e.days)}</span><span class="x">${entDetail(e)}</span></span><span class="go" aria-hidden="true">›</span></button>
        <button class="sw" data-s="${list.indexOf(e)}" type="button" role="switch" aria-checked="${e.on}" aria-disabled="${lock}" aria-label="Eintrag ${daysTxt(e.days)} ${hm(e.from)} bis ${hm(e.to)}"><span class="switch" aria-hidden="true"></span></button></div>`).join('');
    if (html !== planHtml) $('p-ents').innerHTML = planHtml = html; // redrawn every few seconds: keep the buttons alive
    const full = list.length >= PLAN_MAX;
    $('p-add').hidden = full;
    $('p-full').hidden = !full;
    $('p-add').disabled = lock;
    $('p-add').classList.toggle('primary', none);
    $('p-msg').textContent = planSeq ? 'Wird in der Box gespeichert …' : planMsg;
    $('p-zone').hidden = !otherZone();
    $('p-zone').querySelector('span').textContent = `Die Zeiten gelten in deutscher Zeit. Dort ist es gerade ${hm(now)} Uhr.`;
  }
  function renderDay(list, on) {
    const now = weekMin();
    const d = Math.floor(now / 1440);
    let bars = '';
    let water = false;
    list.filter((e) => e.on).forEach((e) => entStarts(e).forEach((s) => {
      for (const o of [0, -WEEK, WEEK]) {
        const a = Math.max(0, s + o - d * 1440);
        const b = Math.min(1440, s + o + entLen(e) - d * 1440);
        if (b <= a) continue;
        const pos = `left:${(a / 14.4).toFixed(2)}%;width:${((b - a) / 14.4).toFixed(2)}%`;
        if (e.room) bars += `<i style="${pos}"></i>`;
        if (e.water) {
          bars += `<i class="w" style="${pos}"></i>`;
          water = true;
        }
      }
    }));
    $('p-day').innerHTML = `<p class="row-l" style="margin:0">Heute, ${DAYL[d]}${bars ? '' : ': nichts geplant'}</p><div class="bar${on ? '' : ' off'}" aria-hidden="true">${bars}<u style="left:${((now % 1440) / 14.4).toFixed(2)}%"></u></div>
      <div class="ax" aria-hidden="true"><span>0</span><span>6</span><span>12</span><span>18</span><span>24</span></div>${water ? '<div class="lg" aria-hidden="true"><span><i></i>Heizung</span><span><i class="w"></i>Warmwasser</span></div>' : ''}`;
  }

  // The complete plan goes to the box together with the revision it is based on. The box confirms with cmd_seq or
  // refuses with plan.no = [seq, reason].
  const planLocked = () => !link || !boxOnline() || !!planSeq;
  function planDone(msg) {
    clearTimeout(planTimer);
    planSeq = 0;
    planWant = null;
    planMsg = msg;
  }
  function sendPlan(on, list, { off = false, msg = '' } = {}) {
    if (planLocked()) return;
    const seq = Date.now();
    const plan = { v: num(boxPlan().v) || 0, on: on && list.length ? 1 : 0, e: list.map(toRow) };
    if (off) plan.off = 1;
    planWant = { on: !!plan.on, list: list.map((e) => ({ ...e })) };
    planSeq = seq;
    planOkMsg = msg || 'In der Box gespeichert, gilt auf allen Geräten.';
    if (!link.sendCmd({ seq, plan, src: 'app' })) planDone('Senden fehlgeschlagen, bitte erneut versuchen.');
    else {
      clearTimeout(planTimer);
      planTimer = setTimeout(() => {
        planDone('Nicht bestätigt, bitte erneut versuchen.');
        render();
      }, PLAN_ACK);
    }
    render();
  }
  function planAck(obj) {
    if (!planSeq) return;
    const no = obj.plan && obj.plan.no;
    if (obj.cmd_seq === planSeq) planDone(planOkMsg);
    else if (Array.isArray(no) && no[0] === planSeq) {
      planDone(no[1] === 1 ? 'Der Plan wurde gerade auf einem anderen Gerät geändert. Bitte prüfen und noch einmal ändern.' : 'Die Box hat den Plan nicht angenommen, nichts gespeichert.');
    }
  }
  // every way to switch on an entry whose time is running right now asks first
  const startOk = (e) => ask({
    title: 'Geht sofort los',
    text: `Der Eintrag ${hm(e.from)} bis ${hm(e.to)} gilt jetzt gerade. ${[e.room && `Die Heizung geht sofort auf ${e.room}${NB}°C.`, e.water && 'Das Warmwasser geht sofort an.'].filter(Boolean).join(' ')}`,
    ok: 'Ja, einschalten',
  });
  async function togglePlan() {
    if (planLocked()) return;
    const list = planList();
    if (!planOn()) {
      const r = list.filter((e) => e.on && inside(e, weekMin()));
      for (const e of r) if (!(await startOk(e))) return;
      return sendPlan(true, list);
    }
    const { h, w } = planRun();
    const heat = h && truma().room_on ? h.e : null;
    const water = w && truma().water_on ? w.e : null;
    if (!heat && !water) return sendPlan(false, list);
    const both = heat && water;
    const what = both ? 'Heizung und Warmwasser' : heat ? 'Heizung' : 'Warmwasser';
    const r = await ask({
      title: 'Zeitplan ausschalten?',
      text: `${both ? what + ' laufen' : heat ? 'Die Heizung läuft' : 'Das Warmwasser läuft'} gerade nach Plan (bis ${hm((heat || water).to)} Uhr). Lässt du ${both || heat ? 'sie' : 'es'} weiterlaufen, musst du später selbst ausschalten.`,
      ok: `${what} auch ausschalten`,
      alt: 'Nur den Zeitplan ausschalten',
    });
    if (r) sendPlan(false, list, { off: r === true });
  }
  async function toggleEnt(i) {
    const list = planList();
    const e = list[i];
    if (planLocked() || !e) return;
    const n = { ...e, on: !e.on };
    if (n.on) {
      const c = planCheck(n, list.filter((x) => x !== e));
      if (c) return ask({ title: 'Geht so nicht', text: c, ok: 'OK', cancel: false });
      if (planOn() && inside(n, weekMin()) && !(await startOk(n))) return;
    }
    sendPlan(planOn(), list.map((x) => (x === e ? n : x)));
  }

  // entry editor
  let ent = null;
  let entOld = null; // the entry as it was when the editor opened, null = new
  const press = (sel, v) => document.querySelectorAll(sel + ' button').forEach((b) => b.setAttribute('aria-pressed', String(+b.dataset.v === v)));
  function openEnt(e) {
    if (planLocked()) return;
    entOld = e || null;
    ent = e ? { ...e } : { id: 0, days: 127, from: 1020, to: 1320, room: 20, fan: 1, after: preset('p1'), water: 0, on: true };
    ent.useH = !!ent.room;
    ent.useW = !!ent.water;
    if (!ent.useH) Object.assign(ent, { room: 20, fan: 1, after: preset('p1') });
    ent.water = ent.water || 40;
    $('e-h').textContent = e ? 'Eintrag bearbeiten' : 'Neuer Eintrag';
    $('e-del').hidden = !e;
    $('e-from').value = hm(ent.from);
    $('e-to').value = hm(ent.to);
    renderEnt();
    $('dlg-ent').showModal();
    $('dlg-ent').scrollTop = 0;
  }
  function renderEnt() {
    const over = overTxt(ent);
    $('e-err').hidden = true;
    $('e-over').hidden = !over;
    $('e-over').textContent = over + '.';
    document.querySelectorAll('#e-days button').forEach((b) => b.setAttribute('aria-pressed', String(!!(ent.days & (1 << +b.dataset.d)))));
    press('#e-quick', ent.days);
    $('e-heat').setAttribute('aria-checked', String(ent.useH));
    $('e-wat').setAttribute('aria-checked', String(ent.useW));
    $('e-heatbox').hidden = !ent.useH;
    $('e-watbox').hidden = !ent.useW;
    $('e-room').textContent = ent.room;
    press('#e-fan', ent.fan);
    // "afterwards": frost protection and economy as set in the settings, plus a value from before they were changed
    const [p1, p2] = [preset('p1'), preset('p2')];
    const own = ent.after && ent.after !== p1 && ent.after !== p2;
    [[p1, 'Frostschutz'], own ? [ent.after, 'wie bisher'] : [p2, 'Sparsam']].forEach(([v, t], i) => {
      const b = document.querySelectorAll('#e-after button')[i + 1];
      b.dataset.v = v;
      b.replaceChildren(`${v}${NB}°C halten`, el('small', {}, t));
    });
    press('#e-after', ent.after);
    press('#e-water', ent.water);
    const s = [ent.useH && `Heizung auf ${ent.room}${NB}°C. Danach ${ent.after ? `hält sie ${ent.after}${NB}°C` : 'geht sie aus'}`, ent.useW && `Warmwasser ${PWAT[ent.water]}`].filter(Boolean).join('. ');
    $('e-sum').textContent = `${ent.days ? daysTxt(ent.days) : 'Kein Tag gewählt'}, ${hm(ent.from)} bis ${hm(ent.to)} Uhr${ent.to < ent.from ? ' am nächsten Tag' : ent.to === ent.from ? ' (24 Stunden)' : ''}: ${s || 'nichts'}.`;
  }
  // two entries must not control the same thing at the same time (the box checks the same)
  const clash = (e, others) => others.find((o) => o.on && ((o.room && e.room) || (o.water && e.water)) &&
    entStarts(e).some((a) => entStarts(o).some((b) => mod(b - a, WEEK) < entLen(e) || mod(a - b, WEEK) < entLen(o))));
  function planCheck(e, others) {
    if (!e.days) return 'Bitte mindestens einen Tag wählen.';
    if (entLen(e) < 15) return 'Bitte mindestens 15 Minuten einstellen.';
    if (!e.room && !e.water) return 'Bitte Heizung oder Warmwasser einschalten.';
    const c = e.on && clash(e, others);
    if (!c) return '';
    const h = c.room && e.room;
    const w = c.water && e.water;
    return `${h && w ? 'Heizung und Warmwasser werden' : h ? 'Die Heizung wird' : 'Das Warmwasser wird'} da schon vom Eintrag „${hm(c.from)} – ${hm(c.to)}, ${daysTxt(c.days)}“ geschaltet. Bitte Zeit oder Tage ändern.`;
  }
  const entErr = (t) => {
    $('e-err').hidden = !t;
    $('e-err').textContent = t;
    return !!t;
  };
  // the entry being edited in the current plan; undefined = changed or deleted on another device meanwhile
  const entNow = () => planList().find((x) => x.id === entOld.id && String(toRow(x)) === String(toRow(entOld)));
  const ENT_GONE = 'Dieser Eintrag wurde gerade auf einem anderen Gerät geändert. Bitte schließen und neu öffnen.';
  const ENT_LOCK = 'Die Box ist gerade nicht erreichbar, nichts gespeichert.';
  async function saveEnt() {
    const e = { id: ent.id, days: ent.days, from: ent.from, to: ent.to, room: ent.useH ? ent.room : 0, fan: ent.fan, after: ent.useH ? ent.after : 0, water: ent.useW ? ent.water : 0, on: ent.on };
    if (entErr(planLocked() ? ENT_LOCK : '')) return;
    const old = entOld && entNow();
    if (entErr(entOld && !old ? ENT_GONE : '')) return;
    const list = planList();
    if (entErr(!entOld && list.length >= PLAN_MAX ? 'Es sind schon 6 Einträge da.' : planCheck(e, list.filter((x) => !old || x.id !== old.id)))) return;
    if (planOn() && e.on && inside(e, weekMin()) && !(old && inUse(old)) && !(await startOk(e))) return;
    if (entErr(planLocked() ? ENT_LOCK : '')) return;
    $('dlg-ent').close();
    sendPlan(planOn(), old ? list.map((x) => (x.id === old.id ? e : x)) : [...list, e], {
      msg: planOn() ? '' : 'Gespeichert. Schalte den Zeitplan oben ein, wenn er starten soll.',
    });
  }
  async function deleteEnt() {
    if (!(await ask({ title: 'Eintrag löschen?', text: `${hm(entOld.from)} bis ${hm(entOld.to)}, ${daysTxt(entOld.days)}.${planOn() && inUse(entOld) ? ' Er läuft gerade und wird sofort beendet.' : ''}`, ok: 'Löschen', danger: true }))) return;
    const old = entNow();
    if (entErr(planLocked() ? ENT_LOCK : old ? '' : ENT_GONE)) return;
    $('dlg-ent').close();
    sendPlan(planOn(), planList().filter((x) => x.id !== old.id));
  }

  // ---------- link callbacks (shared by MQTT and demo) ----------
  const handler = {
    conn(c) {
      box.conn = c;
      render();
    },
    status(txt) {
      box.status = txt === 'online' || txt === 'offline' ? txt : null;
      render();
    },
    state(obj) {
      if (!obj || typeof obj !== 'object') return;
      box.state = obj;
      box.seenAt = Date.now();
      if (pendSeq && obj.cmd_seq === pendSeq) {
        // The box echoes the command as soon as it accepts it; the CP plus may need longer. Keep showing the
        // wanted state until it is reported, otherwise the switch jumps back (and the next tap would send it).
        clearTimeout(ackTimer);
        pendSeq = 0;
        accepted = true;
        ackTimer = setTimeout(applyTimeout, APPLY_TIMEOUT);
      }
      if (accepted && cpOk() && applied(true)) confirmed();
      planAck(obj);
      if (pairSeq && obj.cmd_seq === pairSeq) {
        clearTimeout(pairTimer);
        pairSeq = 0;
        pairMsg = pairOk;
      }
      if (cfgSeq && obj.cmd_seq === cfgSeq) {
        clearTimeout(cfgTimer);
        cfgSeq = 0;
        wantCfg = null;
        cfgMsg = 'ok';
        if ($('dlg-settings').open) renderSettings();
      }
      lvAck(obj.cmd_seq);
      reportVersion();
      render();
      if ($('dlg-pair').open) renderPair();
      wState(obj);
    },
    scan(obj) {
      if (!obj || typeof obj !== 'object' || !Array.isArray(obj.list)) return;
      box.scan = Object.assign(obj, { at: Date.now() });
      if ($('dlg-pair').open) renderPair();
      wTick();
    },
    level: (obj) => lvMsg(obj),
    hist(obj) {
      if (obj && typeof obj === 'object') box.hist = obj;
      render();
    },
  };

  // ---------- MQTT over WebSocket ----------
  class MqttLink {
    constructor(c, h) {
      this.cfg = c;
      this.h = h;
      this.base = `cozycab/${c.id}/`;
    }
    async start() {
      this.h.conn('connecting');
      try {
        await loadScript(LIB.mqtt);
      } catch {
        return this.h.conn('down');
      }
      const rnd = Math.random().toString(36).slice(2, 8);
      const c = window.mqtt.connect(this.cfg.b, {
        username: this.cfg.u,
        password: this.cfg.p,
        clientId: `${this.cfg.id}-app-${rnd}`,
        clean: true,
        keepalive: 60,
        reconnectPeriod: 5000,
        connectTimeout: 15000,
        protocolVersion: 4,
      });
      this.c = c;
      const dec = new TextDecoder();
      c.on('connect', () => {
        this.h.conn('up');
        c.subscribe(['status', 'state', 'hist', 'scan'].map((t) => this.base + t), { qos: 1 });
        if (this.lvl) c.subscribe(this.base + 'level', { qos: 0 });
      });
      c.on('reconnect', () => this.h.conn('connecting'));
      c.on('offline', () => this.h.conn('down'));
      c.on('error', (e) => {
        // MQTT 3.1.1 CONNACK 4 = bad user/password, 5 = not authorised: retrying will not help
        if (e && (e.code === 4 || e.code === 5)) {
          c.end(true);
          this.h.conn('auth');
        }
      });
      c.on('message', (topic, payload) => {
        const sub = topic.slice(this.base.length);
        const txt = dec.decode(payload);
        if (sub === 'status') return this.h.status(txt.trim());
        if (!['state', 'hist', 'scan', 'level'].includes(sub)) return;
        if (!txt) return; // cleared retained message
        try {
          this.h[sub](JSON.parse(txt));
        } catch {
          /* ignore malformed payloads */
        }
      });
    }
    sendCmd(cmd) {
      if (!this.c || !this.c.connected) return false;
      this.c.publish(this.base + 'cmd', JSON.stringify(cmd), { qos: 1, retain: false });
      return true;
    }
    // tilt values: only while the view is open, they come 5 times a second
    level(on) {
      this.lvl = on;
      if (this.c && this.c.connected) this.c[on ? 'subscribe' : 'unsubscribe'](this.base + 'level');
    }
    askLevel(n) {
      if (this.c && this.c.connected) this.c.publish(this.base + 'cmd', JSON.stringify({ lvl: n }), { qos: 0 });
    }
    wake() {
      if (this.c && !this.c.connected && !this.c.disconnecting && box.conn !== 'auth') this.c.reconnect();
    }
    stop() {
      if (this.c) this.c.end(true);
    }
  }

  // name, current averaged over 30 min, charge 24 h ago, battery 1, battery 2
  const DEMO_BAT = [
    ['Entlädt', -11.8, 96, [81, -6.2, 8, [3305, 3308, 3304, 3311]], [79, -6.1, 8, [3304, 3307, 3303, 3309]]],
    ['Lädt', 16.9, 71, [65, 9.3, 12, [3402, 3405, 3401, 3407]], [63, 9.1, 12, [3401, 3404, 3400, 3408]]],
    ['Voll', 0, 91, [98.4, 0, 6, [3435, 3427, 3431, 3426]], [98.7, 0, 6, [3374, 3449, 3447, 3448]]],
    ['Zu kalt zum Laden', -0.2, 62, [56, 0, -1, [3295, 3298, 3294, 3299]], [54, 0, -2, [3293, 3296, 3292, 3299]]],
    ['Fast leer', -9.4, 38, [15, -4.9, 6, [3178, 3181, 3177, 3182]], [13, -4.9, 6, [3176, 3179, 3175, 3182]]],
    ['Ungleich', -11.9, 92, [58, -10.4, 9, [3278, 3281, 3277, 3283]], [82, -1.6, 8, [3302, 3299, 3221, 3304]]],
    ['Eine antwortet nicht', null, 96, [81, -6.2, 8, [3305, 3308, 3304, 3311]], null],
    ['Keine antwortet', null, 96, null, null],
  ];

  // ---------- demo box (no broker): behaves like a V1.A box ----------
  class DemoLink {
    constructor(h) {
      this.h = h;
      this.off = false;
      this.gasLow = false;
      this.cut = null;
      const now = Math.floor(Date.now() / 1000);
      this.s = {
        dev: 'cozycab-demo', var: 'V2.A', fw: '4.0.0-demo', ts: now, cmd_seq: 0, rssi: -64, pair: 0, gas_src: 'levelcontrol',
        gas_a: { mac: 'D8:B6:73:8A:E1:86', k: 'levelcontrol', chk: 1, level: 94, temp: 3.5, batt: 41, q: 3 },
        gas_b: { mac: '90:7B:C6:43:24:5C', k: 'levelcontrol', chk: 1, level: 32, temp: 3.6, batt: 36, q: 3 },
        cfg: { n: '', ga: '', gb: '', act: 1, e: 1, p1: 5, p2: 18, p3: 21, kg: 0, no: 0 },
        bat_mac: ['64:33:DB:00:00:01', '64:33:DB:00:00:02'],
        truma: { cp_plus: 1, error: 0, err_code: 0, status: 3, room: 14.2, room_set: 21, room_on: 1, water: 38.5, water_set: 40, water_on: 1, fan: 1, energy: 'gas', lin_fault: 0 },
        bat: null,
        lvl: { mac: 'D2:1E:00:00:00:01', base: 380, track: 180, wedge: 12, front: 0, zero: 0, p0: 0, q0: 0 },
        plan: { v: 1, on: 1, e: [[1, 127, 390, 510, 21, 10, 5, 40, 1], [2, 127, 1020, 1320, 21, 1, 5, 0, 1], [3, 96, 540, 1020, 19, 1, 5, 0, 0]], h: [0, 0], w: [0, 0], no: [0, 0] },
      };
      this.planId = 3;
      this.runPlan(true);
      // 24 h interior: cold night, heating switched on 2 h ago
      const room = [];
      for (let i = 0; i < 48; i++) {
        const night = 6.1 - 2.6 * Math.sin((Math.PI * Math.min(i, 42)) / 42);
        room.push(i < 44 ? +night.toFixed(1) : +(6 + (i - 43) * 2.05).toFixed(1));
      }
      room[47] = 14.2;
      // 3 days of gas: the right bottle is in use (74 % -> 32 %), the left one is full
      const ga = [], gb = [];
      for (let i = 0; i < 72; i++) {
        ga.push(94);
        gb.push(+(74 - (42 * i) / 71).toFixed(1));
      }
      this.hist = { ts: now, room_step: 1800, room, gas_step: 3600, gas_a: ga, gas_b: gb };
      this.setBat(0);
      this.setTemps();
    }
    // demo: five sensors; "Innen" and "Schlafplatz" follow the room temperature of the heating
    setTemps() {
      this.s.temps = [
        { mac: 'DE:64:44:06:49:01', n: 'Innen', t: 14.2, rh: 48, w: 0, b: 100, age: 3 },
        { mac: 'DE:64:44:06:49:02', n: 'Schlafplatz', t: 12.9, rh: 55, w: 0, b: 96, age: 8 },
        { mac: 'DE:64:44:06:49:03', n: 'Außen', t: -2.4, rh: 81, w: 1, b: 88, age: 5 },
        // demo: one sensor went quiet (battery out), one battery is nearly empty
        { mac: 'DE:64:44:06:49:04', n: 'Kühlschrank', t: 5.1, rh: 62, w: 0, b: 91, age: 1380 },
        { mac: 'DE:64:44:06:49:05', n: 'Wassertank', t: 3.2, rh: 70, w: 1, b: 12, age: 2 },
      ];
      const wave = (f) => Array.from({ length: 48 }, (_, i) => +f(i).toFixed(1));
      this.hist.temps = [
        this.hist.room.slice(),
        this.hist.room.map((v) => +(v - 1.3).toFixed(1)),
        wave((i) => -0.4 + 3.4 * Math.cos((2 * Math.PI * (i - 2)) / 70)),
        wave((i) => 5.4 + 1.1 * Math.sin(i * 1.05)),
        wave((i) => 6.2 - 4 * Math.sin((Math.PI * Math.min(i, 40)) / 80) + (i > 40 ? (i - 40) * 0.13 : 0)),
      ];
      this.hist.temps.forEach((h, i) => (h[47] = this.s.temps[i].t));
    }
    // demo: examples for the battery view; [soc, A, °C, cells in mV] per battery, null = does not answer
    setBat(i) {
      this.batNo = i % DEMO_BAT.length;
      const [, avg, from, ...p] = DEMO_BAT[this.batNo];
      const pack = ([soc, a, t, c], k) => ({ age: 40, soc, a, v: +(c.reduce((x, y) => x + y, 0) / 1000).toFixed(2), t, tb: t + 1, cyc: 30 - k, rest: +((105 * soc) / 100).toFixed(1), cap: 105, st: '00000000', c });
      this.s.bat = { src: 'moll', avg, p: p.map((x, k) => x && pack(x, k)) };
      const now = p.filter(Boolean).reduce((x, y, _, all) => x + y[0] / all.length, 0);
      this.hist.bat = Array.from({ length: 48 }, (_, k) => +(from + ((now - from) * k) / 47).toFixed(1));
    }
    start() {
      this.h.conn('up');
      this.h.status('online');
      this.emit();
      this.iv = setInterval(() => this.tick(), 4000);
    }
    emit() {
      this.h.state(JSON.parse(JSON.stringify(this.s)));
      this.h.hist(JSON.parse(JSON.stringify(this.hist)));
    }
    tick() {
      if (this.off) return;
      const t = this.s.truma;
      const target = t.room_on ? t.room_set : 6;
      t.room = +(t.room + Math.max(-0.05, Math.min(0.15, (target - t.room) * 0.05))).toFixed(1);
      const wt = t.water_on ? Math.min(t.water_set, 60) : 15;
      t.water = +(t.water + (wt - t.water) * 0.05).toFixed(1);
      this.runPlan();
      this.s.ts = Math.floor(Date.now() / 1000);
      this.hist.room[this.hist.room.length - 1] = t.room;
      // the two inside sensors of the demo follow the heating
      (this.s.temps || []).forEach((x, i) => {
        const k = ['DE:64:44:06:49:01', 'DE:64:44:06:49:02'].indexOf(x.mac);
        if (k >= 0) x.t = this.hist.temps[i][47] = k ? +(t.room - 1.3).toFixed(1) : t.room;
      });
      this.hist.ts = this.s.ts;
      this.emit();
    }
    sendCmd(cmd) {
      if (this.off) return false;
      if (cmd.level) {
        setTimeout(() => {
          Object.assign(this.s.lvl, cmd.level);
          this.s.cmd_seq = cmd.seq;
          this.emit();
        }, 500);
        return true;
      }
      if (cmd.pair) {
        setTimeout(() => this.pair(cmd), 600);
        return true;
      }
      if (cmd.plan) {
        setTimeout(() => this.plan(cmd), 700);
        return true;
      }
      if (cmd.set) {
        setTimeout(() => {
          Object.assign(this.s.cfg, cmd.set);
          this.s.cmd_seq = cmd.seq;
          this.emit();
        }, 700);
        return true;
      }
      // the CP plus confirms after a moment, the state follows with cmd_seq
      setTimeout(() => {
        if (this.off) return;
        const t = this.s.truma;
        t.room_on = cmd.room > 0 ? 1 : 0;
        t.room_set = cmd.room;
        t.water_on = cmd.water > 0 ? 1 : 0;
        t.water_set = cmd.water;
        t.fan = cmd.room > 0 ? cmd.fan : 0;
        if (cmd.energy) t.energy = cmd.energy;
        this.runPlan();
        this.s.cmd_seq = cmd.seq;
        this.s.ts = Math.floor(Date.now() / 1000);
        this.emit();
      }, 1800);
      return true;
    }
    // demo: the schedule as the box runs it (simplified: every command works at once)
    plan(cmd) {
      const p = this.s.plan;
      const c = cmd && cmd.plan;
      if (c && c.v !== p.v) {
        p.no = [cmd.seq, 1];
        return this.emit();
      }
      if (c) {
        const t = this.s.truma;
        if (c.off && this.heat) Object.assign(t, { room_on: 0, fan: 0 });
        if (c.off && this.water) Object.assign(t, { water_on: 0, water_set: 0 });
        c.e.forEach((e) => (e[0] = e[0] || ++this.planId));
        Object.assign(p, { v: p.v + 1, on: c.on, e: c.e });
        this.s.cmd_seq = cmd.seq;
        if (!p.on) this.heat = this.water = null;
      }
      this.runPlan();
      this.emit();
    }
    runPlan(first) {
      const p = this.s.plan;
      const t = this.s.truma;
      const list = p.on ? p.e.map(toEntry).filter((e) => e.on && inside(e, weekMin())) : [];
      const h = list.find((e) => e.room) || null;
      const w = list.find((e) => e.water) || null;
      const was = [this.heat, this.water];
      const same = (a, b) => !!a && !!b && a.id === b.id;
      const asWas = (a, heat) => (heat ? t.room_on && t.room_set === a.room : t.water_on && t.water_set === a.water);
      if (h && !first && (same(h, was[0]) ? h.room !== was[0].room && asWas(was[0], 1) : 1)) Object.assign(t, { room_on: 1, room_set: h.room, fan: h.fan });
      else if (!h && was[0] && t.room_on) Object.assign(t, was[0].after ? { room_set: was[0].after, fan: 1 } : { room_on: 0, fan: 0 });
      if (w && !first && (same(w, was[1]) ? w.water !== was[1].water && asWas(was[1], 0) : 1)) Object.assign(t, { water_on: 1, water_set: w.water });
      else if (!w && was[1]) Object.assign(t, { water_on: 0, water_set: 0 });
      this.heat = h;
      this.water = w;
      p.h = h ? [h.id, asWas(h, 1) ? 1 : 2] : [0, 0];
      p.w = w ? [w.id, asWas(w, 0) ? 1 : 2] : [0, 0];
    }
    setOffline(off) {
      this.off = off;
      if (off) {
        this.s.ts = Math.floor(Date.now() / 1000) - 3 * 3600; // last seen 3 h ago
        this.emit();
        this.h.status('offline');
      } else {
        this.s.ts = Math.floor(Date.now() / 1000);
        this.h.status('online');
        this.emit();
      }
    }
    setGasLow(low) {
      this.gasLow = low;
      this.s.gas_b.level = low ? 12 : 32;
      this.hist.gas_b = this.hist.gas_b.map((v, i) => +((low ? 54 : 74) - (42 * i) / 71).toFixed(1));
      this.emit();
    }
    // demo: a new box as it arrives: not in the WiFi yet (shows up after a while), nothing paired
    fresh() {
      clearInterval(this.scanIv);
      clearTimeout(this.upIv);
      const none = { mac: null, k: null, chk: null, level: null, temp: null, batt: null, q: null };
      Object.assign(this.s, { gas_a: none, gas_b: Object.assign({}, none), bat: undefined, bat_mac: [null, null], pair: 0, temps: [] });
      this.s.lvl = { mac: null, base: 0, track: 0, wedge: 12, front: 0, zero: 0, p0: 0, q0: 0 };
      Object.assign(this.s.cfg, { ga: '', gb: '', act: 0, kg: 0, no: 0 });
      Object.assign(this.hist, { gas_a: [], gas_b: [], bat: undefined });
      this.cut = null;
      this.setOffline(true);
      this.upIv = setTimeout(() => this.setOffline(false), 16000);
    }
    // demo pairing: two batteries, three LevelControls and a Mopeka nearby, the first two belong to this camper
    pair(cmd) {
      const p = cmd.pair;
      if (p.scan) this.what = p.what;
      if (p.temps) return this.pairTemps(cmd);
      if (this.what === 'temp' && (p.scan || p.stop)) return this.scanTemps(cmd);
      if (this.what === 'level' && (p.scan || p.stop)) return this.scanLevel(cmd);
      const bat = this.what === 'bat' || 'ba' in p;
      const near = bat ? [
        { mac: '64:33:DB:00:00:01', name: 'A1002021010001', rssi: -61 },
        { mac: '64:33:DB:00:00:02', name: 'A1002021010002', rssi: -68 },
      ] : [
        { mac: 'D8:B6:73:8A:E1:86', name: 'TLC 1 vo', rssi: -58, lvl: 94 },
        { mac: '90:7B:C6:43:24:5C', name: 'TLC2 Hin', rssi: -63, lvl: 32 },
        { mac: 'C4:5A:11:7E:02:9B', name: 'Mopeka 7E:02:9B', rssi: -84, lvl: 61, k: 'mopeka' },
        { mac: 'F0:1D:22:93:AA:10', name: '', rssi: -93, lvl: 15 },
      ];
      const slotOf = (m) => bat ? [null, 'a', 'b'][this.s.bat_mac.indexOf(m) + 1] : (m === this.s.gas_a.mac ? 'a' : m === this.s.gas_b.mac ? 'b' : null);
      const report = (done) => {
        const n = done ? near.length : Math.min(near.length, 1 + Math.floor((Date.now() - this.scanAt) / 2500));
        const list = near.slice(0, n).map((c) => ({ mac: c.mac, name: c.name, rssi: c.rssi, max: c.rssi + 4, seen: 3, age: 1, slot: slotOf(c.mac), k: bat ? undefined : c.k || 'levelcontrol' }));
        this.h.scan({ src: bat ? 'moll' : 'levelcontrol', left: done ? 0 : this.s.pair, done: done ? 1 : 0, list });
      };
      const end = () => {
        clearInterval(this.scanIv);
        this.s.pair = 0;
        report(true);
        this.emit();
      };
      if (p.scan) {
        clearInterval(this.scanIv);
        this.scanAt = Date.now();
        this.s.pair = 20; // demo: a short search
        this.scanIv = setInterval(() => {
          this.s.pair = Math.max(0, this.s.pair - 2);
          if (this.s.pair === 0) end();
          else report(false);
        }, 2000);
      } else if (p.stop) {
        if (this.s.pair) end();
      } else if ('ba' in p) {
        const macs = [p.ba, p.bb].map((m) => m || null);
        this.s.bat_mac = macs;
        const n = macs.filter(Boolean).length;
        this.s.bat = n ? { src: 'moll', avg: null, p: Array(n).fill(null) } : undefined;
        if (n) setTimeout(() => {
          if (this.s.bat_mac !== macs) return;
          this.setBat(0);
          this.s.bat.p.length = n;
          this.emit();
        }, 3000);
      } else {
        ['a', 'b'].forEach((k) => {
          if (!(k in p)) return;
          const g = k === 'a' ? 'gas_a' : 'gas_b';
          const c = near.find((x) => x.mac === p[k]);
          this.s[g] = { mac: p[k] || null, k: c ? c.k || 'levelcontrol' : null, chk: null, level: null, temp: null, batt: null, q: null };
          // the box reads a newly paired sensor within a few seconds
          if (c) setTimeout(() => {
            if (this.s[g].mac !== c.mac) return;
            Object.assign(this.s[g], { chk: 1, level: c.lvl, temp: 3.5, batt: 40, q: 3 });
            this.emit();
          }, 3000);
        });
      }
      this.s.cmd_seq = cmd.seq;
      this.emit();
    }
    scanLevel(cmd) {
      clearInterval(this.scanIv);
      const near = [{ mac: 'D2:1E:00:00:00:01', name: 'EasyLevel 00:01', rssi: -48 }, { mac: 'D2:1E:00:00:00:02', name: 'EasyLevel 00:02', rssi: -86 }];
      let n = 0;
      const say = (done) => this.h.scan({ src: 'easylevel', left: done ? 0 : 30, done: done ? 1 : 0, list: near.slice(0, n).map((c) => Object.assign({ paired: c.mac === this.s.lvl.mac ? 1 : undefined }, c)) });
      if (cmd.pair.scan) this.scanIv = setInterval(() => (++n > 8 ? (clearInterval(this.scanIv), say(true)) : say(false)), 2000);
      this.s.cmd_seq = cmd.seq;
      this.emit();
    }
    // demo: the camper stands crooked and drives onto the wedges as soon as the app says so
    level(on) {
      clearInterval(this.lvIv);
      this.drive = null;
      if (!on) return;
      const T = { p: -1.1, q: 1 };
      const T0 = Object.assign({}, T);
      let up = 0; // cm the first wheel has climbed
      const t0 = performance.now();
      const g = 180 / Math.PI;
      let goAt = 0;
      this.lvIv = setInterval(() => {
        const now = performance.now();
        const c = this.s.lvl;
        const st = now - t0 < 1200 ? 1 : now - t0 < 2000 ? 2 : 3;
        if (this.off || !c.mac) return;
        const d = this.drive;
        if (!d) {
          goAt = now + 1500;
          if (up) Object.assign(T0, T);
          up = 0;
        } else if (now > goAt && up < d.a) {
          up = Math.min(d.a, up + 0.35); // 1.75 cm per second
          const b = d.b < 1.5 ? 0 : Math.max(0, up - (d.a - d.b)); // the second wheel reaches its wedge later
          const lift = { [d.k1]: d.k2 ? (up + b) / 2 : up, [d.k2]: (up - b) / 2 };
          T.p = T0.p + (((lift.v || 0) - (lift.h || 0)) * g) / c.base;
          T.q = T0.q + (((lift.r || 0) - (lift.l || 0)) * g) / c.track;
        }
        const w = () => (Math.random() - 0.5) * 0.03;
        this.h.level(st === 3 ? { st, b: Math.round(now), p: T.p + w(), q: T.q + w() } : { st, b: Math.round(now) });
      }, 200);
    }
    askLevel(n) {
      if (!this.off) setTimeout(() => this.h.level({ r: n, b: Math.round(performance.now()) }), 60);
    }
    // demo: "Innen" (already added) and three new SwitchBot sensors nearby, one more belongs to the neighbours
    scanTemps(cmd) {
      const near = [
        { mac: 'DE:64:44:06:49:01', t: 14.2, rh: 48, rssi: -48 }, // "Innen", already in the box
        { mac: 'DE:64:44:06:49:6D', t: 13.8, rh: 51, rssi: -52 },
        { mac: 'DE:64:44:06:51:A2', t: -1.9, rh: 83, rssi: -66 },
        { mac: 'DE:64:44:06:53:17', t: 4.9, rh: 64, rssi: -71 },
        { mac: 'C1:7F:02:33:8E:40', t: 21.5, rh: 40, rssi: -89 },
      ];
      this.nearT = near;
      const mine = (m) => (this.s.temps || []).some((x) => x.mac === m);
      const report = (done) => {
        // one after the other: a new sensor every 7 s, as if someone pulled the battery tabs
        const every = this.slowT ? 7000 : 2000;
        const n = done ? near.length : Math.min(near.length, 1 + Math.floor((Date.now() - this.scanAt) / every));
        const list = near.slice(0, n).map((c) => ({ mac: c.mac, name: 'SwitchBot ' + c.mac.slice(-5), rssi: c.rssi, max: c.rssi + 3, seen: 4, age: 1, slot: null, t: c.t, rh: c.rh, paired: mine(c.mac) ? 1 : undefined }));
        this.h.scan({ src: 'switchbot', left: done ? 0 : this.s.pair, done: done ? 1 : 0, list });
      };
      const end = () => {
        clearInterval(this.scanIv);
        this.s.pair = 0;
        report(true);
        this.emit();
      };
      if (cmd.pair.scan) {
        clearInterval(this.scanIv);
        this.scanAt = Date.now();
        this.slowT = cmd.pair.scan > 120;
        this.s.pair = this.slowT ? 40 : 16;
        this.scanIv = setInterval(() => {
          this.s.pair = Math.max(0, this.s.pair - 2);
          if (this.s.pair === 0) end();
          else report(false);
        }, 2000);
      } else if (this.s.pair) end();
      this.s.cmd_seq = cmd.seq;
      this.emit();
    }
    pairTemps(cmd) {
      const old = this.s.temps || [];
      const oldH = this.hist.temps || [];
      const fresh = [];
      this.s.temps = cmd.pair.temps.slice(0, 5).map((e) => {
        const i = old.findIndex((x) => x.mac === e.mac);
        if (i < 0) fresh.push(e.mac);
        return Object.assign({}, i >= 0 ? old[i] : { t: null, rh: null, b: null }, { mac: e.mac, n: e.n || '', w: e.w ? 1 : 0 });
      });
      this.hist.temps = this.s.temps.map((x) => oldH[old.findIndex((o) => o.mac === x.mac)] || []);
      // a new sensor sends its first values within seconds
      if (fresh.length) setTimeout(() => {
        (this.s.temps || []).forEach((x) => {
          const c = (this.nearT || []).find((n) => n.mac === x.mac);
          if (c && x.t == null) Object.assign(x, { t: c.t, rh: c.rh, b: 100 });
        });
        this.emit();
      }, 2500);
      this.s.cmd_seq = cmd.seq;
      this.emit();
    }
    // demo: box online, but heater and gas sensors unplugged
    setCut(on) {
      if (on && !this.cut) {
        this.cut = { a: this.s.gas_a, b: this.s.gas_b, cp: this.s.truma.cp_plus };
        const none = { level: null, temp: null, batt: null, q: null };
        this.s.gas_a = Object.assign({}, this.s.gas_a, none);
        this.s.gas_b = Object.assign({}, this.s.gas_b, none);
        this.s.truma.cp_plus = 0;
      } else if (!on && this.cut) {
        this.s.gas_a = this.cut.a;
        this.s.gas_b = this.cut.b;
        this.s.truma.cp_plus = this.cut.cp;
        this.cut = null;
      }
      this.emit();
    }
    wake() {}
    stop() {
      clearInterval(this.iv);
      clearInterval(this.scanIv);
      clearInterval(this.lvIv);
      clearTimeout(this.upIv);
    }
  }

  // ---------- mode switching ----------
  function resetBox() {
    if ($('lvl').open) $('lvl').close();
    if (link) link.stop();
    link = null;
    Object.assign(box, { conn: 'idle', status: null, state: null, hist: null, scan: null, seenAt: 0 });
    pairSeq = 0;
    pairMsg = '';
    want = null;
    pendSeq = 0;
    accepted = false;
    clearTimeout(sendTimer);
    clearTimeout(ackTimer);
    setSync('idle');
  }
  function startDemo() {
    // drop ?demo from the address, otherwise a reload after "back to my box" would end in the demo again
    if (/demo/.test(location.search + location.hash)) history.replaceState(null, '', location.pathname);
    resetBox();
    mode = 'demo';
    store.set(K_MODE, 'demo');
    showScreen('main');
    showTab(tab);
    link = new DemoLink(handler);
    link.start();
  }
  function startLive() {
    verSent = false;
    resetBox();
    mode = 'live';
    store.set(K_MODE, 'live');
    showScreen('main');
    showTab(tab);
    link = new MqttLink(cfg, handler);
    link.start();
    render();
  }
  function toSetup() {
    resetBox();
    mode = null;
    store.del(K_MODE);
    showScreen('setup');
  }

  // ---------- setup: QR payload / manual entry ----------
  function b64urlDecode(s) {
    s = s.replace(/-/g, '+').replace(/_/g, '/');
    while (s.length % 4) s += '=';
    const bin = atob(s);
    return new TextDecoder().decode(Uint8Array.from(bin, (ch) => ch.charCodeAt(0)));
  }
  function validCfg(o) {
    if (!o || typeof o !== 'object') return 'Der QR-Code enthält keine COZYCAB-Daten.';
    if (o.v && o.v > CONTRACT) return 'Dieser QR-Code ist für eine neuere App-Version.';
    if (!/^[a-z0-9-]{3,40}$/.test(o.id || '')) return 'Geräte-ID fehlt oder ist ungültig (nur a–z, 0–9 und -).';
    let u;
    try {
      u = new URL(o.b);
    } catch {
      return 'Server-Adresse ist ungültig.';
    }
    const local = ['localhost', '127.0.0.1'].includes(u.hostname);
    if (u.protocol !== 'wss:' && !(u.protocol === 'ws:' && local)) return 'Server-Adresse muss mit wss:// beginnen.';
    if (!o.u || !o.p) return 'Benutzername und Passwort fehlen.';
    return null;
  }
  // accepts the setup URL (https://…/#c=…) or the bare JSON
  function parseSetup(text) {
    text = (text || '').trim();
    let raw = text;
    const i = text.indexOf('#c=');
    if (i >= 0) raw = b64urlDecode(text.slice(i + 3).split('&')[0]);
    const o = JSON.parse(raw);
    return { v: o.v || 1, id: String(o.id || '').trim().toLowerCase(), n: String(o.n || '').trim().slice(0, 30), b: String(o.b || '').trim(), u: String(o.u || ''), p: String(o.p || '') };
  }
  let pending = null;
  function offerImport(text) {
    // the demo code from the showcase booklet, scanned inside the app
    if (/[?#]demo\b/.test(text || '')) return startDemo();
    let c;
    try {
      c = parseSetup(text);
    } catch {
      return setupError('Der QR-Code enthält keine COZYCAB-Daten.');
    }
    const err = validCfg(c);
    if (err) return setupError(err);
    pending = c;
    $('imp-h').textContent = c.n ? `„${c.n}“ einrichten?` : 'Box einrichten?';
    kvList($('imp-info'), [
      ['Geräte-ID', c.id],
      ['Server', new URL(c.b).host],
    ]);
    $('dlg-import').showModal();
  }
  function applyCfg(c) {
    cfg = c;
    store.set(K_CFG, cfg);
    wizWait = true;
    startLive();
  }
  // confirm / message sheet in the app's own style (replaces confirm() and alert())
  function ask({ title, text, ok = 'OK', alt = '', cancel = true, danger = false }) {
    return new Promise((done) => {
      const dlg = $('dlg-ask');
      $('ask-h').textContent = title;
      $('ask-txt').textContent = text;
      $('ask-ok').textContent = ok;
      $('ask-ok').className = 'btn ' + (danger ? 'danger-fill' : 'primary');
      $('ask-no').hidden = !cancel;
      $('ask-alt').hidden = !alt; // second choice, resolves to 'alt'
      $('ask-alt').textContent = alt;
      let result = false;
      $('ask-ok').onclick = () => {
        result = true;
        dlg.close();
      };
      $('ask-alt').onclick = () => {
        result = 'alt';
        dlg.close();
      };
      $('ask-no').onclick = () => dlg.close();
      dlg.onclose = () => done(result);
      dlg.showModal();
    });
  }
  function setupError(msg) {
    if (mode) {
      ask({ title: 'QR-Code nicht lesbar', text: msg, cancel: false });
      return;
    }
    const e = $('m-err');
    e.textContent = msg;
    e.hidden = false;
    $('setup').querySelector('details').open = true;
  }

  // ---------- QR scanner (BarcodeDetector where available, jsQR otherwise) ----------
  let scan = null;
  async function decoder() {
    if ('BarcodeDetector' in window) {
      try {
        const fmts = await window.BarcodeDetector.getSupportedFormats();
        if (fmts.includes('qr_code')) {
          const d = new window.BarcodeDetector({ formats: ['qr_code'] });
          return async (src) => {
            const r = await d.detect(src);
            return r.length ? r[0].rawValue : null;
          };
        }
      } catch {
        /* fall back to jsQR */
      }
    }
    await loadScript(LIB.jsqr);
    const cv = document.createElement('canvas');
    const ctx = cv.getContext('2d', { willReadFrequently: true });
    return async (src) => {
      const w = src.videoWidth || src.naturalWidth || src.width;
      const h = src.videoHeight || src.naturalHeight || src.height;
      if (!w || !h) return null;
      const k = Math.min(1, 800 / Math.max(w, h));
      cv.width = Math.round(w * k);
      cv.height = Math.round(h * k);
      ctx.drawImage(src, 0, 0, cv.width, cv.height);
      const img = ctx.getImageData(0, 0, cv.width, cv.height);
      const r = window.jsQR(img.data, img.width, img.height);
      return r ? r.data : null;
    };
  }
  async function openScanner() {
    const dlg = $('dlg-scan');
    const msg = $('scan-msg');
    msg.textContent = 'Kamera wird gestartet …';
    $('scan-box').hidden = false;
    dlg.showModal();
    scan = { stop: false, stream: null };
    const my = scan;
    try {
      const decode = await decoder();
      my.decode = decode;
      if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) throw new Error('no camera');
      my.stream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: 'environment' }, audio: false });
      if (my.stop) return stopStream(my);
      const v = $('scan-video');
      v.srcObject = my.stream;
      await v.play();
      msg.textContent = 'Halte den QR-Code der Box in den Rahmen.';
      const loop = async () => {
        if (my.stop) return;
        try {
          const txt = v.readyState >= 2 ? await decode(v) : null;
          if (txt && !my.stop) return found(txt);
        } catch {
          /* keep scanning */
        }
        setTimeout(loop, 250);
      };
      loop();
    } catch {
      $('scan-box').hidden = true;
      msg.textContent = 'Die Kamera ist nicht verfügbar oder nicht erlaubt. Du kannst stattdessen ein Foto des QR-Codes wählen.';
    }
  }
  function stopStream(s) {
    if (s && s.stream) s.stream.getTracks().forEach((t) => t.stop());
  }
  function closeScanner() {
    if (scan) {
      scan.stop = true;
      stopStream(scan);
    }
    const v = $('scan-video');
    v.srcObject = null;
    if ($('dlg-scan').open) $('dlg-scan').close();
  }
  function found(txt) {
    closeScanner();
    offerImport(txt);
  }
  $('scan-file').addEventListener('change', async (e) => {
    const f = e.target.files && e.target.files[0];
    e.target.value = '';
    if (!f) return;
    const msg = $('scan-msg');
    msg.textContent = 'Foto wird gelesen …';
    try {
      const decode = (scan && scan.decode) || (await decoder());
      const img = new Image();
      img.src = URL.createObjectURL(f);
      await img.decode();
      const txt = await decode(img);
      URL.revokeObjectURL(img.src);
      if (txt) return found(txt);
      msg.textContent = 'Auf dem Foto wurde kein QR-Code gefunden. Bitte näher und scharf fotografieren.';
    } catch {
      msg.textContent = 'Das Foto konnte nicht gelesen werden.';
    }
  });

  // ---------- events ----------
  document.querySelectorAll('.tab').forEach((t) => t.addEventListener('click', () => pickTab(t.dataset.tab)));
  document.querySelectorAll('.peek').forEach((p) => p.addEventListener('click', () => pickTab(p.dataset.goto)));
  $('power').addEventListener('click', () => change((s) => (s.on = !s.on)));
  $('minus').addEventListener('click', () => change((s) => ((s.t = Math.max(5, s.t - 1)), (s.on = true))));
  $('plus').addEventListener('click', () => change((s) => ((s.t = Math.min(30, s.t + 1)), (s.on = true))));
  document.querySelectorAll('.chip').forEach((c) => c.addEventListener('click', () => change((s) => ((s.t = preset(c.dataset.p)), (s.on = true)))));
  document.querySelectorAll('#water button').forEach((b) => b.addEventListener('click', () => change((s) => (s.water = +b.dataset.v))));
  document.querySelectorAll('#fan button').forEach((b) => b.addEventListener('click', () => change((s) => (s.fan = +b.dataset.v))));
  document.querySelectorAll('#energy button').forEach((b) => b.addEventListener('click', () => change((s) => ((s.energy = b.dataset.v), (s.energySet = true)))));

  $('b-duo').addEventListener('click', () => $('dlg-batt').showModal());
  $('t-edit').addEventListener('click', () => wizOpen('temp'));
  $('btn-demo').addEventListener('click', startDemo);
  $('btn-scan').addEventListener('click', openScanner);
  // a box that is already set up stays stored while the demo runs
  const leaveDemo = () => (cfg ? startLive() : toSetup());
  $('demo-setup').addEventListener('click', leaveDemo);
  $('imp-ok').addEventListener('click', () => {
    $('dlg-import').close();
    if (pending) applyCfg(pending);
    pending = null;
  });
  $('manual').addEventListener('submit', (e) => {
    e.preventDefault();
    const c = { v: 1, id: $('m-id').value.trim().toLowerCase(), n: $('m-n').value.trim().slice(0, 30), b: $('m-b').value.trim(), u: $('m-u').value, p: $('m-p').value };
    const err = validCfg(c);
    if (err) return setupError(err);
    $('m-err').hidden = true;
    applyCfg(c);
  });
  document.querySelectorAll('dialog [data-close]').forEach((b) => b.addEventListener('click', () => b.closest('dialog').close()));
  $('dlg-scan').addEventListener('close', closeScanner);

  // settings sheet
  for (const k of Object.keys(PRESETS)) {
    for (let t = 5; t <= 30; t++) $('s-' + k).append(el('option', { value: t }, t + '\u00a0°C'));
    $('s-' + k).addEventListener('change', () => {
      sendSet({ [k]: +$('s-' + k).value });
      renderSettings();
    });
  }
  // result of the last change, shown next to the setting it belongs to
  const setText = (pre, idle) => (cfgPre === pre ? cfgText(idle) : idle);
  function renderSettings() {
    const bc = boxCfg();
    const ok = hasBoxCfg();
    $('s-name').value = bc.n || (mode === 'demo' ? '' : (cfg && cfg.n) || '');
    $('s-ga').value = bc.ga || '';
    $('s-gb').value = bc.gb || '';
    ['s-name', 's-ga', 's-gb'].forEach((f) => ($(f).disabled = !ok));
    $('s-cfg-msg').textContent = ok
      ? setText(false, 'Name und Flaschennamen werden in der Box gespeichert und gelten auf allen Geräten.')
      : 'Ändern geht, sobald die Box verbunden ist.';
    Object.keys(PRESETS).forEach((k) => {
      $('s-' + k).value = String(preset(k));
      $('s-' + k).disabled = !canPresets();
    });
    $('s-pre-msg').textContent = canPresets()
      ? setText(true, 'Ändert nur die Tasten. Die laufende Heizung bleibt, wie sie ist.')
      : ok
        ? 'Einstellbar, sobald die Box ihr nächstes Update hat.'
        : 'Ändern geht, sobald die Box verbunden ist.';
    document.querySelectorAll('#s-kg button').forEach((b) => b.setAttribute('aria-pressed', String(+b.dataset.v === bottleKg())));
    document.querySelectorAll('#s-theme button').forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.v === prefs.theme)));
    $('s-elec-box').hidden = !canEnergy();
    document.querySelectorAll('#s-elec button').forEach((b) => {
      b.setAttribute('aria-pressed', String(+b.dataset.v === (num(bc.e) || 0)));
      b.disabled = !ok;
    });
    const s = box.state || {};
    const t = s.truma || {};
    const rows = mode === 'demo'
      ? [['Verbindung', 'Demo, ohne Server'], ['Variante', s.var || '–'], ['Firmware', s.fw || '–']]
      : [
          ['Geräte-ID', cfg.id],
          ['Server', (() => { try { return new URL(cfg.b).host; } catch { return '–'; } })()],
          ['Verbindung', { up: 'verbunden', connecting: 'verbindet …', down: 'getrennt', auth: 'Zugang abgelehnt', idle: '–' }[box.conn]],
          ['Variante', s.var || '–'],
          ['Firmware', s.fw || '–'],
          ['WLAN-Signal', num(s.rssi) != null ? s.rssi + ' dBm' : '–'],
          ['CP plus', t.cp_plus === 1 ? 'erkannt' : t.cp_plus === 0 ? 'nicht erkannt' : '–'],
        ];
    if (hasBat()) rows.push(['Batterien', batPacks().filter(Boolean).length + ' von ' + batPacks().length + ' gelesen']);
    if (canPair()) rows.push(['Gassensoren', pairedMacs().filter(Boolean).length + ' von 2 gekoppelt']);
    kvList($('s-info'), rows);
    $('s-awake-box').hidden = !isTablet();
    document.querySelectorAll('#s-awake button').forEach((b) => b.setAttribute('aria-pressed', String((prefs.awake !== false) === (b.dataset.v === '1'))));
    $('s-demo').hidden = mode !== 'demo';
    $('s-remove').hidden = mode === 'demo' || !cfg;
    $('s-demo-go').hidden = mode === 'demo';
    $('s-rescan').hidden = noSetup() && mode === 'demo';
    $('s-rescan').textContent = mode === 'demo' ? leaveText() : 'Andere Box einrichten (QR scannen)';
    if (link instanceof DemoLink) {
      $('s-demo-off').textContent = link.off ? 'Box wieder online schalten' : 'Box offline schalten';
      $('s-demo-gas').textContent = link.gasLow ? 'Gas wieder normal' : 'Gas fast leer';
      $('s-demo-bat').textContent = 'Batterie: ' + DEMO_BAT[(link.batNo + 1) % DEMO_BAT.length][0];
      $('s-demo-cut').textContent = link.cut ? 'Sensoren wieder verbinden' : 'Heizung und Gassensoren trennen';
    }
    $('s-ver').textContent = `App ${APP_VERSION}`;
  }
  // schedule
  $('plan-open').addEventListener('click', () => {
    planMsg = '';
    $('dlg-plan').showModal();
    renderPlan();
  });
  $('p-sw').addEventListener('click', togglePlan);
  $('p-add').addEventListener('click', () => openEnt(null));
  $('p-ents').addEventListener('click', (ev) => {
    const b = ev.target.closest('button');
    if (!b) return;
    if (b.dataset.s) toggleEnt(+b.dataset.s);
    else openEnt(planList()[+b.dataset.e]);
  });
  $('e-days').replaceChildren(...DAY.map((d, i) => el('button', { type: 'button', 'data-d': i, 'aria-label': DAYL[i] }, d)));
  $('e-days').addEventListener('click', (ev) => {
    if (ev.target.dataset.d === undefined) return;
    ent.days ^= 1 << +ev.target.dataset.d;
    renderEnt();
  });
  [['quick', 'days'], ['fan', 'fan'], ['after', 'after'], ['water', 'water']].forEach(([f, k]) =>
    $('e-' + f).addEventListener('click', (ev) => {
      const b = ev.target.closest('button');
      if (!b) return;
      ent[k] = +b.dataset.v;
      renderEnt();
    }),
  );
  ['from', 'to'].forEach((k) =>
    $('e-' + k).addEventListener('change', (ev) => {
      const [h, m] = ev.target.value.split(':').map(Number);
      if (Number.isFinite(h) && Number.isFinite(m)) ent[k] = h * 60 + m;
      else ev.target.value = hm(ent[k]);
      renderEnt();
    }),
  );
  [['heat', 'useH'], ['wat', 'useW']].forEach(([f, k]) =>
    $('e-' + f).addEventListener('click', () => {
      ent[k] = !ent[k];
      renderEnt();
    }),
  );
  [['minus', -1], ['plus', 1]].forEach(([f, d]) =>
    $('e-' + f).addEventListener('click', () => {
      ent.room = Math.min(30, Math.max(5, ent.room + d));
      renderEnt();
    }),
  );
  $('e-save').addEventListener('click', saveEnt);
  $('e-del').addEventListener('click', deleteEnt);
  $('btn-settings').addEventListener('click', () => {
    renderSettings();
    $('dlg-settings').showModal();
  });
  [['s-name', 'n', 30], ['s-ga', 'ga', 14], ['s-gb', 'gb', 14]].forEach(([f, k, max]) =>
    $(f).addEventListener('change', () => {
      sendSet({ [k]: $(f).value.trim().slice(0, max) });
      renderSettings();
    }),
  );
  document.querySelectorAll('#s-elec button').forEach((b) =>
    b.addEventListener('click', () => {
      sendSet({ e: +b.dataset.v });
      renderSettings();
    }),
  );
  document.querySelectorAll('#elec-ask button').forEach((b) =>
    b.addEventListener('click', () => {
      if (locked()) return;
      if (b.dataset.v === '1') return sendSet({ e: 1 });
      prefs.noElec = true;
      store.set(K_PREFS, prefs);
      render();
    }),
  );
  document.querySelectorAll('#gas-act button').forEach((btn) =>
    btn.addEventListener('click', () => {
      if (activeGas() === +btn.dataset.v) return;
      sendSet({ act: +btn.dataset.v });
    }),
  );
  document.querySelectorAll('#s-kg button').forEach((b) =>
    b.addEventListener('click', () => {
      prefs.kg = +b.dataset.v;
      store.set(K_PREFS, prefs);
      if (hasBoxCfg() && box.state.cfg.kg !== undefined) sendSet({ kg: prefs.kg });
      renderSettings();
      render();
    }),
  );
  document.querySelectorAll('#s-awake button').forEach((b) =>
    b.addEventListener('click', () => {
      prefs.awake = b.dataset.v === '1';
      store.set(K_PREFS, prefs);
      keepAwake();
      renderSettings();
    }),
  );
  document.querySelectorAll('#s-theme button').forEach((b) =>
    b.addEventListener('click', () => {
      prefs.theme = b.dataset.v;
      store.set(K_PREFS, prefs);
      applyTheme();
      renderSettings();
    }),
  );
  $('s-demo-off').addEventListener('click', () => {
    if (link instanceof DemoLink) link.setOffline(!link.off);
    renderSettings();
  });
  $('s-demo-gas').addEventListener('click', () => {
    if (link instanceof DemoLink) link.setGasLow(!link.gasLow);
    renderSettings();
  });
  $('s-demo-cut').addEventListener('click', () => {
    if (link instanceof DemoLink) link.setCut(!link.cut);
    renderSettings();
  });
  $('s-demo-bat').addEventListener('click', () => {
    if (link instanceof DemoLink) {
      link.setBat(link.batNo + 1);
      link.emit();
    }
    renderSettings();
  });
  $('s-demo-new').addEventListener('click', () => {
    if (!(link instanceof DemoLink)) return;
    $('dlg-settings').close();
    link.fresh();
    wizOpen('welcome', true);
  });
  $('s-wiz').addEventListener('click', () => {
    $('dlg-settings').close();
    wizOpen('conn');
  });
  $('s-rescan').addEventListener('click', () => {
    $('dlg-settings').close();
    if (mode === 'demo') leaveDemo();
    else openScanner();
  });
  $('s-demo-go').addEventListener('click', () => {
    $('dlg-settings').close();
    startDemo();
  });
  $('s-remove').addEventListener('click', async () => {
    $('dlg-settings').close();
    const yes = await ask({ title: 'Box entfernen?', text: 'Die Zugangsdaten werden von diesem Gerät gelöscht. Zum erneuten Einrichten brauchst du den QR-Code der Box.', ok: 'Entfernen', danger: true });
    if (!yes) return;
    cfg = null;
    store.del(K_CFG);
    toSetup();
  });


  // ---------- gas sensor pairing sheet ----------
  function sendPair(obj, busy, ok) {
    if (!boxOnline() || !link) {
      pairMsg = 'Box nicht erreichbar, nichts gesendet.';
      return renderPair();
    }
    const seq = Date.now();
    if (!link.sendCmd({ seq, pair: obj, src: 'app' })) {
      pairMsg = 'Senden fehlgeschlagen, bitte erneut versuchen.';
      return renderPair();
    }
    pairSeq = seq;
    pairMsg = busy;
    pairOk = ok;
    clearTimeout(pairTimer);
    pairTimer = setTimeout(() => {
      pairSeq = 0;
      pairMsg = 'Nicht bestätigt, bitte erneut versuchen.';
      renderPair();
    }, 30000);
    renderPair();
  }
  function startSearch() {
    pairMore = false;
    box.scan = { list: [], left: 180, done: 0, at: Date.now() };
    sendPair({ scan: 180 }, 'Suche wird gestartet …', '');
  }
  // put sensor <mac> on bottle i (0/1); a sensor already on the other bottle swaps places
  function assign(i, mac) {
    const cur = pairedMacs();
    const nm = gasNames();
    const k = i === 0 ? 'a' : 'b';
    const o = i === 0 ? 'b' : 'a';
    if (cur[i] === mac) return sendPair({ [k]: '' }, 'Wird entfernt …', `Sensor von „${nm[i]}“ entfernt.`);
    const obj = { [k]: mac };
    if (cur[1 - i] === mac) obj[o] = cur[i] || '';
    sendPair(obj, 'Wird in der Box gespeichert …', `Gespeichert. Die Box liest „${nm[i]}“ gleich aus.`);
  }
  const candName = (c) => (c && c.name ? c.name : 'Sensor ohne Namen');
  function renderPair() {
    document.querySelectorAll('.mopeka-only').forEach((e) => (e.hidden = !canMopeka()));
    const nm = gasNames();
    const cur = pairedMacs();
    const s = box.state || {};
    const list = (box.scan && box.scan.src !== 'moll' && box.scan.list) || []; // another phone may be looking for batteries
    const byMac = Object.fromEntries(list.map((c) => [c.mac, c]));
    const busy = !!pairSeq;
    // current assignment
    const slots = $('pair-slots');
    slots.replaceChildren();
    [s.gas_a || {}, s.gas_b || {}].forEach((g, i) => {
      const row = el('div', { class: 'pair-slot' });
      const t = el('div');
      t.append(el('b', {}, 'Flasche „' + nm[i] + '“'));
      let txt = 'nicht gekoppelt';
      if (cur[i]) {
        const c = byMac[cur[i]];
        txt = (c && c.name ? c.name + ' · ' : '') + cur[i];
        if (g.chk === 0) txt += ' · ' + wrongSensor();
        else if (noEcho(g)) txt += ' · kein klares Signal, sitzt er richtig?';
        else if (num(g.level) != null) txt += ` · ${Math.round(g.level)}\u00a0%`;
        else txt += ' · wird ausgelesen …';
      }
      t.append(el('span', {}, txt));
      row.append(t);
      if (cur[i]) {
        const b = el('button', { type: 'button' }, 'Entfernen');
        b.disabled = busy;
        b.addEventListener('click', () => assign(i, cur[i]));
        row.append(b);
      }
      slots.append(row);
    });
    // search status
    const run = searching() || num(s.pair) > 0;
    const st = $('pair-status');
    st.classList.toggle('busy', run);
    const left = scanLeft() || num(s.pair) || 0;
    const strong = list.filter((c) => c.rssi >= WEAK_RSSI || c.slot);
    let stTxt;
    if (run) stTxt = `Suche läuft … noch ${Math.floor(left / 60)}:${String(left % 60).padStart(2, '0')} Min. · ${list.length ? list.length + ' gefunden' : 'noch nichts gefunden'}`;
    else if (!box.scan) stTxt = 'Noch keine Suche.';
    else if (!list.length) stTxt = 'Suche beendet: keine Sensoren gefunden. Sind sie montiert, die Batterien in Ordnung und die Box nicht zu weit weg?';
    else stTxt = `Suche beendet · ${list.length} ${list.length === 1 ? 'Sensor' : 'Sensoren'} gefunden`;
    $('pair-status-txt').textContent = stTxt;
    // candidates, strongest first (the box already sorts them)
    // a suggestion whose two sensors are already paired (in any order) is not shown again
    let sug = pairSuggestion(list);
    if (sug && sug.every((m) => cur.includes(m))) sug = null;
    const shown = pairMore ? list : strong;
    const box_ = $('pair-list');
    box_.replaceChildren();
    shown.forEach((c) => {
      const isSug = !!sug && sug.includes(c.mac);
      const card = el('div', { class: 'cand' + (isSug ? ' sug' : '') });
      const h = el('div', { class: 'cand-h' });
      const t = el('div');
      t.append(el('b', {}, candName(c)), el('small', {}, c.mac));
      const sig = el('span', { class: 'sig', 'aria-label': 'Signal ' + sigText(c.rssi) });
      const bars = sigBars(c.rssi);
      const bw = el('span', { class: 'bars', 'aria-hidden': 'true' });
      [5, 8, 11, 14].forEach((hgt, k) => bw.append(el('i', { class: k < bars ? 'on' : '', style: `height:${hgt}px` })));
      sig.append(bw, document.createTextNode(sigText(c.rssi)));
      h.append(t, sig);
      card.append(h);
      const tags = el('div', { class: 'tags' });
      if (isSug) tags.append(el('span', { class: 'flag use' }, 'Vorschlag für „' + nm[sug.indexOf(c.mac)] + '“'));
      if (c.sync) tags.append(el('span', { class: 'flag use' }, 'Taste gedrückt'));
      if (c.age > 60) tags.append(el('span', { class: 'flag' }, 'zuletzt vor ' + Math.round(c.age / 60) + ' Min.'));
      if (tags.childNodes.length) card.append(tags);
      const two = el('div', { class: 'two' });
      [0, 1].forEach((i) => {
        const b = el('button', { class: 'btn', type: 'button', 'aria-pressed': String(cur[i] === c.mac) }, nm[i]);
        b.disabled = busy;
        b.addEventListener('click', () => assign(i, c.mac));
        two.append(b);
      });
      card.append(two);
      box_.append(card);
    });
    const hidden = list.length - strong.length;
    $('pair-more').hidden = hidden <= 0;
    $('pair-more').textContent = pairMore ? 'Schwache Signale ausblenden' : `${hidden} ${hidden === 1 ? 'weiterer Sensor' : 'weitere Sensoren'} mit schwachem Signal anzeigen`;
    $('pair-sug').hidden = !sug;
    $('pair-sug').disabled = busy;
    $('pair-again').disabled = busy || run;
    $('pair-msg').textContent = pairMsg;
  }
  let pairTick = null;
  $('btn-pair').addEventListener('click', () => {
    pairMsg = '';
    renderPair();
    $('dlg-pair').showModal();
    if (!searching() && !(num((box.state || {}).pair) > 0)) startSearch();
    clearInterval(pairTick);
    pairTick = setInterval(renderPair, 1000);
  });
  $('dlg-pair').addEventListener('close', () => {
    clearInterval(pairTick);
    // leaving the sheet ends a running search, so the box goes back to reading the sensors
    if ((searching() || num((box.state || {}).pair) > 0) && link && boxOnline()) link.sendCmd({ seq: Date.now(), pair: { stop: 1 }, src: 'app' });
  });
  $('pair-again').addEventListener('click', startSearch);
  $('pair-done').addEventListener('click', () => $('dlg-pair').close());
  $('pair-more').addEventListener('click', () => {
    pairMore = !pairMore;
    renderPair();
  });
  $('pair-sug').addEventListener('click', () => {
    const sug = pairSuggestion((box.scan && box.scan.src !== 'moll' && box.scan.list) || []);
    if (sug) sendPair({ a: sug[0], b: sug[1] }, 'Wird in der Box gespeichert …', 'Gespeichert. Die Box liest beide Sensoren gleich aus.');
  });

  // ---------- setup assistant ----------
  // Guides a new owner through WiFi, gas sensors and batteries. Opens by itself after scanning the QR code of a box that
  // still needs something, later from the reminder on top of the views or the settings. All answers are stored in the box
  // (contract section 12), so a second phone has nothing to set up.
  const K_WIZ = 'cozycab.wiz'; // { id, at }: the assistant was open in front of the WiFi guide, continue there after a restart
  const NO_GAS = 1;
  const NO_BAT = 2;
  const canBat = () => Array.isArray(box.state && box.state.bat_mac); // firmware A-0.11.0+
  const canTemp = () => Array.isArray(box.state && box.state.temps); // firmware A-0.13.0+
  const tempList = () => (canTemp() ? box.state.temps : []);
  const batMacs = () => (canBat() ? box.state.bat_mac : [null, null]);
  const boxNo = () => num(boxCfg().no) || 0;
  const gasTodo = () => canBat() && canPair() && gasUnpaired().every(Boolean) && !(boxNo() & NO_GAS);
  const batTodo = () => canBat() && !batMacs().some(Boolean) && !(boxNo() & NO_BAT);
  // nothing paired and nothing answered yet: the box has most likely never seen the WiFi of this camper
  const neverSetUp = () => !box.state || (gasTodo() && batTodo());
  function setupTodo() {
    if (mode === 'live' && box.conn !== 'up') return [];
    const out = [];
    if (!boxOnline() && neverSetUp()) out.push('WLAN');
    if (gasTodo()) out.push('Gas');
    if (batTodo()) out.push('Batterie');
    return out;
  }
  const andList = (l) => l.join(', ').replace(/, ([^,]*)$/, ' und $1');
  function renderTodo() {
    const t = setupTodo();
    $('todo').hidden = !t.length || wizWait;
    $('todo-txt').textContent = 'Es fehlt noch: ' + andList(t);
  }

  let wiz = null; // state of the open assistant
  let wizWait = false; // a box was just added: open the assistant as soon as we know what it needs
  let wizUpAt = 0; // connected to the server since
  let wizShown = '';
  let wizHtml = '';
  let wizTimer = null;
  const WIZ_IC = {
    ok: '<path d="M9.5 17.6 4.4 12.5l1.5-1.5 3.6 3.6 8.6-8.6 1.5 1.5z"/>',
    bad: '<path d="M11 6h2v8h-2zM11 16h2v2h-2z"/>',
    skip: '<path d="M6 11h12v2H6z"/>',
    back: '<path d="m14.5 5 1.5 1.5L10.5 12l5.5 5.5-1.5 1.5-7-7z"/>',
    gas: '<path d="M9 2h6v2.2c2.4.8 4 3 4 5.6V19a3 3 0 0 1-3 3H8a3 3 0 0 1-3-3V9.800c0-2.600 1.600-4.800 4-5.600V2zm-1 9v8a1 1 0 0 0 1 1h6a1 1 0 0 0 1-1v-8H8z"/>',
    bat: '<path d="M9 2h6v2h1.500A1.500 1.500 0 0 1 18 5.500v15a1.500 1.500 0 0 1-1.500 1.500h-9A1.500 1.500 0 0 1 6 20.500v-15A1.500 1.500 0 0 1 7.500 4H9V2zm3.800 5.500-4.100 6.100h2.700l-.7 4.900 4.500-6.600h-2.800l.4-4.400z"/>',
    temp: '<path d="M10 4a2 2 0 1 1 4 0v9.300a4.500 4.500 0 1 1-4 0V4zm2 10.500a2.500 2.500 0 1 0 0 5 2.500 2.500 0 0 0 0-5zM11 8h2v7h-2z"/>',
    link: '<path d="M12 18.500a1.800 1.800 0 1 0 0 3.600 1.800 1.800 0 0 0 0-3.600zM5.600 14.300l1.700 1.700a6.700 6.700 0 0 1 9.400 0l1.700-1.700a9.100 9.100 0 0 0-12.800 0zM2 10.700l1.700 1.700a11.800 11.800 0 0 1 16.600 0l1.700-1.700a14.200 14.200 0 0 0-20 0z" transform="translate(0 -3)"/>',
  };
  const wSvg = (k) => `<svg viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">${WIZ_IC[k]}</svg>`;
  const wStep = { conn: 1, gas: 2, bat: 3, temp: 4 };
  const wSteps = () => (canTemp() ? 4 : 3);
  const wHead = (v, skip) => `<header class="wz-top pad-x">
      <button class="icon-btn" data-a="back" aria-label="Zurück">${wSvg('back')}</button>
      <div class="wz-prog" role="img" aria-label="Schritt ${wStep[v]} von ${wSteps()}">${[1, 2, 3, 4].slice(0, wSteps()).map((i) => `<i class="${i <= wStep[v] ? 'on' : ''}"></i>`).join('')}</div>
      ${skip ? '<button class="linkbtn" data-a="skip">Später</button>' : '<span></span>'}
    </header>`;
  const wTitle = (icon, h, p) => `<div class="wz-title">${icon ? `<span class="wz-ico">${wSvg(icon)}</span>` : ''}<h2 tabindex="-1">${h}</h2><p>${p}</p></div>`;
  const wBtn = (a, t, prim, dis) => `<button class="btn${prim ? ' primary' : ''}" data-a="${a}"${dis ? ' disabled' : ''}>${t}</button>`;
  const wFoot = (...b) => `<footer class="wz-foot pad-x btns">${wiz.err ? `<p class="err-msg" role="alert">${wiz.err}</p>` : ''}${b.join('')}</footer>`;
  const wPage = (h, body, f) => `${h}<main class="wz pad-x">${body}</main>${f}`;
  const wCheck = (st, t, d, go) => `<li class="${st}"><span class="st">${st === 'run' ? '<i class="spin"></i>' : wSvg(st)}</span><div><b>${t}</b><small>${d}</small></div>${go ? `<button class="linkbtn" data-a="goto" data-id="${go}">Einrichten</button>` : ''}</li>`;
  const wHelp = (li, h = 'Das hilft meistens') => `<div class="card"><p class="label">${h}</p><ol class="helpl">${li.map((x) => `<li><span>${x}</span></li>`).join('')}</ol></div>`;
  const wRadar = (k) => `<div class="radar" role="status"><span></span><span></span><span></span>${wSvg(k)}</div>`;
  const wSide = (i) => (i ? 'Rechts' : 'Links');
  const wName = (i) => esc(wiz.names[i].trim() || wSide(i));
  const wSeg = (a, label, items, on) => `<div class="seg two" role="group" aria-label="${label}">${items.map(([v, t]) => `<button data-a="${a}" data-id="${v}" aria-pressed="${v === on}">${t}</button>`).join('')}</div>`;
  const wShape = (p, neck, rx) => {
    const h = (64 * Math.max(0, Math.min(100, p || 0))) / 100;
    return `<svg viewBox="0 0 60 90" aria-hidden="true">${neck}<rect x="10" y="12" width="40" height="74" rx="${rx}" fill="none" style="stroke:var(--faint)" stroke-width="3"/><rect x="15" y="${(82 - h).toFixed(1)}" width="30" height="${h.toFixed(1)}" rx="4" style="fill:${fillCol(p)}"/></svg>`;
  };
  const wPack = (p) => wShape(p, '<rect x="22" y="4" width="16" height="8" rx="2" style="fill:var(--faint)"/>', 7);
  const wBottle = (p) => wShape(p, '<path d="M21 11V4h18v7" fill="none" style="stroke:var(--faint)" stroke-width="3"/>', 14);
  const wSrc = () => ({ bat: 'moll', temp: 'switchbot' })[wiz.view] || 'levelcontrol';
  const wList = () => (box.scan && wiz.since && box.scan.at >= wiz.since && box.scan.src === wSrc() ? box.scan.list : []);
  // what is offered for choice: weak signals only if there is nothing better
  const wOffer = () => {
    const l = wList();
    const good = l.filter((c) => c.rssi >= WEAK_RSSI || c.slot);
    // temperature sensors already in the box go to the end, the new ones are what the search is for
    return (good.length ? good : l).slice().sort((a, b) => (a.paired ? 1 : 0) - (b.paired ? 1 : 0));
  };
  const wPicks = (list, unnamed) => `<div class="picks">${list.map((c, i) => {
    const on = wiz.pick.includes(c.mac);
    const head = c.paired && (i === 0 || !list[i - 1].paired) ? '<p class="label picks-h">Schon hinzugefügt</p>' : '';
    // already in the box: a line to recognise it, no checkbox (removing is on the next page)
    if (c.paired) {
      const known = tempList().find((x) => x.mac === c.mac) || {};
      return `${head}<div class="pick known"><span class="tx"><b>${esc(known.n || c.name || unnamed)}</b><small>${num(c.t) != null ? `jetzt ${de1(num(c.t)).replace('-', '−')}${NB}°C · ` : ''}Signal ${sigText(c.rssi)}</small></span></div>`;
    }
    const n = sigBars(c.rssi);
    return `${head}<button class="pick" role="checkbox" aria-checked="${on}" data-a="pick" data-id="${esc(c.mac)}"><span class="box">${on ? wSvg('ok') : ''}</span><span class="tx"><b>${esc(c.name || unnamed)}</b><small>${num(c.t) != null ? `jetzt ${de1(num(c.t)).replace('-', '−')}${NB}°C · ` : ''}Signal ${sigText(c.rssi)}${c.name ? '' : ' · ' + esc(c.mac.slice(-5))}${c.sync ? ' · Taste gedrückt' : ''}</small></span><span class="bars" aria-hidden="true">${[5, 8, 11, 14].map((h, k) => `<i class="${k < n ? 'on' : ''}" style="height:${h}px"></i>`).join('')}</span></button>`;
  }).join('')}</div>`;
  const wPickBtn = (one) => {
    const n = wiz.pick.length;
    return wBtn('take', wiz.busy ? 'Wird gespeichert …' : n === 2 ? 'Beide übernehmen' : n === 1 ? one + ' übernehmen' : 'Bitte auswählen', 1, !n || wiz.busy);
  };
  const apName = () => 'COZYCAB-' + (mode === 'demo' ? 'cc-0000' : (cfg && cfg.id) || '…');

  // The app cannot reach a box without WiFi. It explains the way over the hotspot of the box and waits for it.
  function wifiPage() {
    const long = box.conn === 'up' && Date.now() - wiz.wifiAt > 180000;
    const wait = mode === 'live' && box.conn !== 'up' ? 'Dein Handy hat gerade kein Internet' : 'Warten auf die Box, dann geht es weiter';
    return wPage(wHead('conn'), wTitle('link', 'Bring deine Box ins WLAN', 'Das machst du einmal in den WLAN-Einstellungen deines Handys.') +
      (long ? '<div class="banner warn" role="status"><span aria-hidden="true">⚠</span><span><b>Die Box hat sich noch nicht gemeldet.</b> Siehst du ihr WLAN wieder in der Liste? Dann war meist das Passwort falsch. Mach die Schritte 2 bis 4 noch einmal.</span></div>' : '') +
      `<ol class="helpl card steps">
        <li><span>Steck die Box ein und warte etwa <b>eine Minute</b>.</span></li>
        <li><span>Öffne am Handy <b>Einstellungen → WLAN</b> und wähle<span class="ssid">${esc(apName())}</span></span></li>
        <li><span>Eine Seite öffnet sich. Wähle dein <b>Camper-WLAN</b>, gib das Passwort ein und tippe auf <b>Save</b>.</span></li>
        <li><span>Geh mit dem Handy wieder in dein normales WLAN oder ins Mobilfunknetz und <b>komm hierher zurück</b>.</span></li>
      </ol>
      <details class="card more"${wiz.help || long ? ' open' : ''}><summary>Es klappt nicht?</summary><ul>
        <li><b>Keine Seite geht auf:</b> Öffne den Browser und gib <b>192.168.4.1</b> ein.</li>
        <li><b>Handy meldet „Kein Internet“:</b> Das ist richtig so. Bleib mit dem WLAN der Box verbunden.</li>
        <li><b>Dein Camper-WLAN fehlt in der Liste:</b> Die Box braucht 2,4 GHz. Schalte das im Router ein.</li>
      </ul></details>`, `<footer class="wz-foot pad-x btns"><p class="wait" role="status"><i class="spin"></i>${wait}</p>${wBtn('later', 'Später einrichten')}</footer>`);
  }

  const WV = {
    welcome: () => wPage('', `<div class="wz-hello">
        <svg viewBox="0 0 512 512" width="72" height="72" aria-hidden="true"><use href="#appicon"/></svg>
        <h2 tabindex="-1">Hallo, ${esc(displayName())}!</h2>
        <p>Dein Handy kennt jetzt deine Box. Noch ${canTemp() ? 'vier' : 'drei'} kurze Schritte, dann ist alles startklar.</p>
      </div>
      <ul class="plan">
        <li><span class="wz-ico">${wSvg('link')}</span><span><b>Verbindung</b>WLAN, Box und Heizung prüfen</span></li>
        <li><span class="wz-ico">${wSvg('gas')}</span><span><b>Gas</b>Sensoren an den Flaschen finden</span></li>
        <li><span class="wz-ico">${wSvg('bat')}</span><span><b>Batterie</b>nur mit MOLL-Lithium-Batterie</span></li>
        ${canTemp() ? `<li><span class="wz-ico">${wSvg('temp')}</span><span><b>Temperatur</b>nur mit SwitchBot-Sensoren</span></li>` : ''}
      </ul>`, wFoot(wBtn('start', 'Los geht’s', 1), wBtn('later', 'Später einrichten'))),

    conn: () => {
      const run = wiz.sub === 'run';
      const on = boxOnline();
      if (!run && !on && wiz.wifi) return wifiPage();
      const heat = cpOk();
      const r = num(box.state && box.state.rssi);
      const sigWord = r == null ? '' : r >= -67 ? 'WLAN-Signal gut' : r >= -78 ? 'WLAN-Signal mittel' : 'WLAN-Signal schwach';
      const noNet = mode === 'live' && box.conn !== 'up';
      const room = num(truma().room);
      const list = `<ul class="checks card">
        ${run ? wCheck('run', 'Box', 'wird geprüft …') : on ? wCheck('ok', 'Box ist online', sigWord || 'verbunden') : wCheck('bad', 'Box nicht erreichbar', noNet ? 'Dein Handy hat gerade keine Verbindung zum Server.' : lastSeen() ? `Zuletzt gesehen ${when(lastSeen())} Uhr.` : 'Sie hat sich noch nie gemeldet.')}
        ${run ? wCheck('run', 'Heizung', 'wird geprüft …') : !on ? wCheck('skip', 'Heizung', 'Prüfen wir, sobald die Box online ist.') : heat ? wCheck('ok', 'Heizung ist verbunden', room == null ? 'antwortet' : `Innen aktuell ${de1(room)}${NB}°C`) : wCheck('bad', 'Heizung nicht gefunden', 'Die Box erreicht das Truma-Bedienteil nicht.')}
      </ul>`;
      const h = run ? '' : !on ? wHelp(['Steckt das USB-Kabel der Box, und ist Strom da?', 'Ist der Router im Camper an, und hat er Internet?', 'Neuer Router oder neues Passwort? Dann muss die Box neu ins WLAN.']) + wBtn('wifi', 'Box neu ins WLAN bringen')
        : heat ? '' : wHelp(['Sitzt das RJ12-Kabel fest in der Box und im Y-Adapter?', 'Ist das Truma-Bedienteil eingeschaltet?', 'Am Bedienteil <b>RESET</b>, dann <b>PR SET</b> bestätigen. Die Heizung startet neu, ihre Einstellungen werden zurückgesetzt.']);
      return wPage(wHead('conn'), wTitle('link', run ? 'Einen Moment …' : on && heat ? 'Alles verbunden' : 'Da fehlt noch etwas', run ? 'Wir prüfen, ob Box und Heizung antworten.' : !on ? 'Ohne Verbindung können wir nicht weitermachen.' : heat ? 'Box und Heizung antworten.' : 'Gas und Batterie kannst du trotzdem schon einrichten.') + list + h,
        run ? '' : !on ? wFoot(wBtn('recheck', 'Erneut prüfen', 1), wBtn('later', 'Später einrichten')) : heat ? wFoot(wBtn('next', 'Weiter', 1)) : wFoot(wBtn('recheck', 'Erneut prüfen', 1), wBtn('next', 'Trotzdem weiter')));
    },

    gas: () => {
      const paired = pairedMacs().some(Boolean);
      if (!canPair()) return wPage(wHead('gas'), wTitle('gas', 'Gas', 'Diese Box braucht erst ein Update, bevor du hier Gassensoren einrichten kannst. Sie holt es sich von selbst, sobald sie online ist.'), wFoot(wBtn('next', 'Weiter', 1)));
      if (wiz.sub === 'ask') return wPage(wHead('gas', 1), wTitle('gas', 'Gasflaschen einrichten', `Die Box sucht jetzt die Sensoren unter deinen Flaschen: Truma LevelControl${canMopeka() ? ' oder Mopeka Pro Check' : ''}.`) +
        wHelp(['Die Sensoren sitzen unter den Flaschen.', 'Die Truma-App ist geschlossen.'], 'Vorher kurz prüfen'), wFoot(wBtn('search', 'Sensoren suchen', 1, wiz.busy), paired ? wBtn('keep', 'Alles lassen, wie es ist') : wBtn('none', 'Ich habe keine Gassensoren', 0, wiz.busy)));
      if (wiz.sub === 'run') return wPage(wHead('gas', 1), wRadar('gas') + wTitle('', 'Suche läuft …', 'Das dauert meist unter einer Minute. Lass die App so lange offen.'), wFoot(wBtn('stop', 'Abbrechen')));
      const L = wOffer();
      if (wiz.sub === 'found' && !L.length) return wPage(wHead('gas', 1), wTitle('gas', 'Keine Sensoren gefunden', 'Das lässt sich fast immer schnell lösen.') +
        wHelp(['Ist die Truma-App auf allen Handys geschlossen?', 'Sind die Batterien in den Sensoren noch gut?', 'Liegt die Box weit weg vom Gaskasten oder hinter Metall? Dann leg sie näher heran.']), wFoot(wBtn('search', 'Erneut suchen', 1), wBtn('skip', 'Später einrichten')));
      if (wiz.sub === 'found') {
        const many = L.length > 2;
        return wPage(wHead('gas', 1), wTitle('gas', many ? 'Welche Sensoren sind deine?' : L.length === 1 ? 'Ein Sensor gefunden' : 'Zwei Sensoren gefunden', many ? 'In der Nähe stehen wohl noch andere Camper. Wähle deine Sensoren aus, höchstens zwei.' : L.length === 1 ? 'Ist das deiner? Dann übernimm ihn.' : 'Sind das deine? Dann übernimm sie.') +
          wPicks(L, 'Sensor ohne Namen') + (many ? '<p class="hint">Unsicher? Deine Sensoren haben meist das stärkste Signal. LevelControl zeigt den Namen aus der Truma-App.' + (canMopeka() ? ' Mopeka: Drück beim Suchen die Taste am Sensor, dann steht hier „Taste gedrückt“.' : '') + '</p>' : L.length === 1 ? '<p class="hint">Du hast zwei Flaschen mit Sensor? Dann such noch einmal.</p>' : ''),
          wFoot(wPickBtn('Sensor'), wBtn('search', 'Erneut suchen', 0, wiz.busy)));
      }
      // paired: names, side, bottle in use and size. The levels arrive one after the other.
      const macs = pairedMacs();
      const s = box.state || {};
      const idx = [0, 1].filter((i) => macs[i]);
      const two = idx.length === 2;
      const slot = (i) => {
        const g = (i ? s.gas_b : s.gas_a) || {};
        const p = macs[i] ? wiz.levels[macs[i]] : null;
        const wrong = macs[i] && g.chk === 0;
        const n = wiz.devs[macs[i]];
        const txt = !macs[i] ? 'kein Sensor' : wrong ? wrongSensor() : p == null && noEcho(g) ? 'kein klares Signal, sitzt er richtig?' : p == null ? (wiz.slow ? 'antwortet noch nicht' : 'wird gelesen …') : n ? `Sensor: ${esc(n)}` : 'Füllstand';
        return `<div class="bottle${macs[i] ? '' : ' empty'}">${wBottle(p)}<div><div class="pct">${p == null ? (macs[i] ? '…' : '–') : Math.round(p)}<small>${NB}%</small></div>${macs[i] ? '' : `<div class="bname">${wSide(i)}</div>`}<div class="kg">${txt}</div></div>${macs[i] ? `<div class="field nfield"><label for="wz-n${i}">Name ${i ? 'rechts' : 'links'}</label><input id="wz-n${i}" data-n="${i}" maxlength="14" placeholder="${wSide(i)}" value="${esc(wiz.names[i])}" autocomplete="off" enterkeyhint="done"></div>` : ''}</div>`;
      };
      return wPage(wHead('gas'), wTitle('', two ? 'Deine Flaschen' : 'Deine Flasche', two ? 'Stimmt die Seite? Gib ihnen gern Namen.' : 'Stimmt die Seite? Gib ihr gern einen Namen.') +
        `<div class="bottles">${slot(0)}${slot(1)}</div>
        <button class="btn" data-a="swap"${wiz.busy ? ' disabled' : ''}>${two ? 'Links und rechts tauschen' : 'Auf die andere Seite'}</button>` +
        (two ? `<div class="card"><p class="row-q">Welche ist gerade in Benutzung?</p>${wSeg('act', 'Flasche in Benutzung', idx.map((i) => [i, wName(i)]), wiz.act)}</div>` : '') +
        `<div class="card"><p class="row-q">Wie groß ${two ? 'sind deine Flaschen' : 'ist deine Flasche'}?</p>${wSeg('kg', 'Flaschengröße', [5, 11].map((k) => [k, k + NB + 'kg']), wiz.kg)}${[s.gas_a, s.gas_b].some((g) => g && g.k === 'mopeka') ? '<p class="hint" style="margin-top:10px">Wichtig bei Mopeka: Der Sensor misst die Höhe des Gases. Nur mit der richtigen Größe stimmen die Prozent.</p>' : ''}</div>
        <button class="linkbtn mid" data-a="again">Andere Sensoren suchen</button>`,
        wFoot(wBtn('savegas', wiz.busy ? 'Wird gespeichert …' : 'Passt, weiter', 1, wiz.busy)));
    },

    bat: () => {
      const macs = batMacs().filter(Boolean);
      if (!canBat()) return wPage(wHead('bat'), wTitle('bat', 'Batterie', hasBat() ? 'Deine Batterie ist schon eingerichtet.' : 'Diese Box braucht erst ein Update, bevor du hier eine Batterie einrichten kannst. Sie holt es sich von selbst, sobald sie online ist.'), wFoot(wBtn('next', 'Weiter', 1)));
      if (wiz.sub === 'ask') return wPage(wHead('bat', 1), wTitle('bat', macs.length ? 'Batterie neu suchen?' : 'Hast du eine MOLL-Lithium-Batterie?', 'Die App zeigt dir dann Ladestand, Verbrauch und wie lange der Strom noch reicht.') +
        '<div class="card"><p class="muted" style="margin:0">Andere Marken kann die Box im Moment noch nicht auslesen. Heizung und Gas funktionieren trotzdem.</p></div>',
        wFoot(wBtn('search', macs.length ? 'MOLL-Batterie suchen' : 'Ja, MOLL-Batterie suchen', 1, wiz.busy), ...(macs.length ? [wBtn('keep', 'Alles lassen, wie es ist'), wBtn('none', 'Batterie entfernen', 0, wiz.busy)] : [wBtn('none', 'Nein, keine oder andere', 0, wiz.busy)])));
      if (wiz.sub === 'run') return wPage(wHead('bat', 1), wRadar('bat') + wTitle('', 'Suche läuft …', 'Bitte schließ die MOLL-App auf allen Handys. Die Batterie spricht immer nur mit einem Gerät.'), wFoot(wBtn('stop', 'Abbrechen')));
      const close = ['MOLL-App auf <b>allen</b> Handys ganz schließen oder dort kurz Bluetooth ausschalten.', 'Ist die Batterie eingeschaltet?', 'Liegt die Box weit weg oder hinter Metall? Dann leg sie näher heran.'];
      const L = wOffer();
      if (wiz.sub === 'found' && !L.length) return wPage(wHead('bat', 1), wTitle('bat', 'Keine Batterie gefunden', 'Meist ist noch die MOLL-App verbunden.') + wHelp(close), wFoot(wBtn('search', 'Erneut suchen', 1), wBtn('skip', 'Später einrichten')));
      if (wiz.sub === 'found') return wPage(wHead('bat', 1), wTitle('bat', L.length > 2 ? 'Welche Batterien sind deine?' : L.length === 1 ? 'Eine Batterie gefunden' : 'Zwei Batterien gefunden', L.length > 2 ? 'Wähle deine Batterien aus, höchstens zwei.' : L.length === 1 ? 'Ist das deine? Dann übernimm sie.' : 'Sind das deine? Dann übernimm sie.') + wPicks(L, 'Batterie ohne Namen') +
        '<p class="hint">Die Namen kennst du aus der MOLL-App. Die Box liest nur Werte. Sie schaltet oder verstellt nichts an deiner Batterie.</p>', wFoot(wPickBtn('Batterie'), wBtn('search', 'Erneut suchen', 0, wiz.busy)));
      const packs = batPacks();
      const got = macs.length > 0 && macs.every((_, i) => packs[i]);
      const fail = !got && wiz.slow;
      return wPage(wHead('bat'), wTitle('bat', got ? (macs.length > 1 ? 'Deine Batterien sind dabei' : 'Deine Batterie ist dabei') : fail ? 'Noch keine Antwort' : 'Ladestand wird gelesen …', got ? 'Vergleiche den Wert gern mit der MOLL-App.' : fail ? 'Die Box versucht es alle zwei Minuten weiter.' : 'Das dauert meist unter einer Minute.') +
        `<div class="bottles${macs.length === 1 ? ' one' : ''}">${macs.map((_, i) => {
          const p = packs[i];
          return `<div class="bottle">${wPack(p ? p.soc : null)}<div><div class="pct">${p ? Math.round(p.soc) : '…'}<small>${NB}%</small></div><div class="bname">${macs.length > 1 ? `Batterie ${i + 1}` : 'Batterie'}</div><div class="kg">${p ? `${deN(p.v, 2)}${NB}V` : fail ? 'antwortet nicht' : 'wird gelesen …'}</div></div></div>`;
        }).join('')}</div>` + (fail ? wHelp([...close, 'Ist es wirklich eine MOLL-Batterie? Andere Marken melden sich manchmal ähnlich, lassen sich aber nicht auslesen.']) : got && macs.length > 1 ? '<p class="hint">Die App zeigt beide zusammen als eine Bordbatterie an.</p>' : '') +
        '<button class="linkbtn mid" data-a="again">Andere Batterie suchen</button>', wFoot(wBtn('next', got ? 'Passt, weiter' : 'Weiter, ohne zu warten', got || fail)));
    },

    temp: () => {
      const L = tempList();
      if (wiz.sub === 'ask') return wPage(wHead('temp', 1), wTitle('temp', L.length ? 'Weitere Sensoren suchen?' : 'Hast du Temperatursensoren?', 'Die Box liest bis zu fünf SwitchBot-Sensoren (Innen/Außen) und warnt dich vor Frost, zum Beispiel am Wassertank.') +
        '<div class="card"><p class="label">Neue Sensoren</p><p class="muted" style="margin:0">Schalte sie <b>nacheinander</b> ein: Batterielasche ziehen, kurz warten, dann der nächste. So weißt du bei jedem, welcher es ist, und gibst ihm gleich seinen Namen.</p></div>',
        wFoot(wBtn('live', 'Sensoren nacheinander einschalten', 1, wiz.busy), wBtn('search', 'Sie sind schon eingeschaltet', 0, wiz.busy), L.length ? wBtn('keep', 'Alles lassen, wie es ist') : wBtn('skip', 'Ich habe keine')));
      if (wiz.sub === 'live') {
        const room = 5 - L.length;
        const got = wiz.order.filter((m) => !L.some((x) => x.mac === m));
        const over = box.scan && box.scan.done && box.scan.at >= wiz.since;
        const head = !got.length ? (over ? 'Kein neuer Sensor aufgetaucht' : 'Zieh jetzt die Lasche am ersten Sensor') : got.length >= room ? 'Das sind alle, die noch passen' : over ? 'Suche beendet' : 'Gefunden! Jetzt der nächste';
        const cards = got.map((m, k) => {
          const c = wList().find((x) => x.mac === m) || {};
          const on = wiz.pick.includes(m);
          return `<div class="card tsens${on ? '' : ' off'}"><p class="tnow">${k + 1}. Sensor · ${num(c.t) != null ? `jetzt ${de1(num(c.t)).replace('-', '−')}${NB}°C · ` : ''}${wiz.early.includes(m) ? 'war schon an' : 'gerade eingeschaltet'}</p>
            <div class="field"><label for="wz-nl${k}">Name</label><input id="wz-nl${k}" data-n="l${m}" maxlength="15" placeholder="zum Beispiel Außen" value="${esc(wiz.names['l' + m] || '')}" autocomplete="off" enterkeyhint="done"></div>
            <div class="trow2"><button class="sw" type="button" role="switch" aria-checked="${on}" aria-labelledby="wz-lt${k}" data-a="pick" data-id="${esc(m)}"><span class="switch" aria-hidden="true"></span></button><span id="wz-lt${k}">Übernehmen</span></div></div>`;
        }).join('');
        return wPage(wHead('temp', 1), (got.length ? '' : wRadar('temp')) + wTitle('', head, got.length < room && !over ? 'Lass die App offen. Jeder neue Sensor erscheint hier nach ein paar Sekunden, als nächster in der Liste.' : over && got.length < room ? 'Weitere Sensoren? Dann such einfach noch einmal.' : '') + cards +
          (over && got.length < room ? wBtn('live', 'Weiter suchen', 0, wiz.busy) : ''),
          wFoot(wBtn('livetake', wiz.busy ? 'Wird gespeichert …' : wiz.pick.length ? 'Fertig, übernehmen' : 'Abbrechen', !!wiz.pick.length, wiz.busy)));
      }
      if (wiz.sub === 'run') return wPage(wHead('temp', 1), wRadar('temp') + wTitle('', 'Suche läuft …', 'Das dauert etwa eine halbe Minute. Lass die App so lange offen.'), wFoot(wBtn('stop', 'Abbrechen')));
      const F = wOffer();
      if (wiz.sub === 'found' && !F.length) return wPage(wHead('temp', 1), wTitle('temp', 'Keine Sensoren gefunden', 'Das lässt sich fast immer schnell lösen.') +
        wHelp(['Ist die Batterielasche gezogen, und blinkt die LED, wenn du kurz auf den Knopf drückst?', 'Liegt der Sensor näher als 10 m an der Box, und nicht hinter Metall?', 'Andere Modelle als SwitchBot Innen/Außen kann die Box noch nicht lesen.']), wFoot(wBtn('search', 'Erneut suchen', 1), wBtn('skip', 'Später einrichten')));
      if (wiz.sub === 'found') {
        const room = wTempRoom();
        const others = tempList().length;
        const fresh = F.filter((c) => !c.paired).length;
        const say = !room ? 'Es sind schon fünf Sensoren hinzugefügt. Entferne zuerst einen.' : others ? `${others === 1 ? 'Ein Sensor ist' : others + ' Sensoren sind'} schon hinzugefügt. Du kannst noch ${room === 1 ? 'einen' : room} dazunehmen.` : 'Wähle deine aus, höchstens fünf.';
        return wPage(wHead('temp', 1), wTitle('temp', !fresh ? 'Keine neuen Sensoren gefunden' : fresh === 1 ? (others ? 'Ein neuer Sensor gefunden' : 'Ein Sensor gefunden') : `${fresh} ${others ? 'neue ' : ''}Sensoren gefunden`, say) + wPicks(F, 'SwitchBot') +
          '<p class="hint">Unsicher, welcher welcher ist? Nimm einen Sensor kurz in die Hand und such noch einmal: Seine Temperatur steigt.</p>',
          wFoot(wBtn('take', wiz.busy ? 'Wird gespeichert …' : wiz.pick.length ? `${wiz.pick.length === 1 ? 'Sensor' : wiz.pick.length + ' Sensoren'} übernehmen` : 'Bitte auswählen', 1, !wiz.pick.length || wiz.busy), wBtn('search', 'Erneut suchen', 0, wiz.busy)));
      }
      if (!L.length) return wPage(wHead('temp'), wTitle('temp', 'Keine Sensoren hinzugefügt', 'Du kannst sie jederzeit über den Reiter Temperatur nachholen.'), wFoot(wBtn('search', 'Sensoren suchen', 1, wiz.busy), wBtn('next', 'Weiter')));
      const rows = L.map((x, i) => {
        const t = num(x.t);
        const w = wiz.tw[x.mac] != null ? wiz.tw[x.mac] : !!x.w;
        const sub = t == null ? (Date.now() - wiz.at > 60000 ? 'meldet sich noch nicht' : 'wird gelesen …') : `jetzt ${de1(t).replace('-', '−')}${NB}°C${num(x.rh) != null ? ` · ${Math.round(x.rh)}${NB}% Feuchte` : ''}`;
        return `<div class="card tsens"><p class="tnow">${sub}</p><div class="field"><label for="wz-nt${i}">Name</label><input id="wz-nt${i}" data-n="t${i}" maxlength="15" placeholder="Sensor ${i + 1}" value="${esc(wiz.names['t' + i] != null ? wiz.names['t' + i] : x.n)}" autocomplete="off" enterkeyhint="done"></div>
          <div class="trow2"><button class="sw" type="button" role="switch" aria-checked="${w}" aria-labelledby="wz-fw${i}" data-a="tw" data-id="${esc(x.mac)}"><span class="switch" aria-hidden="true"></span></button><span id="wz-fw${i}">Vor Frost warnen</span><button class="linkbtn" data-a="trm" data-id="${esc(x.mac)}"${wiz.busy ? ' disabled' : ''}>Entfernen</button></div></div>`;
      }).join('');
      return wPage(wHead('temp'), wTitle('', L.length === 1 ? 'Dein Sensor' : 'Deine Sensoren', 'Gib ihnen Namen nach dem Platz. Frostwarnung lohnt sich draußen und am Wassertank.') + rows +
        (L.length < 5 ? '<button class="linkbtn mid" data-a="again">Weitere Sensoren suchen</button>' : ''),
        wFoot(wBtn('savetemp', wiz.busy ? 'Wird gespeichert …' : 'Passt, weiter', 1, wiz.busy)));
    },

    done: () => {
      const on = boxOnline();
      const heat = on && cpOk();
      const nm = gasNames().map(esc);
      const gm = pairedMacs();
      const bats = batMacs().filter(Boolean).length || batPacks().length;
      const noGas = boxNo() & NO_GAS;
      const noBat = boxNo() & NO_BAT;
      const kg = bottleKg() + NB + 'kg';
      const all = heat && (gm.some(Boolean) || noGas || !canPair()) && (bats || noBat || !canBat());
      return wPage('', `<div class="wz-hello"><span class="big${all ? '' : ' part'}">${wSvg(all ? 'ok' : 'bad')}</span><h2 tabindex="-1">${all ? 'Alles startklar!' : 'Fast fertig'}</h2><p>${all ? 'Ab jetzt hast du deinen Camper im Blick, egal wo du bist.' : 'Du kannst die App schon benutzen. Den Rest holst du jederzeit in den Einstellungen nach.'}</p></div>
        <ul class="checks card">
          ${heat ? wCheck('ok', 'Heizung', 'verbunden') : wCheck('bad', 'Heizung', on ? 'nicht gefunden' : 'Box nicht erreichbar', 'conn')}
          ${gm.every(Boolean) ? wCheck('ok', 'Gas', `${nm[0]} und ${nm[1]}, je ${kg}<br>In Benutzung: ${nm[activeGas() || 0]}`) : gm.some(Boolean) ? wCheck('ok', 'Gas', `${nm[gm[0] ? 0 : 1]}, ${kg}`) : noGas ? wCheck('skip', 'Gas', 'keine Gassensoren') : wCheck('skip', 'Gas', 'noch nicht eingerichtet', canPair() && 'gas')}
          ${bats ? wCheck('ok', 'Batterie', bats > 1 ? 'zwei MOLL-Batterien' : 'eine MOLL-Batterie') : noBat ? wCheck('skip', 'Batterie', 'keine MOLL-Batterie') : wCheck('skip', 'Batterie', canBat() ? 'noch nicht eingerichtet' : 'möglich nach dem nächsten Update der Box', canBat() && 'bat')}
          ${!canTemp() ? '' : tempList().length ? wCheck('ok', 'Temperatur', tempList().map((x) => esc(x.n || 'Sensor')).join(', ')) : wCheck('skip', 'Temperatur', 'keine Sensoren', 'temp')}
        </ul>
        <p class="hint">Zweites Handy? Dort nur den QR-Code aus dem Heft scannen. Die Einrichtung steckt schon in der Box.</p>`, wFoot(wBtn('later', 'Zur App', 1)));
    },
  };

  // ---------- assistant: flow ----------
  const wOrder = () => ['welcome', 'conn', 'gas', 'bat', ...(canTemp() ? ['temp'] : []), 'done'];
  const wNext = (d) => wGo(wOrder()[Math.max(0, wOrder().indexOf(wiz.view) + d)] || 'done');
  function wGo(v) {
    Object.assign(wiz, { view: v, sub: '', err: '', busy: false, slow: false, pick: [], at: Date.now() });
    if (v === 'conn') wiz.sub = 'run';
    if (v === 'gas') pairedMacs().some(Boolean) ? wGasPage() : (wiz.sub = 'ask');
    if (v === 'bat') wiz.sub = batMacs().some(Boolean) ? 'set' : 'ask';
    if (v === 'temp') wTempPage(tempList().length ? 'set' : 'ask');
  }
  // names and frost flags are edited here and sent together with "Passt, weiter"
  function wTempPage(sub) {
    Object.assign(wiz, { sub, at: Date.now(), tw: {} });
    Object.keys(wiz.names).filter((k) => k[0] === 't').forEach((k) => delete wiz.names[k]);
  }
  // how many of the found sensors can be chosen: paired ones that were not found keep their place
  // sensors already in the box keep their place: only new ones are chosen in a search
  const wTempRoom = () => Math.max(0, 5 - tempList().length);
  // the whole list as the box wants it, with what is typed in the assistant
  function wTempList(drop) {
    return tempList().filter((x) => x.mac !== drop).map((x) => {
      const i = tempList().indexOf(x);
      const n = wiz.names['t' + i];
      return { mac: x.mac, n: (n != null ? n : x.n || '').trim().slice(0, 15), w: (wiz.tw[x.mac] != null ? wiz.tw[x.mac] : !!x.w) ? 1 : 0 };
    });
  }
  // the page with names, side and size starts with what the box knows
  function wGasPage() {
    const c = boxCfg();
    Object.assign(wiz, { sub: 'set', at: Date.now(), slow: false, names: [c.ga || '', c.gb || ''], act: activeGas() || 0, kg: bottleKg() });
    wLevels();
  }
  // keep the level by sensor: after swapping the sides the box reads both again, which takes minutes
  function wLevels() {
    const s = box.state || {};
    [s.gas_a, s.gas_b].forEach((g) => g && g.mac && num(g.level) != null && (wiz.levels[g.mac] = g.level));
  }
  // One command at a time; done() runs when the box has confirmed it
  function wSend(obj, done) {
    const seq = Math.max(Date.now(), wiz.seq + 1);
    wiz.err = '';
    if (!link || !boxOnline() || !link.sendCmd(Object.assign({ seq, src: 'app' }, obj))) {
      wiz.err = 'Die Box ist gerade nicht erreichbar, nichts gespeichert.';
      return false;
    }
    Object.assign(wiz, { seq, busy: true, done });
    clearTimeout(wiz.timer);
    wiz.timer = setTimeout(() => {
      if (!wiz || wiz.seq !== seq || !wiz.busy) return;
      Object.assign(wiz, { busy: false, done: null, err: 'Die Box hat das nicht bestätigt. Bitte versuch es noch einmal.' });
      if (wiz.sub === 'run') wiz.sub = 'ask';
      wDraw();
    }, 25000);
    return true;
  }
  const wStop = () => link && boxOnline() && link.sendCmd({ seq: Date.now(), pair: { stop: 1 }, src: 'app' });
  function wSearch() {
    const bat = wiz.view === 'bat';
    Object.assign(wiz, { pick: [], since: Date.now() });
    box.scan = null;
    const what = bat ? { scan: 120, what: 'bat' } : wiz.view === 'temp' ? { scan: 60, what: 'temp' } : { scan: 120 };
    if (wSend({ pair: what }, () => (wiz.searchAt = Date.now()))) Object.assign(wiz, { sub: 'run', searchAt: Date.now() });
  }
  // The search runs longer than needed: stop as soon as the expected two are there, or one and no second one shows up
  // one after the other: every sensor that shows up is the one that was just switched on
  function wLive() {
    const keep = wiz.order || [];
    Object.assign(wiz, { order: keep, early: wiz.early || [], pick: wiz.pick || [], since: Date.now() });
    box.scan = null;
    if (wSend({ pair: { scan: 300, what: 'temp' } }, () => (wiz.searchAt = Date.now()))) Object.assign(wiz, { sub: 'live', searchAt: Date.now(), liveAt: Date.now() });
  }
  function wLiveTick() {
    if (wiz.sub !== 'live') return;
    const room = 5 - tempList().length;
    // -85 dBm: a sensor in the hand next to the camper is much stronger, sensors of the neighbours stay out
    wList().filter((c) => c.rssi >= -85 && !c.paired).forEach((c) => {
      if (wiz.order.includes(c.mac) || wiz.order.length >= room) return;
      wiz.order.push(c.mac);
      wiz.pick.push(c.mac);
      wiz.toEnd = true; // show the new one
      // the first list of a search: these were on already
      if (Date.now() - wiz.liveAt < 8000) wiz.early.push(c.mac);
    });
    if (wiz.order.length >= room && box.scan && !box.scan.done) wStop();
  }
  function wSearchTick() {
    wLiveTick();
    if (wiz.sub !== 'run' || wiz.view === 'conn' || wiz.busy) return;
    const bat = wiz.view === 'bat';
    const t = (Date.now() - wiz.searchAt) / 1000;
    // SwitchBot sends every 2 s: after 25 s everything nearby is in the list
    if (wiz.view === 'temp') {
      const over = box.scan && box.scan.done && box.scan.at >= wiz.since;
      if (!over && t < 25) return;
      if (!over) wStop();
      const F = wOffer();
      wiz.pick = F.filter((c) => !c.paired && c.rssi >= -75).slice(0, wTempRoom()).map((c) => c.mac);
      wiz.sub = 'found';
      return;
    }
    const n = wList().filter((c) => c.rssi >= WEAK_RSSI && c.seen >= 2).length;
    const over = box.scan && box.scan.done && box.scan.at >= wiz.since;
    if (!(over || (n >= 2 && t >= (bat ? 8 : 12)) || (n === 1 && t >= (bat ? 25 : 45)) || t >= (bat ? 60 : 90))) return;
    if (!over) wStop();
    const L = wOffer();
    const sug = bat ? null : pairSuggestion(wList());
    const pressed = L.filter((c) => c.sync).map((c) => c.mac);
    wiz.pick = L.length <= 2 ? L.map((c) => c.mac) : pressed.length && pressed.length <= 2 ? pressed : sug || [];
    wiz.sub = 'found';
  }
  function wTake() {
    if (wiz.view === 'temp') {
      // the sensors in the box all stay (removing is on the next page), the chosen new ones are added
      const keep = wTempList();
      const add = wiz.pick.filter((m) => !keep.some((x) => x.mac === m)).map((mac) => ({ mac, n: '', w: 0 }));
      const list = [...keep, ...add].slice(0, 5);
      add.forEach((x) => (x.n = 'Sensor ' + (list.indexOf(x) + 1)));
      return void wSend({ pair: { temps: list } }, () => wTempPage('set'));
    }
    const bat = wiz.view === 'bat';
    wList().forEach((c) => c.name && (wiz.devs[c.mac] = c.name));
    const p = wList().map((c) => c.mac).filter((m) => wiz.pick.includes(m)); // strongest first
    const cur = bat ? batMacs() : pairedMacs();
    // a sensor that was already paired keeps its side
    const at = [0, 1].map((i) => (p.includes(cur[i]) ? cur[i] : null));
    p.filter((m) => !at.includes(m)).forEach((m) => (at[at[0] ? 1 : 0] = m));
    const [a, b] = at.map((m) => m || '');
    wSend({ pair: bat ? { ba: a, bb: b } : { a, b } }, () => (bat ? Object.assign(wiz, { sub: 'set', at: Date.now(), slow: false }) : wGasPage()));
  }
  const WA = {
    start: () => wGo('conn'),
    later: () => {
      if (wiz.view === 'done' && hasBat()) pickTab('batt');
      $('wiz').close();
    },
    recheck: () => wGo('conn'),
    wifi: () => wWifi(),
    next: () => wNext(1),
    skip: () => {
      if (wiz.sub === 'run' || wiz.sub === 'live') wStop();
      wNext(1);
    },
    back: () => {
      const v = wiz.view;
      if (v === 'conn') {
        if (wiz.wifi && !wiz.first && wiz.sub !== 'run') return Object.assign(wiz, { wifi: false });
        return wGo('welcome');
      }
      if (wiz.sub === 'run' || wiz.sub === 'live') wStop();
      if (['run', 'found', 'live'].includes(wiz.sub)) Object.assign(wiz, { sub: 'ask', err: '', busy: false });
      else wNext(-1);
    },
    stop: () => {
      wStop();
      Object.assign(wiz, { sub: 'ask', busy: false, err: '' });
    },
    search: wSearch,
    again: () => Object.assign(wiz, { sub: 'ask', err: '' }),
    live: () => {
      if (wiz.sub !== 'live') Object.assign(wiz, { order: [], early: [], pick: [] });
      wLive();
    },
    livetake: () => {
      if (box.scan && !box.scan.done) wStop();
      if (!wiz.pick.length) return Object.assign(wiz, { sub: tempList().length ? 'set' : 'ask' });
      const add = wiz.order.filter((m) => wiz.pick.includes(m)).map((mac, k) => ({ mac, n: (wiz.names['l' + mac] || '').trim().slice(0, 15) || 'Sensor ' + (tempList().length + k + 1), w: 0 }));
      wSend({ pair: { temps: [...wTempList(), ...add].slice(0, 5) } }, () => wTempPage('set'));
    },
    keep: () => (wiz.view === 'gas' ? wGasPage() : wiz.view === 'temp' ? wTempPage('set') : Object.assign(wiz, { sub: 'set', err: '' })),
    tw: (m) => {
      const x = tempList().find((s) => s.mac === m);
      wiz.tw[m] = !(wiz.tw[m] != null ? wiz.tw[m] : x && !!x.w);
    },
    trm: (m) => wSend({ pair: { temps: wTempList(m) } }, () => wTempPage('set')),
    savetemp: () => wSend({ pair: { temps: wTempList() } }, () => wNext(1)),
    // "I do not have that": remember it in the box, so nobody is asked again
    none: () => {
      const bat = wiz.view === 'bat';
      const save = () => wSend({ set: { no: boxNo() | (bat ? NO_BAT : NO_GAS) } }, () => wNext(1));
      if (bat && batMacs().some(Boolean)) wSend({ pair: { ba: '', bb: '' } }, save);
      else if (canBat()) save();
      else wNext(1); // older firmware cannot store it
    },
    pick: (m) => {
      const i = wiz.pick.indexOf(m);
      if (i >= 0) wiz.pick.splice(i, 1);
      else if (wiz.view === 'temp' && wiz.sub === 'live') wiz.pick.push(m);
      else if (wiz.view === 'temp') wiz.pick = wTempRoom() ? [...wiz.pick, m].slice(-wTempRoom()) : [];
      else wiz.pick = [...wiz.pick.slice(-1), m];
    },
    take: wTake,
    swap: () => {
      const [a, b] = pairedMacs();
      wSend({ pair: { a: b || '', b: a || '' } }, () => {});
    },
    act: (i) => (wiz.act = +i),
    kg: (k) => (wiz.kg = +k),
    savegas: () => {
      const m = pairedMacs();
      const set = { act: m[0] && m[1] ? wiz.act : m[0] ? 0 : 1 };
      [['ga', 0], ['gb', 1]].forEach(([k, i]) => m[i] && (set[k] = wiz.names[i].trim().slice(0, 14)));
      if (canBat()) Object.assign(set, { kg: wiz.kg, no: boxNo() & ~NO_GAS });
      prefs.kg = wiz.kg;
      store.set(K_PREFS, prefs);
      wSend({ set }, () => wNext(1));
    },
    goto: (v) => wGo(v),
  };
  function wWifi() {
    Object.assign(wiz, { wifi: true, view: 'conn', sub: '', wifiAt: Date.now() });
    if (mode === 'live') store.set(K_WIZ, { id: cfg.id, at: wiz.wifiAt });
  }
  function wizOpen(view, first) {
    wizWait = false;
    wEnd();
    wiz = { view: 'welcome', sub: '', first: !!first, wifi: !!first || neverSetUp(), wifiAt: Date.now(), err: '', busy: false, seq: 0, done: null, pick: [], names: ['', ''], act: 0, kg: 11, levels: {}, devs: {}, since: 0, order: [], early: [], tw: {} };
    wizShown = wizHtml = '';
    if (view !== 'welcome') wGo(view);
    if (!$('wiz').open) $('wiz').showModal();
    clearInterval(wizTimer);
    wizTimer = setInterval(wTick, 1000);
    wDraw();
  }
  // time-driven steps, also run on every message of the box
  function wTick() {
    if (!wiz) return;
    const on = boxOnline();
    wLevels();
    const t = Date.now() - wiz.at;
    if (wiz.view === 'conn') {
      if (wiz.sub === 'run' && (on ? t > 1200 : t > 6000)) {
        wiz.sub = '';
        if (!on && wiz.wifi) wWifi();
      } else if (!wiz.sub && on && wiz.wifi) {
        // the box has just shown up in the WiFi
        wiz.wifi = false;
        wGo('conn');
      }
      if (on) store.del(K_WIZ);
    }
    if (wiz.sub === 'set' && t > (wiz.view === 'bat' ? 75000 : 300000)) wiz.slow = true;
    wSearchTick();
    wDraw();
  }
  function wState(obj) {
    if (!wiz) return;
    if (wiz.busy && obj.cmd_seq === wiz.seq) {
      const f = wiz.done;
      Object.assign(wiz, { busy: false, done: null });
      clearTimeout(wiz.timer);
      f();
    }
    wTick();
  }
  function wDraw() {
    if (!wiz) return;
    const host = $('wiz');
    const key = wiz.view + wiz.sub + (wiz.view === 'conn' ? boxOnline() + '' + wiz.wifi : '');
    const ae = document.activeElement;
    // never redraw under the keyboard
    if (key === wizShown && ae && ae.dataset.n != null && host.contains(ae)) return;
    const html = WV[wiz.view]();
    if (html === wizHtml) return;
    const m = host.querySelector('main');
    const top = m && key === wizShown ? m.scrollTop : 0;
    const foc = ae && host.contains(ae) && ae.dataset.a ? `[data-a="${ae.dataset.a}"]` + (ae.dataset.id ? `[data-id="${CSS.escape(ae.dataset.id)}"]` : '') : '';
    host.innerHTML = html;
    host.querySelector('main').scrollTop = wiz.toEnd ? 1e6 : top;
    wiz.toEnd = false;
    const f = key !== wizShown ? host.querySelector('h2') : foc && host.querySelector(foc);
    if (f) f.focus({ preventScroll: true });
    wizShown = key;
    wizHtml = html;
  }
  $('wiz').addEventListener('click', (e) => {
    const d = e.target.closest('summary');
    if (d) wiz.help = !d.parentElement.open;
    const b = e.target.closest('[data-a]');
    if (!b || b.disabled || !wiz) return;
    if (document.activeElement.dataset.n != null) document.activeElement.blur(); // iOS leaves the focus in the field
    WA[b.dataset.a](b.dataset.id);
    if (wiz) wDraw();
  });
  $('wiz').addEventListener('input', (e) => {
    const i = e.target.dataset.n;
    if (i == null) return;
    wiz.names[i] = e.target.value;
    const b = $('wiz').querySelector(`[data-a="act"][data-id="${i}"]`);
    if (b) b.textContent = wiz.names[i].trim() || wSide(+i);
  });
  // after typing: draw what arrived meanwhile, but leave time for the tap that ended the typing
  $('wiz').addEventListener('focusout', () => setTimeout(wDraw, 350));
  $('wiz').addEventListener('keydown', (e) => e.key === 'Enter' && e.target.dataset.n != null && e.target.blur());
  function wEnd() {
    if (!wiz) return;
    if ((wiz.sub === 'run' || wiz.sub === 'live') && wiz.view !== 'conn') wStop();
    clearTimeout(wiz.timer);
    clearInterval(wizTimer);
    wiz = null;
    store.del(K_WIZ);
  }
  $('wiz').addEventListener('close', () => {
    if ($('wiz').open) return; // the event comes late: the assistant is open again already
    wEnd();
    $('wiz').replaceChildren();
    render();
  });
  // continue where something is missing
  const wResume = () => wizOpen(!boxOnline() || !cpOk() ? 'conn' : gasTodo() ? 'gas' : batTodo() ? 'bat' : 'conn');
  $('todo-go').addEventListener('click', wResume);
  // After adding a box: wait until the box state is here (retained), or a few seconds if the box was never online
  function wizCheck() {
    if (!wizWait || mode !== 'live' || box.conn !== 'up') return void (wizUpAt = 0);
    wizUpAt = wizUpAt || Date.now();
    if (!box.state && Date.now() - wizUpAt < 4000) return void setTimeout(render, 4100);
    if (setupTodo().length) wizOpen('welcome', true);
    else wizWait = false;
  }

  // ---------- levelling ("Ausrichten", firmware A-0.14.0+, contract section 13) ----------
  // The box reads an EasyLevel tilt sensor while this view is open and sends the tilt 5 times a second on the topic
  // "level". Everything else happens here: age of the values, zero position, cm per wheel, the instruction.
  const LV_OK = 2; // cm; up to this difference per direction counts as level
  const LV_STALE = 1200; // ms; older values must not guide a driver
  const LV_PAUSE = 15 * 60000; // nothing moved for this long: let the sensor sleep
  const LV_LIM = { base: [150, 800, 'Der Radstand'], track: [100, 260, 'Die Spurweite'], wedge: [3, 30, 'Die Keilhöhe'], ramp: [10, 200, 'Die Länge der Schräge'] };
  const LV_STEP = {
    v: { w: ['vl', 'vr'], put: 'Keile vor beide Vorderräder' },
    h: { w: ['hl', 'hr'], put: 'Keile vor beide Hinterräder' },
    l: { w: ['vl', 'hl'], put: 'Keile vor die linken Räder' },
    r: { w: ['vr', 'hr'], put: 'Keile vor die rechten Räder' },
  };
  const LV_NAME = { vl: 'vorn links', vr: 'vorn rechts', hl: 'hinten links', hr: 'hinten rechts' };
  const LV_FRONT = ['Der Pfeil an der langen Seite zeigt nach vorn', 'Der Pfeil an der kurzen Seite zeigt nach vorn', 'Der Pfeil an der langen Seite zeigt nach hinten', 'Der Pfeil an der kurzen Seite zeigt nach hinten'];
  const LV_IC = {
    x: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M6 6l12 12M18 6L6 18" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"/></svg>',
    tick: '<svg viewBox="0 0 36 36" aria-hidden="true"><path d="M8 19l7 7 13-15" fill="none" stroke="currentColor" stroke-width="5" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    up: '<svg viewBox="0 0 22 14" aria-hidden="true"><path d="M3 12l8-8 8 8" fill="none" stroke="currentColor" stroke-width="4" stroke-linecap="round" stroke-linejoin="round"/></svg>',
  };
  let lv = null; // the open view, null = closed
  let lvTimer = null;
  let lvAudio = null;
  const canLevel = () => !!(box.state && box.state.lvl && typeof box.state.lvl === 'object');
  const lvCfg = () => (canLevel() ? box.state.lvl : {});
  const lvReady = () => !!lvCfg().mac && num(lvCfg().base) > 0 && num(lvCfg().track) > 0;

  function lvOpen() {
    const now = performance.now();
    lv = { view: '', at: now, sync: [], sent: new Map(), n: 0, asked: 0, st: 0, stAt: now, msgAt: 0, vals: [], moved: now, ref: null, drive: null, latch: 0, stale: 0, draft: null, err: '', ask: false, seq: 0, busy: '', html: {}, scanAt: 0 };
    lvGo(!lvCfg().mac ? 'pair' : lvReady() ? 'live' : 'set');
    $('lvl').showModal();
    if (link) link.level(true);
    clearInterval(lvTimer);
    lvTimer = setInterval(lvTick, 200);
    lvTick();
    keepAwake();
  }
  function lvGo(v) {
    if (lv.view === 'pair' && v !== 'pair') lvStopSearch();
    const c = lvCfg();
    Object.assign(lv, { view: v, drive: null, latch: 0, err: '', ask: false, html: {}, moved: performance.now(), stAt: performance.now() });
    if (v === 'set') lv.draft = { base: c.base || '', track: c.track || '', wedge: c.wedge || 12, ramp: lvRamp(), front: c.front || 0 };
    $('lvl').className = 'lvd v-' + v;
    $('lvl').innerHTML = `<div class="lv-scr"><div class="lv-head"><h2 tabindex="-1">${{ live: 'Ausrichten', set: 'Einstellungen', pair: 'EasyLevel koppeln' }[v]}</h2><div class="r"><span class="pill" id="lv-pill" role="status"><i></i><span></span></span>${v === 'live' ? `<button class="icon-btn" data-l="set" aria-label="Ausrichten einstellen">${$('btn-settings').innerHTML}</button>` : ''}<button class="icon-btn" data-l="close" aria-label="${v === 'set' && lvReady() ? 'Zurück zum Ausrichten' : 'Schließen'}">${LV_IC.x}</button></div></div>
      <p class="sr" id="lv-sr" aria-live="assertive"></p><div class="lv-body" id="lv-body">${v === 'live' ? '<div id="lv-say"></div><div class="card pl" id="lv-plan"></div><div id="lv-btn"></div><p class="deg" id="lv-deg"></p>' : ''}</div></div>`;
    if (v === 'set') lvDrawSet();
    if (v === 'pair') lvSearch();
  }
  function lvClose() {
    if (!lv) return;
    if (lv.view === 'pair') lvStopSearch();
    lv = null;
    clearInterval(lvTimer);
    if (link) link.level(false);
    $('lvl').replaceChildren();
    keepAwake();
  }

  // ---- messages of the box ----
  function lvMsg(o) {
    if (!lv || !o || typeof o !== 'object') return;
    const now = performance.now();
    lv.msgAt = now;
    if (o.r != null) {
      const t0 = lv.sent.get(o.r);
      if (t0 == null) return;
      lv.sent.delete(o.r);
      const s = { rtt: now - t0, off: o.b - (now + t0) / 2 };
      const old = lvClock();
      if (old && Math.abs(s.off - old.off) > 3000) lv.sync = []; // the box has restarted, its clock begins at 0 again
      lv.sync.push(s);
      if (lv.sync.length > 10) lv.sync.shift();
      return;
    }
    if (num(o.st) !== lv.st) Object.assign(lv, { st: num(o.st) || 0, stAt: now });
    const c = lvClock();
    if (num(o.p) == null || num(o.q) == null || !c) return;
    const v = { t: o.b - c.off, p: o.p, q: o.q };
    if (lv.vals.length && v.t < lv.vals[lv.vals.length - 1].t) {
      if (lv.vals[lv.vals.length - 1].t - v.t < 1000) return; // overtaken by a newer one
      lv.vals = [];
    }
    lv.vals.push(v);
    while (lv.vals.length > 15) lv.vals.shift();
    if (!lv.ref || Math.abs(lv.ref.p - v.p) > 0.3 || Math.abs(lv.ref.q - v.q) > 0.3) Object.assign(lv, { ref: v, moved: now });
  }
  // box clock against phone clock: the fastest of the last answers is the most exact one
  const lvClock = () => lv.sync.reduce((a, b) => (a && a.rtt <= b.rtt ? a : b), null);

  // ---- arithmetic ----
  // Sensor reading -> camper: subtract the "level" position, then turn it the way the sensor lies (quarter turns clockwise)
  function lvTilt(v, front = lvCfg().front || 0) {
    const c = lvCfg();
    const p = v.p - (c.zero ? c.p0 / 100 : 0);
    const q = v.q - (c.zero ? c.q0 / 100 : 0);
    return [{ p, q }, { p: -q, q: p }, { p: -p, q: -q }, { p: q, q: -p }][front]; // p > 0 front higher, q > 0 right higher
  }
  // cm each end still has to go up, negative = already higher than the other one
  function lvLift(v) {
    const t = lvTilt(v);
    const r = Math.PI / 180;
    const L = lvCfg().base * Math.sin(t.p * r);
    const Q = lvCfg().track * Math.sin(t.q * r);
    return Object.assign(t, { lift: { v: -L, h: L, l: Q, r: -Q } });
  }
  // Everything happens in one drive: a camper that stands on wedges cannot go up sideways afterwards. Two wedges are
  // enough. They lie at the end (or side) that is further down; the wheel that is lowest in both directions gets the
  // full height a = k1 + k2, its partner b = k1 - k2. Seen over all four wheels that is exactly the missing tilt, the
  // suspension takes the rest. The partner's wedge lies further away, so the wheel reaches it later and climbs less.
  function lvMake(c) {
    const [k1, k2] = [c.lift.v > 0 ? 'v' : 'h', c.lift.l > 0 ? 'l' : 'r'].filter((k) => c.lift[k] > LV_OK).sort((x, y) => c.lift[y] - c.lift[x]);
    if (!k1) return null;
    const w = LV_STEP[k1].w;
    if (!k2) return { k1, k2: null, wa: w[0], wb: w[1], a: c.lift[k1], b: c.lift[k1] };
    const wa = w.find((x) => LV_STEP[k2].w.includes(x));
    return { k1, k2, wa, wb: w.find((x) => x !== wa), a: c.lift[k1] + c.lift[k2], b: c.lift[k1] - c.lift[k2] };
  }
  const lvOne = (d) => d.b < 1.5; // the partner needs no wedge
  const lvRamp = () => num(store.get(K_RAMP)) || (lvCfg().wedge || 12) * 4; // cm on the ground until a wedge is at full height
  const lvGap = (d) => (lvOne(d) ? 0 : Math.max(0, Math.round(((d.a - d.b) * lvRamp()) / lvCfg().wedge / 5) * 5));
  // cm the wheels still have to go up
  const lvLeft = (d, c) => (d.k2 ? [c.lift[d.k1] + c.lift[d.k2], c.lift[d.k1] - c.lift[d.k2]] : [c.lift[d.k1], c.lift[d.k1]]);
  // cm per second the first wheel is going up, from the last second or so
  function lvSpeed(d) {
    const last = lv.vals[lv.vals.length - 1];
    const from = lv.vals.find((x) => last.t - x.t < 1100);
    return last.t - from.t < 300 ? 0 : ((lvLeft(d, lvLift(from))[0] - lvLeft(d, lvLift(last))[0]) / (last.t - from.t)) * 1000;
  }
  const lvCm = (x) => Math.round(Math.abs(x));
  const lvBig = (x) => `<i class="big">${lvCm(x)}<small>cm</small></i>`;
  // what the plan shows at the wheels: the cm to go up and, before the drive, where the wedge lies
  const lvWheels = (d, a, b, put) => Object.assign({ [d.wa]: { n: a, put: put && 'direkt ans Rad', gap: 0 } }, lvOne(d) ? {} : { [d.wb]: { n: b, put: put && (lvGap(d) ? `${lvGap(d)}${NB}cm davor` : 'direkt ans Rad'), gap: lvGap(d) } });
  // What to do now. While driving, the plan stays, so passing the goal says "back" and not "the other end up".
  function lvView(c, age, now) {
    const d = lv.drive;
    if (d && d.back) {
      return { say: 'Noch nicht ganz gerade', sub: `Roll zurück und leg ${lvOne(d) ? 'nur einen Keil' : 'die Keile neu'} hin wie im Bild. Dann noch einmal hoch.`, wheels: lvWheels(d, d.a, d.b, 1), btn: ['go', 'Keile liegen, los geht’s', 1] };
    }
    if (d) {
      const [x, y] = lvLeft(d, c);
      const up = lvSpeed(d);
      // STOPP comes early by what the camper still climbs until the driver sees it
      const ahead = Math.max(0, Math.min(6, up * (age / 1000 + 0.4)));
      if (!lv.latch && Math.abs(x) <= LV_OK + (x > 0 ? ahead : 0)) {
        lv.latch = now;
        lvBeep();
      }
      // it stays until the camper stands: only then the value counts
      const still = lv.latch && now - lv.latch > 1000 && Math.abs(up) < 0.6;
      if (still && now - lv.latch > 2000 && Math.abs(x) > LV_OK) lv.latch = 0;
      const wheels = lvWheels(d, x, y);
      if (lv.latch) {
        const flat = !d.k2 || Math.max(Math.abs(c.lift[d.k1]), Math.abs(c.lift[d.k2])) <= LV_OK + 0.5;
        if (still && Math.abs(x) <= LV_OK && !flat && now - lv.latch > 2000) {
          // the first wheel is right, its partner is not: move that wedge by what is missing and drive again
          Object.assign(d, { b: Math.min(d.a, d.b + y), back: 1 });
          lv.latch = 0;
          return lvView(c, age, now);
        }
        const good = still && Math.abs(x) <= LV_OK && flat;
        return { cls: 'stop', say: 'STOPP', sub: good ? 'Handbremse anziehen, dann „Fertig“.' : 'Stehen bleiben, die App prüft den Wert.', wheels, done: good, btn: good ? ['done', 'Fertig', 1] : ['cancel', 'Abbrechen'] };
      }
      if (x > 0) return { say: 'Langsam vorfahren', big: x, sub: 'Höhe fehlt noch, STOPP kommt von selbst', wheels, btn: ['cancel', 'Abbrechen'] };
      return { say: 'Zu weit, etwas zurück', big: x, sub: 'zu hoch', wheels, btn: ['cancel', 'Abbrechen'] };
    }
    const n = (lv.next = lvMake(c));
    if (!n) return { cls: 'ok', say: 'Steht gerade', sub: 'Höchstens 2 cm Unterschied', ok: 1 };
    const max = lvCfg().wedge;
    if (n.a > max + LV_OK) return { say: 'Zu schräg für deine Keile', sub: `Es fehlen ${LV_NAME[n.wa]} ${lvCm(n.a)} cm, deine Keile schaffen ${max} cm. Such eine ebenere Stelle oder dreh den Camper.`, wheels: lvWheels(n, n.a, n.b) };
    const one = lvOne(n);
    return { say: one ? `Ein Keil ${LV_NAME[n.wa]}` : LV_STEP[n.k1].put, sub: `${one ? 'Leg ihn direkt ans Rad.' : lvGap(n) ? `${LV_NAME[n.wa].replace(/^./, (x) => x.toUpperCase())} direkt ans Rad, ${LV_NAME[n.wb]} ${lvGap(n)}${NB}cm davor.` : 'Beide direkt ans Rad.'} Dann einmal hochfahren.`, wheels: lvWheels(n, n.a, n.b, 1), btn: ['go', one ? 'Keil liegt, los geht’s' : 'Keile liegen, los geht’s', 1] };
  }
  // one long tone = STOPP, two short ones = no values
  function lvBeep(stale) {
    if (stale) setTimeout(lvTone, 260, 0.15);
    lvTone(stale ? 0.15 : 0.6);
    if (navigator.vibrate) navigator.vibrate(stale ? [150, 110, 150] : 400);
  }
  function lvTone(sec) {
    try {
      const o = lvAudio.createOscillator();
      const g = lvAudio.createGain();
      o.frequency.value = 880;
      g.gain.value = 0.25;
      o.connect(g).connect(lvAudio.destination);
      o.start();
      o.stop(lvAudio.currentTime + sec);
    } catch {
      /* no sound: the text is enough */
    }
  }

  // ---- drawing ----
  function lvPlan(c, v) {
    const at = v.wheels || {};
    const of = (k) => (v.ok || (v.done && at[k]) ? 'ok' : at[k] ? 'todo' : 'idle');
    const wheel = (k) => {
      const s = of(k);
      return `<div class="w ${s}" style="grid-column:${k[1] === 'l' ? 1 : 3};grid-row:${k[0] === 'v' ? 1 : 2}">${s === 'ok' ? `<div class="tick">${LV_IC.tick}</div>` : s === 'todo' ? `<div class="up"${at[k].n < 0 ? ' style="transform:rotate(180deg)"' : ''}>${LV_IC.up}</div><div class="n">${lvCm(at[k].n)}<small>cm</small></div>` : ''}<div class="t">${LV_NAME[k]}</div>${s === 'todo' && at[k].put ? `<div class="put">${at[k].put}</div>` : ''}</div>`;
    };
    const tyre = (k, x, y) => `<rect class="tyre ${c ? of(k) : 'idle'}" x="${x}" y="${y}" width="13" height="40" rx="5"/>${c && at[k] && at[k].put ? `<path class="wedge" d="M${x - 1} ${y - 3 - Math.min(22, at[k].gap / 2.5)}h15v-14h-15z"/>` : ''}`;
    const f = (x) => (Math.max(-1, Math.min(1, x / 4)) * 22).toFixed(1); // the bubble moves to the higher side
    return `<div class="plan${c ? '' : ' off'}">${c ? Object.keys(LV_NAME).map(wheel).join('') : ''}<svg class="lvan" viewBox="0 0 128 268" role="img" aria-label="Camper von oben, vorn ist oben"><text class="fr" x="64" y="12">VORN</text>${tyre('vl', 9, 58)}${tyre('vr', 106, 58)}${tyre('hl', 9, 186)}${tyre('hr', 106, 186)}
      <path class="body" d="M40 22h48c13 0 20 10 20 24v196c0 10-6 16-16 16H36c-10 0-16-6-16-16V46c0-14 7-24 20-24z"/><path class="glass" d="M34 60c2-10 8-15 14-15h32c6 0 12 5 14 15-18-5-42-5-60 0z"/><rect class="det" x="46" y="74" width="36" height="22" rx="5"/><rect class="det" x="46" y="218" width="36" height="22" rx="5"/>
      <circle class="ring" cx="64" cy="156" r="30"/><circle class="ring2" cx="64" cy="156" r="11"/>${c ? `<circle class="ball ${v.ok ? 'ok' : ''}" cx="${64 + +f(c.q)}" cy="${156 - +f(c.p)}" r="7"/>` : ''}</svg></div>`;
  }
  // small camper with the sensor in it, drawn larger than life
  const lvCar = (i) => `<svg class="car" viewBox="0 0 160 212" aria-hidden="true"><text class="fr" x="80" y="11">VORN</text>${[[17, 46], [131, 46], [17, 152], [131, 152]].map(([x, y]) => `<rect class="tyre idle" x="${x}" y="${y}" width="12" height="32" rx="5"/>`).join('')}
    <path class="body" d="M50 18h60c16 0 24 10 24 24v152c0 10-6 15-16 15H42c-10 0-16-5-16-15V42c0-14 8-24 24-24z"/><path class="glass" d="M38 54c2-10 9-15 16-15h52c7 0 14 5 16 15-24-5-60-5-84 0z"/>
    <g class="sens" transform="rotate(${i * 90} 80 128)"><rect x="42" y="103" width="76" height="50" rx="7"/><path d="M80 108l8 9h-5v9h-6v-9h-5z"/><path d="M47 128l9-8v5h9v6h-9v5z"/><text x="84" y="145">EasyLevel</text></g></svg>`;
  const lvAx = (x, a, b) => (Math.abs(x) < 0.05 ? 'eben' : `${de1(Math.abs(x))}° ${x > 0 ? a : b} höher`);
  const lvDeg = (t) => `<span>längs <b>${lvAx(t.p, 'vorn', 'hinten')}</b> ·</span> <span>quer <b>${lvAx(t.q, 'rechts', 'links')}</b></span>`;
  // Only touch what changed: a button that is replaced under the finger swallows the tap
  function lvPut(id, html) {
    if (lv.html[id] === html || !$(id)) return;
    lv.html[id] = html;
    $(id).innerHTML = html;
  }
  const lvSay = (v) => `<div class="say ${v.cls || ''}"><b>${v.say}</b>${v.big != null ? lvBig(v.big) : ''}<span>${v.sub}</span></div>`;
  const lvBtn = (b) => (b ? `<button class="btn${b[2] ? ' primary' : ''}" data-l="${b[0]}">${b[1]}</button>` : '');
  const lvNote = (kind, html, b, more = '') => `<div class="banner lv-note ${kind}"><div>${html}</div>${lvBtn(b)}${more}</div>`;

  // What the connection is worth right now: off, pause, wait, none, stale or live
  function lvState(now) {
    if (!boxOnline()) return lv.drive ? 'stale' : 'off'; // a driver has to stop, whatever the reason
    if (lv.paused) return 'pause';
    const last = lv.vals[lv.vals.length - 1];
    const age = last ? now - last.t : Infinity;
    if (lv.st === 3 && last && age < (lv.drive ? LV_STALE : 3000)) return now < lv.stale ? 'stale' : 'live';
    if (lv.drive) {
      lv.stale = now + 1000; // do not flicker
      return 'stale';
    }
    if (lv.st === 3 && last && age < 8000) return 'stale';
    return now - Math.max(lv.stAt, lv.at) > 45000 && lv.st !== 3 ? 'none' : 'wait';
  }
  function lvTick() {
    if (!lv) return;
    const now = performance.now();
    if (!document.hidden && !lv.paused && lvCfg().mac && lv.view !== 'pair' && boxOnline() && now - lv.asked >= 2000) {
      lv.asked = now;
      lv.sent.set(++lv.n, now);
      if (lv.sent.size > 20) lv.sent.delete(lv.sent.keys().next().value);
      link.askLevel(lv.n);
    }
    if (!lv.drive && now - lv.moved > LV_PAUSE) lv.paused = true;
    const s = lvState(now);
    if (lv.drive && s === 'stale' && lv.was !== 'stale') lvBeep(true);
    lv.was = s;
    const last = lv.vals[lv.vals.length - 1];
    const pill = $('lv-pill');
    if (pill) {
      const [k, t] = lv.view === 'pair' ? (boxOnline() ? ['', 'Online'] : ['bad', 'Offline']) : { live: ['', 'Live'], stale: ['bad', 'Keine Werte'], wait: ['warn', 'Verbindet …'], none: ['bad', 'Kein Sensor'], off: ['bad', 'Offline'], pause: ['warn', 'Pause'] }[s];
      if (pill.textContent !== t) pill.lastChild.textContent = t;
      pill.className = 'pill ' + k;
    }
    if (lv.view === 'pair') return lvDrawPair();
    if (lv.view === 'set') return lvDrawNow(s === 'live' && last ? last : null);
    let say = '';
    let html;
    if (s === 'live') {
      const c = lvLift(last);
      const v = lvView(c, now - last.t, now);
      say = v.say;
      html = lvSay(v);
      lvPut('lv-plan', lvPlan(c, v));
      lvPut('lv-btn', lvBtn(v.btn));
      lvPut('lv-deg', lvDeg(c));
    } else {
      if (s === 'stale') html = lvSay(lv.drive ? { cls: 'stop', say: (say = 'Anhalten'), sub: boxOnline() ? 'Die Werte kommen zu spät an. Sobald frische da sind, geht es weiter.' : 'Die Verbindung zur Box ist weg. Sobald sie wieder da ist, geht es weiter.' } : { say: (say = 'Kurz warten'), sub: 'Es kommen gerade keine neuen Werte.' });
      else if (s === 'wait') html = lvNote('warn', '<b>Verbinde mit dem EasyLevel …</b><br>Das dauert meist 5 bis 20 Sekunden.');
      else if (s === 'none') html = lvNote('', '<b>EasyLevel nicht gefunden</b><ul><li>Ist die Batterie im Sensor leer? Er braucht eine CR2450.</li><li>Ist die EasyLevel-App auf einem Handy offen? Dann bitte schließen.</li></ul>', ['again', 'Noch einmal suchen', 1], '<button class="linkbtn mid" data-l="pair">Anderen EasyLevel koppeln</button>');
      else if (s === 'pause') html = lvNote('warn', '<b>Pause</b><br>Der Camper stand 15 Minuten still. Das schont die Batterie im Sensor.', ['again', 'Weiter ausrichten', 1]);
      else html = lvNote('', '<b>Die Box ist offline</b><br>Ausrichten geht nur, wenn die Box im Camper Internet hat. Sobald sie wieder da ist, geht es hier von selbst weiter.');
      lvPut('lv-plan', lvPlan(null, {}));
      lvPut('lv-btn', lv.drive ? lvBtn(['cancel', 'Abbrechen']) : '');
      lvPut('lv-deg', '');
    }
    lvPut('lv-say', html);
    if ($('lv-sr').textContent !== say) $('lv-sr').textContent = say; // screen readers hear the instruction, not every number
  }

  // ---- settings ----
  function lvDrawSet() {
    const d = lv.draft;
    const f = (k, l) => `<label>${l}<span class="in"><input data-f="${k}" inputmode="numeric" maxlength="3" value="${esc(d[k])}">cm</span></label>`;
    const top = $('lvl').firstChild.scrollTop;
    $('lv-body').innerHTML = `<div class="card"><h3>1. Camper und Keile</h3><p>Radstand und Spurweite findest du in den technischen Daten, oder du misst von Radmitte zu Radmitte.</p><div class="f2">${f('base', 'Radstand')}${f('track', 'Spurweite')}${f('wedge', 'Höhe deiner Keile')}${f('ramp', 'Länge der Schräge')}</div><p class="after">Die Schräge misst du am Boden, vom flachen Anfang bis dahin, wo der Keil am höchsten ist.</p></div>
      <div class="card"><h3>2. Einbau des Sensors</h3><p>Dreh den Sensor im Bild, bis er so liegt wie in deinem Camper. An welcher Stelle er liegt, ist egal.</p><div class="mount">${lvCar(d.front)}</div><button class="btn" data-l="turn">Sensor drehen</button><p class="now" role="status">${LV_FRONT[d.front]}.</p></div>
      <p class="err-msg" id="lv-err" role="alert"></p><button class="btn primary" data-l="save">Speichern</button>
      ${lvReady() ? `<div class="card"><h3>3. Einmal gerade stellen</h3><p>Leg eine Wasserwaage im Wohnraum auf den Boden oder Tisch und stell den Camper damit gerade hin.</p><p class="now" id="lv-now"></p><button class="btn" data-l="zero" id="lv-zero" disabled>Jetzt ist er gerade</button>${lvCfg().zero ? '<button class="linkbtn mid" data-l="unzero">Gespeicherte Lage zurücksetzen</button>' : ''}</div>` : '<p class="hint">Nach dem Speichern kannst du die gerade Lage einmal einstellen.</p>'}
      <button class="linkbtn mid" data-l="pair">Anderen EasyLevel koppeln</button>`;
    lv.html = {};
    lvErr(lv.err);
    $('lvl').firstChild.scrollTop = top;
  }
  function lvDrawNow(last) {
    const save = document.querySelector('#lvl [data-l="save"]');
    save.disabled = !!lv.seq || !boxOnline();
    const txt = lv.seq ? 'Speichert …' : boxOnline() ? 'Speichern' : 'Speichern geht, sobald die Box online ist';
    if (save.textContent !== txt) save.textContent = txt;
    if (!$('lv-now')) return;
    lvPut('lv-now', last ? `Jetzt gemessen: ${lvDeg(lvTilt(last, lv.draft.front))}` : boxOnline() ? 'Warte auf Werte vom Sensor …' : 'Die Box ist offline.');
    $('lv-zero').disabled = !last || !!lv.seq;
  }
  function lvErr(t) {
    lv.err = t;
    if ($('lv-err')) Object.assign($('lv-err'), { textContent: t, hidden: !t });
  }
  // Send a change and wait until the box has stored it
  function lvSend(obj, done) {
    if (lv.seq) return;
    const me = lv;
    const fail = (t) => {
      if (lv !== me) return;
      lv.seq = 0;
      lvErr(t);
      if (lv.view === 'pair') lvDrawPair();
    };
    const seq = Date.now();
    if (!boxOnline() || !link || !link.sendCmd({ seq, level: obj, src: 'app' })) return fail('Box nicht erreichbar, nichts gespeichert.');
    Object.assign(lv, { seq, done });
    lvErr('');
    setTimeout(() => lv === me && lv.seq === seq && fail('Nicht bestätigt, bitte noch einmal.'), 15000);
  }
  function lvAck(seq) {
    if (!lv || !lv.seq || seq !== lv.seq) return;
    lv.seq = 0;
    lv.done();
  }
  const lvDirty = () => ['base', 'track', 'wedge', 'front', 'ramp'].some((k) => +String(lv.draft[k]).replace(',', '.') !== (k === 'ramp' ? lvRamp() : lvCfg()[k]));
  // Leaving the settings keeps what was changed; only what cannot be stored needs a question
  async function lvLeave(then) {
    if (!lvReady() || !lvDirty()) return then();
    if (lvSave(then)) return;
    const me = lv;
    if ((await ask({ title: 'Änderungen verwerfen?', text: lv.err || 'Die Box ist nicht erreichbar.', ok: 'Verwerfen' })) && lv === me) {
      const c = lvCfg();
      lv.draft = { base: c.base, track: c.track, wedge: c.wedge, ramp: lvRamp(), front: c.front };
      then();
    }
  }
  // false = nothing was sent, the reason is shown
  function lvSave(then) {
    const d = lv.draft;
    for (const [k, [lo, hi, name]] of Object.entries(LV_LIM)) {
      const x = Math.round(+String(d[k]).replace(',', '.'));
      if (!(x >= lo && x <= hi)) {
        lvErr(`${name} muss zwischen ${lo} und ${hi} cm liegen.`);
        document.querySelector(`#lvl [data-f="${k}"]`).focus();
        return false;
      }
      d[k] = x;
    }
    const first = !lvReady();
    lvSend({ base: d.base, track: d.track, wedge: d.wedge, front: d.front }, () => {
      store.set(K_RAMP, d.ramp);
      if (then) return then();
      if (!first) return lvGo('live');
      lvDrawSet(); // now the third step appears
      $('lv-zero').closest('.card').scrollIntoView({ behavior: 'smooth', block: 'center' });
    });
    return !!lv.seq;
  }
  async function lvZero() {
    const me = lv;
    if (!(await ask({ title: 'Steht der Camper gerade?', text: 'Diese Lage wird als „gerade“ gespeichert, eine frühere ersetzt.', ok: 'Ja, speichern' }))) return;
    if (lv !== me || !lv.vals.length) return;
    // the last 2 seconds, so a wobble does not count
    const a = lv.vals.slice(-10);
    const mid = (k) => Math.round((a.reduce((s, x) => s + x[k], 0) / a.length) * 100);
    const p0 = mid('p');
    const q0 = mid('q');
    if (Math.max(Math.abs(p0), Math.abs(q0)) > 2000) return lvErr('Der Sensor liegt zu schräg. Leg ihn flach hin.');
    lvSend({ zero: 1, p0, q0 }, () => lvGo('live'));
  }

  // ---- pairing ----
  function lvSearch() {
    lv.scanAt = Date.now();
    lv.err = '';
    if (!link || !boxOnline() || !link.sendCmd({ seq: Date.now(), pair: { scan: 90, what: 'level' }, src: 'app' })) lv.scanAt = 0;
    lvDrawPair();
  }
  const lvStopSearch = () => link && boxOnline() && lv.scanAt && link.sendCmd({ seq: Date.now(), pair: { stop: 1 }, src: 'app' });
  function lvDrawPair() {
    const mine = box.scan && box.scan.src === 'easylevel' && lv.scanAt && box.scan.at > lv.scanAt;
    const list = mine ? box.scan.list : [];
    const run = !!lv.scanAt && Date.now() - lv.scanAt < 95000 && !(mine && box.scan.done);
    lvPut('lv-body', `<p class="lv-p">Leg den Sensor in die Nähe der Box und schließ die EasyLevel-App. Auf dem Campingplatz kann auch der Sensor vom Nachbarn auftauchen, deiner hat meist das stärkste Signal.</p>
      <div class="cands">${list.map((c) => `<div class="card lv-cand"><div><b>${esc(c.name)}</b><small>Signal ${sigText(c.rssi)}${c.paired ? ' · schon gekoppelt' : ''}</small></div><button class="btn${c.paired ? '' : ' primary'}" data-l="take" data-mac="${esc(c.mac)}"${lv.seq ? ' disabled' : ''}>${lv.seq ? 'Speichert …' : c.paired ? 'Behalten' : 'Koppeln'}</button></div>`).join('')}</div>
      <p class="lv-p" role="status">${!boxOnline() ? 'Die Box ist offline. Koppeln geht, sobald sie wieder da ist.' : run ? '<i class="spin"></i> Die Box sucht …' : list.length ? '' : 'Kein EasyLevel gefunden. Ist die Batterie im Sensor leer?'}</p>
      ${lv.err ? `<p class="err-msg" role="alert">${lv.err}</p>` : ''}${run ? '' : `<button class="btn" data-l="search"${boxOnline() ? '' : ' disabled'}>Noch einmal suchen</button>`}`);
  }

  $('btn-level').addEventListener('click', lvOpen);
  $('lvl').addEventListener('close', lvClose);
  $('lvl').addEventListener('input', (e) => lv && lv.draft && e.target.dataset.f && (lv.draft[e.target.dataset.f] = e.target.value));
  $('lvl').addEventListener('click', (e) => {
    const b = e.target.closest('[data-l]');
    if (!b || !lv || b.disabled) return;
    const a = b.dataset.l;
    const now = performance.now();
    if (a === 'close') return lv.view === 'set' && lvReady() ? lvLeave(() => lvGo('live')) : lv.view === 'pair' && lvReady() ? lvGo('set') : $('lvl').close();
    if (a === 'set' || (a === 'pair' && lv.view !== 'set')) lvGo(a);
    if (a === 'pair' && lv.view === 'set') lvLeave(() => lvGo('pair'));
    if (a === 'search') lvSearch();
    if (a === 'take') lvSend({ mac: b.dataset.mac }, () => { lv.vals = []; lvGo('set'); });
    if (a === 'turn') {
      lv.draft.front = (lv.draft.front + 1) % 4;
      lvDrawSet();
      document.querySelector('#lvl [data-l="turn"]').focus({ preventScroll: true });
    }
    if (a === 'save') lvSave();
    if (a === 'zero') lvLeave(lvZero);
    if (a === 'unzero') lvSend({ zero: 0 }, lvDrawSet);
    if (a === 'again') Object.assign(lv, { paused: false, moved: now, stAt: now, at: now });
    if (a === 'go') {
      // sound is only allowed after a tap
      try {
        lvAudio = lvAudio || new (window.AudioContext || window.webkitAudioContext)();
        lvAudio.resume();
      } catch {
        /* no sound */
      }
      const d = lv.drive || lv.next; // the plan on the screen; lv.drive = second try with a moved wedge
      if (d) Object.assign(lv, { drive: Object.assign(d, { back: 0 }), latch: 0 });
    }
    if (a === 'done' || a === 'cancel') Object.assign(lv, { drive: null, latch: 0, moved: now });
    if (link instanceof DemoLink) link.drive = lv.drive;
    lvTick();
  });
  document.addEventListener('visibilitychange', () => {
    if (lv) Object.assign(lv, { sync: [], sent: new Map(), vals: [], asked: 0, stAt: performance.now() }); // the clock of a sleeping phone may stop
  });

  // refresh "vor X Min." and staleness; reconnect when the app comes back to the front
  setInterval(() => {
    render();
    keepAwake();
  }, 15000);
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') {
      if (link) link.wake();
      render();
      keepAwake();
    }
  });

  // ---------- start ----------
  if ('serviceWorker' in navigator && location.protocol !== 'file:') {
    navigator.serviceWorker.register('sw.js').catch(() => {
      /* app still works without offline cache */
    });
  }
  // setup link from the QR code: never keep credentials in the address bar or history
  function takeSetupHash() {
    const h = location.hash;
    if (!h.startsWith('#c=')) return false;
    history.replaceState(null, '', location.pathname + location.search);
    offerImport(h);
    return true;
  }
  window.addEventListener('hashchange', () => {
    document.querySelectorAll('dialog[open]').forEach((d) => d.close());
    takeSetupHash();
  });
  const hash = location.hash;
  const params = new URLSearchParams(location.search);
  if (hash.startsWith('#c=')) {
    if (cfg) startLive();
    else showScreen('setup');
    takeSetupHash();
  } else if (params.has('demo') || hash === '#demo') {
    startDemo();
    if (params.has('ausrichten')) lvOpen(); // link from the website straight into the levelling view
  } else if (cfg && store.get(K_MODE) !== 'demo') {
    startLive();
    // the phone was in the WiFi of the box and the app had to start again
    if ((store.get(K_WIZ) || {}).id === cfg.id) wizOpen('conn', true);
  } else if (store.get(K_MODE) === 'demo') {
    startDemo();
  } else {
    showScreen('setup');
  }
})();
