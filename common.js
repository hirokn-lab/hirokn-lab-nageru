// ナゲル 共通処理：中継(MQTT over WebSocket)・ペアリングコード・URL判定
(function () {
  const APP = 'nageru-v1';
  const DEFAULT_BROKERS = [
    'wss://broker.emqx.io:8084/mqtt',
    'wss://broker.hivemq.com:8884/mqtt',
  ];
  const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

  // テスト用：?broker=ws://... で中継先を差し替え（reset で元に戻す）
  const qb = new URLSearchParams(location.search).get('broker');
  if (qb === 'reset') localStorage.removeItem('nageru.broker');
  else if (qb) localStorage.setItem('nageru.broker', qb);

  const ql = new URLSearchParams(location.search).get('lan');
  if (ql === 'reset') localStorage.removeItem('nageru.lan');
  else if (ql) localStorage.setItem('nageru.lan', ql);

  function brokers() {
    const saved = localStorage.getItem('nageru.broker');
    return saved ? [saved] : DEFAULT_BROKERS;
  }

  function newCode(len = 6) {
    const a = new Uint32Array(len);
    crypto.getRandomValues(a);
    return Array.from(a, (n) => CODE_CHARS[n % CODE_CHARS.length]).join('');
  }

  function normCode(s) {
    return String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '')
;
  }

  function topics(code) {
    const b = `${APP}/${code}`;
    return { cmd: `${b}/cmd`, state: `${b}/state`, presence: `${b}/presence` };
  }

  // 接続（つながらなければ次のブローカーへ）
  function connect(opts, onStatus) {
    const list = brokers();
    let idx = 0, client = null, connectedOnce = false;
    const handlers = { message: [], connect: [] };
    const api = {
      publish(topic, obj, o) { if (client) client.publish(topic, obj === null ? '' : JSON.stringify(obj), o || {}); },
      unsubscribe(topic) { api._subs = api._subs.filter((t) => t !== topic); if (client) client.unsubscribe(topic); },
      subscribe(topic) { api._subs.push(topic); if (client && client.connected) client.subscribe(topic); },
      on(ev, fn) { handlers[ev].push(fn); },
      get connected() { return !!(client && client.connected); },
      _subs: [],
    };
    function tryNext() {
      const url = list[idx % list.length];
      onStatus && onStatus('connecting', url);
      client = mqtt.connect(url, Object.assign({
        clientId: 'ng_' + Math.random().toString(16).slice(2, 10),
        connectTimeout: 7000, reconnectPeriod: 3000, keepalive: 30, clean: true,
      }, opts || {}));
      const timer = setTimeout(() => {
        if (!connectedOnce && list.length > 1) { client.end(true); idx++; tryNext(); }
      }, 8000);
      client.on('connect', () => {
        clearTimeout(timer); connectedOnce = true;
        onStatus && onStatus('online', url);
        if (api._subs.length) client.subscribe(api._subs);
        handlers.connect.forEach((f) => f());
      });
      client.on('reconnect', () => onStatus && onStatus('connecting', url));
      client.on('offline', () => onStatus && onStatus('offline', url));
      client.on('message', (topic, payload) => {
        let data = null;
        if (payload.length) { try { data = JSON.parse(payload.toString()); } catch { return; } }
        handlers.message.forEach((f) => f(topic, data));
      });
    }
    tryNext();
    return api;
  }

  // 同じ回線（同じWi‑Fi）の判定用キー：グローバルIPv4のハッシュ
  // 同じルーターの下にいる機器は外から見ると同じIPになる、という性質を使う
  async function lanKey() {
    const forced = localStorage.getItem('nageru.lan');
    if (forced) return forced;
    const srcs = [
      ['https://api.ipify.org?format=json', (r) => r.json().then((j) => j.ip)],
      ['https://ipv4.icanhazip.com/', (r) => r.text()],
    ];
    for (const [u, pick] of srcs) {
      try {
        const ctl = new AbortController(); const t = setTimeout(() => ctl.abort(), 5000);
        const ip = String(await pick(await fetch(u, { cache: 'no-store', signal: ctl.signal }))).trim();
        clearTimeout(t);
        if (/^\d+\.\d+\.\d+\.\d+$/.test(ip)) {
          const h = await crypto.subtle.digest('SHA-256', new TextEncoder().encode('nageru-lan:' + ip));
          return Array.from(new Uint8Array(h).slice(0, 10), (b) => b.toString(16).padStart(2, '0')).join('');
        }
      } catch {}
    }
    return '';
  }
  function lobby(key) { return `${APP}/lan/${key}`; }

  // 共有テキストから URL を取り出す
  function extractUrl(s) {
    const m = String(s || '').match(/https?:\/\/[^\s<>"'）」]+/);
    return m ? m[0] : '';
  }

  function parseTime(t) {
    if (!t) return 0;
    if (/^\d+$/.test(t)) return +t;
    const m = t.match(/(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s?)?/);
    return m ? (+m[1] || 0) * 3600 + (+m[2] || 0) * 60 + (+m[3] || 0) : 0;
  }

  // URL を再生方法ごとに分類
  function classify(raw) {
    let u; try { u = new URL(raw); } catch { return { kind: 'invalid' }; }
    const h = u.hostname.replace(/^(www|m|music)\./, '');
    const p = u.pathname;
    if (h === 'youtu.be' || h === 'youtube.com' || h === 'youtube-nocookie.com') {
      let id = '';
      if (h === 'youtu.be') id = p.slice(1).split('/')[0];
      else if (u.searchParams.get('v')) id = u.searchParams.get('v');
      else { const m = p.match(/^\/(?:shorts|live|embed|v)\/([\w-]{6,})/); if (m) id = m[1]; }
      const list = u.searchParams.get('list') || '';
      const start = parseTime(u.searchParams.get('t') || u.searchParams.get('start'));
      if (id || list) return { kind: 'youtube', id, list, start };
    }
    if (/\.(mp4|webm|ogv|ogg|mov|m4v|mp3|m4a|wav|flac|opus)$/i.test(p)) return { kind: 'file', url: raw };
    if (/\.m3u8$/i.test(p)) return { kind: 'hls', url: raw };
    if (h === 'vimeo.com') { const m = p.match(/\/(\d+)/); if (m) return { kind: 'embed', site: 'Vimeo', src: `https://player.vimeo.com/video/${m[1]}?autoplay=1` }; }
    if (h === 'nicovideo.jp' || h === 'nico.ms' || h === 'sp.nicovideo.jp') {
      const m = (p).match(/((?:sm|so|nm)\d+)/); if (m) return { kind: 'embed', site: 'ニコニコ', src: `https://embed.nicovideo.jp/watch/${m[1]}?autoplay=1` };
    }
    if (h === 'twitch.tv') {
      const parts = p.split('/').filter(Boolean);
      const parent = location.hostname;
      if (parts[0] === 'videos' && parts[1]) return { kind: 'embed', site: 'Twitch', src: `https://player.twitch.tv/?video=${parts[1]}&parent=${parent}&autoplay=true` };
      if (parts[0]) return { kind: 'embed', site: 'Twitch', src: `https://player.twitch.tv/?channel=${parts[0]}&parent=${parent}&autoplay=true` };
    }
    if (h === 'dailymotion.com' || h === 'dai.ly') {
      const m = p.match(/(?:video\/|^\/)([a-z0-9]+)/i); if (m) return { kind: 'embed', site: 'Dailymotion', src: `https://geo.dailymotion.com/player.html?video=${m[1]}&autoplay=1` };
    }
    return { kind: 'page', url: raw };
  }

  function fmt(sec) {
    if (!isFinite(sec) || sec < 0) return '--:--';
    sec = Math.floor(sec);
    const h = Math.floor(sec / 3600), m = Math.floor(sec / 60) % 60, s = sec % 60;
    return (h ? h + ':' + String(m).padStart(2, '0') : m) + ':' + String(s).padStart(2, '0');
  }

  window.Nageru = { connect, lanKey, lobby, topics, newCode, normCode, extractUrl, classify, fmt };
})();
