// ナゲル キャスト受信プログラム
// YouTubeアプリの「キャスト」ボタンにこのPCを表示させ、選ばれた動画を
// ブラウザで開いたナゲルの受信画面（tv.html）で再生します。
//
//   YouTubeアプリ ──(DIAL / YouTube Lounge)──> このプログラム ──(MQTT)──> tv.html
//
import os from 'node:os';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { exec } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import mqtt from 'mqtt';
import YouTubeCastReceiver, { Player, DataStore, PLAYER_STATUSES, LOG_LEVELS } from 'yt-cast-receiver';

const DIR = path.dirname(fileURLToPath(import.meta.url));
const CONFIG_PATH = path.join(DIR, 'config.json');
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

// ---- 設定（初回に自動作成） ----
function loadConfig() {
  let c = {};
  try { c = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8')); } catch {}
  if (!c.code) c.code = Array.from(crypto.randomBytes(6), (b) => CODE_CHARS[b % CODE_CHARS.length]).join('');
  c.name ||= `ナゲル (${os.hostname()})`;
  c.siteUrl ||= 'https://hirokn-lab.github.io/hirokn-lab-nageru/';
  c.brokers ||= ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  c.port ||= 3000;
  if (c.openBrowser === undefined) c.openBrowser = true;
  fs.writeFileSync(CONFIG_PATH, JSON.stringify(c, null, 2));
  return c;
}
const cfg = loadConfig();
const T = { cmd: `nageru-v1/${cfg.code}/cmd`, state: `nageru-v1/${cfg.code}/state`, presence: `nageru-v1/${cfg.code}/presence` };
const log = (...a) => console.log(new Date().toLocaleTimeString('ja-JP'), ...a);

// ---- 受信画面との中継（MQTT） ----
let bus = null, brokerIdx = 0;
let tvState = null, tvOnline = false;
const stateListeners = new Set();
function connectBus() {
  const url = cfg.brokers[brokerIdx % cfg.brokers.length];
  log('中継サーバーに接続中:', url);
  bus = mqtt.connect(url, { clientId: 'ngh_' + crypto.randomBytes(4).toString('hex'), reconnectPeriod: 3000, connectTimeout: 8000, keepalive: 30 });
  let ok = false;
  const timer = setTimeout(() => { if (!ok && cfg.brokers.length > 1) { bus.end(true); brokerIdx++; connectBus(); } }, 10000);
  bus.on('connect', () => { ok = true; clearTimeout(timer); log('中継サーバーに接続しました'); bus.subscribe([T.state, T.presence]); });
  bus.on('message', (topic, payload) => {
    let d = null; try { d = payload.length ? JSON.parse(payload.toString()) : null; } catch { return; }
    if (topic === T.presence) {
      const was = tvOnline; tvOnline = !!(d && d.on);
      if (was !== tvOnline) log(tvOnline ? '受信画面がつながりました' : '受信画面が閉じられました');
    } else if (topic === T.state && d) { tvState = d; stateListeners.forEach((f) => f(d)); }
  });
  bus.on('error', (e) => log('中継エラー:', e.message));
}
function send(cmd) { if (bus && bus.connected) bus.publish(T.cmd, JSON.stringify(Object.assign({ from: 'cast' }, cmd))); }
function waitState(pred, ms) {
  return new Promise((resolve) => {
    const f = (s) => { if (pred(s)) { stateListeners.delete(f); clearTimeout(t); resolve(s); } };
    const t = setTimeout(() => { stateListeners.delete(f); resolve(null); }, ms);
    stateListeners.add(f);
  });
}

// ---- yt-cast-receiver のプレイヤー：命令を受信画面へ転送 ----
class NageruPlayer extends Player {
  constructor() { super(); this.currentId = ''; this.vol = { level: 100, muted: false }; }

  async doPlay(video, position) {
    this.currentId = video.id;
    log('▶ 再生:', video.id, position ? `(${Math.round(position)}秒から)` : '');
    if (!tvOnline) log('⚠ 受信画面が開いていません。ブラウザで受信画面を開いてください:', tvUrl());
    send({ t: 'load', url: `https://www.youtube.com/watch?v=${video.id}${position ? `&t=${Math.floor(position)}` : ''}` });
    // 受信画面で読み込みが始まるのを少し待つ（来なくても再生扱いにする）
    await waitState((s) => s.vid === video.id && s.dur > 0, 8000);
    send({ t: 'vol', v: this.vol.level }); send({ t: 'mute', m: this.vol.muted });
    return true;
  }
  async doPause() { send({ t: 'pause' }); return true; }
  async doResume() { send({ t: 'play' }); return true; }
  async doStop() { this.currentId = ''; send({ t: 'stop' }); return true; }
  async doSeek(position) { send({ t: 'seek', to: position }); return true; }
  async doSetVolume(volume) {
    this.vol = { level: volume.level, muted: volume.muted };
    send({ t: 'vol', v: volume.level }); send({ t: 'mute', m: volume.muted });
    return true;
  }
  async doGetVolume() {
    if (tvState && typeof tvState.vol === 'number') return { level: tvState.vol, muted: !!tvState.muted };
    return this.vol;
  }
  async doGetPosition() { return (tvState && tvState.vid === this.currentId && tvState.time) || 0; }
  async doGetDuration() { return (tvState && tvState.vid === this.currentId && tvState.dur) || 0; }
}

const player = new NageruPlayer();

// 受信画面側での変化（スマホのリモコン操作・再生終了など）をYouTubeアプリへ伝える
let lastEndedFor = '';
stateListeners.add(async (s) => {
  try {
    const st = player.status;
    if (st === PLAYER_STATUSES.LOADING) return;
    if (!player.currentId) return;
    if (s.mode === 'idle') {
      if (st !== PLAYER_STATUSES.STOPPED && st !== PLAYER_STATUSES.IDLE) { player.currentId = ''; await player.notifyExternalStateChange(PLAYER_STATUSES.STOPPED); }
      return;
    }
    if (s.vid !== player.currentId) return; // 共有メニューなど別ルートで別の動画が流れている
    if (s.ended && lastEndedFor !== s.vid) {
      lastEndedFor = s.vid; log('■ 再生終了 → 次の動画へ');
      await player.pause(); await player.next();
      return;
    }
    if (!s.ended) lastEndedFor = '';
    if (s.paused === true && st === PLAYER_STATUSES.PLAYING) await player.notifyExternalStateChange(PLAYER_STATUSES.PAUSED);
    else if (s.paused === false && st === PLAYER_STATUSES.PAUSED) await player.notifyExternalStateChange(PLAYER_STATUSES.PLAYING);
  } catch (e) { log('状態の同期に失敗:', e.message); }
});

function tvUrl() { return new URL(`tv.html?code=${cfg.code}`, cfg.siteUrl).href; }

// キャスト接続情報の保存先（標準の保存処理は起動直後に失敗することがあるため、単純なJSONファイルにする）
class FileStore extends DataStore {
  constructor(file) { super(); this.file = file; try { this.data = JSON.parse(fs.readFileSync(file, 'utf8')); } catch { this.data = {}; } }
  async set(key, value) { this.data[key] = value; fs.writeFileSync(this.file, JSON.stringify(this.data)); }
  async get(key) { return this.data[key] ?? null; }
  async clear() { this.data = {}; fs.writeFileSync(this.file, '{}'); }
}

const receiver = new YouTubeCastReceiver(player, {
  dataStore: new FileStore(path.join(DIR, 'cast-data.json')),
  device: { name: cfg.name, screenName: cfg.name, brand: 'Nageru', model: 'PC' },
  dial: { port: cfg.port },
  logLevel: process.env.NAGERU_DEBUG ? LOG_LEVELS.DEBUG : LOG_LEVELS.WARN,
});
receiver.on('senderConnect', (s) => log(`📱 ${s.name || 'スマホ'} がキャストを開始しました`));
receiver.on('senderDisconnect', (s) => log(`📱 ${s.name || 'スマホ'} のキャストが終わりました`));
receiver.on('error', (e) => log('キャスト受信エラー:', e.message));

connectBus();
if (process.env.NAGERU_TEST) { globalThis.__nageru = { player, cfg }; }
try {
  if (!process.env.NAGERU_TEST) await receiver.start();
} catch (e) {
  log('キャスト受信を開始できませんでした:', e.message);
  if (/EADDRINUSE/.test(String(e))) log(`ポート ${cfg.port} が使用中です。config.json の "port" を別の番号（例: 3123）に変えてください。`);
  process.exit(1);
}
console.log('');
console.log('==================================================');
console.log(` ナゲル キャスト受信中：「${cfg.name}」`);
console.log(' YouTubeアプリのキャストボタンから選べます');
console.log(` 受信画面: ${tvUrl()}`);
console.log(' このウィンドウを閉じると止まります');
console.log('==================================================');
console.log('');

if (cfg.openBrowser) {
  const u = tvUrl();
  const cmd = process.platform === 'win32' ? `start "" "${u}"` : process.platform === 'darwin' ? `open "${u}"` : `xdg-open "${u}"`;
  exec(cmd, () => {});
}

async function shutdown() {
  log('終了します…');
  try { await receiver.stop(); } catch {}
  try { bus && bus.end(true); } catch {}
  process.exit(0);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
