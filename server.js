const express = require('express');
const multer = require('multer');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { spawn } = require('child_process');
const { Readable } = require('stream');
const http = require('http');
const https = require('https');
const { MsEdgeTTS, OUTPUT_FORMAT } = require('msedge-tts');

const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const UP = path.join(DATA, 'uploads');
const BIN = path.join(DATA, 'bin');
const DB = path.join(DATA, 'db.json');

fs.mkdirSync(UP, { recursive: true });
fs.mkdirSync(BIN, { recursive: true });

const IS_WIN = process.platform === 'win32';
const YTDLP_PATH = path.join(BIN, IS_WIN ? 'yt-dlp.exe' : 'yt-dlp');
const YTDLP_URL = IS_WIN
  ? 'https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp.exe'
  : 'https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp_linux';

let s = {
  pass: '1507',
  on: true,
  offMsg: 'Yayınımıza kısa bir ara verdik. Çok yakında tekrar sizlerleyiz.',
  ticker: 'Kozağaç FM — Burdur, Çavdır ve Kozağaç’ın Sesi • 7/24 Kesintisiz Canlı Yayın • Her Saat Başı Haber Bülteni ve Hava Durumu',
  auto: true,
  news: true,
  autoAd: true,
  voice: 'gemini:Kore',
  geminiKey: '',
  rate: 1,
  vol: 1,
  duck: 0.15,
  requests: true,
  logo: '/logo.svg',
  jingle: '',
  tracks: [],
  queue: [],
  inbox: [],
  readNews: [],
  autoPicked: [],
  history: [],
  recentIds: [],
  greetings: [],
  relay: null
};

try {
  Object.assign(s, JSON.parse(fs.readFileSync(DB, 'utf8')));
  if (!Array.isArray(s.readNews)) s.readNews = [];
  if (!Array.isArray(s.autoPicked)) s.autoPicked = [];
  if (!Array.isArray(s.history)) s.history = [];
  if (!Array.isArray(s.recentIds)) s.recentIds = [];
  if (!Array.isArray(s.greetings)) s.greetings = [];
} catch (e) {
  if (e.code !== 'ENOENT') console.error('Veritabanı okunamadı:', e.message);
}

const save = () => {
  try {
    fs.writeFileSync(DB + '.tmp', JSON.stringify(s, null, 2));
    fs.renameSync(DB + '.tmp', DB);
  } catch (e) {
    console.error('Veritabanı kaydedilemedi:', e.message);
  }
};

const uid = () => crypto.randomBytes(6).toString('hex');
let now = null;
let ann = null;
let busy = false;
let seeding = false;
let discovering = false;
let lastHour = '';
let statusNote = '';
let likes = 0;
let tracksPlayed = 0;
let likedIps = new Set();
let weatherCache = { at: 0, data: null };

const clients = new Set();

function pub() {
  const upcoming = s.queue
    .map(id => s.tracks.find(t => t.id === id))
    .filter(Boolean)
    .slice(0, 6)
    .map(t => ({ id: t.id, title: t.title, artist: t.artist, dur: t.dur }));

  return {
    time: Date.now(),
    listeners: clients.size,
    on: s.on,
    offMsg: s.offMsg,
    ticker: s.ticker,
    requests: s.requests,
    news: s.news,
    logo: s.logo,
    jingle: s.jingle,
    vol: s.vol,
    rate: s.rate,
    duck: s.duck,
    seeding,
    statusNote,
    likes,
    weather: weatherCache.data,
    upcoming,
    history: (s.history || []).slice(0, 6),
    greetings: (s.greetings || []).slice(0, 5),
    relay: s.relay || null,
    now: s.on ? now : null,
    ann: s.on && ann && Date.now() - ann.at < 120000 ? { id: ann.id, text: ann.text, at: ann.at } : null
  };
}

function broadcast() {
  const payload = `data: ${JSON.stringify(pub())}\n\n`;
  for (const res of clients) {
    try { res.write(payload); } catch {}
  }
}

let ytdlpReady = null;
async function ensureYtDlp() {
  if (fs.existsSync(YTDLP_PATH) && fs.statSync(YTDLP_PATH).size > 1000000) {
    return YTDLP_PATH;
  }
  if (!ytdlpReady) {
    ytdlpReady = (async () => {
      console.log('Ses motoru (yt-dlp) indiriliyor, lütfen bekleyin...');
      statusNote = 'Ses motoru hazırlanıyor...';
      broadcast();
      const res = await fetch(YTDLP_URL, { redirect: 'follow' });
      if (!res.ok) throw new Error('yt-dlp indirilemedi: ' + res.status);
      const buf = Buffer.from(await res.arrayBuffer());
      fs.writeFileSync(YTDLP_PATH, buf);
      if (!IS_WIN) fs.chmodSync(YTDLP_PATH, 0o755);
      console.log('Ses motoru hazır!');
      statusNote = '';
      broadcast();
      return YTDLP_PATH;
    })().catch(e => {
      ytdlpReady = null;
      statusNote = '';
      broadcast();
      throw e;
    });
  }
  return ytdlpReady;
}

function runYtDlp(args, timeoutMs = 45000) {
  return new Promise((resolve, reject) => {
    const p = spawn(YTDLP_PATH, args, { windowsHide: true });
    let out = '', err = '', done = false;
    const timer = setTimeout(() => {
      if (!done) {
        done = true;
        try { p.kill('SIGKILL'); } catch {}
        reject(new Error('İndirme zaman aşımına uğradı.'));
      }
    }, timeoutMs);
    p.stdout.on('data', d => out += d.toString('utf8'));
    p.stderr.on('data', d => err += d.toString('utf8'));
    p.on('error', e => {
      if (!done) { done = true; clearTimeout(timer); reject(e); }
    });
    p.on('close', code => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      if (code === 0) resolve(out);
      else reject(new Error(err.trim() || `yt-dlp çıkış kodu: ${code}`));
    });
  });
}

const COOKIES_PATH = path.join(DATA, 'cookies.txt');
if (process.env.YOUTUBE_COOKIES && process.env.YOUTUBE_COOKIES.trim()) {
  try { fs.writeFileSync(COOKIES_PATH, process.env.YOUTUBE_COOKIES.trim()); } catch {}
}

async function getYouTubeTitle(url) {
  try {
    const r = await fetch('https://www.youtube.com/oembed?url=' + encodeURIComponent(url) + '&format=json', { signal: AbortSignal.timeout(5000) });
    if (r.ok) {
      const j = await r.json();
      return (j.title || '').trim();
    }
  } catch {}
  return '';
}

const JUNK_WORDS = /\b(remix|trap|drill|rap|hiphop|hip-hop|techno|house|dj|beat|type beat|phonk|nightcore|slowed|reverb|karaoke|podcast|haber|reklam|mixtape|club|edm|dubstep|lo-fi|lofi|tiktok|sehabe|norm ender|ceza|sagopa|ezhel|uzi|lvbel|c5|çakal|cakal|reynmen|gazapizm|no\.1|hidra|allame|contra|massaka|şanışer|saniser|konser|concert|live at|freestyle|diss|feat|ft\.|pop|rock|metal|standup)\b/i;

// Şehir adları tek başına yetmez; mutlaka gerçek halk müziği türü, enstrümanı veya yöre sanatçısı geçmeli
const STRICT_FOLK_WORDS = /(cura|sipsi|bağlama|baglama|saz|türkü|turku|uzun hava|gurbet havas|bozlak|zeybek|teke zortlat|boğaz havas|bogaz havas|yayla yollar|sabri özdemir|sabri ozdemir|hayri dev|özay gönlüm|ozay gonlum|kadir türen|kadir turen|ramazan güngör|ramazan gungor|talip özkan|talip ozkan|sümer ezgü|sumer ezgu|ferhat erdem|salih urhan|tepeli hasan|uğur önür|ugur onur|hamdi özbay|hamdi ozbay|hisarlı ahmet|hisarli ahmet|neşet ertaş|neset ertas|muharrem ertaş|muharrem ertas|hacı taşan|haci tasan|çekiç ali|cekic ali|mahalli|oyun havas|serenler|kerimoğlu|kerimoglu|harmandalı|harmandali|dirmilcik)/i;

let aiKeyInvalid = false;

async function aiPickBestTrack(query, candidates) {
  const apiKey = (s.geminiKey || process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey || aiKeyInvalid || !candidates.length) return null;
  try {
    const listText = candidates.map((c, i) =>
      `${i + 1}. Başlık: "${c.title}" | Yükleyen: "${c.uploader || c.channel || '-'}" | Süre: ${Math.round(Number(c.duration) || 0)}sn`
    ).join('\n');

    const prompt =
      `Sen Kozağaç FM (Burdur, Çavdır, Kozağaç, Teke ve Ege Yöresi halk müziği radyosu) yapay zeka müzik direktörüsün.\n` +
      `Aranan ifade: "${query}"\n` +
      `Aşağıdaki SoundCloud sonuçlarından SADECE gerçek yöresel Türk halk müziği (cura, sipsi, bağlama, gurbet havası, uzun hava, türkü, zeybek, bozlak) olan EN UYGUN 1 tanesini seç.\n` +
      `KESİN KURALLAR:\n` +
      `- Rap, pop, konser kaydı (örn. "Sehabe at Muğla Fethiye"), remix, DJ, sohbet veya halk müziği olmayan hiçbir kaydı SEÇME.\n` +
      `- Hiçbiri gerçek halk müziği/türkü/cura değilse sadece 0 yaz.\n` +
      `- Sadece seçtiğin tek bir sayıyı yaz (örnek: 2 veya 0). Başka hiçbir kelime yazma.\n\n` +
      listText;

    const r = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${encodeURIComponent(apiKey)}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ contents: [{ parts: [{ text: prompt }] }] }),
      signal: AbortSignal.timeout(7000)
    });
    if (!r.ok) {
      if (r.status === 400 || r.status === 401 || r.status === 403) {
        aiKeyInvalid = true;
        console.error('Gemini API anahtarı geçersiz (HTTP ' + r.status + '). Yerel halk müziği filtresi kullanılacak.');
      }
      return null;
    }
    const j = await r.json();
    const txt = j?.candidates?.[0]?.content?.parts?.[0]?.text?.trim() || '';
    const m = txt.match(/\d+/);
    if (!m) return null;
    const idx = parseInt(m[0], 10);
    if (idx === 0) return { rejected: true };
    if (idx >= 1 && idx <= candidates.length) return { chosen: candidates[idx - 1] };
    return null;
  } catch (e) {
    console.error('AI parça doğrulama hatası:', e.message);
    return null;
  }
}

async function pickFreshSoundCloudUrl(query) {
  try {
    const out = await runYtDlp([
      '--flat-playlist',
      '--no-warnings',
      '--socket-timeout', '8',
      '--dump-json',
      `scsearch6:${query}`
    ], 15000);
    const items = out.trim().split(/\r?\n/).map(l => {
      try { return JSON.parse(l); } catch { return null; }
    }).filter(Boolean);

    const basicClean = items.filter(it => {
      const dur = Number(it.duration) || 0;
      if (dur > 0 && (dur < 55 || dur > 900)) return false;
      const title = String(it.title || '');
      const uploader = String(it.uploader || it.channel || '');
      const hay = (title + ' ' + uploader).toLowerCase();
      if (JUNK_WORDS.test(hay)) return false;
      const norm = normTitle(title);
      if (norm && s.tracks.some(t => normTitle(t.title) === norm)) return false;
      return Boolean(it.url || it.webpage_url);
    });

    if (!basicClean.length) return null;

    // 1. Öncelik: Yapay Zeka (Gemini) ile gerçek halk müziği seçimi ve denetimi
    const aiRes = await aiPickBestTrack(query, basicClean.slice(0, 6));
    if (aiRes?.rejected) return null;
    if (aiRes?.chosen) {
      const chosen = aiRes.chosen;
      return {
        url: chosen.webpage_url || chosen.url,
        title: chosen.title || '',
        artist: chosen.uploader || chosen.channel || '',
        dur: Math.round(Number(chosen.duration) || 0)
      };
    }

    // 2. Yedek (AI anahtarı yoksa veya geçersizse): Sadece gerçek türkü/cura/sanatçı adı geçenleri kabul et
    const strict = basicClean.filter(it => {
      const hay = (String(it.title || '') + ' ' + String(it.uploader || it.channel || '')).toLowerCase();
      return STRICT_FOLK_WORDS.test(hay);
    });
    if (!strict.length) return null;

    strict.sort((a, b) => (Number(b.view_count || b.like_count || 0)) - (Number(a.view_count || a.like_count || 0)));
    const chosen = strict[Math.floor(Math.random() * Math.min(3, strict.length))];
    return {
      url: chosen.webpage_url || chosen.url,
      title: chosen.title || '',
      artist: chosen.uploader || chosen.channel || '',
      dur: Math.round(Number(chosen.duration) || 0)
    };
  } catch {
    return null;
  }
}

async function downloadYouTubeTrack(input, customTitle = '', customArtist = '') {
  await ensureYtDlp();
  const rawInput = input.trim();
  const isUrl = /^https?:\/\//i.test(rawInput);
  const isYouTubeUrl = /youtube\.com|youtu\.be/i.test(rawInput);
  const id = uid();
  const outTpl = path.join(UP, `${id}.%(ext)s`);

  const baseArgs = [
    '--no-playlist',
    '--no-warnings',
    '--socket-timeout', '12',
    '-f', 'http_mp3_1_0/bestaudio[ext=mp3]/bestaudio[ext=m4a]/bestaudio[protocol^=http][ext!=opus][ext!=ogg]/bestaudio/best',
    '--max-filesize', '25M',
    '--print-json',
    '-o', outTpl
  ];

  const hasCookies = fs.existsSync(COOKIES_PATH);
  const cookieArgs = hasCookies ? ['--cookies', COOKIES_PATH] : [];

  const attempts = [];
  let pickedMeta = null;

  if (isUrl) {
    if (hasCookies || !isYouTubeUrl) {
      attempts.push([...baseArgs, ...cookieArgs, rawInput]);
    }
    if (isYouTubeUrl) {
      const ytTitle = customTitle.trim() || await getYouTubeTitle(rawInput);
      if (ytTitle) {
        pickedMeta = await pickFreshSoundCloudUrl(ytTitle);
        if (pickedMeta?.url) attempts.push([...baseArgs, pickedMeta.url]);
        else attempts.push([...baseArgs, `scsearch1:${ytTitle}`]);
      }
      if (!hasCookies) {
        attempts.push([...baseArgs, '--extractor-args', 'youtube:player_client=android,tv_embedded', rawInput]);
      }
    }
  } else {
    // Önce SoundCloud'dan arşivde olmayan taze bir eser URL'si seç
    pickedMeta = await pickFreshSoundCloudUrl(rawInput);
    if (!pickedMeta) {
      const shortQ = rawInput.split(/\s+/).slice(0, 2).join(' ');
      if (shortQ && shortQ !== rawInput) {
        pickedMeta = await pickFreshSoundCloudUrl(shortQ);
      }
    }
    if (pickedMeta?.url) {
      attempts.push([...baseArgs, pickedMeta.url]);
    }
    if (hasCookies) {
      attempts.push([...baseArgs, ...cookieArgs, '--extractor-args', 'youtube:player_client=android,tv_embedded', `ytsearch1:${rawInput}`]);
    }
    if (!pickedMeta && !hasCookies) {
      throw new Error('Yöreye uygun temiz kayıt bulunamadı: ' + rawInput);
    }
  }

  let out = '';
  let lastErr = null;
  for (const args of attempts) {
    try {
      out = await runYtDlp(args);
      lastErr = null;
      break;
    } catch (e) {
      const downloaded = fs.readdirSync(UP).filter(f => f.startsWith(id + '.') && !f.endsWith('.part'));
      if (downloaded.length) {
        lastErr = null;
        break;
      }
      lastErr = e;
    }
  }

  const files = fs.readdirSync(UP).filter(f => f.startsWith(id + '.') && !f.endsWith('.part'));
  if (!files.length) {
    if (lastErr) throw lastErr;
    throw new Error('Ses dosyası oluşturulamadı.');
  }
  const filename = files[0];

  let info = {};
  try {
    const lines = out.trim().split(/\r?\n/).filter(l => l.trim().startsWith('{'));
    if (lines.length) info = JSON.parse(lines[lines.length - 1]);
  } catch {}

  const title = customTitle.trim() || info.title || pickedMeta?.title || rawInput.slice(0, 60) || 'Kozağaç FM Eseri';
  const artist = customArtist.trim() || info.uploader || info.channel || pickedMeta?.artist || 'Burdur / Ege Yöresi';
  const dur = Math.round(Number(info.duration) || Number(pickedMeta?.dur) || 0);

  // Aynı eser zaten arşivde varsa indirilen kopyayı sil
  const normNew = normTitle(title);
  if (!isUrl && normNew && s.tracks.some(t => normTitle(t.title) === normNew)) {
    try { fs.unlinkSync(path.join(UP, filename)); } catch {}
    throw new Error('Aynı eser zaten arşivde mevcut: ' + title);
  }

  return {
    id,
    type: 'file',
    url: '/media/' + filename,
    title,
    artist,
    dur,
    local: true
  };
}

const DEFAULT_LOCAL_SONGS = [
  'Sabri Özdemir cura',
  'Sabri Özdemir Burdur',
  'Hayri Dev cura gurbet havası',
  'Ramazan Güngör cura',
  'Kadir Türen Burdur gurbet havası',
  'Burdur Çavdır Kozağaç cura',
  'Özay Gönlüm uzun hava',
  'Sümer Ezgü Burdur türküsü',
  'Ferhat Erdem sipsi cura',
  'Uğur Önür Teke yöresi'
];

const EXTRA_REGIONAL_POOL = [
  'Sabri Özdemir uzun hava',
  'Sabri Özdemir gurbet havası',
  'Sabri Özdemir Teke yöresi',
  'Hayri Dev uzun hava',
  'Hayri Dev Çameli cura',
  'Ramazan Güngör gurbet havası',
  'Kadir Türen Burdur',
  'Dirmil sipsi cura havası',
  'Gölhisar Burdur cura',
  'Çavdır Burdur türküsü',
  'Teke yöresi cura uzun hava',
  'Teke yöresi boğaz havası',
  'Tepeli Hasan Burdur',
  'Salih Urhan Burdur',
  'Ahmet Turgut Burdur',
  'Hüseyin Demir Burdur',
  'Burdur Serenler zeybeği',
  'Burdur Dirmilcikden gider yaylanın yolu',
  'Özay Gönlüm Denizli cura',
  'Talip Özkan Ege bağlama',
  'Hamdi Özbay Fethiye gurbet havası',
  'Acıpayam Denizli cura',
  'Fethiye Muğla gurbet havası',
  'Sümer Ezgü Yayla Yolları',
  'Uğur Önür Burdur türküsü',
  'Neşet Ertaş bozlak uzun hava'
];

const FAST_START_QUERIES = [
  'Sabri Özdemir',
  'Hayri Dev',
  'Özay Gönlüm',
  'Sümer Ezgü',
  'Uğur Önür',
  'Ramazan Güngör',
  'Talip Özkan',
  'Neşet Ertaş bozlak'
];

async function seedDefaultSongs() {
  if (seeding) return;
  seeding = true;
  statusNote = 'Burdur ve Teke Yöresi başlangıç arşivi hazırlanıyor...';
  broadcast();
  try {
    await ensureYtDlp();
    // İlk 3 aramayı SoundCloud'da kesin ve hızlı bulunan yöre ustalarından rastgele seç ki yayın 10 saniyede başlasın
    const fastPool = [...FAST_START_QUERIES];
    for (let i = fastPool.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [fastPool[i], fastPool[j]] = [fastPool[j], fastPool[i]];
    }
    const restPool = [...DEFAULT_LOCAL_SONGS, ...EXTRA_REGIONAL_POOL];
    for (let i = restPool.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [restPool[i], restPool[j]] = [restPool[j], restPool[i]];
    }
    const picked = [...fastPool.slice(0, 3), ...restPool.slice(0, 7)];

    for (let i = 0; i < picked.length; i++) {
      const q = picked[i];
      if (s.autoPicked.includes(q)) continue;
      try {
        statusNote = `Yöre arşivi hazırlanıyor (${i + 1}/${picked.length})...`;
        broadcast();
        const track = await downloadYouTubeTrack(q);
        s.tracks.push(track);
        s.queue.push(track.id);
        s.autoPicked.push(q);
        save();
        if (!now && s.on) {
          statusNote = '';
          await next();
        } else {
          broadcast();
        }
      } catch (e) {
        console.error('Başlangıç eseri indirilemedi:', q, e.message);
      }
    }
  } catch (e) {
    console.error('Otomatik arşiv doldurma hatası:', e.message);
  } finally {
    seeding = false;
    statusNote = '';
    broadcast();
  }
}

async function discoverNewRegionalSong() {
  if (discovering || seeding) return null;
  discovering = true;
  try {
    const apiKey = (s.geminiKey || process.env.GEMINI_API_KEY || '').trim();
    const existingTitles = s.tracks.map(t => t.title).slice(-40);
    let query = '';

    if (apiKey) {
      try {
        const prompt =
          `Sen Burdur, Çavdır, Kozağaç, Dirmil, Gölhisar ve Teke Yöresi halk müziği konusunda uzman bir radyo müzik direktörüsün.\n` +
          `SoundCloud'da kolayca bulunabilecek, daha önce çalmadığımız YENİ, GERÇEK ve SEVİLEN bir Kozağaç / Çavdır / Burdur / Teke Yöresi eseri (özellikle Sabri Özdemir, Hayri Dev, Ramazan Güngör, Kadir Türen, Özay Gönlüm, Sümer Ezgü, Ferhat Erdem, Uğur Önür, Tepeli Hasan, Salih Urhan, Hamdi Özbay gibi mahalli sanatçıların CURA, SİPSİ, GURBET HAVASI, BOĞAZ HAVASI veya TÜRKÜ kayıtları) öner.\n` +
          `Daha önce çalınanlar (bunları KESİNLİKLE tekrar önerme):\n${existingTitles.join(', ')}\n\n` +
          `Sadece 2-4 kelimelik net arama terimini tek satırda yaz (örnek: "Sabri Özdemir cura" veya "Hayri Dev gurbet havası"). Başka hiçbir açıklama yazma.`;

        const r = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${encodeURIComponent(apiKey)}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ contents: [{ parts: [{ text: prompt }] }] }),
          signal: AbortSignal.timeout(10000)
        });
        if (r.ok) {
          const j = await r.json();
          const cand = j?.candidates?.[0]?.content?.parts?.[0]?.text?.trim().replace(/["'*\n\r]/g, '');
          if (cand && cand.length > 3 && cand.length < 90) query = cand;
        }
      } catch (e) {
        console.error('Yeni şarkı seçimi hatası:', e.message);
      }
    }

    if (!query) {
      let remaining = EXTRA_REGIONAL_POOL.filter(q => !s.autoPicked.includes(q));
      if (!remaining.length) {
        s.autoPicked = [];
        remaining = EXTRA_REGIONAL_POOL;
      }
      query = remaining[Math.floor(Math.random() * remaining.length)];
    }

    if (!query) return null;

    const track = await downloadYouTubeTrack(query);
    s.tracks.push(track);
    s.queue.push(track.id);
    s.autoPicked.push(query);
    if (s.autoPicked.length > 100) s.autoPicked = s.autoPicked.slice(-100);
    save();
    broadcast();
    return track;
  } catch (e) {
    console.error('Yeni yöre eseri indirilemedi:', e.message);
    return null;
  } finally {
    discovering = false;
  }
}

let refilling = false;
async function ensureQueueBuffer(targetQueueSize = 6) {
  if (refilling || seeding) return;
  refilling = true;
  try {
    let tries = 0;
    while (s.auto && s.queue.length < targetQueueSize && tries < 10) {
      tries++;
      const track = await discoverNewRegionalSong();
      if (!track) continue;
      if (!now && s.on) await next();
    }
  } finally {
    refilling = false;
  }
}

async function works(t) {
  if (!t) return false;
  if (t.url.startsWith('/media/')) {
    return fs.existsSync(path.join(UP, path.basename(t.url)));
  }
  try {
    const r = await fetch(t.url, { headers: { Range: 'bytes=0-1' }, signal: AbortSignal.timeout(6000) });
    r.body?.cancel();
    return r.ok && /audio|mpeg|ogg|aac|wav|mp4|webm|octet/i.test(r.headers.get('content-type') || '');
  } catch {
    return false;
  }
}

function makeRelayNow() {
  if (!s.relay || !s.relay.url) return null;
  const label = s.relay.name + (s.relay.freq ? ` (${s.relay.freq})` : '');
  return {
    track: {
      id: 'relay_' + crypto.createHash('md5').update(s.relay.url).digest('hex').slice(0, 8),
      type: 'relay',
      url: '/api/relay-stream?v=' + Date.now(),
      title: label,
      artist: 'Canlı Radyo Bağlantısı',
      dur: 0,
      local: false
    },
    start: Date.now()
  };
}

async function next(forced) {
  if (s.relay && !forced) {
    now = makeRelayNow();
    broadcast();
    return;
  }
  if (busy) return;
  busy = true;
  try {
    const prevTrack = now?.track || null;
    const last = prevTrack?.id;
    if (last && !s.recentIds.includes(last)) {
      s.recentIds.push(last);
    }
    let t = null;
    now = null;
    for (let i = 0; i < 15 && !t; i++) {
      let c = forced || s.tracks.find(x => x.id === s.queue.shift());
      forced = null;
      if (!c && s.auto) {
        let p = s.tracks.filter(x => x.local);
        if (!p.length) p = s.tracks;
        const maxRecent = Math.max(1, Math.min(10, p.length - 1));
        if (s.recentIds.length > maxRecent) {
          s.recentIds = s.recentIds.slice(-maxRecent);
        }
        let fresh = p.filter(x => !s.recentIds.includes(x.id) && x.id !== last);
        if (!fresh.length) {
          s.recentIds = last ? [last] : [];
          fresh = p.length > 1 ? p.filter(x => x.id !== last) : p;
        }
        c = fresh[Math.floor(Math.random() * fresh.length)];
      }
      if (c && await works(c)) t = c;
    }
    if (prevTrack && (!t || prevTrack.id !== t.id)) {
      s.history = [{ title: prevTrack.title, artist: prevTrack.artist, at: Date.now() }, ...(s.history || [])].slice(0, 12);
    }
    if (t) {
      now = { track: t, start: Date.now() };
      s.recentIds = [...s.recentIds.filter(id => id !== t.id), t.id].slice(-12);
      likes = 0;
      likedIps.clear();
      tracksPlayed++;
      if (s.autoAd !== false && tracksPlayed % 5 === 0) {
        setTimeout(() => producerAd(false), 1500);
      }
    }
    save();
    broadcast();

    if (s.auto && s.queue.length <= 3 && !seeding && !refilling) {
      ensureQueueBuffer(6);
    }
  } finally {
    busy = false;
  }
}

function normTitle(str) {
  return String(str || '').toLowerCase().replace(/[^a-zçğıöşü0-9]/g, '').slice(0, 60);
}

async function headlines(q, limitCount = 8) {
  const u = 'https://news.google.com/rss' + (q ? '/search?q=' + encodeURIComponent(q + ' when:2d') + '&' : '?') + 'hl=tr&gl=TR&ceid=TR:tr';
  try {
    const x = await (await fetch(u, { signal: AbortSignal.timeout(8000) })).text();
    return [...x.matchAll(/<item>[\s\S]*?<title>([\s\S]*?)<\/title>/g)]
      .slice(0, limitCount)
      .map(m => m[1]
        .replace(/<!\[CDATA\[|\]\]>/g, '')
        .replace(/&quot;/g, '"')
        .replace(/&#39;|&apos;/g, "'")
        .replace(/&amp;/g, '&')
        .replace(/\s*[-–—|]\s*[^-–—|]+$/, '')
        .trim());
  } catch {
    return [];
  }
}

function wmoText(code) {
  if (code === 0) return 'açık ve güneşli';
  if (code <= 2) return 'az bulutlu';
  if (code === 3) return 'çok bulutlu';
  if (code <= 48) return 'sisli ve puslu';
  if (code <= 57) return 'hafif çiseleyen yağışlı';
  if (code <= 67) return 'yağmurlu';
  if (code <= 77) return 'kar yağışlı';
  if (code <= 82) return 'sağanak yağışlı';
  if (code <= 86) return 'kar sağanaklı';
  return 'gök gürültülü sağanak yağışlı';
}

function wmoIcon(code) {
  if (code === 0) return '☀️';
  if (code <= 2) return '🌤️';
  if (code === 3) return '☁️';
  if (code <= 48) return '🌫️';
  if (code <= 67) return '🌧️';
  if (code <= 77) return '❄️';
  if (code <= 86) return '🌦️';
  return '⛈️';
}

async function fetchWeatherFromGemini() {
  const apiKey = (s.geminiKey || process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey || aiKeyInvalid) return null;
  try {
    const prompt =
      `Burdur/Çavdır/Kozağaç ve Burdur Merkez için şu anki güncel hava durumunu ve 3 günlük tahmini araştır.\n` +
      `SADECE aşağıdaki geçerli JSON formatında yanıt ver, başka hiçbir açıklama veya markdown ekleme:\n` +
      `{"kozagac":{"temp":10,"feels":9,"hum":65,"sky":"az bulutlu","icon":"🌤️","wind":12,"max":14,"min":4,"sunrise":"07:50","sunset":"17:45","tomSky":"parçalı bulutlu","tomMax":13,"tomMin":3,"days":[{"label":"Bugün","icon":"🌤️","sky":"az bulutlu","min":4,"max":14},{"label":"Yarın","icon":"⛅","sky":"parçalı bulutlu","min":3,"max":13},{"label":"Ertesi Gün","icon":"☀️","sky":"açık","min":2,"max":15}]},"burdur":{"temp":11,"feels":10,"hum":60,"wind":10,"sky":"az bulutlu","icon":"🌤️","max":15,"min":5}}`;

    const r = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${encodeURIComponent(apiKey)}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        contents: [{ parts: [{ text: prompt }] }],
        tools: [{ google_search: {} }]
      }),
      signal: AbortSignal.timeout(12000)
    });
    if (!r.ok) {
      if (r.status === 400 || r.status === 401 || r.status === 403) aiKeyInvalid = true;
      return null;
    }
    const j = await r.json();
    const txt = j?.candidates?.[0]?.content?.parts?.map(p => p.text || '').join('') || '';
    const m = txt.match(/\{[\s\S]*\}/);
    if (!m) return null;
    const parsed = JSON.parse(m[0]);
    if (parsed?.kozagac && parsed?.burdur) {
      parsed.updatedAt = Date.now();
      return parsed;
    }
  } catch (e) {
    console.error('Gemini hava durumu hatası:', e.message);
  }
  return null;
}

async function fetchWeatherFromWttr() {
  try {
    const [kRes, bRes] = await Promise.all([
      fetch('https://wttr.in/37.16,29.69?format=j1', { headers: { 'User-Agent': 'curl/7.88.1' }, signal: AbortSignal.timeout(8000) }),
      fetch('https://wttr.in/Burdur,Turkey?format=j1', { headers: { 'User-Agent': 'curl/7.88.1' }, signal: AbortSignal.timeout(8000) })
    ]);
    if (!kRes.ok || !bRes.ok) return null;
    const k = await kRes.json();
    const b = await bRes.json();
    const kc = k.current_condition?.[0];
    const bc = b.current_condition?.[0];
    if (!kc || !bc) return null;
    const dayLabels = ['Bugün', 'Yarın', 'Ertesi Gün'];
    const mapDesc = d => {
      const s0 = String(d || '').toLowerCase();
      if (s0.includes('sun') || s0.includes('clear')) return ['açık ve güneşli', '☀️'];
      if (s0.includes('partly')) return ['az bulutlu', '🌤️'];
      if (s0.includes('cloud') || s0.includes('overcast')) return ['çok bulutlu', '☁️'];
      if (s0.includes('rain') || s0.includes('shower') || s0.includes('drizzle')) return ['yağmurlu', '🌧️'];
      if (s0.includes('snow') || s0.includes('sleet')) return ['kar yağışlı', '❄️'];
      if (s0.includes('fog') || s0.includes('mist')) return ['sisli ve puslu', '🌫️'];
      return ['parçalı bulutlu', '🌤️'];
    };
    const [kSky, kIcon] = mapDesc(kc.weatherDesc?.[0]?.value);
    const [bSky, bIcon] = mapDesc(bc.weatherDesc?.[0]?.value);
    const kDays = (k.weather || []).slice(0, 3);
    const [tSky] = mapDesc(kDays[1]?.hourly?.[4]?.weatherDesc?.[0]?.value);

    return {
      updatedAt: Date.now(),
      kozagac: {
        temp: Math.round(Number(kc.temp_C) || 0),
        feels: Math.round(Number(kc.FeelsLikeC) || Number(kc.temp_C) || 0),
        hum: Math.round(Number(kc.humidity) || 0),
        sky: kSky,
        icon: kIcon,
        wind: Math.round(Number(kc.windspeedKmph) || 0),
        max: Math.round(Number(kDays[0]?.maxtempC) || Number(kc.temp_C) || 0),
        min: Math.round(Number(kDays[0]?.mintempC) || Number(kc.temp_C) || 0),
        sunrise: kDays[0]?.astronomy?.[0]?.sunrise || '--:--',
        sunset: kDays[0]?.astronomy?.[0]?.sunset || '--:--',
        tomSky: tSky,
        tomMax: Math.round(Number(kDays[1]?.maxtempC) || Number(kc.temp_C) || 0),
        tomMin: Math.round(Number(kDays[1]?.mintempC) || Number(kc.temp_C) || 0),
        days: kDays.map((d, i) => {
          const [ds, di] = mapDesc(d.hourly?.[4]?.weatherDesc?.[0]?.value);
          return {
            label: dayLabels[i] || `Gün ${i + 1}`,
            icon: di,
            sky: ds,
            min: Math.round(Number(d.mintempC) || 0),
            max: Math.round(Number(d.maxtempC) || 0)
          };
        })
      },
      burdur: {
        temp: Math.round(Number(bc.temp_C) || 0),
        feels: Math.round(Number(bc.FeelsLikeC) || Number(bc.temp_C) || 0),
        hum: Math.round(Number(bc.humidity) || 0),
        wind: Math.round(Number(bc.windspeedKmph) || 0),
        sky: bSky,
        icon: bIcon,
        max: Math.round(Number(b.weather?.[0]?.maxtempC) || Number(bc.temp_C) || 0),
        min: Math.round(Number(b.weather?.[0]?.mintempC) || Number(bc.temp_C) || 0)
      }
    };
  } catch (e) {
    console.error('wttr.in hava durumu hatası:', e.message);
    return null;
  }
}

async function refreshWeather(force = false) {
  if (!force && weatherCache.data && Date.now() - weatherCache.at < 15 * 60 * 1000) {
    return weatherCache.data;
  }
  let data = null;

  // 1. Öncelik: Open-Meteo
  try {
    const [kozagacRes, burdurRes] = await Promise.all([
      fetch('https://api.open-meteo.com/v1/forecast?latitude=37.16&longitude=29.69&current=temperature_2m,apparent_temperature,relative_humidity_2m,weather_code,wind_speed_10m&daily=temperature_2m_max,temperature_2m_min,weather_code,sunrise,sunset&timezone=Europe%2FIstanbul&forecast_days=3', { signal: AbortSignal.timeout(10000) }),
      fetch('https://api.open-meteo.com/v1/forecast?latitude=37.72&longitude=30.29&current=temperature_2m,apparent_temperature,relative_humidity_2m,weather_code,wind_speed_10m&daily=temperature_2m_max,temperature_2m_min,weather_code&timezone=Europe%2FIstanbul&forecast_days=2', { signal: AbortSignal.timeout(10000) })
    ]);
    if (kozagacRes.ok && burdurRes.ok) {
      const k = await kozagacRes.json();
      const b = await burdurRes.json();
      if (k?.current && b?.current && k?.daily && b?.daily) {
        const hhmm = iso => (iso && iso.includes('T')) ? iso.split('T')[1].slice(0, 5) : '--:--';
        const dayLabels = ['Bugün', 'Yarın', 'Ertesi Gün'];
        data = {
          updatedAt: Date.now(),
          kozagac: {
            temp: Math.round(k.current.temperature_2m),
            feels: Math.round(k.current.apparent_temperature ?? k.current.temperature_2m),
            hum: Math.round(k.current.relative_humidity_2m ?? 0),
            sky: wmoText(k.current.weather_code),
            icon: wmoIcon(k.current.weather_code),
            wind: Math.round(k.current.wind_speed_10m),
            max: Math.round(k.daily.temperature_2m_max[0]),
            min: Math.round(k.daily.temperature_2m_min[0]),
            sunrise: hhmm(k.daily.sunrise?.[0]),
            sunset: hhmm(k.daily.sunset?.[0]),
            tomSky: wmoText(k.daily.weather_code[1]),
            tomMax: Math.round(k.daily.temperature_2m_max[1]),
            tomMin: Math.round(k.daily.temperature_2m_min[1]),
            days: [0, 1, 2].map(i => ({
              label: dayLabels[i],
              icon: wmoIcon(k.daily.weather_code[i]),
              sky: wmoText(k.daily.weather_code[i]),
              min: Math.round(k.daily.temperature_2m_min[i]),
              max: Math.round(k.daily.temperature_2m_max[i])
            }))
          },
          burdur: {
            temp: Math.round(b.current.temperature_2m),
            feels: Math.round(b.current.apparent_temperature ?? b.current.temperature_2m),
            hum: Math.round(b.current.relative_humidity_2m ?? 0),
            wind: Math.round(b.current.wind_speed_10m ?? 0),
            sky: wmoText(b.current.weather_code),
            icon: wmoIcon(b.current.weather_code),
            max: Math.round(b.daily.temperature_2m_max[0]),
            min: Math.round(b.daily.temperature_2m_min[0])
          }
        };
      }
    }
  } catch (e) {
    console.error('Open-Meteo hava durumu hatası:', e.message);
  }

  // 2. Yedek: wttr.in
  if (!data) data = await fetchWeatherFromWttr();

  // 3. Yedek: Gemini AI (Google Search destekli canlı hava durumu)
  if (!data) data = await fetchWeatherFromGemini();

  if (data) {
    weatherCache = { at: Date.now(), data };
    broadcast();
  }
  return weatherCache.data;
}

async function fetchWeatherScript() {
  const w = await refreshWeather(true);
  if (!w) {
    return 'Şimdi hava durumu. Kozağaç, Çavdır ve Burdur çevresinde mevsim normallerinde bir hava bekleniyor.';
  }
  const k = w.kozagac, b = w.burdur;
  const fallback =
    `Şimdi ise detaylı hava durumu. ` +
    `Kozağaç ve Çavdır çevresinde hava şu an ${k.sky}, sıcaklık ${k.temp} derece, hissedilen ${k.feels} derece, nem oranı yüzde ${k.hum}, rüzgar saatte ${k.wind} kilometre hızla esiyor. ` +
    `Gün içinde en yüksek sıcaklık ${k.max}, gece en düşük ${k.min} derece bekleniyor. ` +
    `Burdur il merkezinde ise hava ${b.sky}, sıcaklık ${b.temp} derece, nem yüzde ${b.hum}; gün içinde en yüksek ${b.max}, en düşük ${b.min} derece ölçülecek. ` +
    `Yarın Kozağaç ve Çavdır genelinde havanın ${k.tomSky}, sıcaklıkların en düşük ${k.tomMin}, en yüksek ${k.tomMax} derece civarında seyretmesi öngörülüyor.`;

  const apiKey = (s.geminiKey || process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey || aiKeyInvalid) return fallback;

  try {
    const prompt =
      `Sen Kozağaç FM radyo spikerisin. Aşağıdaki canlı meteoroloji verilerini kullanarak TRT Radyo üslubunda, doğal ve akıcı 25-30 saniyelik (yaklaşık 60-75 kelime) bir hava durumu bülteni yaz.\n` +
      `Sadece spikerin okuyacağı düz metni yaz; başlık, emoji veya yıldız kullanma.\n` +
      `Veriler: Kozağaç/Çavdır şu an ${k.sky}, ${k.temp}°C (hissedilen ${k.feels}°C), nem %${k.hum}, rüzgar ${k.wind} km/s, gün içi ${k.min}°/${k.max}°C. Yarın ${k.tomSky}, ${k.tomMin}°/${k.tomMax}°C. Burdur merkez şu an ${b.sky}, ${b.temp}°C, nem %${b.hum}, gün içi ${b.min}°/${b.max}°C.`;

    const r = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${encodeURIComponent(apiKey)}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ contents: [{ parts: [{ text: prompt }] }] }),
      signal: AbortSignal.timeout(8000)
    });
    if (r.ok) {
      const j = await r.json();
      const txt = j?.candidates?.[0]?.content?.parts?.[0]?.text?.trim();
      if (txt && txt.length > 30) return txt.replace(/[*#_]/g, '');
    } else if (r.status === 400 || r.status === 401 || r.status === 403) {
      aiKeyInvalid = true;
    }
  } catch (e) {
    console.error('AI hava durumu metni hatası:', e.message);
  }
  return fallback;
}

function announce(text) {
  ann = { id: uid(), text, at: Date.now(), audio: null };
  tts(ann).catch(() => {});
  broadcast();
}

function producerAd(force = false, customText = '') {
  // Otomatik tetiklemede son 90 saniyede başka anons/bülten okunduysa çakışmasın
  if (!force && ann && Date.now() - ann.at < 90000) return;
  if (customText && customText.trim()) {
    return announce(customText.trim().slice(0, 1500));
  }
  const trHour = new Date(Date.now() + 3 * 3600 * 1000).getUTCHours();
  const selam =
    trHour >= 6 && trHour < 12 ? 'Günaydın, hayırlı sabahlar' :
    trHour >= 12 && trHour < 18 ? 'İyi günler' :
    trHour >= 18 && trHour < 23 ? 'İyi akşamlar' : 'İyi geceler';

  const ads = [
    `${selam} sevgili Kozağaç FM dinleyicileri. Burdur, Çavdır ve Kozağaç'ın sesi kesintisiz devam ediyor. Yapımcımız Alperen Kayasuyu sizlere keyifli ve huzurlu dinlemeler diler.`,
    `Kozağaç FM canlı yayınındasınız. ${selam} dileriz. Radyomuzun yapımcısı Alperen Kayasuyu olarak yöremizin en güzel türküleri, uzun havaları ve bozlaklarıyla yanınızdayız. İyi dinlemeler.`,
    `${selam} değerli dostlar. Burdur ve Ege yöresinin eşsiz ezgileriyle Kozağaç FM'desiniz. Yapımcı Alperen Kayasuyu tüm dinleyicilerimize selamlarını iletiyor, iyi dinlemeler diliyor.`,
    `Yöremizin sesi Kozağaç FM 7 gün 24 saat sizlerle. ${selam}, hoş geldiniz. Yapımcımız Alperen Kayasuyu'nun hazırladığı bu özel yayın akışında keyifli dinlemeler dileriz.`
  ];
  const msg = ads[Math.floor(Math.random() * ads.length)];
  announce(msg);
}

async function bulletin() {
  const seen = new Set();
  const prevRead = new Set(s.readNews || []);
  const trTime = new Date(Date.now() + 3 * 3600 * 1000);
  const hh = String(trTime.getUTCHours()).padStart(2, '0');

  const freshPool = [];
  const fallbackPool = [];

  for (const [region, q, cnt] of [
    ['Burdur ve Çavdır', 'Burdur OR Çavdır OR Kozağaç', 8],
    ['Türkiye', '', 12]
  ]) {
    const list = await headlines(q, cnt);
    for (const item of list) {
      const key = normTitle(item);
      if (!key || seen.has(key)) continue;
      seen.add(key);
      if (prevRead.has(key)) fallbackPool.push({ region, title: item, key });
      else freshPool.push({ region, title: item, key });
    }
  }

  const candidates = freshPool.length >= 4 ? freshPool.slice(0, 14) : [...freshPool, ...fallbackPool].slice(0, 14);
  const weatherText = await fetchWeatherScript();
  const apiKey = (s.geminiKey || process.env.GEMINI_API_KEY || '').trim();

  let newsPart = '';
  let pickedKeys = [];

  if (apiKey && candidates.length) {
    try {
      const prompt =
        `Sen TRT Radyo 1 ana haber editörü ve spikerisin.\n` +
        `Aşağıdaki TAZE haber havuzundan en önemli ve birbirinden farklı 4-5 haberi (mümkünse 1-2 tanesi Burdur/Çavdır, gerisi Türkiye gündemi) kendin seç ve tam 1 dakikalık (yaklaşık 130-145 kelime) resmi, akıcı bir radyo haber bülteni yaz.\n` +
        `KURALLAR:\n` +
        `- Açılış cümlesi: "Kozağaç FM saat ${hh} haberleri." olsun.\n` +
        `- ASLA gazete, ajans, site veya kaynak adı söyleme.\n` +
        `- Madde işareti, yıldız veya başlık kullanma; sadece spikerin okuyacağı akıcı paragraf yaz.\n` +
        `- Kapanış cümlesi yazma (hemen ardından hava durumu eklenecek).\n\n` +
        `Taze Haber Havuzu:\n` +
        candidates.map((c, idx) => `${idx + 1}. (${c.region}) ${c.title}`).join('\n');

      const r = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${encodeURIComponent(apiKey)}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ contents: [{ parts: [{ text: prompt }] }] }),
        signal: AbortSignal.timeout(12000)
      });
      if (r.ok) {
        const j = await r.json();
        const txt = j?.candidates?.[0]?.content?.parts?.[0]?.text?.trim();
        if (txt) {
          newsPart = txt.replace(/[*#_]/g, '');
          pickedKeys = candidates.slice(0, 6).map(c => c.key);
        }
      }
    } catch (e) {
      console.error('Haber metni düzenleme hatası:', e.message);
    }
  }

  if (!newsPart) {
    const selected = candidates.slice(0, 5);
    pickedKeys = selected.map(c => c.key);
    newsPart = `Kozağaç FM saat ${hh} haberleri. `;
    if (selected.length) {
      newsPart += selected.map(i => i.title.replace(/[.!?]+$/, '') + '.').join(' ');
    } else {
      newsPart += 'Yurt ve bölge gündeminde öne çıkan gelişmeleri aktarmaya devam ediyoruz.';
    }
  }

  if (pickedKeys.length) {
    s.readNews = [...new Set([...(s.readNews || []), ...pickedKeys])].slice(-60);
    save();
  }

  const fullText = `${newsPart} ${weatherText} Kozağaç FM haber bülteni ve hava durumu sona erdi. İyi dinlemeler dileriz.`;
  announce(fullText);
}

function pcmToWav(pcmBuf, sampleRate = 24000, channels = 1, bitDepth = 16) {
  const header = Buffer.alloc(44);
  const byteRate = sampleRate * channels * (bitDepth / 8);
  const blockAlign = channels * (bitDepth / 8);
  header.write('RIFF', 0);
  header.writeUInt32LE(36 + pcmBuf.length, 4);
  header.write('WAVE', 8);
  header.write('fmt ', 12);
  header.writeUInt32LE(16, 16);
  header.writeUInt16LE(1, 20);
  header.writeUInt16LE(channels, 22);
  header.writeUInt32LE(sampleRate, 24);
  header.writeUInt32LE(byteRate, 28);
  header.writeUInt16LE(blockAlign, 32);
  header.writeUInt16LE(bitDepth, 34);
  header.write('data', 36);
  header.writeUInt32LE(pcmBuf.length, 40);
  return Buffer.concat([header, pcmBuf]);
}

function splitSpeechChunks(text, maxLen = 420) {
  const clean = String(text || '').replace(/\s+/g, ' ').trim();
  if (!clean) return [];
  if (clean.length <= maxLen) return [clean];
  const sentences = clean.match(/[^.!?]+[.!?]*/g) || [clean];
  const chunks = [];
  let cur = '';
  for (const sent of sentences) {
    const part = sent.trim();
    if (!part) continue;
    if ((cur + ' ' + part).trim().length > maxLen) {
      if (cur) chunks.push(cur.trim());
      if (part.length > maxLen) {
        const words = part.split(' ');
        cur = '';
        for (const w of words) {
          if ((cur + ' ' + w).trim().length > maxLen) {
            if (cur) chunks.push(cur.trim());
            cur = w;
          } else {
            cur = (cur + ' ' + w).trim();
          }
        }
      } else {
        cur = part;
      }
    } else {
      cur = (cur + ' ' + part).trim();
    }
  }
  if (cur) chunks.push(cur.trim());
  return chunks;
}

async function geminiTtsChunk(chunkText, voiceName, apiKey) {
  let lastErr;
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const r = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash-preview-tts:generateContent?key=${encodeURIComponent(apiKey)}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          contents: [{ parts: [{ text: `TRT radyo haber spikeri gibi ciddi, akıcı ve doğal Türkçe diksiyonla oku:\n${chunkText}` }] }],
          generationConfig: {
            responseModalities: ['AUDIO'],
            speechConfig: {
              voiceConfig: {
                prebuiltVoiceConfig: { voiceName: voiceName || 'Kore' }
              }
            }
          }
        }),
        signal: AbortSignal.timeout(45000)
      });
      if (!r.ok) throw new Error('Gemini TTS HTTP ' + r.status);
      const j = await r.json();
      const part = j?.candidates?.[0]?.content?.parts?.find(p => p.inlineData?.data);
      if (!part) throw new Error('Gemini TTS ses verisi boş');
      const raw = Buffer.from(part.inlineData.data, 'base64');
      // WAV başlığı (RIFF) varsa 44 bayt başlığı çıkarıp ham PCM olarak birleştir
      if (raw.length > 44 && raw.subarray(0, 4).toString('ascii') === 'RIFF') {
        return raw.subarray(44);
      }
      return raw;
    } catch (e) {
      lastErr = e;
    }
  }
  throw lastErr;
}

async function geminiTts(text, voiceName, apiKey) {
  const chunks = splitSpeechChunks(text, 420);
  const pcmParts = [];
  const pause = Buffer.alloc(24000 * 2 * 0.18); // Parçalar arası 180ms doğal nefes boşluğu
  for (let i = 0; i < chunks.length; i++) {
    const pcm = await geminiTtsChunk(chunks[i], voiceName, apiKey);
    pcmParts.push(pcm);
    if (i < chunks.length - 1) pcmParts.push(pause);
  }
  return { buf: pcmToWav(Buffer.concat(pcmParts), 24000, 1, 16), type: 'audio/wav' };
}

async function edgeTts(text, voiceName) {
  const chunks = splitSpeechChunks(text, 450);
  const v = /^tr-TR-\w+Neural$/.test(voiceName) ? voiceName : 'tr-TR-EmelNeural';
  const ratePct = Math.round(((s.rate || 1) - 1) * 100);
  const rateStr = (ratePct >= 0 ? '+' : '') + ratePct + '%';
  const mp3Parts = [];
  for (const ch of chunks) {
    let okBuf = null;
    for (let attempt = 0; attempt < 2 && !okBuf; attempt++) {
      try {
        const engine = new MsEdgeTTS();
        await engine.setMetadata(v, OUTPUT_FORMAT.AUDIO_24KHZ_96KBITRATE_MONO_MP3);
        const safe = ch.replace(/[<>&"']/g, ' ');
        const { audioStream } = engine.toStream(safe, { rate: rateStr });
        const bufs = [];
        for await (const b of audioStream) bufs.push(b);
        if (bufs.length) okBuf = Buffer.concat(bufs);
      } catch (e) {
        if (attempt === 1) throw e;
      }
    }
    if (okBuf) mp3Parts.push(okBuf);
  }
  return { buf: Buffer.concat(mp3Parts), type: 'audio/mpeg' };
}

function tts(a) {
  return (a.audio ||= (async () => {
    const apiKey = (s.geminiKey || process.env.GEMINI_API_KEY || '').trim();
    // Öncelik: Her zaman 2. videodaki akıcı Stüdyo Spiker (Gemini Kore) sesi
    if (apiKey) {
      const gVoice = s.voice?.startsWith('gemini:') ? (s.voice.split(':')[1] || 'Kore') : 'Kore';
      try {
        return await geminiTts(a.text, gVoice, apiKey);
      } catch (e) {
        console.error('Gemini TTS hatası, Edge Neural yedeğe geçiyor:', e.message);
      }
    }
    // Yedek: Yalnızca doğal Edge Neural sesi (robotik Google Translate sesi tamamen kaldırıldı)
    try {
      return await edgeTts(a.text, s.voice);
    } catch (e) {
      console.error('Edge TTS hatası:', e.message);
      return null;
    }
  })());
}

setInterval(() => {
  if (!s.on) return;
  if (s.relay) {
    if (!now || now.track.type !== 'relay') {
      now = makeRelayNow();
      broadcast();
    }
  } else if (!now) {
    if (s.tracks.length > 0) next();
  } else {
    const maxDur = now.track.dur > 0 ? (now.track.dur + 2) : 360;
    if (Date.now() - now.start > maxDur * 1000) {
      next();
    }
  }
  const trHour = new Date(Date.now() + 3 * 3600 * 1000);
  const h = trHour.toISOString().slice(0, 13);
  if (s.news && trHour.getUTCMinutes() === 0 && h !== lastHour) {
    lastHour = h;
    bulletin();
  }
}, 1000);

setInterval(() => refreshWeather(false), 15 * 60 * 1000);
setInterval(() => { if (!weatherCache.data) refreshWeather(true); }, 60000);
setInterval(() => {
  if (s.on && s.auto && s.queue.length < 4 && !seeding && !refilling) {
    ensureQueueBuffer(6);
  }
}, 45000);

const app = express();
app.set('trust proxy', 1);
app.use(express.json({ limit: '50kb' }));
app.use(express.static(path.join(__dirname, 'public')));
for (const f of ['index.html', 'logo.svg', 'manifest.json', 'sw.js', 'icon-192.png', 'icon-512.png']) {
  app.get('/' + (f === 'index.html' ? '' : f), (req, res) => {
    const p = path.join(__dirname, 'public', f);
    res.sendFile(fs.existsSync(p) ? p : path.join(__dirname, f));
  });
}
app.use('/media', (req, res, nextFn) => {
  res.setHeader('Accept-Ranges', 'bytes');
  res.setHeader('Access-Control-Allow-Origin', '*');
  nextFn();
}, express.static(UP, { acceptRanges: true }));

app.get('/api/state', (req, res) => res.json(pub()));

function pipeRadioStream(targetUrl, res, req, depth = 0) {
  if (depth > 5) {
    if (!res.headersSent) res.sendStatus(502);
    return;
  }
  let parsed;
  try {
    parsed = new URL(targetUrl);
  } catch {
    if (!res.headersSent) res.sendStatus(400);
    return;
  }

  const lib = parsed.protocol === 'https:' ? https : http;
  const upstreamReq = lib.get(
    targetUrl,
    {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Icy-MetaData': '0',
        'Accept': '*/*'
      },
      insecureHTTPParser: true,
      rejectUnauthorized: false,
      timeout: 12000
    },
    upstreamRes => {
      const code = upstreamRes.statusCode || 0;
      if ([301, 302, 303, 307, 308].includes(code) && upstreamRes.headers.location) {
        upstreamRes.resume();
        const nextUrl = new URL(upstreamRes.headers.location, targetUrl).href;
        return pipeRadioStream(nextUrl, res, req, depth + 1);
      }
      if (code < 200 || code >= 300) {
        upstreamRes.resume();
        if (!res.headersSent) res.sendStatus(502);
        return;
      }

      let ct = String(upstreamRes.headers['content-type'] || '').split(';')[0].trim().toLowerCase();

      // Eğer .pls veya .m3u çalma listesi döndüyse içindeki gerçek ses linkini bulup ona bağlan
      if (/mpegurl|scpls|pls|text\/plain/.test(ct) || /\.(pls|m3u8?)(\?|$)/i.test(parsed.pathname)) {
        let body = '';
        upstreamRes.setEncoding('utf8');
        upstreamRes.on('data', ch => { if (body.length < 16384) body += ch; });
        upstreamRes.on('end', () => {
          const m = body.match(/https?:\/\/[^\s"'<>]+/i);
          if (m && m[0] && !/\.m3u8(\?|$)/i.test(m[0])) {
            return pipeRadioStream(m[0], res, req, depth + 1);
          }
          if (!res.headersSent) res.sendStatus(415);
        });
        return;
      }

      if (/text\/html|application\/json/.test(ct)) {
        upstreamRes.resume();
        if (!res.headersSent) res.sendStatus(415);
        return;
      }

      if (!ct || ct === 'application/octet-stream') ct = 'audio/mpeg';

      res.writeHead(200, {
        'Content-Type': ct,
        'Cache-Control': 'no-cache, no-store',
        'Access-Control-Allow-Origin': '*',
        'Connection': 'keep-alive'
      });

      upstreamRes.on('error', () => { try { res.end(); } catch {} });
      upstreamRes.pipe(res);
    }
  );

  upstreamReq.on('timeout', () => {
    upstreamReq.destroy();
    if (!res.headersSent) res.sendStatus(504);
  });
  upstreamReq.on('error', () => {
    if (!res.headersSent) res.sendStatus(502);
  });
  req.on('close', () => {
    try { upstreamReq.destroy(); } catch {}
  });
}

app.get('/api/relay-stream', (req, res) => {
  if (!s.relay || !s.relay.url) return res.sendStatus(404);
  pipeRadioStream(s.relay.url, res, req, 0);
});

app.get('/api/events', (req, res) => {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive'
  });
  clients.add(res);
  res.write(`data: ${JSON.stringify(pub())}\n\n`);
  broadcast();
  const ping = setInterval(() => {
    try { res.write(': ping\n\n'); } catch {}
  }, 20000);
  req.on('close', () => {
    clearInterval(ping);
    clients.delete(res);
    broadcast();
  });
});

app.get('/api/tts/:id', async (req, res) => {
  const audio = ann?.id === req.params.id && await tts(ann);
  if (audio?.buf) res.type(audio.type).send(audio.buf);
  else res.sendStatus(404);
});

const hits = new Map();
setInterval(() => hits.clear(), 600000);
const limit = (k, n) => {
  hits.set(k, (hits.get(k) || 0) + 1);
  return hits.get(k) > n;
};

app.post('/api/ended', (req, res) => {
  const id = String(req.body?.id || '');
  if (now && now.track.id === id && Date.now() - now.start > 15000) {
    next();
  }
  res.json({});
});

app.post('/api/like', (req, res) => {
  if (!now) return res.json({ likes });
  const key = req.ip + ':' + now.track.id;
  if (!likedIps.has(key)) {
    likedIps.add(key);
    likes++;
    broadcast();
  }
  res.json({ likes });
});

app.post('/api/request', (req, res) => {
  const name = String(req.body.name || '').trim().slice(0, 40);
  const text = String(req.body.text || '').trim().slice(0, 200);
  if (!s.requests || !name || !text || s.inbox.length >= 100 || limit('r' + req.ip, 5)) {
    return res.sendStatus(400);
  }
  s.inbox.push({ id: uid(), name, text, at: Date.now() });
  save();
  res.json({});
});

const auth = (req, res, nextFn) => {
  if ((hits.get('p' + req.ip) || 0) >= 12) return res.sendStatus(429);
  if (decodeURIComponent(req.get('x-pass') || '') !== s.pass) {
    limit('p' + req.ip, 12);
    return res.sendStatus(401);
  }
  nextFn();
};

const up = multer({
  storage: multer.diskStorage({
    destination: UP,
    filename: (req, f, cb) => cb(null, uid() + path.extname(f.originalname).toLowerCase())
  }),
  limits: { fileSize: 60e6, files: 20 },
  fileFilter: (req, f, cb) => cb(null, /\.(mp3|wav|ogg|m4a|webm|png|jpe?g)$/i.test(f.originalname))
});

app.post('/api/upload', auth, up.array('f'), (req, res) => {
  const durs = JSON.parse(req.body.durs || '[]');
  (req.files || []).forEach((f, i) => {
    const url = '/media/' + f.filename;
    const img = /\.(png|jpe?g)$/i.test(url);
    if (req.body.kind === 'logo') {
      if (img) s.logo = url;
    } else if (img) {
      return;
    } else if (req.body.kind === 'jingle') {
      s.jingle = url;
    } else {
      const id = uid();
      s.tracks.push({
        id,
        type: 'file',
        url,
        dur: Math.round(+durs[i] || 0),
        local: req.body.local !== '0',
        artist: req.body.artist || 'Kozağaç FM Arşivi',
        title: Buffer.from(f.originalname, 'latin1').toString('utf8').replace(/\.\w+$/, '')
      });
      s.queue.push(id);
    }
  });
  save();
  if (!now && s.on && s.tracks.length) next();
  else broadcast();
  res.json({});
});

app.post('/api/admin', auth, async (req, res) => {
  const { a, id, v = {} } = req.body;
  const t = s.tracks.find(x => x.id === id);

  try {
    if (a === 'set') {
      for (const k of ['on', 'offMsg', 'ticker', 'auto', 'news', 'autoAd', 'voice', 'geminiKey', 'rate', 'vol', 'duck', 'requests', 'pass']) {
        if (k in v && typeof v[k] === typeof s[k]) {
          if (k === 'pass' && !v[k]) continue;
          s[k] = v[k];
          if (k === 'geminiKey') aiKeyInvalid = false;
        }
      }
      broadcast();
    }

    if (a === 'add' && v.url) {
      const raw = String(v.url).trim();
      const isDirectAudio = /^https?:\/\/.+\.(mp3|wav|ogg|m4a)(\?.*)?$/i.test(raw);
      if (isDirectAudio) {
        const n = {
          id: uid(),
          type: 'url',
          url: raw,
          title: v.title?.trim() || 'Canlı Yayın',
          artist: v.artist?.trim() || 'Kozağaç FM',
          dur: Math.round(+v.dur || 0),
          local: v.local !== false
        };
        if (!await works(n)) return res.status(422).json({ error: 'Bu adresten ses alınamadı.' });
        s.tracks.push(n);
        if (v.playNow) await next(n);
        else s.queue.push(n.id);
      } else {
        const track = await downloadYouTubeTrack(raw, v.title || '', v.artist || '');
        s.tracks.push(track);
        if (v.playNow) await next(track);
        else s.queue.push(track.id);
      }
    }

    if (a === 'seed') seedDefaultSongs();
    if (a === 'discover') {
      ensureQueueBuffer(Math.max(s.queue.length + 1, 6));
    }
    if (a === 'skip') await next();
    if (a === 'play' && t) await next(t);
    if (a === 'queue' && t) s.queue.push(id);
    if (a === 'unqueue') s.queue.splice(v.i, 1);
    if (a === 'edit' && t) Object.assign(t, { title: String(v.title), artist: String(v.artist) });
    if (a === 'delete') {
      if (t && t.url.startsWith('/media/')) {
        try { fs.unlinkSync(path.join(UP, path.basename(t.url))); } catch {}
      }
      s.tracks = s.tracks.filter(x => x !== t);
      s.queue = s.queue.filter(x => x !== id);
    }
    if (a === 'news') await bulletin();
    if (a === 'weather') {
      const wText = await fetchWeatherScript();
      announce(`Kozağaç FM hava durumu bülteni. ${wText} İyi dinlemeler dileriz.`);
    }
    if (a === 'shuffle' && s.queue.length > 1) {
      for (let i = s.queue.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [s.queue[i], s.queue[j]] = [s.queue[j], s.queue[i]];
      }
    }
    if (a === 'say' && v.text) announce(String(v.text).slice(0, 1500));
    if (a === 'ad') producerAd(true, String(v.text || ''));
    let radioResults = null;
    if (a === 'search_radio') {
      const q = String(v.q || '').trim();
      const apiBase = 'https://de1.api.radio-browser.info/json/stations/search';
      const params = new URLSearchParams({
        countrycode: 'TR',
        hidebroken: 'true',
        order: 'clickcount',
        reverse: 'true',
        limit: '15'
      });
      if (q) params.set('name', q);
      const r = await fetch(`${apiBase}?${params.toString()}`, {
        headers: { 'User-Agent': 'KozagacFM/1.0' },
        signal: AbortSignal.timeout(8000)
      });
      let list = r.ok ? await r.json() : [];
      if (!list.length && q) {
        const p2 = new URLSearchParams({ hidebroken: 'true', order: 'clickcount', reverse: 'true', limit: '15', name: q });
        const r2 = await fetch(`${apiBase}?${p2.toString()}`, {
          headers: { 'User-Agent': 'KozagacFM/1.0' },
          signal: AbortSignal.timeout(8000)
        });
        if (r2.ok) list = await r2.json();
      }
      radioResults = (list || [])
        .filter(x => {
          const u = String(x.url_resolved || x.url || '');
          if (!u || x.hls === 1 || /\.m3u8(\?|$)/i.test(u)) return false;
          return true;
        })
        .map(x => ({
          name: x.name || 'Radyo',
          url: x.url_resolved || x.url,
          bitrate: x.bitrate || 0,
          codec: x.codec || '',
          tags: (x.tags || '').split(',').slice(0, 3).join(', ')
        }));
    }
    if (a === 'relay') {
      const rUrl = String(v.url || '').trim();
      if (rUrl) {
        s.relay = {
          name: String(v.name || 'Canlı Radyo').trim().slice(0, 60),
          url: rUrl,
          freq: String(v.freq || '').trim().slice(0, 20)
        };
        now = makeRelayNow();
      } else {
        s.relay = null;
        now = null;
        await next();
      }
    }
    if (a === 'approve' || a === 'reject') {
      const m = s.inbox.find(x => x.id === id);
      if (m && a === 'approve') {
        s.greetings = [{ name: m.name, text: m.text, at: Date.now() }, ...(s.greetings || [])].slice(0, 8);
        announce(`Dinleyicimiz ${m.name} yazıyor: ${m.text}`);
      }
      s.inbox = s.inbox.filter(x => x !== m);
    }

    save();
    broadcast();
    const { pass, ...rest } = s;
    res.json({ ...rest, now, listeners: clients.size, seeding, ...(radioResults ? { radioResults } : {}) });
  } catch (e) {
    console.error('Admin işlem hatası:', e.message);
    res.status(422).json({ error: e.message || 'İşlem başarısız.' });
  }
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log('==============================================');
  console.log(`  KOZAGAC FM YAYINDA -> http://localhost:${PORT}`);
  console.log('  Kurucu Sifresi: ' + s.pass);
  console.log('==============================================');
  refreshWeather(true);
  if (s.tracks.length > 0 && s.on) {
    next();
  }
  if (s.tracks.length < 10) {
    seedDefaultSongs();
  }
});
