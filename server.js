// OpenMusic: search, play and download free music from the Internet Archive (archive.org).
// No API keys and no npm dependencies: only Node 20+ built-ins.
import dns from 'node:dns';
import http from 'node:http';

// Many hosts have broken IPv6 routes, which shows up as ECONNREFUSED: use IPv4 addresses first.
dns.setDefaultResultOrder('ipv4first');
import fs from 'node:fs/promises';
import path from 'node:path';
import { Readable } from 'node:stream';
import { fileURLToPath } from 'node:url';

const PORT = process.env.PORT || 8999;
const dir = path.dirname(fileURLToPath(import.meta.url));
const ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const AUDIO_RE = /\.(mp3|ogg|oga|flac|m4a|wav)$/i;
const OK_FORMATS = new Set(['VBR MP3', '128Kbps MP3', '192Kbps MP3', '256Kbps MP3', '64Kbps MP3', 'MP3', 'Ogg Vorbis', 'Flac', 'M4A', 'WAVE']);
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml' };

// tiny per-IP rate limit: 120 requests / minute
const hits = new Map();
setInterval(() => hits.clear(), 60e3).unref();
const limited = (ip) => { const n = (hits.get(ip) ?? 0) + 1; hits.set(ip, n); return n > 120; };

const json = (res, code, body) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(body)); };
// fetch with one retry; "fetch failed" hides the real reason in err.cause, so surface it
async function archive(url, init) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await fetch(url, { ...init, headers: { 'User-Agent': 'Mozilla/5.0 (compatible; OpenMusic/1.0)', ...init?.headers }, signal: AbortSignal.timeout(25e3) });
    } catch (err) {
      const why = err.cause?.code || err.cause?.message || err.name || err.message;
      console.error(`archive.org request failed (attempt ${attempt}): ${why}`, String(url));
      if (attempt === 2) throw new Error(`Could not reach archive.org from the server (${why})`);
    }
  }
}

async function search(q) {
  const query = `(${q.replace(/[()"\\]/g, ' ')}) AND mediatype:audio AND (collection:opensource_audio OR collection:netlabels OR collection:etree OR collection:audio_music)`;
  const u = new URL('https://archive.org/advancedsearch.php');
  u.searchParams.set('q', query);
  for (const f of ['identifier', 'title', 'creator', 'licenseurl']) u.searchParams.append('fl[]', f);
  u.searchParams.set('rows', '24'); u.searchParams.set('output', 'json'); u.searchParams.set('sort[]', 'downloads desc');
  const r = await archive(u);
  if (!r.ok) throw new Error(`archive.org search failed (${r.status})`);
  const docs = (await r.json()).response?.docs ?? [];
  return docs.map((d) => ({ id: d.identifier, title: [].concat(d.title ?? d.identifier)[0], artist: [].concat(d.creator ?? '')[0], license: d.licenseurl ?? '' }));
}

async function tracks(id) {
  const r = await archive(`https://archive.org/metadata/${id}`);
  if (!r.ok) throw new Error(`archive.org lookup failed (${r.status})`);
  const m = await r.json();
  const seen = new Set();
  const files = (m.files ?? []).filter((f) => f.source === 'original' || OK_FORMATS.has(f.format)).filter((f) => AUDIO_RE.test(f.name) && OK_FORMATS.has(f.format) && !seen.has(f.name) && seen.add(f.name));
  return { id, title: m.metadata?.title ?? id, artist: m.metadata?.creator ?? '', license: m.metadata?.licenseurl ?? '',
    tracks: files.map((f) => ({ name: f.name, title: f.title ?? f.name.replace(/\.[^.]+$/, ''), format: f.format, size: +f.size || 0, length: f.length ?? '' })) };
}

// Streams a file from archive.org to the browser, forwarding Range so seeking works. dl=1 forces a download.
async function file(req, res, id, name, dl) {
  if (!AUDIO_RE.test(name) || name.includes('..')) return json(res, 400, { error: 'not an audio file' });
  const url = `https://archive.org/download/${id}/${name.split('/').map(encodeURIComponent).join('/')}`;
  const up = await archive(url, { headers: req.headers.range ? { Range: req.headers.range } : {} });
  if (!up.ok && up.status !== 206) return json(res, up.status === 404 ? 404 : 502, { error: `archive.org returned ${up.status}` });
  const h = { 'Content-Type': up.headers.get('content-type') ?? 'audio/mpeg', 'Accept-Ranges': 'bytes' };
  for (const k of ['content-length', 'content-range']) if (up.headers.get(k)) h[k] = up.headers.get(k);
  if (dl) h['Content-Disposition'] = `attachment; filename*=UTF-8''${encodeURIComponent(path.basename(name))}`;
  res.writeHead(up.status, h);
  const body = Readable.fromWeb(up.body);
  body.on('error', () => res.destroy());
  res.on('close', () => body.destroy());
  body.pipe(res);
}

const server = http.createServer(async (req, res) => {
  try {
    if (limited(req.socket.remoteAddress)) return json(res, 429, { error: 'Too many requests, slow down' });
    const u = new URL(req.url, 'http://x');
    const p = u.pathname;
    if (p === '/api/health') {
      const r = await archive('https://archive.org/advancedsearch.php?q=mediatype:audio&fl[]=identifier&rows=1&output=json');
      return json(res, r.ok ? 200 : 502, { ok: r.ok, archiveStatus: r.status, node: process.version });
    }
    if (p === '/api/search') {
      const q = (u.searchParams.get('q') ?? '').trim().slice(0, 100);
      return q ? json(res, 200, await search(q)) : json(res, 400, { error: 'q required' });
    }
    let m;
    if ((m = /^\/api\/album\/([^/]+)$/.exec(p))) {
      const id = decodeURIComponent(m[1]);
      return ID_RE.test(id) ? json(res, 200, await tracks(id)) : json(res, 400, { error: 'bad id' });
    }
    if ((m = /^\/api\/file\/([^/]+)\/(.+)$/.exec(p))) {
      const id = decodeURIComponent(m[1]);
      return ID_RE.test(id) ? await file(req, res, id, decodeURIComponent(m[2]), u.searchParams.get('dl') === '1') : json(res, 400, { error: 'bad id' });
    }
    // static files
    const f = p === '/' ? '/index.html' : p;
    const full = path.join(dir, 'public', path.normalize(f));
    if (!full.startsWith(path.join(dir, 'public'))) return json(res, 403, { error: 'forbidden' });
    const data = await fs.readFile(full).catch(() => null);
    if (!data) return json(res, 404, { error: 'not found' });
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(full)] ?? 'application/octet-stream' });
    res.end(data);
  } catch (err) {
    console.error(req.url, err);
    if (res.headersSent) res.destroy(); else json(res, 502, { error: err.message });
  }
});
server.listen(PORT, () => console.log(`OpenMusic running on http://localhost:${PORT}`));
