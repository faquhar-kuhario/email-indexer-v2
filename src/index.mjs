/**
 * Email Indexer v3.2 - Testing Mode
 * - Static categories for testing
 * - Clean-safe HTML rendering (style/script/xml removed)
 * - Preview in results + click subject -> detail with only:
 *    subject, from, to, date, clean HTML body, attachments (click-to-download)
 *
 * Save as src/index.mjs
 */

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;

    if (path === "/health") return json({ ok: true, now: new Date().toISOString() });

    if (path === "/" || path === "/index.html") {
      return new Response(renderHTML(), { headers: { "content-type": "text/html; charset=utf-8" } });
    }

    // Manual index run (optional)
    if (path === "/run") {
      const key = url.searchParams.get("key");
      if (key !== env.ADMIN_API_KEY) return new Response("Forbidden", { status: 403 });
      const prefix = url.searchParams.get("prefix") || "emails/";
      const res = await runIndexing(prefix, env, 55000);
      return json(res);
    }

    // Search (q, year, category, page)
    if (path === "/search") {
      const q = url.searchParams.get("q") || "";
      const year = url.searchParams.get("year") || "";
      const category = url.searchParams.get("category") || "";
      const page = Math.max(parseInt(url.searchParams.get("page") || "1", 10), 1);
      const limit = 50;
      const offset = (page - 1) * limit;
      const res = await searchEmails({ q, year, category }, limit, offset, env);
      return json(res);
    }

    // Meta endpoint - years (from D1 if any) and static categories for testing
    if (path === "/meta") {
      const years = await getYears(env);
      const categories = ["PSPDRM", "LAIN-LAIN", "KPI", "KAJIAN", "RMK-13", "RETREAT"]; // static for testing
      return json({ years, categories });
    }

    // Full email details
    if (path === "/email") {
      const p = url.searchParams.get("path");
      if (!p) return new Response("Missing path", { status: 400 });
      const row = await getEmailByPath(p, env);
      if (!row) return new Response("Not found", { status: 404 });

      // Grab raw from R2 if possible and clean HTML
      let full_body = row.preview || "";
      try {
        const obj = await env.R2_BUCKET.get(p);
        if (obj) {
          const raw = await obj.text();
          const parsed = parseEMLFull(raw);
          // prefer parsed.body (text or HTML cleaned)
          full_body = parsed.body || full_body;
        }
      } catch (e) {
        // ignore
      }

      // attachments stored as JSON string in row.attachment_names
      let attachments = [];
      try {
        attachments = JSON.parse(row.attachment_names || "[]");
      } catch (e) {
        attachments = [];
      }

      return json({
        subject: row.subject,
        sender: row.sender,
        recipients: row.recipients,
        date: row.date,
        full_body,
        attachments,
        path: p
      });
    }

    // Attachment downloader (key is full R2 object key)
    if (path === "/attachment") {
      const key = url.searchParams.get("key");
      if (!key) return new Response("Missing key", { status: 400 });
      const obj = await env.R2_BUCKET.get(key);
      if (!obj) return new Response("Not found", { status: 404 });
      const headers = new Headers();
      headers.set("content-type", obj.httpMetadata?.contentType || "application/octet-stream");
      headers.set("content-disposition", `attachment; filename="${decodeURIComponent(key.split("/").pop())}"`);
      return new Response(obj.body, { headers });
    }

    return new Response("Not found", { status: 404 });
  },

  // scheduled cron triggers indexing (if configured)
  async scheduled(evt, env, ctx) {
    await runIndexing("emails/", env, 55000);
  }
};

/* ------------------ Indexing (unchanged from previous versions) ------------------ */

async function runIndexing(prefix, env, timeBudgetMs = 55000) {
  const start = Date.now();
  const kvKey = `cursor:${prefix}`;
  let cursor = null;
  const checkpoint = await env.CHECKPOINT_KV.get(kvKey);
  if (checkpoint) {
    try { const parsed = JSON.parse(checkpoint); if (parsed && typeof parsed.cursor === "string") cursor = parsed.cursor; } catch {}
  }

  let indexed = 0;
  while (true) {
    if (Date.now() - start > timeBudgetMs - 1000) {
      await env.CHECKPOINT_KV.put(kvKey, JSON.stringify({ cursor, ts: Date.now() }));
      return { message: "Paused (time limit)", indexed, cursor };
    }

    const list = await env.R2_BUCKET.list(cursor ? { prefix, cursor, limit: 1000 } : { prefix, limit: 1000 });
    const objs = list.objects || [];
    for (const o of objs) {
      if (!o.key.toLowerCase().endsWith(".eml")) continue;
      const exists = await getEmailByPath(o.key, env);
      if (exists) continue;
      const f = await env.R2_BUCKET.get(o.key);
      if (!f) continue;
      const raw = await f.text();
      const parsed = parseEMLFull(raw);
      const p = parsePath(o.key);
      await env.DATA_D1.prepare(`
        INSERT INTO emails (path, year, quarter, category, subcategory, sender, recipients, subject, date, attachment_names, attachment_count, preview, keywords, indexed_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
      `).bind(
        o.key,
        p.year, p.quarter, p.category, p.subcategory,
        parsed.from || "", parsed.to || "", parsed.subject || "", parsed.date || "",
        JSON.stringify(parsed.attachments || []),
        (parsed.attachments || []).length,
        parsed.preview || "",
        (parsed.keywords || []).join(","),
        new Date().toISOString()
      ).run();
      indexed++;
      if (Date.now() - start > timeBudgetMs - 1000) break;
    }
    cursor = list.truncated ? list.cursor : null;
    if (!cursor) break;
    await env.CHECKPOINT_KV.put(kvKey, JSON.stringify({ cursor, ts: Date.now() }));
  }

  await env.CHECKPOINT_KV.delete(kvKey);
  return { message: "Completed indexing", indexed };
}

/* ------------------ Database helpers ------------------ */

async function searchEmails(filters, limit, offset, env) {
  const where = [];
  const params = [];
  if (filters.q && filters.q.trim()) {
    const like = `%${filters.q}%`;
    where.push("(subject LIKE ? OR sender LIKE ? OR preview LIKE ? OR keywords LIKE ?)");
    params.push(like, like, like, like);
  }
  if (filters.year) { where.push("year = ?"); params.push(filters.year); }
  if (filters.category) { where.push("category = ?"); params.push(filters.category); }

  const whereClause = where.length ? `WHERE ${where.join(" AND ")}` : "";
  const totalRow = await env.DATA_D1.prepare(`SELECT COUNT(*) AS total FROM emails ${whereClause}`).bind(...params).first("total");
  const total = totalRow || 0;
  const res = await env.DATA_D1.prepare(`
    SELECT path, sender, subject, date, attachment_count, preview
    FROM emails ${whereClause} ORDER BY date DESC LIMIT ? OFFSET ?
  `).bind(...params, limit, offset).all();
  return { results: res.results || [], total, pageSize: limit };
}

async function getEmailByPath(path, env) {
  const r = await env.DATA_D1.prepare("SELECT * FROM emails WHERE path = ? LIMIT 1").bind(path).all();
  return r?.results?.[0] || null;
}

async function getYears(env) {
  try {
    const res = await env.DATA_D1.prepare("SELECT DISTINCT year FROM emails WHERE year != '' ORDER BY year DESC").all();
    return (res.results || []).map(r => r.year);
  } catch {
    return [];
  }
}

/* ------------------ EML parsing & Clean HTML ------------------ */

function parseEMLFull(raw) {
  // split headers/body
  const parts = raw.split(/\r?\n\r?\n/);
  const headerText = parts.shift() || "";
  const bodyRaw = parts.join("\r\n\r\n");

  const headers = {};
  headerText.split(/\r?\n/).forEach(line => {
    const m = line.match(/^([^:]+):\s*(.*)$/);
    if (m) headers[m[1].toLowerCase()] = m[2].trim();
  });

  const subject = decodeUTF8Mojibake(decodeRFC2047(headers["subject"] || ""));
  const from = decodeUTF8Mojibake(decodeRFC2047(headers["from"] || ""));
  const to = decodeUTF8Mojibake(decodeRFC2047(headers["to"] || ""));
  const date = headers["date"] || "";

  // attachments guess
  const attachments = [...raw.matchAll(/filename="?([^"\r\n;]+)"?/gi)].map(m => m[1]);

  // Try to extract text/plain or text/html part if present
  let bodyText = "";
  // Extract text/plain part
  const plainPart = bodyRaw.match(/Content-Type:\s*text\/plain[^]*?(?=(\r?\n--[^ \r\n]+|$))/i);
  const htmlPart = bodyRaw.match(/Content-Type:\s*text\/html[^]*?(?=(\r?\n--[^ \r\n]+|$))/i);

  if (plainPart) {
    bodyText = extractPartBody(plainPart[0]);
    bodyText = sanitizeText(bodyText);
  } else if (htmlPart) {
    const htmlRaw = extractPartBody(htmlPart[0]);
    bodyText = cleanHtmlAllowlist(htmlRaw);
  } else {
    // fallback: try to treat whole body as HTML or text
    // If looks like HTML, clean and render; else plain text.
    if (/<[a-z][\s\S]*>/i.test(bodyRaw)) bodyText = cleanHtmlAllowlist(bodyRaw);
    else bodyText = sanitizeText(bodyRaw);
  }

  // build preview (first few lines)
  const preview = (bodyText || "").replace(/\r?\n/g, " ").slice(0, 300);
  const keywords = extractKeywords(subject + " " + bodyText);

  return { from, to, subject, date, attachments, preview, body: bodyText, keywords };
}

function extractPartBody(part) {
  // Remove leading headers within part up to empty line
  const idx = part.indexOf("\r\n\r\n");
  let body = idx >= 0 ? part.slice(idx + 4) : part;
  // Remove MIME boundaries and trailing markers
  body = body.replace(/^\s*--[^\r\n]+\s*/g, "").replace(/\s*--[^\r\n]+--\s*$/g, "");
  // Decode transfer-encoding (quoted-printable / base64)
  const cte = (part.match(/Content-Transfer-Encoding:\s*([^\r\n;]+)/i) || [null,""])[1] || "";
  if (/quoted-printable/i.test(cte) || /quoted-printable/i.test(part)) body = decodeQuotedPrintable(body);
  else if (/base64/i.test(cte) || /base64/i.test(part)) {
    const cleaned = body.replace(/[^A-Za-z0-9+/=]/g, "");
    body = tryBase64Decode(cleaned);
  }
  return body;
}

/* Safe HTML cleaner:
   - remove <style>, <script>, comments, <xml> blocks, mso conditional / xml
   - keep a small allowlist: b,i,u,strong,em,br,p,div,ul,ol,li,a
   - sanitize attributes: keep href for <a> only and make absolute safe
*/
function cleanHtmlAllowlist(html) {
  if (!html) return "";
  // Remove comments, styles, scripts, xml blocks, mso tags, <!--[if ...]> ... <![endif]-->
  html = html.replace(/<!--[\s\S]*?-->/g, "");
  html = html.replace(/<style[^>]*>[\s\S]*?<\/style>/gi, "");
  html = html.replace(/<script[^>]*>[\s\S]*?<\/script>/gi, "");
  html = html.replace(/<\?xml[\s\S]*?\?>/gi, "");
  html = html.replace(/<xml[\s\S]*?<\/xml>/gi, "");
  html = html.replace(/<\!--\[if[\s\S]*?\]>/gi, "");
  html = html.replace(/<!\[endif\]-->/gi, "");
  // Remove MS Office conditional tags and v: , o: namespaced elements
  html = html.replace(/<w:[\s\S]*?<\/w:[\s\S]*?>/gi, "");
  html = html.replace(/<o:[\s\S]*?<\/o:[\s\S]*?>/gi, "");
  // Strip attributes except href on <a>
  // Convert allowed tags to lowercase, remove other tags but keep text
  const allowed = ["b","i","u","strong","em","br","p","div","ul","ol","li","a"];
  // Remove all attributes except href on <a>
  html = html.replace(/<([a-z0-9\-]+)(\s+[^>]*)?>/gi, (m, tag, attrs) => {
    tag = tag.toLowerCase();
    if (!allowed.includes(tag)) return "<!--REMOVE_TAG-->";
    if (tag === "a") {
      // extract href if exists
      const hrefMatch = (attrs || "").match(/href\s*=\s*("([^"]+)"|'([^']+)'|([^\s>]+))/i);
      const href = hrefMatch ? (hrefMatch[2] || hrefMatch[3] || hrefMatch[4]) : null;
      const safeHref = href ? escapeHtmlAttr(href) : "#";
      return `<a href="${safeHref}" target="_blank" rel="noopener">`;
    }
    if (tag === "br" || tag === "p" || tag === "div" || tag === "ul" || tag === "ol" || tag === "li") {
      return `<${tag}>`;
    }
    return `<${tag}>`;
  });
  // close tags also
  html = html.replace(/<\/([a-z0-9\-]+)[^>]*>/gi, (m, tag) => {
    tag = tag.toLowerCase();
    if (!allowed.includes(tag)) return "";
    return `</${tag}>`;
  });
  // Remove placeholders left for removed tags
  html = html.replace(/<!--REMOVE_TAG-->/g, "");
  // Collapse multiple whitespace
  html = html.replace(/\r?\n/g, " ").replace(/\s{2,}/g, " ").trim();
  // decode some entities & fix mojibake
  html = decodeUTF8Mojibake(html);
  // Final fallback: if still messy, strip all tags and keep text with <br> for paragraphs
  if (!/<[a-z][\s\S]*>/i.test(html)) {
    return sanitizeText(html);
  }
  return html;
}

function sanitizeText(txt) {
  if (!txt) return "";
  // Decode quoted-printable if present and base64 fallback
  let s = txt;
  if (/=\r?\n/.test(s) || /=([A-Fa-f0-9]{2})/.test(s)) s = decodeQuotedPrintable(s);
  // Remove big blocks of css/xml etc
  s = s.replace(/<[^>]+>/g, " ");
  s = s.replace(/\r?\n\s*\r?\n/g, "\n\n");
  s = decodeUTF8Mojibake(s);
  // Convert double newlines to <br> later in UI; keep lines
  return s.trim();
}

/* Decoders / helpers */
function decodeQuotedPrintable(str) {
  if (!str) return "";
  // join soft breaks
  let s = str.replace(/=\r?\n/g, "");
  s = s.replace(/=([A-Fa-f0-9]{2})/g, (_, hex) => String.fromCharCode(parseInt(hex, 16)));
  return s;
}
function tryBase64Decode(s) {
  try {
    // atob available in Cloudflare Workers
    return atob(s);
  } catch {
    return s;
  }
}
function decodeRFC2047(str) {
  if (!str) return "";
  return str.replace(/=\?([^?]+)\?([BQbq])\?([^?]+)\?=/g, (_, cs, enc, data) => {
    enc = enc.toUpperCase();
    if (enc === "B") {
      try { return atob(data); } catch { return data; }
    } else {
      // Q-encoding mostly
      let v = data.replace(/_/g, " ");
      v = v.replace(/=([A-Fa-f0-9]{2})/g, (_, hex) => String.fromCharCode(parseInt(hex, 16)));
      return v;
    }
  });
}
function extractKeywords(text) {
  if (!text) return [];
  const tokens = (text.toLowerCase().match(/\b[a-z0-9]{3,}\b/g) || []);
  const freq = {};
  for (const t of tokens) freq[t] = (freq[t] || 0) + 1;
  return Object.keys(freq).sort((a,b) => freq[b] - freq[a]).slice(0,10);
}
function parsePath(p) {
  const parts = p.split("/");
  return {
    year: parts[1] || "",
    quarter: parts[2] || "",
    category: parts[3] || "",
    subcategory: parts[4] || ""
  };
}
function decodeUTF8Mojibake(text = "") {
  const map = {
    "â": "“", "â": "”", "â": "–", "â": "—", "â": "’", "â¦": "…",
    "Â·": "·", "Â°": "°", "Â©": "©", "Ã©": "é", "Ã ": "à", "Ã¶": "ö", "Ã¼": "ü"
  };
  for (const k in map) text = text.replace(new RegExp(k, "g"), map[k]);
  return text;
}
function escapeHtmlAttr(s = "") {
  return String(s).replace(/"/g, "%22").replace(/'/g, "%27");
}

/* ------------------ UI HTML ------------------ */

function renderHTML() {
  return `<!doctype html><html lang="ms"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Email Indexer v3.2 (Testing)</title>
<style>
body{font-family:system-ui,Segoe UI,Roboto,Arial;margin:18px;background:#f7fbfc;color:#111}
header{display:flex;gap:.5rem;align-items:center;flex-wrap:wrap}
input,select,button{padding:.35rem .5rem;border:1px solid #ccc;border-radius:4px}
table{width:100%;border-collapse:collapse;margin-top:.8rem}
th,td{padding:.4rem;border-bottom:1px solid #eee;text-align:left;vertical-align:top}
tr:hover{background:#f0f8ff}
.preview{color:#333;font-size:.9rem}
.detail{display:none;margin-top:1rem;padding:1rem;border:1px solid #ddd;background:#fff}
.code{white-space:pre-wrap;background:#fff;padding:.6rem;border-radius:4px;border:1px solid #e6e6e6}
.attachment a{color:#0a58ca;text-decoration:none}
.attachment a:hover{text-decoration:underline}
</style>
</head><body>
<h2>📧 Email Indexer (v3.2 Testing)</h2>
<header>
  <input id="q" placeholder="Cari (subject/sender/keyword)" style="min-width:260px">
  <select id="year"><option value="">Tahun</option></select>
  <select id="category"><option value="">Kategori</option></select>
  <button onclick="search(1)">Cari</button>
</header>

<table id="tbl"><thead><tr><th width="160">Tarikh</th><th width="260">Pengirim</th><th>Subjek</th><th>Preview</th></tr></thead><tbody></tbody></table>
<div id="pager"></div>

<div id="detail" class="detail"></div>

<script>
const STATIC_CATS = ${JSON.stringify(["PSPDRM","LAIN-LAIN","KPI","KAJIAN","RMK-13","RETREAT"])};

async function init(){
  // populate static categories
  const catEl = document.getElementById('category');
  catEl.innerHTML = '<option value="">Kategori</option>' + STATIC_CATS.map(c=>'<option value="'+c+'">'+c+'</option>').join('');
  // try load years from /meta (it will return years from DB if any)
  try{
    const m = await fetch('/meta').then(r=>r.json());
    const yearEl = document.getElementById('year');
    if(Array.isArray(m.years) && m.years.length){
      yearEl.innerHTML = '<option value="">Tahun</option>' + m.years.map(y=>'<option value="'+y+'">'+y+'</option>').join('');
    } else {
      yearEl.innerHTML = '<option value="">Tahun</option>';
    }
  }catch(e){ /* ignore */ }
}
init();

document.getElementById('q').addEventListener('keypress', e => { if (e.key === 'Enter') search(1); });

let currentPage = 1;
async function search(page){
  currentPage = page;
  const q = document.getElementById('q').value.trim();
  const year = document.getElementById('year').value;
  const category = document.getElementById('category').value;
  const params = new URLSearchParams({ q, year, category, page });
  const res = await fetch('/search?' + params.toString()).then(r=>r.json());
  const tbody = document.querySelector('#tbl tbody');
  tbody.innerHTML = '';
  (res.results || []).forEach(r => {
    const tr = document.createElement('tr');
    const dt = r.date || '';
    const sender = r.sender || '';
    const subj = r.subject || '(Tiada subjek)';
    const preview = (r.preview || '').replace(/\\n/g,' ');
    tr.innerHTML = '<td>'+escapeHTML(dt)+'</td><td>'+escapeHTML(sender)+'</td>'
      +'<td><a href="#" onclick="viewEmail(\\''+encodeURIComponent(r.path)+'\\')">'+escapeHTML(subj)+'</a></td>'
      +'<td class="preview">'+escapeHTML(preview)+'</td>';
    tbody.appendChild(tr);
  });
}

async function viewEmail(encodedPath){
  const path = decodeURIComponent(encodedPath);
  const res = await fetch('/email?path=' + encodeURIComponent(path)).then(r=>r.json());
  const d = document.getElementById('detail');
  d.style.display = 'block';
  // Attachments
  let attachHTML = '<p>Tiada lampiran.</p>';
  try{
    const arr = res.attachments || [];
    if (Array.isArray(arr) && arr.length){
      attachHTML = '<ul class="attachment">'+arr.map(a => {
        // R2 object key: path + '/' + filename
        const objKey = encodeURIComponent(path + '/' + a);
        return '<li><a href="/attachment?key='+objKey+'" target="_blank" rel="noopener">'+escapeHTML(a)+'</a></li>';
      }).join('')+'</ul>';
    }
  }catch(e){ attachHTML = '<p>Tiada lampiran.</p>'; }

  // Show only the requested fields
  d.innerHTML = '<h3>'+escapeHTML(res.subject || '(Tiada subjek)')+'</h3>'
    +'<p><b>Daripada:</b> '+escapeHTML(res.sender || '')+'<br>'
    +'<b>Kepada:</b> '+escapeHTML(res.recipients || '')+'<br>'
    +'<b>Tarikh:</b> '+escapeHTML(res.date || '')+'</p>'
    +'<div class="code">'+formatBody(res.full_body || '')+'</div>'
    +'<h4>Lampiran</h4>' + attachHTML;
  window.scrollTo({ top: d.offsetTop, behavior: 'smooth' });
}

function escapeHTML(s){ if(!s) return ''; return String(s).replace(/[&<>"']/g, c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
function formatBody(s){
  // If string contains tags allowed (<a>,<b>...), keep them, else convert \n to <br>
  if(!s) return '';
  // crude check for HTML tags
  if (/<[a-z][\\s\\S]*>/i.test(s)) {
    return s; // we already cleaned server-side, safe to render
  }
  return escapeHTML(s).replace(/\\n/g,'<br>');
}
</script>
</body></html>`;
}

/* ------------------ small helpers ------------------ */
function json(obj){ return new Response(JSON.stringify(obj, null, 2), { headers: { "content-type": "application/json" } }); }
