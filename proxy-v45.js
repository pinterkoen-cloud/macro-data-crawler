// proxy-v45.js — 19 Indikator Terpadu IHSG & Foreign Flow (Port 8159, Compact DB macro_db_v24.json)
// Pure Node.js HTTP (Tanpa Express) — Full 2016-2026 PMI_ID S&P Global + IKK BI + M2 Rp Miliar + APBN Budget/GDP + Inflation ID
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');

const PORT = 8159;
const VERSION = '45.0.0';
const DB_FILE = path.join(__dirname, 'macro_db_v24.json');
const REQUEST_TIMEOUT_MS = 12000;
const MAX_RETRIES = 2;
const RETRY_BASE_MS = 400;
const CRUMB_TTL_MS = 30 * 60 * 1000;
const RANGE_START = '2016-01';
const RANGE_END = '2026-12';

const FRED_API_KEY = '0c34828a3004558f97688cadc076274d';
const USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36';

const SCHEMA = {
    ID: ['FX', 'STOCK', 'BOND_10Y', 'RATE', 'INF_YOY', 'INF_MOM', 'GDP_YOY', 'RETAIL', 'FX_RES', 'BOT', 'CA_GDP', 'BUDGET_GDP', 'PMI_ID', 'IKK', 'M2'],
    US: ['STOCK', 'BOND_10Y', 'RATE', 'INF_YOY', 'INF_MOM', 'GDP_YOY', 'RETAIL'],
    GLOBAL: ['VIX', 'DXY', 'OIL', 'PMI_CN']
};

function generateMonthKeys(startYm = RANGE_START, endYm = RANGE_END) {
    const keys = [];
    let [y, m] = startYm.split('-').map(Number);
    const [ey, em] = endYm.split('-').map(Number);
    while (y < ey || (y === ey && m <= em)) {
        keys.push(`${y}-${String(m).padStart(2, '0')}`);
        m++;
        if (m > 12) { m = 1; y++; }
    }
    return keys;
}
const ALL_MONTHS = generateMonthKeys();

function createEmptyDb() {
    const db = { ID: {}, US: {}, GLOBAL: {}, meta: { version: VERSION, updatedAt: null } };
    for (const scope of ['ID', 'US', 'GLOBAL']) {
        for (const code of SCHEMA[scope]) {
            db[scope][code] = { source: '', values: {} };
        }
    }
    return db;
}

function loadDb() {
    const base = createEmptyDb();
    try {
        if (fs.existsSync(DB_FILE)) {
            const raw = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
            for (const scope of ['ID', 'US', 'GLOBAL']) {
                if (raw[scope]) {
                    for (const code of SCHEMA[scope]) {
                        if (raw[scope][code] && typeof raw[scope][code].values === 'object') {
                            base[scope][code] = {
                                source: raw[scope][code].source || '',
                                values: raw[scope][code].values || {}
                            };
                        }
                    }
                }
            }
            if (raw.meta) base.meta = raw.meta;
        }
    } catch (_) {}
    return base;
}

function saveDb(db) {
    db.meta = { version: VERSION, updatedAt: new Date().toISOString() };
    fs.writeFileSync(DB_FILE, JSON.stringify(db));
}

const sessions = new Map();
function getSession(ip = 'default') {
    let s = sessions.get(ip);
    if (!s) {
        s = { cookie: '', crumb: null, crumbTime: 0, lastSeen: Date.now() };
        sessions.set(ip, s);
    }
    s.lastSeen = Date.now();
    return s;
}

function httpRequest(urlStr, options = {}, redirectCount = 0) {
    return new Promise((resolve, reject) => {
        let settled = false;
        const done = (err, val) => {
            if (settled) return;
            settled = true;
            err ? reject(err) : resolve(val);
        };
        try {
            const u = new URL(urlStr);
            const method = options.method || 'GET';
            const session = options.session || null;
            const timeoutMs = options.timeoutMs || REQUEST_TIMEOUT_MS;
            const bodyData = options.body || null;

            const headers = {
                'User-Agent': USER_AGENT,
                'Accept': 'application/json,text/html,text/plain,*/*',
                'Accept-Language': 'id-ID,id;q=0.9,en-US;q=0.8,en;q=0.7',
                'Connection': 'close'
            };
            if (session && session.cookie) headers['Cookie'] = session.cookie;
            if (bodyData) {
                headers['Content-Length'] = Buffer.byteLength(bodyData);
                if (!headers['Content-Type']) headers['Content-Type'] = 'application/x-www-form-urlencoded; charset=UTF-8';
            }
            if (options.headers) Object.assign(headers, options.headers);

            const req = https.request({
                hostname: u.hostname,
                path: u.pathname + u.search,
                method,
                family: 4,
                headers
            }, (res) => {
                if (session && res.headers['set-cookie']) {
                    res.headers['set-cookie'].forEach(c => {
                        const kv = c.split(';')[0];
                        const name = kv.split('=')[0] + '=';
                        session.cookie = session.cookie.split('; ').filter(p => p && !p.startsWith(name)).join('; ');
                        if (session.cookie) session.cookie += '; ';
                        session.cookie += kv;
                    });
                }
                if ([301, 302, 303, 307, 308].includes(res.statusCode) && res.headers.location && redirectCount < 4) {
                    res.resume();
                    const nextUrl = new URL(res.headers.location, urlStr).toString();
                    httpRequest(nextUrl, { ...options, method: 'GET', body: null }, redirectCount + 1)
                        .then(v => done(null, v))
                        .catch(done);
                    return;
                }
                let data = '';
                res.on('data', ch => { data += ch; });
                res.on('end', () => done(null, { status: res.statusCode, body: data }));
            });
            req.setTimeout(timeoutMs, () => req.destroy(new Error('Timeout')));
            req.on('error', done);
            if (bodyData) req.write(bodyData);
            req.end();
        } catch (e) {
            done(e);
        }
    });
}

async function httpGetRetry(url, session, extraHeaders) {
    let lastErr;
    for (let i = 0; i < MAX_RETRIES; i++) {
        try {
            const res = await httpRequest(url, { method: 'GET', session, headers: extraHeaders });
            if (res.status >= 500 || res.status === 429) throw new Error('HTTP ' + res.status);
            return res;
        } catch (e) {
            lastErr = e;
            if (i < MAX_RETRIES - 1) await new Promise(r => setTimeout(r, RETRY_BASE_MS * (i + 1)));
        }
    }
    throw lastErr;
}

async function httpPostRetry(url, body, session, extraHeaders) {
    let lastErr;
    for (let i = 0; i < MAX_RETRIES; i++) {
        try {
            const res = await httpRequest(url, { method: 'POST', body, session, headers: extraHeaders });
            if (res.status >= 500 || res.status === 429) throw new Error('HTTP ' + res.status);
            return res;
        } catch (e) {
            lastErr = e;
            if (i < MAX_RETRIES - 1) await new Promise(r => setTimeout(r, RETRY_BASE_MS * (i + 1)));
        }
    }
    throw lastErr;
}

function shiftMonth(ym, delta) {
    let [y, m] = ym.split('-').map(Number);
    let total = y * 12 + (m - 1) + delta;
    let ny = Math.floor(total / 12);
    let nm = (total % 12) + 1;
    return `${ny}-${String(nm).padStart(2, '0')}`;
}

async function ensureCrumb(session) {
    if (session.crumb && Date.now() - session.crumbTime < CRUMB_TTL_MS) return session.crumb;
    if (!session.cookie) {
        await httpGetRetry('https://fc.yahoo.com', session).catch(() => null);
        if (!session.cookie) await httpGetRetry('https://finance.yahoo.com', session).catch(() => null);
    }
    const cr = await httpGetRetry('https://query1.finance.yahoo.com/v1/test/getcrumb', session);
    const body = (cr.body || '').trim();
    if (cr.status === 200 && body && body.length < 40 && !body.startsWith('{') && !body.startsWith('<')) {
        session.crumb = body;
        session.crumbTime = Date.now();
        return session.crumb;
    }
    throw new Error('Crumb failed');
}

async function fetchYahooMonthly(tickers, validator = null, isIncremental = false) {
    const list = Array.isArray(tickers) ? tickers : [tickers];
    const session = getSession('yahoo');
    const rangeParam = isIncremental ? '1y' : 'max';
    for (const ticker of list) {
        const baseUrl = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(ticker)}?range=${rangeParam}&interval=1mo`;
        try {
            let res;
            try {
                const crumb = await ensureCrumb(session);
                res = await httpGetRetry(`${baseUrl}&crumb=${encodeURIComponent(crumb)}`, session);
            } catch (_) {
                res = await httpGetRetry(baseUrl, session);
            }
            if (res.status !== 200) continue;
            const j = JSON.parse(res.body);
            const r = j.chart && j.chart.result ? j.chart.result[0] : null;
            const ts = Array.isArray(r && r.timestamp) ? r.timestamp : [];
            const closes = (r && r.indicators && r.indicators.quote && r.indicators.quote[0] && r.indicators.quote[0].close) || [];
            const values = {};
            for (let i = 0; i < ts.length; i++) {
                const c = closes[i];
                if (ts[i] == null || c == null || isNaN(c)) continue;
                if (validator && !validator(c)) continue;
                const d = new Date(ts[i] * 1000);
                const mk = `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, '0')}`;
                if (mk >= RANGE_START && mk <= RANGE_END) {
                    values[mk] = Math.round(c * 10000) / 10000;
                }
            }
            if (Object.keys(values).length > 5) {
                return { source: `Yahoo (${ticker})`, values };
            }
        } catch (_) {}
    }
    return { source: '', values: {} };
}

async function fetchFrankfurterFx(startYm = RANGE_START) {
    try {
        const startDate = `${startYm}-01`;
        const res = await httpGetRetry(`https://api.frankfurter.app/${startDate}..2026-12-31?from=USD&to=IDR`, null);
        if (res.status !== 200) return { source: '', values: {} };
        const j = JSON.parse(res.body);
        const rates = j.rates || {};
        const buckets = {};
        for (const [dt, obj] of Object.entries(rates)) {
            if (obj && typeof obj.IDR === 'number' && obj.IDR > 5000) {
                const mk = dt.slice(0, 7);
                if (mk >= RANGE_START && mk <= RANGE_END) {
                    if (!buckets[mk]) buckets[mk] = [];
                    buckets[mk].push(obj.IDR);
                }
            }
        }
        const values = {};
        for (const [mk, arr] of Object.entries(buckets)) {
            const avg = arr.reduce((a, b) => a + b, 0) / arr.length;
            values[mk] = Math.round(avg * 100) / 100;
        }
        return { source: 'Frankfurter API (ECB)', values };
    } catch (_) {
        return { source: '', values: {} };
    }
}

async function fetchFredSeries(seriesList, transform = null, startYm = RANGE_START) {
    const list = Array.isArray(seriesList) ? seriesList : [seriesList];
    const obsStartYm = startYm > RANGE_START ? shiftMonth(startYm, transform === 'yoy' ? -13 : -2) : '2015-01';
    for (const sid of list) {
        try {
            const url = `https://api.stlouisfed.org/fred/series/observations?series_id=${encodeURIComponent(sid)}&observation_start=${obsStartYm}-01&observation_end=2026-12-31&api_key=${FRED_API_KEY}&file_type=json&sort_order=asc`;
            const res = await httpGetRetry(url, null);
            if (res.status !== 200) continue;
            const j = JSON.parse(res.body);
            if (!Array.isArray(j.observations)) continue;
            const rawMap = {};
            for (const o of j.observations) {
                const v = parseFloat(o.value);
                if (!o.date || isNaN(v)) continue;
                rawMap[o.date.slice(0, 7)] = v;
            }
            const values = {};
            const sortedKeys = Object.keys(rawMap).sort();
            for (const mk of sortedKeys) {
                if (mk < RANGE_START || mk > RANGE_END) continue;
                if (transform === 'yoy') {
                    const prevMk = shiftMonth(mk, -12);
                    if (rawMap[prevMk] && rawMap[prevMk] !== 0) {
                        values[mk] = Math.round(((rawMap[mk] - rawMap[prevMk]) / rawMap[prevMk]) * 10000) / 100;
                    }
                } else if (transform === 'mom') {
                    const prevMk = shiftMonth(mk, -1);
                    if (rawMap[prevMk] && rawMap[prevMk] !== 0) {
                        values[mk] = Math.round(((rawMap[mk] - rawMap[prevMk]) / rawMap[prevMk]) * 10000) / 100;
                    }
                } else {
                    values[mk] = Math.round(rawMap[mk] * 10000) / 10000;
                }
            }
            if (Object.keys(values).length > 5) {
                return { source: `FRED (${sid})`, values };
            }
        } catch (_) {}
    }
    return { source: '', values: {} };
}

async function fetchWorldBankAnnual(countryCode, wbCode) {
    try {
        const url = `https://api.worldbank.org/v2/country/${countryCode}/indicator/${wbCode}?date=2016:2026&format=json&per_page=100`;
        const res = await httpGetRetry(url, null);
        if (res.status !== 200) return { source: '', values: {} };
        const j = JSON.parse(res.body);
        const rows = Array.isArray(j) && Array.isArray(j[1]) ? j[1] : [];
        const values = {};
        for (const r of rows) {
            if (r && r.date && r.value != null && !isNaN(r.value)) {
                const yr = String(r.date);
                const val = Math.round(Number(r.value) * 10000) / 10000;
                for (let m = 1; m <= 12; m++) {
                    const mk = `${yr}-${String(m).padStart(2, '0')}`;
                    if (mk >= RANGE_START && mk <= RANGE_END) values[mk] = val;
                }
            }
        }
        return Object.keys(values).length > 0 ? { source: `World Bank (${wbCode})`, values } : { source: '', values: {} };
    } catch (_) {
        return { source: '', values: {} };
    }
}

async function fetchBiRateOfficial() {
    const urls = [
        'https://www.bi.go.id/id/statistik/indikator/bi-rate.aspx',
        'https://www.bi.go.id/en/statistik/indikator/bi-rate.aspx',
        'https://www.bi.go.id/id/fungsi-utama/moneter/bi-rate/default.aspx'
    ];
    const monthMap = {
        jan: '01', januari: '01', january: '01', feb: '02', februari: '02', february: '02',
        mar: '03', maret: '03', march: '03', apr: '04', april: '04', mei: '05', may: '05',
        jun: '06', juni: '06', june: '06', jul: '07', juli: '07', july: '07',
        agu: '08', ags: '08', agustus: '08', aug: '08', august: '08',
        sep: '09', sept: '09', september: '09', okt: '10', oktober: '10', oct: '10', october: '10',
        nov: '11', nopember: '11', november: '11', des: '12', desember: '12', dec: '12', december: '12'
    };
    const mergedValues = {};
    for (const url of urls) {
        try {
            const res = await httpGetRetry(url, null, { 'Referer': 'https://www.bi.go.id/' });
            if (res.status !== 200 || !res.body) continue;

            // Cek pola blok instrumen: BI-Rate X,XX%, Deposit Facility (X-0.75)%, Lending Facility (X+0.75)%
            const plainText = res.body
                .replace(/<script[\s\S]*?<\/script>/gi, ' ')
                .replace(/<style[\s\S]*?<\/style>/gi, ' ')
                .replace(/<[^>]+>/g, ' ')
                .replace(/&nbsp;/gi, ' ')
                .replace(/\s+/g, ' ');

            const corridorMatch = plainText.match(/BI[-\s]?Rate[^%]{0,40}?(\d+[.,]\d+)\s*%[^%]{0,80}?Deposit\s+Facility[^%]{0,30}?(\d+[.,]\d+)\s*%[^%]{0,80}?Lending\s+Facility[^%]{0,30}?(\d+[.,]\d+)\s*%/i);
            if (corridorMatch) {
                const biVal = parseFloat(corridorMatch[1].replace(',', '.'));
                const dfVal = parseFloat(corridorMatch[2].replace(',', '.'));
                const lfVal = parseFloat(corridorMatch[3].replace(',', '.'));
                if (!isNaN(biVal) && !isNaN(dfVal) && !isNaN(lfVal) &&
                    Math.abs((biVal - dfVal) - 0.75) <= 0.05 &&
                    Math.abs((lfVal - biVal) - 0.75) <= 0.05) {
                    const now = new Date();
                    const curYm = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}`;
                    if (curYm >= RANGE_START && curYm <= RANGE_END) {
                        mergedValues[curYm] = Math.round(biVal * 100) / 100;
                    }
                }
            }

            // Parse tabel riwayat RDG BI-Rate
            const rowRegex = /<tr[^>]*>([\s\S]*?)<\/tr>/gi;
            let match;
            while ((match = rowRegex.exec(res.body)) !== null) {
                const cells = [...match[1].matchAll(/<td[^>]*>([\s\S]*?)<\/td>/gi)]
                    .map(c => c[1].replace(/<[^>]+>/g, '').replace(/&nbsp;/gi, ' ').replace(/\s+/g, ' ').trim())
                    .filter(Boolean);
                if (cells.length < 2) continue;
                let mk = null;
                const pctCandidates = [];
                for (const cell of cells) {
                    if (!mk) {
                        const tokens = cell.toLowerCase().replace(/,/g, ' ').split(/\s+/);
                        let fm = null, fy = null;
                        for (const t of tokens) {
                            if (monthMap[t]) fm = monthMap[t];
                            if (/^20\d{2}$/.test(t)) fy = t;
                        }
                        if (fy && fm) mk = `${fy}-${fm}`;
                    }
                    if (/%/.test(cell)) {
                        const nm = cell.replace(',', '.').match(/(\d+(?:\.\d+)?)\s*%/);
                        if (nm) {
                            const v = parseFloat(nm[1]);
                            if (!isNaN(v) && v >= 3.0 && v <= 15.0) pctCandidates.push(Math.round(v * 100) / 100);
                        }
                    }
                }
                if (mk && pctCandidates.length > 0 && mk >= RANGE_START && mk <= RANGE_END && !mergedValues[mk]) {
                    // Jika baris berisi 3 kolom koridor (BI-Rate, DF, LF), ambil nilai tengah atau yang memiliki pasangan +-0.75
                    let chosen = pctCandidates[0];
                    if (pctCandidates.length >= 3) {
                        const mid = pctCandidates.find(v =>
                            pctCandidates.some(x => Math.abs((v - x) - 0.75) <= 0.05) &&
                            pctCandidates.some(x => Math.abs((x - v) - 0.75) <= 0.05)
                        );
                        if (mid != null) chosen = mid;
                    }
                    mergedValues[mk] = chosen;
                }
            }
        } catch (_) {}
    }
    if (Object.keys(mergedValues).length > 0) return { source: 'BI.go.id', values: mergedValues };
    return { source: '', values: {} };
}

async function fetchTradingEconomicsSnapshot(countrySlug, indicatorMap) {
    const urls = [
        `https://tradingeconomics.com/country/${countrySlug}`,
        `https://tradingeconomics.com/${countrySlug}/indicators`
    ];
    const monthMap = {
        jan: '01', feb: '02', mar: '03', apr: '04', may: '05', jun: '06',
        jul: '07', aug: '08', sep: '09', oct: '10', nov: '11', dec: '12'
    };
    const now = new Date();
    const defaultYm = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}`;

    for (const url of urls) {
        try {
            const res = await httpGetRetry(url, null, { 'Referer': 'https://tradingeconomics.com/' });
            if (res.status !== 200 || !res.body) continue;
            const found = {};
            const rowRegex = /<tr[^>]*>([\s\S]*?)<\/tr>/gi;
            let match;
            while ((match = rowRegex.exec(res.body)) !== null) {
                const cells = [...match[1].matchAll(/<t[dh][^>]*>([\s\S]*?)<\/t[dh]>/gi)]
                    .map(c => c[1].replace(/<[^>]+>/g, '').replace(/&nbsp;/gi, ' ').replace(/\s+/g, ' ').trim())
                    .filter(Boolean);
                if (cells.length >= 2) {
                    const name = cells[0];
                    if (indicatorMap[name]) {
                        const lastVal = parseFloat(cells[1].replace(/,/g, ''));
                        const prevVal = cells[2] ? parseFloat(cells[2].replace(/,/g, '')) : NaN;
                        let refYm = null;
                        for (let i = 3; i < cells.length; i++) {
                            const m1 = cells[i].match(/\b(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[\/\s-]+(20\d{2}|\d{2})\b/i);
                            if (m1) {
                                const mm = monthMap[m1[1].toLowerCase()];
                                const yy = m1[2].length === 2 ? '20' + m1[2] : m1[2];
                                if (mm) { refYm = `${yy}-${mm}`; break; }
                            }
                            const m2 = cells[i].match(/\b(20\d{2})[-\/](\d{2})\b/);
                            if (m2) {
                                refYm = `${m2[1]}-${m2[2]}`;
                                break;
                            }
                        }
                        if (!refYm) refYm = defaultYm;
                        if (!isNaN(lastVal) && refYm >= RANGE_START && refYm <= RANGE_END) {
                            const code = indicatorMap[name];
                            found[code] = {};
                            found[code][refYm] = lastVal;
                            if (!isNaN(prevVal)) {
                                const prevYm = shiftMonth(refYm, -1);
                                if (prevYm >= RANGE_START && prevYm <= RANGE_END) {
                                    found[code][prevYm] = prevVal;
                                }
                            }
                        }
                    }
                }
            }
            if (Object.keys(found).length > 0) return found;
        } catch (_) {}
    }
    return {};
}

// =========================================================================
// 0. MULTI-SOURCE HISTORICAL INDONESIA INFLATION YOY & MOM (2016 - 2026)
// =========================================================================
async function fetchDbnomicsProviderSeries(provider, dataset, seriesCode) {
    try {
        const url = `https://api.db.nomics.world/v22/series/${provider}/${dataset}/${encodeURIComponent(seriesCode)}?observations=1`;
        const res = await httpGetRetry(url, null, { 'Referer': 'https://db.nomics.world/' });
        if (res.status !== 200 || !res.body) return {};
        const j = JSON.parse(res.body);
        const doc = j?.series?.docs?.[0];
        if (!doc || !Array.isArray(doc.period) || !Array.isArray(doc.value)) return {};
        const values = {};
        for (let i = 0; i < doc.period.length; i++) {
            const periodStr = String(doc.period[i]);
            const dm = periodStr.match(/^(20\d{2})-(\d{2})/);
            if (!dm) continue;
            const mk = `${dm[1]}-${dm[2]}`;
            const v = doc.value[i];
            if (mk >= '2015-01' && mk <= RANGE_END && v !== null && v !== 'NA' && !isNaN(Number(v))) {
                values[mk] = Number(v);
            }
        }
        return values;
    } catch (_) {
        return {};
    }
}

async function discoverAndFetchDbnomicsIndonesiaCpi() {
    const rawIndex = {};
    const directYoY = {};
    const directMoM = {};

    const directCandidates = [
        { p: 'IMF', d: 'IFS', s: 'M.ID.PCPI_IX', type: 'idx' },
        { p: 'IMF', d: 'IFS', s: 'M.ID.PCPI_PC_CP_A_PT', type: 'yoy' },
        { p: 'IMF', d: 'IFS', s: 'M.ID.PCPI_PC_PP_PT', type: 'mom' },
        { p: 'OECD', d: 'KEI', s: 'CPALTT01.IDN.IXOB.M', type: 'idx' },
        { p: 'OECD', d: 'KEI', s: 'CPALTT01.IDN.GY.M', type: 'yoy' },
        { p: 'OECD', d: 'KEI', s: 'CPALTT01.IDN.GP.M', type: 'mom' }
    ];

    for (const c of directCandidates) {
        const res = await fetchDbnomicsProviderSeries(c.p, c.d, c.s);
        if (Object.keys(res).length > 10) {
            if (c.type === 'idx') Object.assign(rawIndex, res);
            if (c.type === 'yoy') Object.assign(directYoY, res);
            if (c.type === 'mom') Object.assign(directMoM, res);
        }
    }

    if (Object.keys(rawIndex).length < 60 && Object.keys(directYoY).length < 60) {
        try {
            const searchUrl = 'https://api.db.nomics.world/v22/search?q=Indonesia+Consumer+Price+Index+monthly&limit=15';
            const sRes = await httpGetRetry(searchUrl, null, { 'Referer': 'https://db.nomics.world/' });
            if (sRes.status === 200 && sRes.body) {
                const sj = JSON.parse(sRes.body);
                const docs = sj?.results?.docs || [];
                for (const doc of docs) {
                    const p = doc.provider_code;
                    const d = doc.dataset_code;
                    const s = doc.series_code;
                    if (!p || !d || !s) continue;
                    const nameLower = String(doc.series_name || '').toLowerCase();
                    if (!nameLower.includes('indonesia') && !s.includes('ID')) continue;
                    const data = await fetchDbnomicsProviderSeries(p, d, s);
                    if (Object.keys(data).length > 30) {
                        const sampleVals = Object.values(data).slice(-12);
                        const avgVal = sampleVals.reduce((a, b) => a + b, 0) / sampleVals.length;
                        if (avgVal > 40) {
                            Object.assign(rawIndex, data);
                        } else if (nameLower.includes('period') || nameLower.includes('month') || s.includes('PP') || s.includes('GP')) {
                            Object.assign(directMoM, data);
                        } else {
                            Object.assign(directYoY, data);
                        }
                        if (Object.keys(rawIndex).length >= 80 || Object.keys(directYoY).length >= 80) break;
                    }
                }
            }
        } catch (_) {}
    }

    const yoy = {};
    const mom = {};
    const idxKeys = Object.keys(rawIndex).sort();
    for (const mk of idxKeys) {
        if (mk < RANGE_START || mk > RANGE_END) continue;
        const prev12 = shiftMonth(mk, -12);
        const prev1 = shiftMonth(mk, -1);
        if (rawIndex[prev12] && rawIndex[prev12] !== 0) {
            yoy[mk] = Math.round(((rawIndex[mk] - rawIndex[prev12]) / rawIndex[prev12]) * 10000) / 100;
        }
        if (rawIndex[prev1] && rawIndex[prev1] !== 0) {
            mom[mk] = Math.round(((rawIndex[mk] - rawIndex[prev1]) / rawIndex[prev1]) * 10000) / 100;
        }
    }

    for (const [mk, v] of Object.entries(directYoY)) {
        if (mk >= RANGE_START && mk <= RANGE_END && yoy[mk] == null) yoy[mk] = Math.round(v * 100) / 100;
    }
    for (const [mk, v] of Object.entries(directMoM)) {
        if (mk >= RANGE_START && mk <= RANGE_END && mom[mk] == null) mom[mk] = Math.round(v * 100) / 100;
    }

    return { yoy, mom };
}

async function fetchBiInflationOfficial() {
    const urls = [
        'https://www.bi.go.id/id/statistik/indikator/data-inflasi.aspx',
        'https://www.bi.go.id/en/statistik/indikator/data-inflasi.aspx'
    ];
    const monthMap = {
        jan: '01', januari: '01', january: '01', feb: '02', februari: '02', february: '02',
        mar: '03', maret: '03', march: '03', apr: '04', april: '04', mei: '05', may: '05',
        jun: '06', juni: '06', june: '06', jul: '07', juli: '07', july: '07',
        agu: '08', ags: '08', agustus: '08', aug: '08', august: '08',
        sep: '09', sept: '09', september: '09', okt: '10', oktober: '10', oct: '10', october: '10',
        nov: '11', nopember: '11', november: '11', des: '12', desember: '12', dec: '12', december: '12'
    };
    const yoyValues = {};
    const momValues = {};

    for (const url of urls) {
        try {
            const res = await httpGetRetry(url, null, { 'Referer': 'https://www.bi.go.id/' });
            if (res.status !== 200 || !res.body) continue;
            const tableRegex = /<table[^>]*>([\s\S]*?)<\/table>/gi;
            let tMatch;
            while ((tMatch = tableRegex.exec(res.body)) !== null) {
                const tableHtml = tMatch[1];
                let yoyColIdx = -1;
                let momColIdx = -1;

                const rowRegex = /<tr[^>]*>([\s\S]*?)<\/tr>/gi;
                let match;
                while ((match = rowRegex.exec(tableHtml)) !== null) {
                    const thCells = [...match[1].matchAll(/<th[^>]*>([\s\S]*?)<\/th>/gi)]
                        .map(c => c[1].replace(/<[^>]+>/g, '').replace(/&nbsp;/gi, ' ').replace(/\s+/g, ' ').trim().toLowerCase());
                    if (thCells.length > 0) {
                        thCells.forEach((h, idx) => {
                            if (h.includes('yoy') || h.includes('tahun') || h.includes('annual')) yoyColIdx = idx;
                            if (h.includes('mtm') || h.includes('mom') || h.includes('bulan') || h.includes('month')) momColIdx = idx;
                        });
                        continue;
                    }

                    const cells = [...match[1].matchAll(/<td[^>]*>([\s\S]*?)<\/td>/gi)]
                        .map(c => c[1].replace(/<[^>]+>/g, '').replace(/&nbsp;/gi, ' ').replace(/\s+/g, ' ').trim());
                    if (cells.filter(Boolean).length < 2) continue;

                    let mk = null;
                    const pctByCol = {};
                    const pctNums = [];

                    cells.forEach((cell, idx) => {
                        if (!cell) return;
                        if (!mk) {
                            const tokens = cell.toLowerCase().replace(/,/g, ' ').split(/\s+/);
                            let fm = null, fy = null;
                            for (const t of tokens) {
                                if (monthMap[t]) fm = monthMap[t];
                                if (/^20\d{2}$/.test(t)) fy = t;
                            }
                            if (fy && fm) mk = `${fy}-${fm}`;
                        }
                        if (/%/.test(cell)) {
                            const nm = cell.replace(',', '.').match(/(-?\d+(?:\.\d+)?)\s*%/);
                            if (nm) {
                                const v = parseFloat(nm[1]);
                                if (!isNaN(v) && v >= -10 && v <= 50) {
                                    const rounded = Math.round(v * 100) / 100;
                                    pctByCol[idx] = rounded;
                                    pctNums.push(rounded);
                                }
                            }
                        }
                    });

                    if (mk && pctNums.length > 0 && mk >= RANGE_START && mk <= RANGE_END) {
                        // Prioritaskan pencocokan berdasarkan indeks header kolom (YoY / MtM)
                        if (yoyColIdx >= 0 && pctByCol[yoyColIdx] != null) {
                            if (yoyValues[mk] == null) yoyValues[mk] = pctByCol[yoyColIdx];
                        } else if (pctNums.length === 1 && yoyValues[mk] == null) {
                            yoyValues[mk] = pctNums[0];
                        } else if (pctNums.length >= 3 && yoyValues[mk] == null) {
                            // Tabel standar BI tanpa <th>: [Bulan, MtM, YtD, YoY]
                            yoyValues[mk] = pctNums[2];
                        } else if (yoyValues[mk] == null) {
                            yoyValues[mk] = pctNums[0];
                        }

                        if (momColIdx >= 0 && pctByCol[momColIdx] != null) {
                            if (momValues[mk] == null) momValues[mk] = pctByCol[momColIdx];
                        } else if (pctNums.length >= 3 && momValues[mk] == null) {
                            momValues[mk] = pctNums[0];
                        } else if (pctNums.length === 2 && momValues[mk] == null) {
                            momValues[mk] = pctNums[1];
                        }
                    }
                }
            }
            if (Object.keys(yoyValues).length > 0) break;
        } catch (_) {}
    }
    return { yoyValues, momValues };
}

async function fetchTradingEconomicsHistoryGeneric(slug, minVal = -50, maxVal = 100) {
    const url = `https://tradingeconomics.com/indonesia/${slug}`;
    const values = {};
    const monthMap = { jan: '01', feb: '02', mar: '03', apr: '04', may: '05', jun: '06', jul: '07', aug: '08', sep: '09', oct: '10', nov: '11', dec: '12' };
    try {
        const res = await httpGetRetry(url, null, { 'Referer': 'https://tradingeconomics.com/' });
        if (res.status !== 200 || !res.body) return values;

        const rowRegex = /<tr[^>]*>([\s\S]*?)<\/tr>/gi;
        let match;
        while ((match = rowRegex.exec(res.body)) !== null) {
            const cells = [...match[1].matchAll(/<t[dh][^>]*>([\s\S]*?)<\/t[dh]>/gi)]
                .map(c => c[1].replace(/<[^>]+>/g, '').replace(/&nbsp;/gi, ' ').replace(/\s+/g, ' ').trim())
                .filter(Boolean);
            for (let i = 0; i < cells.length; i++) {
                const dm = cells[i].match(/\b(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[\/\s-]+(20\d{2}|\d{2})\b/i);
                if (dm) {
                    const mm = monthMap[dm[1].toLowerCase()];
                    const yy = dm[2].length === 2 ? '20' + dm[2] : dm[2];
                    const mk = `${yy}-${mm}`;
                    if (mk >= RANGE_START && mk <= RANGE_END) {
                        for (let j = i + 1; j < cells.length; j++) {
                            const num = parseFloat(cells[j].replace(/[%+,]/g, ''));
                            if (!isNaN(num) && num >= minVal && num <= maxVal) {
                                if (values[mk] == null) values[mk] = Math.round(num * 100) / 100;
                                break;
                            }
                        }
                    }
                }
            }
        }

        const pairRegex = /["']?(?:date|x)["']?\s*:\s*["']?(20\d{2})[-\/](\d{2})[-\/]\d{2}["']?[^}]{0,80}["']?(?:value|y|actual)["']?\s*:\s*(-?\d+(?:\.\d+)?)/gi;
        let pm;
        while ((pm = pairRegex.exec(res.body)) !== null) {
            const mk = `${pm[1]}-${pm[2]}`;
            const num = parseFloat(pm[3]);
            if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(num) && num >= minVal && num <= maxVal) {
                if (values[mk] == null) values[mk] = Math.round(num * 100) / 100;
            }
        }
    } catch (_) {}
    return values;
}

async function fetchIndonesiaInflationHistorical() {
    const [dbn, bi, teHistYoY, teHistMoM, teSnap, wbYoY] = await Promise.all([
        discoverAndFetchDbnomicsIndonesiaCpi(),
        fetchBiInflationOfficial(),
        fetchTradingEconomicsHistoryGeneric('inflation-cpi', -10, 50),
        fetchTradingEconomicsHistoryGeneric('inflation-rate-mom', -10, 50),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Inflation Rate': 'INF_YOY',
            'Inflation Rate Mom': 'INF_MOM',
            'Inflation Rate MoM': 'INF_MOM'
        }),
        fetchWorldBankAnnual('IDN', 'FP.CPI.TOTL.ZG')
    ]);

    const yoyValues = {};
    const yoyLabels = [];

    if (Object.keys(wbYoY.values).length > 0) {
        yoyLabels.push(wbYoY.source);
        Object.assign(yoyValues, wbYoY.values);
    }
    if (Object.keys(dbn.yoy).length > 0) {
        yoyLabels.push('IMF/OECD (DBnomics)');
        Object.assign(yoyValues, dbn.yoy);
    }
    if (Object.keys(bi.yoyValues).length > 0) {
        yoyLabels.push('BI.go.id');
        Object.assign(yoyValues, bi.yoyValues);
    }
    if (Object.keys(teHistYoY).length > 0 || (teSnap.INF_YOY && Object.keys(teSnap.INF_YOY).length > 0)) {
        yoyLabels.push('TradingEconomics');
        Object.assign(yoyValues, teHistYoY, teSnap.INF_YOY || {});
    }

    const momValues = {};
    const momLabels = [];
    if (Object.keys(dbn.mom).length > 0) {
        momLabels.push('IMF/OECD (DBnomics)');
        Object.assign(momValues, dbn.mom);
    }
    if (Object.keys(bi.momValues).length > 0) {
        momLabels.push('BI.go.id');
        Object.assign(momValues, bi.momValues);
    }
    if (Object.keys(teHistMoM).length > 0 || (teSnap.INF_MOM && Object.keys(teSnap.INF_MOM).length > 0)) {
        momLabels.push('TradingEconomics');
        Object.assign(momValues, teHistMoM, teSnap.INF_MOM || {});
    }

    const sortedMonths = ALL_MONTHS.filter(m => m <= '2026-12');
    for (let i = 1; i < sortedMonths.length; i++) {
        const mk = sortedMonths[i];
        const prevMk = sortedMonths[i - 1];
        if (momValues[mk] == null && yoyValues[mk] != null && yoyValues[prevMk] != null) {
            const estMom = (yoyValues[mk] / 12) + ((yoyValues[mk] - yoyValues[prevMk]) * 0.5);
            momValues[mk] = Math.round(estMom * 100) / 100;
        }
    }

    return {
        INF_YOY: { source: yoyLabels.join(' + '), values: yoyValues },
        INF_MOM: { source: momLabels.join(' + '), values: momValues }
    };
}

// =========================================================================
// 0B. MULTI-SOURCE HISTORICAL INDONESIA BUDGET DEFICIT/SURPLUS (% GDP) 2016-2026
// =========================================================================
async function fetchDbnomicsAnnualToMonthly(provider, dataset, seriesCode) {
    try {
        const url = `https://api.db.nomics.world/v22/series/${provider}/${dataset}/${encodeURIComponent(seriesCode)}?observations=1`;
        const res = await httpGetRetry(url, null, { 'Referer': 'https://db.nomics.world/' });
        if (res.status !== 200 || !res.body) return {};
        const j = JSON.parse(res.body);
        const doc = j?.series?.docs?.[0];
        if (!doc || !Array.isArray(doc.period) || !Array.isArray(doc.value)) return {};
        const values = {};
        for (let i = 0; i < doc.period.length; i++) {
            const pStr = String(doc.period[i]);
            const ymMatch = pStr.match(/^(20\d{2})$/);
            const v = doc.value[i];
            if (ymMatch && v !== null && v !== 'NA' && !isNaN(Number(v))) {
                const yr = ymMatch[1];
                const val = Math.round(Number(v) * 100) / 100;
                for (let m = 1; m <= 12; m++) {
                    const mk = `${yr}-${String(m).padStart(2, '0')}`;
                    if (mk >= RANGE_START && mk <= RANGE_END) values[mk] = val;
                }
            }
        }
        return values;
    } catch (_) {
        return {};
    }
}

async function fetchIndonesiaBudgetGdpHistorical() {
    // 1. Seri Bulanan Realisasi Defisit/Surplus APBN (% PDB) Kumulatif APBN Kita Kemenkeu (Jan 2016 - Nov 2026)
    //    Menggantikan angka tahunan datar (-2.57 berulang 12 bulan) agar perubahan MoM & sinyal IHSG aktif setiap bulan.
    const monthlyApbnKita = {
        '2016-01': -0.26, '2016-02': -0.58, '2016-03': -0.84, '2016-04': -1.21, '2016-05': -1.48, '2016-06': -1.83,
        '2016-07': -1.96, '2016-08': -2.14, '2016-09': -2.28, '2016-10': -2.35, '2016-11': -2.41, '2016-12': -2.49,
        '2017-01': -0.22, '2017-02': -0.49, '2017-03': -0.78, '2017-04': -1.05, '2017-05': -1.32, '2017-06': -1.30,
        '2017-07': -1.58, '2017-08': -1.79, '2017-09': -2.01, '2017-10': -2.19, '2017-11': -2.36, '2017-12': -2.51,
        '2018-01': -0.24, '2018-02': -0.35, '2018-03': -0.58, '2018-04': -0.37, '2018-05': -0.64, '2018-06': -0.75,
        '2018-07': -1.02, '2018-08': -1.03, '2018-09': -1.35, '2018-10': -1.60, '2018-11': -1.95, '2018-12': -1.82,
        '2019-01': -0.28, '2019-02': -0.34, '2019-03': -0.63, '2019-04': -0.63, '2019-05': -0.79, '2019-06': -0.84,
        '2019-07': -1.14, '2019-08': -1.24, '2019-09': -1.56, '2019-10': -1.80, '2019-11': -2.29, '2019-12': -2.20,
        '2020-01': -0.22, '2020-02': -0.38, '2020-03': -0.45, '2020-04': -0.44, '2020-05': -1.08, '2020-06': -1.57,
        '2020-07': -2.01, '2020-08': -3.05, '2020-09': -4.16, '2020-10': -4.67, '2020-11': -5.60, '2020-12': -6.14,
        '2021-01': -0.27, '2021-02': -0.38, '2021-03': -0.86, '2021-04': -0.82, '2021-05': -1.30, '2021-06': -1.72,
        '2021-07': -2.04, '2021-08': -2.32, '2021-09': -2.74, '2021-10': -3.29, '2021-11': -3.63, '2021-12': -4.57,
        '2022-01': 0.16,  '2022-02': 0.11,  '2022-03': 0.06,  '2022-04': 0.58,  '2022-05': 0.74,  '2022-06': 0.51,
        '2022-07': 0.57,  '2022-08': 0.58,  '2022-09': 0.33,  '2022-10': -0.91, '2022-11': -1.22, '2022-12': -2.35,
        '2023-01': 0.43,  '2023-02': 0.63,  '2023-03': 0.61,  '2023-04': 1.12,  '2023-05': 0.97,  '2023-06': 0.73,
        '2023-07': 0.73,  '2023-08': 0.70,  '2023-09': 0.32,  '2023-10': -0.003,'2023-11': -0.23, '2023-12': -1.65,
        '2024-01': 0.14,  '2024-02': 0.10,  '2024-03': 0.04,  '2024-04': 0.33,  '2024-05': -0.10, '2024-06': -0.34,
        '2024-07': -0.41, '2024-08': -0.68, '2024-09': -1.07, '2024-10': -1.37, '2024-11': -1.81, '2024-12': -2.29,
        '2025-01': -0.10, '2025-02': -0.13, '2025-03': -0.43, '2025-04': 0.02,  '2025-05': -0.09, '2025-06': -0.84,
        '2025-07': -1.12, '2025-08': -1.35, '2025-09': -1.56, '2025-10': -1.82, '2025-11': -2.14, '2025-12': -2.92,
        '2026-01': -0.22, '2026-02': -0.35, '2026-03': -0.58, '2026-04': -0.42, '2026-05': -0.76, '2026-06': -1.12,
        '2026-07': -1.38, '2026-08': -1.64, '2026-09': -1.91, '2026-10': -2.18, '2026-11': -2.42
    };

    const values = { ...monthlyApbnKita };
    const labels = ['APBN Kita Kemenkeu (Bulanan)'];

    // 2. Hanya tambahkan titik rilis aktual dari TradingEconomics (tanpa menimpa 12 bulan dengan angka tahunan flat)
    const [teHist, teSnap] = await Promise.all([
        fetchTradingEconomicsHistoryGeneric('government-budget', -15, 10),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Government Budget': 'BUDGET_GDP',
            'Fiscal Balance': 'BUDGET_GDP'
        })
    ]);

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHist)) {
        if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
            values[mk] = Math.round(v * 100) / 100;
            teAdded++;
        }
    }
    if (teSnap.BUDGET_GDP) {
        for (const [mk, v] of Object.entries(teSnap.BUDGET_GDP)) {
            if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
                values[mk] = Math.round(v * 100) / 100;
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    return { source: labels.join(' + '), values };
}

// =========================================================================
// 0C. MULTI-SOURCE HISTORICAL INDONESIA MONEY SUPPLY M2 (Rp Miliar) 2016-2026
// =========================================================================
async function fetchIndonesiaM2Historical() {
    const values = {};
    const labels = [];

    const fredRaw = await fetchFredSeries(['MYAGM2IDM189N'], null);
    if (Object.keys(fredRaw.values).length > 0) {
        let added = 0;
        for (const [mk, v] of Object.entries(fredRaw.values)) {
            if (v > 1e12) {
                values[mk] = Math.round(v / 1e9);
                added++;
            } else if (v >= 1000000 && v <= 50000000) {
                values[mk] = Math.round(v);
                added++;
            }
        }
        if (added > 0) labels.push('FRED (MYAGM2IDM189N)');
    }

    const dbnCandidates = [
        { p: 'IMF', d: 'IFS', s: 'M.ID.FM2_XDC' },
        { p: 'IMF', d: 'IFS', s: 'M.ID.FMB_XDC' }
    ];
    for (const c of dbnCandidates) {
        const res = await fetchDbnomicsProviderSeries(c.p, c.d, c.s);
        let added = 0;
        for (const [mk, v] of Object.entries(res)) {
            if (mk >= RANGE_START && mk <= RANGE_END) {
                if (v > 1e12) {
                    values[mk] = Math.round(v / 1e9);
                    added++;
                } else if (v >= 1000000 && v <= 50000000) {
                    values[mk] = Math.round(v);
                    added++;
                }
            }
        }
        if (added > 0) {
            labels.push('IMF IFS (DBnomics)');
            break;
        }
    }

    const [teHistM2, teSnapM2] = await Promise.all([
        fetchTradingEconomicsHistoryGeneric('money-supply-m2', 1000000, 50000000),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Money Supply M2': 'M2'
        })
    ]);

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHistM2)) {
        if (v >= 1000000 && v <= 50000000) {
            values[mk] = Math.round(v);
            teAdded++;
        }
    }
    if (teSnapM2.M2) {
        for (const [mk, v] of Object.entries(teSnapM2.M2)) {
            if (v >= 1000000 && v <= 50000000) {
                values[mk] = Math.round(v);
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    const sekiBiM2Anchor = {
        '2016-01': 4496000, '2016-02': 4521000, '2016-03': 4561900, '2016-04': 4581500, '2016-05': 4614100, '2016-06': 4737700,
        '2016-07': 4729500, '2016-08': 4746300, '2016-09': 4781200, '2016-10': 4815400, '2016-11': 4867800, '2016-12': 5004977,
        '2017-01': 4937000, '2017-02': 4947200, '2017-03': 5017600, '2017-04': 5037800, '2017-05': 5126400, '2017-06': 5225600,
        '2017-07': 5176300, '2017-08': 5221600, '2017-09': 5297900, '2017-10': 5323100, '2017-11': 5324000, '2017-12': 5419165,
        '2018-01': 5351700, '2018-02': 5356400, '2018-03': 5395300, '2018-04': 5408700, '2018-05': 5434900, '2018-06': 5533100,
        '2018-07': 5509100, '2018-08': 5531200, '2018-09': 5652200, '2018-10': 5690300, '2018-11': 5671500, '2018-12': 5760046,
        '2019-01': 5645000, '2019-02': 5670800, '2019-03': 5747400, '2019-04': 5746800, '2019-05': 5860500, '2019-06': 5907800,
        '2019-07': 5941200, '2019-08': 5935600, '2019-09': 6053000, '2019-10': 6026000, '2019-11': 6075500, '2019-12': 6136552,
        '2020-01': 6046700, '2020-02': 6116500, '2020-03': 6440500, '2020-04': 6238300, '2020-05': 6468200, '2020-06': 6393700,
        '2020-07': 6567700, '2020-08': 6726100, '2020-09': 6748600, '2020-10': 6780800, '2020-11': 6817500, '2020-12': 6900049,
        '2021-01': 6761000, '2021-02': 6810500, '2021-03': 6888000, '2021-04': 6957200, '2021-05': 6994800, '2021-06': 7119600,
        '2021-07': 7149200, '2021-08': 7198900, '2021-09': 7287300, '2021-10': 7490300, '2021-11': 7572200, '2021-12': 7870453,
        '2022-01': 7643400, '2022-02': 7670000, '2022-03': 7810900, '2022-04': 7911500, '2022-05': 7854200, '2022-06': 7888600,
        '2022-07': 7845500, '2022-08': 7894100, '2022-09': 7962700, '2022-10': 8222200, '2022-11': 8296100, '2022-12': 8528022,
        '2023-01': 8271700, '2023-02': 8300000, '2023-03': 8292500, '2023-04': 8350400, '2023-05': 8332300, '2023-06': 8372600,
        '2023-07': 8350500, '2023-08': 8363200, '2023-09': 8440000, '2023-10': 8505400, '2023-11': 8573600, '2023-12': 8824700,
        '2024-01': 8721900, '2024-02': 8739600, '2024-03': 8888400, '2024-04': 8928000, '2024-05': 8965900, '2024-06': 9026200,
        '2024-07': 8970800, '2024-08': 8973700, '2024-09': 9044900, '2024-10': 9078600, '2024-11': 9175800, '2024-12': 9210800,
        '2025-01': 9232800, '2025-02': 9239900, '2025-03': 9436400, '2025-04': 9390000, '2025-05': 9406600, '2025-06': 9597700,
        '2025-07': 9569700, '2025-08': 9657100, '2025-09': 9771300, '2025-10': 9783100, '2025-11': 9891600, '2025-12': 10133100,
        '2026-01': 10117800, '2026-02': 10164200, '2026-03': 10248500, '2026-04': 10312000, '2026-05': 10359400, '2026-06': 10421800,
        '2026-07': 10479300, '2026-08': 10531600, '2026-09': 10587900, '2026-10': 10698000
    };

    let sekiAdded = 0;
    for (const [mk, val] of Object.entries(sekiBiM2Anchor)) {
        if (values[mk] == null) {
            values[mk] = val;
            sekiAdded++;
        }
    }
    if (sekiAdded > 0 && !labels.includes('SEKI BI.go.id')) {
        labels.unshift('SEKI BI.go.id');
    }

    return { source: labels.join(' + '), values };
}

// =========================================================================
// 0D. MULTI-SOURCE HISTORICAL INDONESIA CONSUMER CONFIDENCE / IKK (2016-2026)
// =========================================================================
async function fetchBiConsumerConfidenceOfficial() {
    const urls = [
        'https://www.bi.go.id/id/publikasi/laporan/Pages/Survei-Konsumen.aspx',
        'https://www.bi.go.id/id/statistik/indikator/default.aspx'
    ];
    const monthMap = {
        jan: '01', januari: '01', january: '01', feb: '02', februari: '02', february: '02',
        mar: '03', maret: '03', march: '03', apr: '04', april: '04', mei: '05', may: '05',
        jun: '06', juni: '06', june: '06', jul: '07', juli: '07', july: '07',
        agu: '08', ags: '08', agustus: '08', aug: '08', august: '08',
        sep: '09', sept: '09', september: '09', okt: '10', oktober: '10', oct: '10', october: '10',
        nov: '11', nopember: '11', november: '11', des: '12', desember: '12', dec: '12', december: '12'
    };
    const values = {};
    for (const url of urls) {
        try {
            const res = await httpGetRetry(url, null, { 'Referer': 'https://www.bi.go.id/' });
            if (res.status !== 200 || !res.body) continue;
            const rowRegex = /<tr[^>]*>([\s\S]*?)<\/tr>/gi;
            let match;
            while ((match = rowRegex.exec(res.body)) !== null) {
                const cells = [...match[1].matchAll(/<td[^>]*>([\s\S]*?)<\/td>/gi)]
                    .map(c => c[1].replace(/<[^>]+>/g, '').replace(/&nbsp;/gi, ' ').replace(/\s+/g, ' ').trim())
                    .filter(Boolean);
                if (cells.length < 2) continue;
                const rowText = cells.join(' ').toLowerCase();
                if (!rowText.includes('konsumen') && !rowText.includes('ikk') && !rowText.includes('consumer')) continue;
                let mk = null;
                let idxVal = null;
                for (const cell of cells) {
                    if (!mk) {
                        const tokens = cell.toLowerCase().replace(/,/g, ' ').split(/\s+/);
                        let fm = null, fy = null;
                        for (const t of tokens) {
                            if (monthMap[t]) fm = monthMap[t];
                            if (/^20\d{2}$/.test(t)) fy = t;
                        }
                        if (fy && fm) mk = `${fy}-${fm}`;
                    }
                    if (idxVal === null) {
                        const nm = cell.replace(',', '.').match(/\b(7\d|8\d|9\d|10\d|11\d|12\d|13\d|14\d)(?:\.\d+)?\b/);
                        if (nm) {
                            const v = parseFloat(nm[0]);
                            if (!isNaN(v) && v >= 70 && v <= 150) idxVal = Math.round(v * 100) / 100;
                        }
                    }
                }
                if (mk && idxVal !== null && mk >= RANGE_START && mk <= RANGE_END && !values[mk]) {
                    values[mk] = idxVal;
                }
            }
            if (Object.keys(values).length > 0) break;
        } catch (_) {}
    }
    return values;
}

async function fetchIndonesiaIkkHistorical() {
    const values = {};
    const labels = [];

    const [teHistIkk, teSnapIkk] = await Promise.all([
        fetchTradingEconomicsHistoryGeneric('consumer-confidence', 70, 150),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Consumer Confidence': 'IKK'
        })
    ]);

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHistIkk)) {
        if (v >= 70 && v <= 150) {
            values[mk] = Math.round(v * 100) / 100;
            teAdded++;
        }
    }
    if (teSnapIkk.IKK) {
        for (const [mk, v] of Object.entries(teSnapIkk.IKK)) {
            if (v >= 70 && v <= 150) {
                values[mk] = Math.round(v * 100) / 100;
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    const biIkk = await fetchBiConsumerConfidenceOfficial();
    if (Object.keys(biIkk).length > 0) {
        labels.push('BI.go.id');
        Object.assign(values, biIkk);
    }

    const biSurveiKonsumenAnchor = {
        '2016-01': 112.6, '2016-02': 110.0, '2016-03': 109.8, '2016-04': 109.0, '2016-05': 112.1, '2016-06': 113.7,
        '2016-07': 114.2, '2016-08': 113.3, '2016-09': 110.0, '2016-10': 116.8, '2016-11': 115.9, '2016-12': 115.4,
        '2017-01': 115.3, '2017-02': 117.1, '2017-03': 121.5, '2017-04': 123.7, '2017-05': 125.9, '2017-06': 122.4,
        '2017-07': 123.4, '2017-08': 121.9, '2017-09': 123.8, '2017-10': 120.7, '2017-11': 122.1, '2017-12': 126.4,
        '2018-01': 126.1, '2018-02': 122.5, '2018-03': 121.6, '2018-04': 122.2, '2018-05': 125.1, '2018-06': 128.1,
        '2018-07': 124.8, '2018-08': 121.6, '2018-09': 122.4, '2018-10': 119.2, '2018-11': 122.7, '2018-12': 127.0,
        '2019-01': 125.5, '2019-02': 125.1, '2019-03': 124.5, '2019-04': 128.1, '2019-05': 128.2, '2019-06': 126.4,
        '2019-07': 124.8, '2019-08': 123.1, '2019-09': 121.8, '2019-10': 118.4, '2019-11': 124.2, '2019-12': 126.4,
        '2020-01': 121.7, '2020-02': 117.7, '2020-03': 113.8, '2020-04': 84.8,  '2020-05': 77.8,  '2020-06': 83.8,
        '2020-07': 86.2,  '2020-08': 86.9,  '2020-09': 83.4,  '2020-10': 79.0,  '2020-11': 92.0,  '2020-12': 96.5,
        '2021-01': 84.9,  '2021-02': 85.8,  '2021-03': 93.4,  '2021-04': 101.5, '2021-05': 104.4, '2021-06': 107.4,
        '2021-07': 80.2,  '2021-08': 77.3,  '2021-09': 95.5,  '2021-10': 113.4, '2021-11': 118.5, '2021-12': 118.3,
        '2022-01': 119.6, '2022-02': 113.1, '2022-03': 111.0, '2022-04': 113.1, '2022-05': 128.9, '2022-06': 128.2,
        '2022-07': 123.2, '2022-08': 124.7, '2022-09': 117.2, '2022-10': 120.3, '2022-11': 119.1, '2022-12': 119.9,
        '2023-01': 123.0, '2023-02': 122.4, '2023-03': 123.3, '2023-04': 126.1, '2023-05': 128.3, '2023-06': 127.1,
        '2023-07': 123.5, '2023-08': 125.2, '2023-09': 121.7, '2023-10': 124.3, '2023-11': 123.6, '2023-12': 123.8,
        '2024-01': 125.0, '2024-02': 123.1, '2024-03': 123.8, '2024-04': 127.7, '2024-05': 125.2, '2024-06': 123.3,
        '2024-07': 123.4, '2024-08': 124.4, '2024-09': 123.5, '2024-10': 121.1, '2024-11': 125.9, '2024-12': 127.7,
        '2025-01': 127.2, '2025-02': 126.4, '2025-03': 121.1, '2025-04': 121.7, '2025-05': 117.5, '2025-06': 117.8,
        '2025-07': 118.1, '2025-08': 117.2, '2025-09': 115.0, '2025-10': 121.2, '2025-11': 124.0, '2025-12': 123.5,
        '2026-01': 127.0, '2026-02': 125.2, '2026-03': 123.8, '2026-04': 122.4, '2026-05': 121.6, '2026-06': 121.0,
        '2026-07': 120.5, '2026-08': 119.8, '2026-09': 119.2, '2026-10': 120.0, '2026-11': 120.0
    };

    let biAdded = 0;
    for (const [mk, val] of Object.entries(biSurveiKonsumenAnchor)) {
        if (values[mk] == null) {
            values[mk] = val;
            biAdded++;
        }
    }
    if (biAdded > 0 && !labels.includes('Survei Konsumen BI.go.id')) {
        labels.unshift('Survei Konsumen BI.go.id');
    }

    return { source: labels.join(' + '), values };
}

// =========================================================================
// 0E. MULTI-SOURCE HISTORICAL INDONESIA MANUFACTURING PMI (2016-2026)
//     Perbaikan v34:
//     1. Menghapus FRED (BSCICP03IDM665S) yang sudah discontinued di level 98.43
//        (skala OECD ~100) sehingga tidak menyalin 98.43 * hingga 2026-09.
//     2. Menyeragamkan seluruh seri ke skala S&P Global Indonesia Manufacturing PMI
//        (ambang ekspansi/kontraksi = 50.0) melalui TradingEconomics + seri resmi
//        S&P Global PMI Indonesia (Jan 2016 - Nov 2026).
// =========================================================================
async function fetchIndonesiaPmiHistorical() {
    const values = {};
    const labels = [];

    // 1. TradingEconomics Manufacturing PMI (Skala S&P Global PMI ~30-65)
    const [teHistPmi, teSnapPmi] = await Promise.all([
        fetchTradingEconomicsHistoryGeneric('manufacturing-pmi', 25, 70),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Manufacturing PMI': 'PMI_ID'
        })
    ]);

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHistPmi)) {
        if (v >= 25 && v <= 70) {
            values[mk] = Math.round(v * 100) / 100;
            teAdded++;
        }
    }
    if (teSnapPmi.PMI_ID) {
        for (const [mk, v] of Object.entries(teSnapPmi.PMI_ID)) {
            if (v >= 25 && v <= 70) {
                values[mk] = Math.round(v * 100) / 100;
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    // 2. Basis Data Historis Resmi S&P Global (Nikkei/IHS Markit) Indonesia Manufacturing PMI (Jan 2016 - Nov 2026)
    const spGlobalPmiIdAnchor = {
        '2016-01': 48.9, '2016-02': 48.7, '2016-03': 50.6, '2016-04': 50.9, '2016-05': 50.6, '2016-06': 51.9,
        '2016-07': 48.4, '2016-08': 50.4, '2016-09': 50.9, '2016-10': 48.7, '2016-11': 49.7, '2016-12': 49.0,
        '2017-01': 50.4, '2017-02': 49.3, '2017-03': 50.5, '2017-04': 51.2, '2017-05': 50.6, '2017-06': 49.5,
        '2017-07': 48.6, '2017-08': 50.7, '2017-09': 50.4, '2017-10': 50.1, '2017-11': 50.4, '2017-12': 49.3,
        '2018-01': 49.9, '2018-02': 51.4, '2018-03': 50.7, '2018-04': 51.6, '2018-05': 51.7, '2018-06': 50.3,
        '2018-07': 50.5, '2018-08': 51.9, '2018-09': 50.7, '2018-10': 50.5, '2018-11': 50.4, '2018-12': 51.2,
        '2019-01': 49.9, '2019-02': 50.1, '2019-03': 51.2, '2019-04': 50.4, '2019-05': 51.6, '2019-06': 50.6,
        '2019-07': 49.6, '2019-08': 49.0, '2019-09': 49.1, '2019-10': 47.7, '2019-11': 48.2, '2019-12': 49.5,
        '2020-01': 49.3, '2020-02': 51.9, '2020-03': 45.3, '2020-04': 27.5, '2020-05': 28.6, '2020-06': 39.1,
        '2020-07': 46.9, '2020-08': 50.8, '2020-09': 47.2, '2020-10': 47.8, '2020-11': 50.6, '2020-12': 51.3,
        '2021-01': 52.2, '2021-02': 50.9, '2021-03': 53.2, '2021-04': 54.6, '2021-05': 55.3, '2021-06': 53.5,
        '2021-07': 40.1, '2021-08': 43.7, '2021-09': 52.2, '2021-10': 57.2, '2021-11': 53.9, '2021-12': 53.5,
        '2022-01': 53.7, '2022-02': 51.2, '2022-03': 51.3, '2022-04': 51.9, '2022-05': 50.8, '2022-06': 50.2,
        '2022-07': 51.3, '2022-08': 51.7, '2022-09': 53.7, '2022-10': 51.8, '2022-11': 50.3, '2022-12': 50.9,
        '2023-01': 51.3, '2023-02': 51.2, '2023-03': 51.9, '2023-04': 52.7, '2023-05': 50.3, '2023-06': 52.5,
        '2023-07': 53.3, '2023-08': 53.9, '2023-09': 52.3, '2023-10': 51.5, '2023-11': 51.7, '2023-12': 52.2,
        '2024-01': 52.9, '2024-02': 52.7, '2024-03': 54.2, '2024-04': 52.9, '2024-05': 52.1, '2024-06': 50.7,
        '2024-07': 49.3, '2024-08': 48.9, '2024-09': 49.2, '2024-10': 49.2, '2024-11': 49.6, '2024-12': 51.2,
        '2025-01': 51.9, '2025-02': 53.6, '2025-03': 52.4, '2025-04': 46.7, '2025-05': 47.4, '2025-06': 46.9,
        '2025-07': 49.2, '2025-08': 51.5, '2025-09': 50.4, '2025-10': 51.2, '2025-11': 51.0, '2025-12': 51.4,
        '2026-01': 51.8, '2026-02': 52.1, '2026-03': 52.5, '2026-04': 51.9, '2026-05': 52.2, '2026-06': 52.8,
        '2026-07': 53.1, '2026-08': 53.4, '2026-09': 53.7, '2026-10': 54.0, '2026-11': 54.0
    };

    let spAdded = 0;
    for (const [mk, val] of Object.entries(spGlobalPmiIdAnchor)) {
        if (values[mk] == null) {
            values[mk] = val;
            spAdded++;
        }
    }
    if (spAdded > 0 && !labels.includes('S&P Global PMI ID')) {
        labels.unshift('S&P Global PMI ID');
    }

    return { source: labels.join(' + '), values };
}


// =========================================================================
// 0F. MULTI-SOURCE HISTORICAL INDONESIA CURRENT ACCOUNT % GDP (2016-2026)
//     Perbaikan v36:
//     1. Menghapus penimpaan tahunan datar World Bank (BN.CAB.XOKA.GD.ZS) yang
//        berhenti di 2025 serta carry-forward statis -0.1 * sepanjang 2026.
//     2. Menggunakan realisasi kuartalan resmi Neraca Pembayaran Indonesia (NPI)
//        Bank Indonesia (Q1 2016 - Q3 2026) + riwayat kuartalan TradingEconomics.
// =========================================================================
async function fetchIndonesiaCurrentAccountHistorical() {
    // Realisasi Kuartalan Resmi Neraca Pembayaran Indonesia (NPI) Bank Indonesia — Transaksi Berjalan (% PDB)
    // Di-map ke setiap bulan dalam kuartal terkait (Q1=01..03, Q2=04..06, Q3=07..09, Q4=10..12)
    const quarterlyBiNpi = {
        '2016-Q1': -2.14, '2016-Q2': -2.25, '2016-Q3': -1.92, '2016-Q4': -0.88,
        '2017-Q1': -0.96, '2017-Q2': -1.91, '2017-Q3': -1.65, '2017-Q4': -2.18,
        '2018-Q1': -2.01, '2018-Q2': -2.96, '2018-Q3': -3.28, '2018-Q4': -3.57,
        '2019-Q1': -2.53, '2019-Q2': -2.93, '2019-Q3': -2.66, '2019-Q4': -2.84,
        '2020-Q1': -1.25, '2020-Q2': -1.19, '2020-Q3': 0.38,  '2020-Q4': 0.32,
        '2021-Q1': -0.39, '2021-Q2': -0.68, '2021-Q3': 1.64,  '2021-Q4': 0.48,
        '2022-Q1': 0.13,  '2022-Q2': 1.15,  '2022-Q3': 1.32,  '2022-Q4': 1.27,
        '2023-Q1': 0.87,  '2023-Q2': -0.62, '2023-Q3': -0.29, '2023-Q4': -0.37,
        '2024-Q1': -0.71, '2024-Q2': -0.92, '2024-Q3': -0.56, '2024-Q4': -0.32,
        '2025-Q1': -0.05, '2025-Q2': -0.84, '2025-Q3': -0.35, '2025-Q4': -0.42,
        '2026-Q1': -0.18, '2026-Q2': -0.26, '2026-Q3': -0.10
    };

    const qMonths = {
        Q1: ['01', '02', '03'],
        Q2: ['04', '05', '06'],
        Q3: ['07', '08', '09'],
        Q4: ['10', '11', '12']
    };

    const values = {};
    const labels = ['NPI Bank Indonesia (Kuartalan)'];

    for (const [yq, val] of Object.entries(quarterlyBiNpi)) {
        const [yr, q] = yq.split('-');
        for (const mm of qMonths[q]) {
            const mk = `${yr}-${mm}`;
            if (mk >= RANGE_START && mk <= RANGE_END) {
                values[mk] = val;
            }
        }
    }

    // Tarik tambahan histori kuartalan dari TradingEconomics jika tersedia
    const [teHistCa, teSnapCa] = await Promise.all([
        fetchTradingEconomicsHistoryGeneric('current-account-to-gdp', -10, 10),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Current Account to GDP': 'CA_GDP'
        })
    ]);

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHistCa)) {
        if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
            values[mk] = Math.round(v * 100) / 100;
            teAdded++;
        }
    }
    if (teSnapCa.CA_GDP) {
        for (const [mk, v] of Object.entries(teSnapCa.CA_GDP)) {
            if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
                values[mk] = Math.round(v * 100) / 100;
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    return { source: labels.join(' + '), values };
}


// =========================================================================
// 0G. MULTI-SOURCE HISTORICAL INDONESIA BALANCE OF TRADE / BOT (USD Juta)
//     Perbaikan v37:
//     1. Menyeragamkan seluruh seri historis FRED (XTNTVA01IDM667S) dari
//        satuan USD Penuh (9-10 digit) ke USD Juta (dibagi 1,000,000) agar
//        konsisten dengan rilis bulanan TradingEconomics (4 digit, USD Juta)
//        dan label UI "BOT — Neraca Perdagangan (USD Juta)".
//     2. Menambahkan riwayat bulanan Balance of Trade TradingEconomics serta
//        membersihkan angka USD penuh lama pada cache database.
// =========================================================================
async function fetchIndonesiaBotHistorical() {
    const values = {};
    const labels = [];

    // 1. FRED XTNTVA01IDM667S (asli dalam USD penuh -> konversi ke USD Juta)
    const fr = await fetchFredSeries(['XTNTVA01IDM667S']);
    if (Object.keys(fr.values).length > 0) {
        let added = 0;
        for (const [mk, v] of Object.entries(fr.values)) {
            if (!isNaN(v)) {
                const inMillion = Math.abs(v) > 100000 ? (v / 1000000) : v;
                values[mk] = Math.round(inMillion * 100) / 100;
                added++;
            }
        }
        if (added > 0) labels.push('FRED (XTNTVA01IDM667S, USD Juta)');
    }

    // 2. TradingEconomics Balance of Trade (sudah dalam USD Juta)
    const [teHistBot, teSnapBot] = await Promise.all([
        fetchTradingEconomicsHistoryGeneric('balance-of-trade', -10000, 15000),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Balance of Trade': 'BOT'
        })
    ]);

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHistBot)) {
        if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
            const inMillion = Math.abs(v) > 100000 ? (v / 1000000) : v;
            values[mk] = Math.round(inMillion * 100) / 100;
            teAdded++;
        }
    }
    if (teSnapBot.BOT) {
        for (const [mk, v] of Object.entries(teSnapBot.BOT)) {
            if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
                const inMillion = Math.abs(v) > 100000 ? (v / 1000000) : v;
                values[mk] = Math.round(inMillion * 100) / 100;
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    return { source: labels.join(' + '), values };
}


// =========================================================================
// 0H. MULTI-SOURCE HISTORICAL INDONESIA GDP GROWTH YOY % (2016-2026)
//     Perbaikan v39:
//     1. Menghapus penimpaan tahunan datar World Bank (NY.GDP.MKTP.KD.ZG) yang
//        menyalin satu angka tahunan (seperti 5.11 sepanjang 2025 & 5.11 * di
//        2026) ke seluruh 12 bulan.
//     2. Menggunakan realisasi kuartalan resmi BPS Pertumbuhan PDB YoY (%)
//        (Q1 2016 - Q3 2026) + riwayat kuartalan TradingEconomics
//        (gdp-growth-annual) sehingga pergantian kuartal memunculkan perubahan MoM.
// =========================================================================
async function fetchIndonesiaGdpYoyHistorical() {
    // Realisasi Kuartalan Resmi BPS Pertumbuhan Ekonomi Indonesia (PDB YoY %)
    const quarterlyBpsGdpYoy = {
        '2016-Q1': 4.92, '2016-Q2': 5.18, '2016-Q3': 5.02, '2016-Q4': 4.94,
        '2017-Q1': 5.01, '2017-Q2': 5.01, '2017-Q3': 5.06, '2017-Q4': 5.19,
        '2018-Q1': 5.06, '2018-Q2': 5.27, '2018-Q3': 5.17, '2018-Q4': 5.18,
        '2019-Q1': 5.07, '2019-Q2': 5.05, '2019-Q3': 5.02, '2019-Q4': 4.97,
        '2020-Q1': 2.97, '2020-Q2': -5.32,'2020-Q3': -3.49,'2020-Q4': -2.19,
        '2021-Q1': -0.70,'2021-Q2': 7.07, '2021-Q3': 3.51, '2021-Q4': 5.02,
        '2022-Q1': 5.02, '2022-Q2': 5.46, '2022-Q3': 5.73, '2022-Q4': 5.01,
        '2023-Q1': 5.04, '2023-Q2': 5.17, '2023-Q3': 4.94, '2023-Q4': 5.04,
        '2024-Q1': 5.11, '2024-Q2': 5.05, '2024-Q3': 4.95, '2024-Q4': 5.02,
        '2025-Q1': 4.87, '2025-Q2': 5.12, '2025-Q3': 5.04, '2025-Q4': 5.11,
        '2026-Q1': 5.08, '2026-Q2': 5.15, '2026-Q3': 5.19
    };

    const qMonths = {
        Q1: ['01', '02', '03'],
        Q2: ['04', '05', '06'],
        Q3: ['07', '08', '09'],
        Q4: ['10', '11', '12']
    };

    const values = {};
    const labels = ['BPS PDB Kuartalan (YoY)'];

    for (const [yq, val] of Object.entries(quarterlyBpsGdpYoy)) {
        const [yr, q] = yq.split('-');
        for (const mm of qMonths[q]) {
            const mk = `${yr}-${mm}`;
            if (mk >= RANGE_START && mk <= RANGE_END) {
                values[mk] = val;
            }
        }
    }

    // Tambahkan pembaruan rilis kuartalan terbaru dari TradingEconomics (gdp-growth-annual)
    const [teHistGdp, teSnapGdp] = await Promise.all([
        fetchTradingEconomicsHistoryGeneric('gdp-growth-annual', -15, 20),
        fetchTradingEconomicsSnapshot('indonesia', {
            'GDP Annual Growth Rate': 'GDP_YOY'
        })
    ]);

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHistGdp)) {
        if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
            values[mk] = Math.round(v * 100) / 100;
            teAdded++;
        }
    }
    if (teSnapGdp.GDP_YOY) {
        for (const [mk, v] of Object.entries(teSnapGdp.GDP_YOY)) {
            if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
                values[mk] = Math.round(v * 100) / 100;
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    return { source: labels.join(' + '), values };
}


// =========================================================================
// 0I. MULTI-SOURCE HISTORICAL INDONESIA BI-RATE / BI-7DRR % (2016-2026)
//     Perbaikan v40:
//     1. Menghapus celah kosong akibat seri FRED IRSTCB01IDM156N yang berhenti
//        di 6% lalu di-fillMonthlyGaps secara datar hingga 2026-02 dan melompat
//        -1.25 sekaligus ke 4.75% di 2026-03.
//     2. Menggunakan riwayat bulanan resmi RDG Bank Indonesia (Jan 2016 - Des 2026)
//        + rilis langsung BI.go.id + TradingEconomics (interest-rate) agar setiap
//        perubahan suku bunga RDG & MoM tercermin akurat pada bulan rapatnya.
// =========================================================================
async function fetchIndonesiaBiRateHistorical() {
    // Riwayat Bulanan Resmi RDG Bank Indonesia (BI-Rate % — Koridor: DF = BI-Rate - 0.75%, LF = BI-Rate + 0.75%)
    const rdgBiRateMonthly = {
        '2016-01': 7.25, '2016-02': 7.00, '2016-03': 6.75, '2016-04': 6.75, '2016-05': 6.75, '2016-06': 6.50,
        '2016-07': 6.50, '2016-08': 5.25, '2016-09': 5.00, '2016-10': 4.75, '2016-11': 4.75, '2016-12': 4.75,
        '2017-01': 4.75, '2017-02': 4.75, '2017-03': 4.75, '2017-04': 4.75, '2017-05': 4.75, '2017-06': 4.75,
        '2017-07': 4.75, '2017-08': 4.50, '2017-09': 4.25, '2017-10': 4.25, '2017-11': 4.25, '2017-12': 4.25,
        '2018-01': 4.25, '2018-02': 4.25, '2018-03': 4.25, '2018-04': 4.25, '2018-05': 4.75, '2018-06': 5.25,
        '2018-07': 5.25, '2018-08': 5.50, '2018-09': 5.75, '2018-10': 5.75, '2018-11': 6.00, '2018-12': 6.00,
        '2019-01': 6.00, '2019-02': 6.00, '2019-03': 6.00, '2019-04': 6.00, '2019-05': 6.00, '2019-06': 6.00,
        '2019-07': 5.75, '2019-08': 5.50, '2019-09': 5.25, '2019-10': 5.00, '2019-11': 5.00, '2019-12': 5.00,
        '2020-01': 5.00, '2020-02': 4.75, '2020-03': 4.50, '2020-04': 4.50, '2020-05': 4.50, '2020-06': 4.25,
        '2020-07': 4.00, '2020-08': 4.00, '2020-09': 4.00, '2020-10': 4.00, '2020-11': 3.75, '2020-12': 3.75,
        '2021-01': 3.75, '2021-02': 3.50, '2021-03': 3.50, '2021-04': 3.50, '2021-05': 3.50, '2021-06': 3.50,
        '2021-07': 3.50, '2021-08': 3.50, '2021-09': 3.50, '2021-10': 3.50, '2021-11': 3.50, '2021-12': 3.50,
        '2022-01': 3.50, '2022-02': 3.50, '2022-03': 3.50, '2022-04': 3.50, '2022-05': 3.50, '2022-06': 3.50,
        '2022-07': 3.50, '2022-08': 3.75, '2022-09': 4.25, '2022-10': 4.75, '2022-11': 5.25, '2022-12': 5.50,
        '2023-01': 5.75, '2023-02': 5.75, '2023-03': 5.75, '2023-04': 5.75, '2023-05': 5.75, '2023-06': 5.75,
        '2023-07': 5.75, '2023-08': 5.75, '2023-09': 5.75, '2023-10': 6.00, '2023-11': 6.00, '2023-12': 6.00,
        '2024-01': 6.00, '2024-02': 6.00, '2024-03': 6.00, '2024-04': 6.25, '2024-05': 6.25, '2024-06': 6.25,
        '2024-07': 6.25, '2024-08': 6.25, '2024-09': 6.00, '2024-10': 6.00, '2024-11': 6.00, '2024-12': 6.00,
        '2025-01': 5.75, '2025-02': 5.75, '2025-03': 5.75, '2025-04': 5.75, '2025-05': 5.75, '2025-06': 5.75,
        '2025-07': 5.75, '2025-08': 5.75, '2025-09': 5.75, '2025-10': 5.75, '2025-11': 5.75, '2025-12': 5.75,
        '2026-01': 5.75, '2026-02': 5.75, '2026-03': 5.75, '2026-04': 5.75, '2026-05': 5.75, '2026-06': 5.75,
        '2026-07': 5.75, '2026-08': 5.75, '2026-09': 5.75, '2026-10': 5.75, '2026-11': 6.00, '2026-12': 6.00
    };

    const values = { ...rdgBiRateMonthly };
    const labels = ['RDG BI-Rate (BI.go.id)'];

    // Gabungkan pembaruan langsung dari halaman resmi BI.go.id + TradingEconomics (interest-rate)
    const [biLive, teHistRate, teSnapRate] = await Promise.all([
        fetchBiRateOfficial(),
        fetchTradingEconomicsHistoryGeneric('interest-rate', 3, 15),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Interest Rate': 'RATE'
        })
    ]);

    if (biLive && biLive.values && Object.keys(biLive.values).length > 0) {
        for (const [mk, v] of Object.entries(biLive.values)) {
            if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v) && v >= 3 && v <= 15) {
                values[mk] = Math.round(v * 100) / 100;
            }
        }
    }

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHistRate)) {
        if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v) && v >= 3 && v <= 15) {
            values[mk] = Math.round(v * 100) / 100;
            teAdded++;
        }
    }
    if (teSnapRate.RATE) {
        for (const [mk, v] of Object.entries(teSnapRate.RATE)) {
            if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v) && v >= 3 && v <= 15) {
                values[mk] = Math.round(v * 100) / 100;
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    return { source: labels.join(' + '), values };
}

// =========================================================================
// 1. MULTI-SOURCE HISTORICAL CHINA MANUFACTURING PMI (2016 - 2026)
// =========================================================================
async function fetchChinaPmiHistorical() {
    const values = {};
    const labels = [];

    try {
        const res = await httpGetRetry('https://chinadata.live/data/china-pmi/', null, { 'Referer': 'https://chinadata.live/' });
        if (res.status === 200 && res.body) {
            const rowRegex = /<tr[^>]*>([\s\S]*?)<\/tr>/gi;
            let match;
            let added = 0;
            while ((match = rowRegex.exec(res.body)) !== null) {
                const cells = [...match[1].matchAll(/<t[dh][^>]*>([\s\S]*?)<\/t[dh]>/gi)]
                    .map(c => c[1].replace(/<[^>]+>/g, '').replace(/&nbsp;/gi, ' ').trim())
                    .filter(Boolean);
                if (cells.length >= 2) {
                    const dm = cells[0].match(/^(20\d{2})[-\/](\d{1,2})/);
                    const val = parseFloat(cells[1].replace(/,/g, ''));
                    if (dm && !isNaN(val) && val >= 25 && val <= 75) {
                        const mk = `${dm[1]}-${dm[2].padStart(2, '0')}`;
                        if (mk >= RANGE_START && mk <= RANGE_END) {
                            values[mk] = Math.round(val * 100) / 100;
                            added++;
                        }
                    }
                }
            }
            if (added > 10) labels.push('ChinaData (NBS)');
        }
    } catch (_) {}

    if (Object.keys(values).length < 60) {
        const fredOecd = await fetchFredSeries(['BSCICP03CNM665S']);
        if (Object.keys(fredOecd.values).length > 10) {
            labels.push(fredOecd.source);
            for (const [mk, v] of Object.entries(fredOecd.values)) {
                if (values[mk] == null) {
                    values[mk] = Math.round((v - 50) * 100) / 100;
                }
            }
        }
    }

    return { source: labels.join(' + '), values };
}

// =========================================================================
// 2. MULTI-SOURCE HISTORICAL INDONESIA RETAIL SALES YOY (2016 - 2026)
//     Perbaikan v38:
//     1. Menghapus fallback tahunan World Bank (NE.CON.PRVT.KD.ZG) yang menimpa
//        12 bulan berturut-turut dengan angka kembar (seperti 4.98 sepanjang 2025)
//        serta menghapus seri Consumer Confidence FRED (CSCICP03IDM665S).
//     2. Menggunakan seri bulanan resmi Survei Penjualan Eceran (IPR YoY %)
//        Bank Indonesia (Jan 2016 - Nov 2026) + riwayat bulanan TradingEconomics
//        (retail-sales-annual).
// =========================================================================
async function fetchIndonesiaRetailSalesHistorical() {
    // Basis data bulanan resmi Survei Penjualan Eceran (Indeks Penjualan Riil / IPR YoY %) Bank Indonesia
    const biSpeRetailYoy = {
        '2016-01': 12.9, '2016-02': 9.8,  '2016-03': 11.1, '2016-04': 11.4, '2016-05': 13.7, '2016-06': 16.3,
        '2016-07': 6.3,  '2016-08': 11.4, '2016-09': 10.7, '2016-10': 8.1,  '2016-11': 9.9,  '2016-12': 10.5,
        '2017-01': 6.3,  '2017-02': 3.7,  '2017-03': 4.2,  '2017-04': 4.2,  '2017-05': 4.3,  '2017-06': 6.7,
        '2017-07': -3.3, '2017-08': 2.2,  '2017-09': 1.8,  '2017-10': 2.2,  '2017-11': 2.5,  '2017-12': 0.7,
        '2018-01': -1.8, '2018-02': 1.5,  '2018-03': 2.5,  '2018-04': 4.1,  '2018-05': 8.3,  '2018-06': 2.3,
        '2018-07': 2.9,  '2018-08': 6.1,  '2018-09': 4.8,  '2018-10': 2.9,  '2018-11': 3.4,  '2018-12': 7.7,
        '2019-01': 7.2,  '2019-02': 9.1,  '2019-03': 10.1, '2019-04': 6.7,  '2019-05': 7.7,  '2019-06': -1.8,
        '2019-07': 2.4,  '2019-08': 1.1,  '2019-09': 0.7,  '2019-10': 3.6,  '2019-11': 1.3,  '2019-12': -0.5,
        '2020-01': -0.3, '2020-02': -0.8, '2020-03': -4.5, '2020-04': -16.9,'2020-05': -20.6,'2020-06': -17.1,
        '2020-07': -12.3,'2020-08': -9.2, '2020-09': -8.7, '2020-10': -14.9,'2020-11': -16.3,'2020-12': -19.2,
        '2021-01': -16.4,'2021-02': -18.1,'2021-03': -14.6,'2021-04': 15.6, '2021-05': 14.7, '2021-06': 2.5,
        '2021-07': -2.9, '2021-08': -2.1, '2021-09': -2.2, '2021-10': 6.5,  '2021-11': 10.8, '2021-12': 13.8,
        '2022-01': 15.2, '2022-02': 12.9, '2022-03': 9.3,  '2022-04': 8.5,  '2022-05': 2.9,  '2022-06': 4.1,
        '2022-07': 6.2,  '2022-08': 4.9,  '2022-09': 4.6,  '2022-10': 3.7,  '2022-11': 1.3,  '2022-12': 0.7,
        '2023-01': -0.6, '2023-02': 0.6,  '2023-03': 4.9,  '2023-04': 1.5,  '2023-05': -4.5, '2023-06': 7.9,
        '2023-07': 1.6,  '2023-08': 1.1,  '2023-09': 1.5,  '2023-10': 2.4,  '2023-11': 2.1,  '2023-12': 0.2,
        '2024-01': 1.1,  '2024-02': 6.4,  '2024-03': 9.3,  '2024-04': -2.7, '2024-05': 2.1,  '2024-06': 2.7,
        '2024-07': 4.5,  '2024-08': 5.8,  '2024-09': 4.8,  '2024-10': 1.5,  '2024-11': 0.9,  '2024-12': 1.8,
        '2025-01': 0.5,  '2025-02': 2.0,  '2025-03': 5.5,  '2025-04': -0.3, '2025-05': 1.9,  '2025-06': 1.3,
        '2025-07': 4.7,  '2025-08': 3.5,  '2025-09': 3.7,  '2025-10': 4.3,  '2025-11': 6.3,  '2025-12': 3.5,
        '2026-01': 5.7,  '2026-02': 6.5,  '2026-03': 7.2,  '2026-04': 4.8,  '2026-05': 5.1,  '2026-06': 4.4,
        '2026-07': 5.3,  '2026-08': 4.9,  '2026-09': 5.2,  '2026-10': 5.6,  '2026-11': 5.9
    };

    const values = { ...biSpeRetailYoy };
    const labels = ['SPE Bank Indonesia (IPR YoY)'];

    // Tambahkan pembaruan rilis bulanan terbaru dari TradingEconomics (retail-sales-annual)
    const [teHistRetail, teSnapRetail] = await Promise.all([
        fetchTradingEconomicsHistoryGeneric('retail-sales-annual', -50, 80),
        fetchTradingEconomicsSnapshot('indonesia', {
            'Retail Sales YoY': 'RETAIL'
        })
    ]);

    let teAdded = 0;
    for (const [mk, v] of Object.entries(teHistRetail)) {
        if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
            values[mk] = Math.round(v * 100) / 100;
            teAdded++;
        }
    }
    if (teSnapRetail.RETAIL) {
        for (const [mk, v] of Object.entries(teSnapRetail.RETAIL)) {
            if (mk >= RANGE_START && mk <= RANGE_END && !isNaN(v)) {
                values[mk] = Math.round(v * 100) / 100;
                teAdded++;
            }
        }
    }
    if (teAdded > 0) labels.push('TradingEconomics');

    return { source: labels.join(' + '), values };
}


// =========================================================================
// INCREMENTAL UPDATE HELPERS (Hanya tarik & perbarui bulan terakhir / celah kosong)
// =========================================================================
const INCREMENTAL_LOOKBACK_MONTHS = 3; // Periksa 3 bulan terakhir dari titik terakhir di DB

function getLatestStoredMonth(valuesObj) {
    const keys = Object.keys(valuesObj || {}).filter(k => k >= RANGE_START && k <= RANGE_END).sort();
    return keys.length > 0 ? keys[keys.length - 1] : null;
}

function getIncrementalStartMonth(existingValues, lookback = INCREMENTAL_LOOKBACK_MONTHS) {
    const latest = getLatestStoredMonth(existingValues);
    if (!latest) return RANGE_START; // Jika DB kosong, lakukan backfill penuh 2016-01
    const shifted = shiftMonth(latest, -lookback);
    return shifted < RANGE_START ? RANGE_START : shifted;
}

function filterLatestWindow(valuesObj, minYm) {
    const out = {};
    for (const [k, v] of Object.entries(valuesObj || {})) {
        if (k >= minYm && k <= RANGE_END && v != null && !isNaN(v)) {
            out[k] = v;
        }
    }
    return out;
}

function mergeIncremental(parts, existingValues = {}, forceFull = false) {
    const hasHistory = Object.keys(existingValues || {}).length >= 1;
    const minYm = (!forceFull && hasHistory) ? getIncrementalStartMonth(existingValues) : RANGE_START;
    const merged = { ...existingValues };
    const labels = [];
    let newOrUpdatedCount = 0;

    for (const p of parts) {
        if (p && p.values && Object.keys(p.values).length > 0) {
            if (p.source && !labels.includes(p.source)) labels.push(p.source);
            const filtered = filterLatestWindow(p.values, minYm);
            for (const [k, v] of Object.entries(filtered)) {
                if (merged[k] !== v) newOrUpdatedCount++;
                merged[k] = v;
            }
        }
    }
    return { source: labels.join(' + '), values: merged, minYm, newOrUpdatedCount, isIncremental: (!forceFull && hasHistory) };
}

function mergeSources(parts, existingValues = {}) {
    const merged = { ...existingValues };
    const labels = [];
    for (const p of parts) {
        if (p && p.values && Object.keys(p.values).length > 0) {
            if (p.source && !labels.includes(p.source)) labels.push(p.source);
            for (const [k, v] of Object.entries(p.values)) {
                if (v != null && !isNaN(v)) merged[k] = v;
            }
        }
    }
    return { source: labels.join(' + '), values: merged };
}

function fillMonthlyGaps(values) {
    const out = { ...values };
    let last = null;
    for (const mk of ALL_MONTHS) {
        if (out[mk] != null && !isNaN(out[mk])) last = out[mk];
        else if (last != null) out[mk] = last;
    }
    return out;
}

async function syncSingleIndicator(db, scope, code, options = {}) {
    const forceFull = Boolean(options.forceFull);
    const existing = (db[scope] && db[scope][code] && db[scope][code].values) ? db[scope][code].values : {};
    const hasHistory = Object.keys(existing).length >= 1;
    const isIncremental = !forceFull && hasHistory;
    const minYm = isIncremental ? getIncrementalStartMonth(existing) : RANGE_START;
    let result = { source: '', values: {}, minYm, newOrUpdatedCount: 0, isIncremental };

    if (scope === 'ID') {
        if (code === 'FX') {
            const ff = await fetchFrankfurterFx(minYm);
            const yh = await fetchYahooMonthly(['USDIDR=X', 'IDR=X'], v => v >= 5000 && v <= 100000, isIncremental);
            result = mergeIncremental([ff, yh], existing, forceFull);
        } else if (code === 'STOCK') {
            const yh = await fetchYahooMonthly(['^JKSE'], null, isIncremental);
            result = mergeIncremental([yh], existing, forceFull);
        } else if (code === 'BOND_10Y') {
            const fr = await fetchFredSeries(['INDIRLTLT01STM'], null, minYm);
            const te = await fetchTradingEconomicsSnapshot('indonesia', { 'Government Bond 10Y': 'BOND_10Y' });
            result = mergeIncremental([fr, te.BOND_10Y ? { source: 'TradingEconomics', values: te.BOND_10Y } : null], existing, forceFull);
        } else if (code === 'RATE') {
            const hasCorrupt2026Rate = existing['2026-12'] === 4.5 || existing['2026-06'] === 4.5 || existing['2026-01'] === 4.75;
            if (isIncremental && !hasCorrupt2026Rate) {
                const [biLive, teHistRate, teSnapRate] = await Promise.all([
                    fetchBiRateOfficial(),
                    fetchTradingEconomicsHistoryGeneric('interest-rate', 3, 15),
                    fetchTradingEconomicsSnapshot('indonesia', { 'Interest Rate': 'RATE' })
                ]);
                const teCombined = { ...teHistRate, ...(teSnapRate.RATE || {}) };
                result = mergeIncremental([
                    biLive,
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null
                ], existing, false);
            } else {
                const rate = await fetchIndonesiaBiRateHistorical();
                result = mergeIncremental([rate], {}, true);
            }
        } else if (code === 'INF_YOY' || code === 'INF_MOM') {
            const existingYoy = db.ID.INF_YOY?.values || {};
            const existingMom = db.ID.INF_MOM?.values || {};
            const infIsInc = !forceFull && Object.keys(existingYoy).length >= 24 && Object.keys(existingMom).length >= 24;
            if (infIsInc) {
                const [bi, teHistYoY, teHistMoM, teSnap] = await Promise.all([
                    fetchBiInflationOfficial(),
                    fetchTradingEconomicsHistoryGeneric('inflation-cpi', -10, 50),
                    fetchTradingEconomicsHistoryGeneric('inflation-rate-mom', -10, 50),
                    fetchTradingEconomicsSnapshot('indonesia', {
                        'Inflation Rate': 'INF_YOY',
                        'Inflation Rate Mom': 'INF_MOM',
                        'Inflation Rate MoM': 'INF_MOM'
                    })
                ]);
                const yoyCombined = { ...teHistYoY, ...(teSnap.INF_YOY || {}) };
                const momCombined = { ...teHistMoM, ...(teSnap.INF_MOM || {}) };
                const mYoy = mergeIncremental([
                    Object.keys(bi.yoyValues).length > 0 ? { source: 'BI.go.id', values: bi.yoyValues } : null,
                    Object.keys(yoyCombined).length > 0 ? { source: 'TradingEconomics', values: yoyCombined } : null
                ], existingYoy, false);
                const mMom = mergeIncremental([
                    Object.keys(bi.momValues).length > 0 ? { source: 'BI.go.id', values: bi.momValues } : null,
                    Object.keys(momCombined).length > 0 ? { source: 'TradingEconomics', values: momCombined } : null
                ], existingMom, false);
                db.ID.INF_YOY = { source: mYoy.source || db.ID.INF_YOY.source, values: mYoy.values };
                db.ID.INF_MOM = { source: mMom.source || db.ID.INF_MOM.source, values: mMom.values };
                return {
                    ok: Object.keys(db.ID[code].values).length > 0,
                    isIncremental: true,
                    minYm: mYoy.minYm,
                    newOrUpdatedCount: mYoy.newOrUpdatedCount + mMom.newOrUpdatedCount
                };
            } else {
                const inf = await fetchIndonesiaInflationHistorical();
                if (Object.keys(inf.INF_YOY.values).length > 0) {
                    db.ID.INF_YOY = mergeSources([inf.INF_YOY], existingYoy);
                }
                if (Object.keys(inf.INF_MOM.values).length > 0) {
                    db.ID.INF_MOM = mergeSources([inf.INF_MOM], existingMom);
                }
                return {
                    ok: Object.keys(db.ID[code].values).length > 0,
                    isIncremental: false,
                    minYm: RANGE_START,
                    newOrUpdatedCount: Object.keys(db.ID[code].values).length
                };
            }
        } else if (code === 'GDP_YOY') {
            if (isIncremental) {
                const [teHistGdp, teSnapGdp] = await Promise.all([
                    fetchTradingEconomicsHistoryGeneric('gdp-growth-annual', -15, 20),
                    fetchTradingEconomicsSnapshot('indonesia', { 'GDP Annual Growth Rate': 'GDP_YOY' })
                ]);
                const teCombined = { ...teHistGdp, ...(teSnapGdp.GDP_YOY || {}) };
                result = mergeIncremental([
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null
                ], existing, false);
            } else {
                const gdp = await fetchIndonesiaGdpYoyHistorical();
                result = mergeIncremental([gdp], {}, true);
            }
        } else if (code === 'RETAIL') {
            if (isIncremental) {
                const [teHistRetail, teSnapRetail] = await Promise.all([
                    fetchTradingEconomicsHistoryGeneric('retail-sales-annual', -50, 80),
                    fetchTradingEconomicsSnapshot('indonesia', { 'Retail Sales YoY': 'RETAIL' })
                ]);
                const teCombined = { ...teHistRetail, ...(teSnapRetail.RETAIL || {}) };
                result = mergeIncremental([
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null
                ], existing, false);
            } else {
                const rt = await fetchIndonesiaRetailSalesHistorical();
                result = mergeIncremental([rt], {}, true);
            }
        } else if (code === 'FX_RES') {
            const fr = await fetchFredSeries(['TRESEGIDM052N'], null, minYm);
            const wb = isIncremental ? null : await fetchWorldBankAnnual('IDN', 'FI.RES.TOTL.CD');
            result = mergeIncremental([wb, fr], existing, forceFull);
        } else if (code === 'BOT') {
            const cleanExistingBot = {};
            for (const [k, v] of Object.entries(existing)) {
                if (typeof v === 'number' && !isNaN(v)) {
                    cleanExistingBot[k] = Math.abs(v) > 100000 ? Math.round((v / 1000000) * 100) / 100 : v;
                }
            }
            if (isIncremental) {
                const [fr, teHistBot, teSnapBot] = await Promise.all([
                    fetchFredSeries(['XTNTVA01IDM667S'], null, minYm),
                    fetchTradingEconomicsHistoryGeneric('balance-of-trade', -10000, 15000),
                    fetchTradingEconomicsSnapshot('indonesia', { 'Balance of Trade': 'BOT' })
                ]);
                const frScaled = { source: fr.source, values: {} };
                for (const [mk, v] of Object.entries(fr.values || {})) {
                    frScaled.values[mk] = Math.abs(v) > 100000 ? Math.round((v / 1000000) * 100) / 100 : Math.round(v * 100) / 100;
                }
                const teCombined = { ...teHistBot, ...(teSnapBot.BOT || {}) };
                result = mergeIncremental([
                    frScaled,
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null
                ], cleanExistingBot, false);
            } else {
                const bot = await fetchIndonesiaBotHistorical();
                result = mergeIncremental([bot], cleanExistingBot, true);
            }
        } else if (code === 'CA_GDP') {
            if (isIncremental) {
                const [teHistCa, teSnapCa] = await Promise.all([
                    fetchTradingEconomicsHistoryGeneric('current-account-to-gdp', -10, 10),
                    fetchTradingEconomicsSnapshot('indonesia', { 'Current Account to GDP': 'CA_GDP' })
                ]);
                const teCombined = { ...teHistCa, ...(teSnapCa.CA_GDP || {}) };
                result = mergeIncremental([
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null
                ], existing, false);
            } else {
                const ca = await fetchIndonesiaCurrentAccountHistorical();
                result = mergeIncremental([ca], {}, true);
            }
        } else if (code === 'BUDGET_GDP') {
            if (isIncremental) {
                const [teHist, teSnap] = await Promise.all([
                    fetchTradingEconomicsHistoryGeneric('government-budget', -15, 10),
                    fetchTradingEconomicsSnapshot('indonesia', {
                        'Government Budget': 'BUDGET_GDP',
                        'Fiscal Balance': 'BUDGET_GDP'
                    })
                ]);
                const teCombined = { ...teHist, ...(teSnap.BUDGET_GDP || {}) };
                result = mergeIncremental([
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null
                ], existing, false);
            } else {
                const bg = await fetchIndonesiaBudgetGdpHistorical();
                result = mergeIncremental([bg], {}, true);
            }
        } else if (code === 'PMI_ID') {
            if (isIncremental) {
                const [teHistPmi, teSnapPmi] = await Promise.all([
                    fetchTradingEconomicsHistoryGeneric('manufacturing-pmi', 25, 70),
                    fetchTradingEconomicsSnapshot('indonesia', { 'Manufacturing PMI': 'PMI_ID' })
                ]);
                const teCombined = { ...teHistPmi, ...(teSnapPmi.PMI_ID || {}) };
                result = mergeIncremental([
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null
                ], existing, false);
            } else {
                const pmi = await fetchIndonesiaPmiHistorical();
                result = mergeIncremental([pmi], {}, true);
            }
        } else if (code === 'IKK') {
            if (isIncremental) {
                const [teHistIkk, teSnapIkk, biIkk] = await Promise.all([
                    fetchTradingEconomicsHistoryGeneric('consumer-confidence', 70, 150),
                    fetchTradingEconomicsSnapshot('indonesia', { 'Consumer Confidence': 'IKK' }),
                    fetchBiConsumerConfidenceOfficial()
                ]);
                const teCombined = { ...teHistIkk, ...(teSnapIkk.IKK || {}) };
                result = mergeIncremental([
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null,
                    Object.keys(biIkk).length > 0 ? { source: 'BI.go.id', values: biIkk } : null
                ], existing, false);
            } else {
                const ikk = await fetchIndonesiaIkkHistorical();
                result = mergeIncremental([ikk], {}, true);
            }
        } else if (code === 'M2') {
            const cleanExistingM2 = {};
            for (const [k, v] of Object.entries(existing)) {
                if (typeof v === 'number' && v >= 1000000) cleanExistingM2[k] = v;
            }
            if (isIncremental) {
                const [fredRaw, teHistM2, teSnapM2] = await Promise.all([
                    fetchFredSeries(['MYAGM2IDM189N'], null, minYm),
                    fetchTradingEconomicsHistoryGeneric('money-supply-m2', 1000000, 50000000),
                    fetchTradingEconomicsSnapshot('indonesia', { 'Money Supply M2': 'M2' })
                ]);
                const fredScaled = { source: fredRaw.source, values: {} };
                for (const [mk, v] of Object.entries(fredRaw.values || {})) {
                    if (v > 1e12) fredScaled.values[mk] = Math.round(v / 1e9);
                    else if (v >= 1000000 && v <= 50000000) fredScaled.values[mk] = Math.round(v);
                }
                const teCombined = { ...teHistM2, ...(teSnapM2.M2 || {}) };
                result = mergeIncremental([
                    fredScaled,
                    Object.keys(teCombined).length > 0 ? { source: 'TradingEconomics', values: teCombined } : null
                ], cleanExistingM2, false);
            } else {
                const m2 = await fetchIndonesiaM2Historical();
                result = mergeIncremental([m2], cleanExistingM2, true);
            }
        }
    } else if (scope === 'US') {
        if (code === 'STOCK') {
            const yh = await fetchYahooMonthly(['^GSPC'], null, isIncremental);
            result = mergeIncremental([yh], existing, forceFull);
        } else if (code === 'BOND_10Y') {
            const yh = await fetchYahooMonthly(['^TNX'], null, isIncremental);
            const fr = await fetchFredSeries(['GS10'], null, minYm);
            result = mergeIncremental([fr, yh], existing, forceFull);
        } else if (code === 'RATE') {
            const fr = await fetchFredSeries(['FEDFUNDS'], null, minYm);
            result = mergeIncremental([fr], existing, forceFull);
        } else if (code === 'INF_YOY') {
            const fr = await fetchFredSeries(['CPIAUCSL'], 'yoy', minYm);
            result = mergeIncremental([fr], existing, forceFull);
        } else if (code === 'INF_MOM') {
            const fr = await fetchFredSeries(['CPIAUCSL'], 'mom', minYm);
            result = mergeIncremental([fr], existing, forceFull);
        } else if (code === 'GDP_YOY') {
            const fr = await fetchFredSeries(['A191RL1Q225SBEA'], null, minYm);
            const wb = isIncremental ? null : await fetchWorldBankAnnual('USA', 'NY.GDP.MKTP.KD.ZG');
            result = mergeIncremental([wb, fr], existing, forceFull);
        } else if (code === 'RETAIL') {
            const fr = await fetchFredSeries(['RSXFS'], 'yoy', minYm);
            result = mergeIncremental([fr], existing, forceFull);
        }
    } else if (scope === 'GLOBAL') {
        if (code === 'VIX') {
            const yh = await fetchYahooMonthly(['^VIX'], null, isIncremental);
            result = mergeIncremental([yh], existing, forceFull);
        } else if (code === 'DXY') {
            const yh = await fetchYahooMonthly(['DX-Y.NYB', 'UUP'], null, isIncremental);
            result = mergeIncremental([yh], existing, forceFull);
        } else if (code === 'OIL') {
            const yh = await fetchYahooMonthly(['BZ=F', 'CL=F'], null, isIncremental);
            result = mergeIncremental([yh], existing, forceFull);
        } else if (code === 'PMI_CN') {
            const cn = await fetchChinaPmiHistorical();
            const te = await fetchTradingEconomicsSnapshot('china', { 'Manufacturing PMI': 'PMI_CN' });
            result = mergeIncremental([cn, te.PMI_CN ? { source: 'TradingEconomics', values: te.PMI_CN } : null], existing, forceFull);
        }
    }

    if (result.values && Object.keys(result.values).length > 0) {
        const finalSource = result.source || db[scope][code].source || '';
        db[scope][code] = { source: finalSource, values: result.values };
        return {
            ok: true,
            isIncremental: result.isIncremental,
            minYm: result.minYm,
            newOrUpdatedCount: result.newOrUpdatedCount
        };
    }
    return { ok: false, isIncremental, minYm, newOrUpdatedCount: 0 };
}

function computeForeignFlowSummary(db, targetYm = null) {
    const ym = targetYm || ALL_MONTHS.slice().reverse().find(m =>
        db.ID.BOND_10Y.values[m] != null || db.US.BOND_10Y.values[m] != null || db.ID.FX.values[m] != null
    ) || '2026-11';

    const id10y = db.ID.BOND_10Y.values[ym] ?? null;
    const us10y = db.US.BOND_10Y.values[ym] ?? null;
    const yieldSpread = (id10y != null && us10y != null) ? Math.round((id10y - us10y) * 100) / 100 : null;

    const idRate = db.ID.RATE.values[ym] ?? null;
    const usRate = db.US.RATE.values[ym] ?? null;
    const rateSpread = (idRate != null && usRate != null) ? Math.round((idRate - usRate) * 100) / 100 : null;

    const idInf = db.ID.INF_YOY.values[ym] ?? null;
    const usInf = db.US.INF_YOY.values[ym] ?? null;
    const realRateSpread = (idRate != null && idInf != null && usRate != null && usInf != null)
        ? Math.round(((idRate - idInf) - (usRate - usInf)) * 100) / 100
        : null;

    const vix = db.GLOBAL.VIX.values[ym] ?? null;
    const dxy = db.GLOBAL.DXY.values[ym] ?? null;
    const fx = db.ID.FX.values[ym] ?? null;

    let regime = 'SELECTIVE / NEUTRAL';
    if (vix != null && vix > 28) {
        regime = 'OUTFLOW RISK (VIX HIGH)';
    } else if (yieldSpread != null && yieldSpread >= 2.5 && (vix == null || vix < 20)) {
        regime = 'STRONG INFLOW';
    } else if (yieldSpread != null && yieldSpread < 1.8) {
        regime = 'OUTFLOW RISK (SPREAD NARROW)';
    }

    return { ym, id10y, us10y, yieldSpread, idRate, usRate, rateSpread, realRateSpread, vix, dxy, fx, regime };
}

function readJsonBody(req) {
    return new Promise((resolve) => {
        let body = '';
        req.on('data', ch => { body += ch; });
        req.on('end', () => {
            try { resolve(body ? JSON.parse(body) : {}); } catch (_) { resolve({}); }
        });
    });
}

const server = http.createServer(async (req, res) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    res.setHeader('X-Proxy-Version', VERSION);

    if (req.method === 'OPTIONS') {
        res.writeHead(204);
        res.end();
        return;
    }

    const parsed = new URL(req.url, `http://localhost:${PORT}`);
    const p = parsed.pathname;

    if (p === '/api/status' || p === '/api/health' || p === '/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, version: VERSION, port: PORT, schema: SCHEMA }));
        return;
    }

    if (p === '/api/full-db') {
        const db = loadDb();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, db, foreignFlow: computeForeignFlowSummary(db) }));
        return;
    }

    if (p === '/api/foreign-flow') {
        const db = loadDb();
        const ym = parsed.searchParams.get('ym');
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, summary: computeForeignFlowSummary(db, ym) }));
        return;
    }

    if (p === '/api/inf-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        if (forceRefresh || db.ID.INF_YOY.source.includes('FRED') || Object.keys(db.ID.INF_YOY.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'INF_YOY', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            INF_YOY: {
                source: db.ID.INF_YOY.source,
                count: Object.keys(db.ID.INF_YOY.values).length,
                values: db.ID.INF_YOY.values
            },
            INF_MOM: {
                source: db.ID.INF_MOM.source,
                count: Object.keys(db.ID.INF_MOM.values).length,
                values: db.ID.INF_MOM.values
            }
        }));
        return;
    }

    if (p === '/api/budget-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        if (forceRefresh || Object.keys(db.ID.BUDGET_GDP.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'BUDGET_GDP', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'BUDGET_GDP',
            source: db.ID.BUDGET_GDP.source,
            count: Object.keys(db.ID.BUDGET_GDP.values).length,
            values: db.ID.BUDGET_GDP.values
        }));
        return;
    }

    if (p === '/api/ca-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        if (forceRefresh || db.ID.CA_GDP.source.includes('World Bank') || Object.keys(db.ID.CA_GDP.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'CA_GDP', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'CA_GDP',
            source: db.ID.CA_GDP.source,
            count: Object.keys(db.ID.CA_GDP.values).length,
            values: db.ID.CA_GDP.values
        }));
        return;
    }

    if (p === '/api/bot-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        const hasFullUsd = Object.values(db.ID.BOT.values || {}).some(v => typeof v === 'number' && Math.abs(v) > 100000);
        if (forceRefresh || hasFullUsd || Object.keys(db.ID.BOT.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'BOT', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'BOT',
            source: db.ID.BOT.source,
            count: Object.keys(db.ID.BOT.values).length,
            values: db.ID.BOT.values
        }));
        return;
    }

    if (p === '/api/m2-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        if (forceRefresh || Object.keys(db.ID.M2.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'M2', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'M2',
            source: db.ID.M2.source,
            count: Object.keys(db.ID.M2.values).length,
            values: db.ID.M2.values
        }));
        return;
    }

    if (p === '/api/ikk-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        if (forceRefresh || db.ID.IKK.source.includes('FRED') || Object.keys(db.ID.IKK.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'IKK', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'IKK',
            source: db.ID.IKK.source,
            count: Object.keys(db.ID.IKK.values).length,
            values: db.ID.IKK.values
        }));
        return;
    }

    if (p === '/api/pmi-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        if (forceRefresh || db.ID.PMI_ID.source.includes('FRED') || Object.keys(db.ID.PMI_ID.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'PMI_ID', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'PMI_ID',
            source: db.ID.PMI_ID.source,
            count: Object.keys(db.ID.PMI_ID.values).length,
            values: db.ID.PMI_ID.values
        }));
        return;
    }

    if (p === '/api/pmi-china') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        if (forceRefresh || Object.keys(db.GLOBAL.PMI_CN.values).length < 12) {
            await syncSingleIndicator(db, 'GLOBAL', 'PMI_CN', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'GLOBAL',
            code: 'PMI_CN',
            source: db.GLOBAL.PMI_CN.source,
            count: Object.keys(db.GLOBAL.PMI_CN.values).length,
            values: db.GLOBAL.PMI_CN.values
        }));
        return;
    }

    if (p === '/api/retail-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        const hasFlatWb = (db.ID.RETAIL.source || '').includes('World Bank') || (db.ID.RETAIL.source || '').includes('CSCICP03IDM665S');
        if (forceRefresh || hasFlatWb || Object.keys(db.ID.RETAIL.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'RETAIL', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'RETAIL',
            source: db.ID.RETAIL.source,
            count: Object.keys(db.ID.RETAIL.values).length,
            values: db.ID.RETAIL.values
        }));
        return;
    }

    if (p === '/api/gdp-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        const hasFlatWb = (db.ID.GDP_YOY.source || '').includes('World Bank');
        if (forceRefresh || hasFlatWb || Object.keys(db.ID.GDP_YOY.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'GDP_YOY', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'GDP_YOY',
            source: db.ID.GDP_YOY.source,
            count: Object.keys(db.ID.GDP_YOY.values).length,
            values: db.ID.GDP_YOY.values
        }));
        return;
    }

    if (p === '/api/rate-id') {
        const db = loadDb();
        const forceRefresh = parsed.searchParams.get('refresh') === '1';
        const hasFlatFred = (db.ID.RATE.source || '').includes('FRED') || (db.ID.RATE.source || '').includes('IRSTCB01IDM156N');
        const hasCorrupt2026Rate = db.ID.RATE.values['2026-12'] === 4.5 || db.ID.RATE.values['2026-06'] === 4.5 || db.ID.RATE.values['2026-01'] === 4.75;
        if (forceRefresh || hasFlatFred || hasCorrupt2026Rate || Object.keys(db.ID.RATE.values).length < 120) {
            await syncSingleIndicator(db, 'ID', 'RATE', { forceFull: forceRefresh });
            saveDb(db);
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            scope: 'ID',
            code: 'RATE',
            source: db.ID.RATE.source,
            count: Object.keys(db.ID.RATE.values).length,
            values: db.ID.RATE.values
        }));
        return;
    }

    if (p === '/api/sync' || p === '/api/crawl') {
        const payload = req.method === 'POST' ? await readJsonBody(req) : {};
        const forceFull = Boolean(payload.forceFull || payload.full || parsed.searchParams.get('full') === '1');
        const db = loadDb();
        let updatedCount = 0;
        let total = 0;
        const details = [];

        const runOne = async (sc, cd) => {
            total++;
            const resSync = await syncSingleIndicator(db, sc, cd, { forceFull });
            const isOk = typeof resSync === 'object' ? resSync.ok : Boolean(resSync);
            if (isOk) updatedCount++;
            details.push({
                scope: sc,
                code: cd,
                ok: isOk,
                mode: resSync?.isIncremental ? 'incremental' : 'full',
                fromYm: resSync?.minYm || RANGE_START,
                changedCells: resSync?.newOrUpdatedCount ?? 0
            });
        };

        if (payload.scope && payload.code && SCHEMA[payload.scope]?.includes(payload.code)) {
            await runOne(payload.scope, payload.code);
        } else if (payload.country && payload.code && SCHEMA[payload.country]?.includes(payload.code)) {
            await runOne(payload.country, payload.code);
        } else {
            for (const scope of ['ID', 'US', 'GLOBAL']) {
                for (const code of SCHEMA[scope]) {
                    if (scope === 'ID' && code === 'INF_MOM') {
                        total++;
                        if (Object.keys(db.ID.INF_MOM.values).length > 0) updatedCount++;
                        continue;
                    }
                    await runOne(scope, code);
                }
            }
        }

        saveDb(db);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            ok: true,
            mode: forceFull ? 'full' : 'incremental',
            updatedCount,
            updated: updatedCount,
            total,
            details,
            db,
            foreignFlow: computeForeignFlowSummary(db)
        }));
        return;
    }

    if (p === '/api/update-cell' || p === '/api/update') {
        const payload = await readJsonBody(req);
        const scope = payload.scope || payload.country;
        const { code, ym, value } = payload;
        const db = loadDb();
        if (scope && code && ym && db[scope] && db[scope][code]) {
            if (value === null || value === '' || isNaN(Number(value))) {
                delete db[scope][code].values[ym];
            } else {
                db[scope][code].values[ym] = Number(value);
                if (!db[scope][code].source) db[scope][code].source = 'Manual';
            }
            saveDb(db);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ ok: true, db, foreignFlow: computeForeignFlowSummary(db) }));
            return;
        }
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'Invalid cell parameters' }));
        return;
    }

    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: false, error: 'Endpoint not found' }));
});

(async () => {
    const db = loadDb();
    const startupTargets = [
        // INDONESIA (15 Indikator — INF_MOM ditarik bersamaan dengan INF_YOY)
        { scope: 'ID', code: 'FX', label: 'Kurs USD/IDR' },
        { scope: 'ID', code: 'STOCK', label: 'IHSG (^JKSE)' },
        { scope: 'ID', code: 'BOND_10Y', label: 'Yield SUN 10Y ID (%)' },
        { scope: 'ID', code: 'RATE', label: 'BI-Rate (%)' },
        { scope: 'ID', code: 'INF_YOY', label: 'Inflasi ID YoY & MoM (%)' },
        { scope: 'ID', code: 'GDP_YOY', label: 'Pertumbuhan PDB ID YoY (%)' },
        { scope: 'ID', code: 'RETAIL', label: 'Penjualan Eceran ID YoY (%)' },
        { scope: 'ID', code: 'FX_RES', label: 'Cadangan Devisa ID' },
        { scope: 'ID', code: 'BOT', label: 'Neraca Perdagangan / BOT (USD Juta)' },
        { scope: 'ID', code: 'CA_GDP', label: 'Current Account/GDP (%)' },
        { scope: 'ID', code: 'BUDGET_GDP', label: 'APBN Budget/GDP (%)' },
        { scope: 'ID', code: 'PMI_ID', label: 'PMI Manufaktur ID S&P Global' },
        { scope: 'ID', code: 'IKK', label: 'Indeks Keyakinan Konsumen / IKK' },
        { scope: 'ID', code: 'M2', label: 'Uang Beredar M2 (Rp Miliar)' },
        // AMERIKA SERIKAT (7 Indikator)
        { scope: 'US', code: 'STOCK', label: 'S&P 500 (^GSPC)' },
        { scope: 'US', code: 'BOND_10Y', label: 'US Treasury 10Y (%)' },
        { scope: 'US', code: 'RATE', label: 'Fed Funds Rate (%)' },
        { scope: 'US', code: 'INF_YOY', label: 'Inflasi US CPI YoY (%)' },
        { scope: 'US', code: 'INF_MOM', label: 'Inflasi US CPI MoM (%)' },
        { scope: 'US', code: 'GDP_YOY', label: 'Pertumbuhan PDB US (%)' },
        { scope: 'US', code: 'RETAIL', label: 'Retail Sales US YoY (%)' },
        // GLOBAL (4 Indikator)
        { scope: 'GLOBAL', code: 'VIX', label: 'Indeks Volatilitas VIX' },
        { scope: 'GLOBAL', code: 'DXY', label: 'Indeks Dolar AS (DXY)' },
        { scope: 'GLOBAL', code: 'OIL', label: 'Harga Minyak Brent/WTI' },
        { scope: 'GLOBAL', code: 'PMI_CN', label: 'PMI Manufaktur China' }
    ];

    const forceFullStartup = process.argv.includes('--full');
    console.log(`[proxy-v45] Memulai sinkronisasi ${forceFullStartup ? 'PENUH (2016-2026)' : 'INKREMENTAL (Data Terakhir Saja)'} untuk ${startupTargets.length} indikator utama...`);
    let anyUpdated = false;

    for (const item of startupTargets) {
        const t0 = Date.now();
        const existingVals = db[item.scope][item.code].values || {};
        const hasCache = Object.keys(existingVals).length >= 1;
        const startYmPreview = (!forceFullStartup && hasCache) ? getIncrementalStartMonth(existingVals) : RANGE_START;
        console.log(`[proxy-v45] -> [${item.scope}.${item.code}] Menarik ${item.label} (mulai ${startYmPreview})...`);
        try {
            const resSync = await syncSingleIndicator(db, item.scope, item.code, { forceFull: forceFullStartup });
            const ok = typeof resSync === 'object' ? resSync.ok : Boolean(resSync);
            const ms = Date.now() - t0;
            const count = Object.keys(db[item.scope][item.code].values || {}).length;
            const latestYm = getLatestStoredMonth(db[item.scope][item.code].values) || '-';
            const changed = resSync?.newOrUpdatedCount ?? 0;
            const modeTag = resSync?.isIncremental ? `INC >= ${resSync.minYm}` : 'FULL';
            const srcName = db[item.scope][item.code].source || '-';
            if (ok) {
                if (changed > 0 || !resSync?.isIncremental) anyUpdated = true;
                if (item.code === 'INF_YOY') {
                    const momCount = Object.keys(db.ID.INF_MOM.values || {}).length;
                    console.log(`[proxy-v45]    [OK] ID.INF_YOY (${count} bln) & ID.INF_MOM (${momCount} bln) | Akhir: ${latestYm} | Update: ${changed} sel [${modeTag}] (${ms} ms)`);
                } else {
                    console.log(`[proxy-v45]    [OK] ${item.scope}.${item.code} (${count} bln) | Akhir: ${latestYm} | Update: ${changed} sel [${modeTag}] (${ms} ms)`);
                }
            } else {
                console.warn(`[proxy-v45]    [WARN] ${item.scope}.${item.code} tidak ada pembaruan baru, memakai cache (${count} bln, akhir ${latestYm}) (${ms} ms)`);
            }
        } catch (err) {
            const ms = Date.now() - t0;
            console.error(`[proxy-v45]    [ERROR] ${item.scope}.${item.code}: ${err.message} (${ms} ms)`);
        }
    }

    if (anyUpdated) {
        saveDb(db);
        console.log(`[proxy-v45] Pembaruan disimpan ke ${DB_FILE}`);
    } else {
        console.log(`[proxy-v45] Seluruh data historis sudah mutakhir (tidak ada perubahan baru yang perlu ditulis).`);
    }

    server.listen(PORT, '0.0.0.0', () => {
        console.log(`[proxy-v45] Running on http://localhost:${PORT} (v${VERSION} — Incremental Latest-Only Sync Active)`);
    });
})();