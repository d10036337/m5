// m5 自動更新：抓期交所官方「前30個交易日期貨每筆成交資料」
// Daily_YYYY_MM_DD.zip，提取台指期 TX 近月 tick（口徑對齊原版 m4
// server parseRpt：近月=最小 plain 到期 >= 交易月、價差列排除、
// 原始列順序、夜盤歸屬次一交易日、成交量=(B+S)/2、13:45/05:00
// 收盤 tick 併入前一分鐘），產生 data/update.json（日K/60分K/近60日
// 5分K/catalog/嚴格版 MAXMA-200 延伸交易）與逐日 tick 檔
// data/tick/YYYY-MM-DD.bin.gz.b64（gzip(columnar varints)，與頁面
// 內嵌 tick 同格式）。頁面同源 fetch update.json 合併顯示。
//
// 期交所發布節奏（實測 2026-12-22）：次一交易日的夜盤檔約台北
// 05:10 已可下載（只有夜盤，complete=false）；當日完整檔約
// 16:35-16:53 發布（原版 m4 註記），17:00 後探測。排程因此跑
// 台北 05:40（夜盤後）與 17:10（日盤後）兩次；部分交易日會在
// 完整檔發布後被整日取代並重算，嚴格版交易每次由種子重算，
// 不會因部分資料留下錯誤狀態。
//
// 失敗原則：抓不到/休市/無新資料 -> 成功結束、不改任何檔案；
// 檔案存在但解析異常 -> 非零結束（workflow 亮紅燈），不寫入
// 半成品，頁面維持上一版資料。
import * as fs from "node:fs";
import * as path from "node:path";
import * as zlib from "node:zlib";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DATA_DIR = path.join(ROOT, "data");
const TICK_DIR = path.join(DATA_DIR, "tick");
const UPDATE_JSON = path.join(DATA_DIR, "update.json");
const SESSION_MINUTES = 1140;
const EMBEDDED_LAST_DAY = "2026-12-18";
// 種子：內嵌資料最後狀態（2026-12-18 收盤後，嚴格版空手）。
// closes = 至 12/18 的最後 20 個已完成交易日收盤（11/20~12/18），
// prevPrice = 12/18 最後一 tick 價（跨日上穿判定用，與全期引擎一致）。
const SEED = {
  closes: [
    35875, 40324, 38062, 39455, 39363, 41282, 41542, 41159, 41999, 40690,
    38887, 39069, 38633, 38930, 36554, 37066, 35967, 36826, 38529, 38757,
  ],
  prevPrice: 38757,
};

// ---------- date helpers (Taipei = UTC+8, no DST) ----------
function taipeiNow() {
  return new Date(Date.now() + 8 * 3600000);
}
function fmtDay(d) {
  return d.toISOString().slice(0, 10);
}
function addDays(day, n) {
  return fmtDay(new Date(Date.parse(day + "T00:00:00Z") + n * 86400000));
}
function epochDayOf(day) {
  return Math.floor(Date.parse(day + "T00:00:00Z") / 86400000);
}
function isWeekend(day) {
  const dow = new Date(Date.parse(day + "T00:00:00Z")).getUTCDay();
  return dow === 0 || dow === 6;
}

// ---------- TAIFEX download + unzip (single entry, store/deflate) ----------
async function fetchTaifexZip(date) {
  const url =
    "https://www.taifex.com.tw/file/taifex/Dailydownload/DailydownloadCSV/Daily_" +
    date.replaceAll("-", "_") +
    ".zip";
  let res;
  try {
    res = await fetch(url, {
      headers: { "user-agent": "Mozilla/5.0 (m5 data updater)" },
      signal: AbortSignal.timeout(120000),
    });
  } catch (e) {
    console.log(`${date}: 下載失敗（${e.message}），視為尚未發布`);
    return null;
  }
  if (!res.ok) return null;
  const zip = Buffer.from(await res.arrayBuffer());
  // 非交易日回 HTML 404 頁；真檔是 >1KB 的 PK zip（原版同判準）。
  if (zip.length < 1024 || zip[0] !== 0x50 || zip[1] !== 0x4b) return null;
  return zip;
}

function unzipFirstEntry(zip) {
  // End of central directory
  let eocd = -1;
  for (let i = zip.length - 22; i >= 0 && i >= zip.length - 22 - 65536; i--) {
    if (zip.readUInt32LE(i) === 0x06054b50) { eocd = i; break; }
  }
  if (eocd < 0) throw new Error("zip: 找不到 central directory");
  const cdOffset = zip.readUInt32LE(eocd + 16);
  if (zip.readUInt32LE(cdOffset) !== 0x02014b50) throw new Error("zip: central directory 異常");
  const method = zip.readUInt16LE(cdOffset + 10);
  const compSize = zip.readUInt32LE(cdOffset + 20);
  const nameLen = zip.readUInt16LE(cdOffset + 28);
  const extraLen = zip.readUInt16LE(cdOffset + 30);
  const commentLen = zip.readUInt16LE(cdOffset + 32);
  const localOffset = zip.readUInt32LE(cdOffset + 42);
  void nameLen; void extraLen; void commentLen;
  if (zip.readUInt32LE(localOffset) !== 0x04034b50) throw new Error("zip: local header 異常");
  const lNameLen = zip.readUInt16LE(localOffset + 26);
  const lExtraLen = zip.readUInt16LE(localOffset + 28);
  const dataStart = localOffset + 30 + lNameLen + lExtraLen;
  const comp = zip.subarray(dataStart, dataStart + compSize);
  if (method === 0) return Buffer.from(comp);
  if (method === 8) return zlib.inflateRawSync(comp);
  throw new Error(`zip: 不支援的壓縮方式 ${method}`);
}

// ---------- parseRpt port (m4 server/src/actions.ts) ----------
function parseRpt(date, raw) {
  const tradingMonth = date.slice(0, 4) + date.slice(5, 7);
  const isTxLine = (start, end) =>
    end - start > 30 &&
    raw[start + 9] === 0x54 && // T
    raw[start + 10] === 0x58 && // X
    raw[start + 11] === 0x20; // space padding: TX, not TXO/MTX/TMF
  const plainExpiry = (start) => {
    for (let i = 17; i < 23; i++) {
      const b = raw[start + i] ?? 0;
      if (b < 0x30 || b > 0x39) return null;
    }
    if (raw[start + 23] !== 0x20) return null; // spread: '/' follows
    let exp = "";
    for (let i = 17; i < 23; i++) exp += String.fromCharCode(raw[start + i] ?? 0);
    return exp;
  };
  const forEachLine = (fn) => {
    let start = 0;
    while (start < raw.length) {
      let end = raw.indexOf(10, start);
      if (end < 0) end = raw.length;
      fn(start, end);
      start = end + 1;
    }
  };

  let near = null;
  forEachLine((start, end) => {
    if (!isTxLine(start, end)) return;
    const exp = plainExpiry(start);
    if (exp && exp >= tradingMonth && (near === null || exp < near)) near = exp;
  });
  if (near === null) throw new Error(`no TX near-month rows in ${date}`);
  const contract = near;
  const epochDay = epochDayOf(date);
  const decoder = new TextDecoder("iso-8859-1");
  const byOffset = new Map();
  let ticks = 0;
  let volume = 0;
  const tickTs = [];
  const tickP = [];
  const tickQ = [];

  forEachLine((start, end) => {
    if (!isTxLine(start, end)) return;
    if (plainExpiry(start) !== contract) return;
    const parts = decoder.decode(raw.subarray(start, end)).split(",");
    const rowDate = (parts[0] ?? "").trim();
    const time = (parts[3] ?? "").trim();
    const price = Math.round(Number(parts[4]));
    const qty = Math.round(Number(parts[5]) / 2); // 成交數量(B+S) double-counts
    if (!/^\d{8}$/.test(rowDate) || time.length < 6) return;
    if (!Number.isFinite(price) || price <= 0 || !Number.isFinite(qty) || qty <= 0) return;
    const hh = Number(time.slice(0, 2));
    const mm = Number(time.slice(2, 4));
    const ss = Number(time.slice(4, 6));
    const mins = hh * 60 + mm;
    let offset;
    if (mins >= 900) offset = mins - 900; // night 15:00-23:59
    else if (mins < 300 || (mins === 300 && ss === 0)) offset = 540 + mins; // night 00:00-05:00
    else if (mins >= 525 && mins <= 825) offset = 840 + mins - 525; // day 08:45-13:45
    else return; // outside sessions: abnormal row
    let barMinuteAdjust = 0;
    if (offset === SESSION_MINUTES) {
      offset = SESSION_MINUTES - 1; // 13:45:00 closing tick -> 13:44 bar
      barMinuteAdjust = -60;
    } else if (mins === 300 && ss === 0) {
      offset = 839; // 05:00:00 night close tick -> 04:59 bar
      barMinuteAdjust = -60;
    }
    const ts =
      Date.UTC(
        Number(rowDate.slice(0, 4)),
        Number(rowDate.slice(4, 6)) - 1,
        Number(rowDate.slice(6, 8)),
        hh - 8,
        mm,
      ) +
      barMinuteAdjust * 1000;
    ticks++;
    volume += qty;
    const cs = time.length >= 8 ? Number(time.slice(6, 8)) : 0;
    tickTs.push(
      Date.UTC(
        Number(rowDate.slice(0, 4)),
        Number(rowDate.slice(4, 6)) - 1,
        Number(rowDate.slice(6, 8)),
        hh - 8,
        mm,
        ss,
      ) + (Number.isFinite(cs) ? cs * 10 : 0),
    );
    tickP.push(price);
    tickQ.push(qty);
    const bar = byOffset.get(offset);
    if (!bar) {
      byOffset.set(offset, {
        s: epochDay * SESSION_MINUTES + offset,
        day: date,
        ts,
        contract,
        o: price, h: price, l: price, c: price, v: qty,
      });
    } else {
      if (price > bar.h) bar.h = price;
      if (price < bar.l) bar.l = price;
      bar.c = price;
      bar.v += qty;
    }
  });

  const bars1m = [...byOffset.values()].sort((a, b) => a.s - b.s);
  if (bars1m.length === 0) throw new Error(`no TX bars aggregated for ${date}`);
  const aggregate = (bucketMinutes) => {
    const out = [];
    let cur = null;
    let curBucket = -1;
    for (const bar of bars1m) {
      const bucket = Math.floor((bar.s % SESSION_MINUTES) / bucketMinutes);
      if (!cur || bucket !== curBucket) {
        cur = {
          ...bar,
          s: bar.s - (bar.s % bucketMinutes),
          ts: bar.ts - (bar.s % bucketMinutes) * 60000,
        };
        curBucket = bucket;
        out.push(cur);
      } else {
        if (bar.h > cur.h) cur.h = bar.h;
        if (bar.l < cur.l) cur.l = bar.l;
        cur.c = bar.c;
        cur.v += bar.v;
      }
    }
    return out;
  };
  const first = bars1m[0];
  const lastBar = bars1m[bars1m.length - 1];
  const daily = {
    s: epochDay * SESSION_MINUTES,
    day: date,
    ts: first.ts,
    contract,
    o: first.o,
    h: Math.max(...bars1m.map((b) => b.h)),
    l: Math.min(...bars1m.map((b) => b.l)),
    c: lastBar.c,
    v: volume,
  };
  // 完整交易日 = 日盤走到 13:44 bar（offset 1139）；只有夜盤 = 部分日。
  const complete = lastBar.s % SESSION_MINUTES >= SESSION_MINUTES - 1;
  return {
    contract, ticks, volume, complete,
    bars1m, bars5m: aggregate(5), bars60m: aggregate(60), bars1d: [daily],
    tickTs, tickP, tickQ,
  };
}

// ---------- tick codec (m4 tickcache.ts format v1, gzip wrapper) ----------
function pushVarint(out, value) {
  let v = value;
  while (v >= 0x80) {
    out.push((v % 0x80) + 0x80);
    v = Math.floor(v / 0x80);
  }
  out.push(v);
}
const zigzag = (n) => (n >= 0 ? n * 2 : -n * 2 - 1);
const unzigzag = (v) => (v % 2 === 0 ? v / 2 : -(v + 1) / 2);

function encodeTickDayB64(ts, p, q) {
  const out = [];
  pushVarint(out, ts.length);
  pushVarint(out, ts[0]);
  pushVarint(out, p[0]);
  for (let i = 1; i < ts.length; i++) pushVarint(out, zigzag((ts[i] - ts[i - 1]) / 10));
  for (let i = 1; i < p.length; i++) pushVarint(out, zigzag(p[i] - p[i - 1]));
  for (let i = 0; i < q.length; i++) pushVarint(out, q[i]);
  return zlib.gzipSync(Buffer.from(out), { level: 9 }).toString("base64");
}
function decodeTickDayB64(b64) {
  const raw = zlib.gunzipSync(Buffer.from(b64.trim(), "base64"));
  let pos = 0;
  const rv = () => {
    let value = 0, shift = 1;
    for (;;) {
      const b = raw[pos++];
      if (b === undefined) throw new Error("tick decode truncated");
      value += (b % 0x80) * shift;
      if (b < 0x80) return value;
      shift *= 0x80;
    }
  };
  const n = rv();
  const ts = new Array(n), p = new Array(n), q = new Array(n);
  ts[0] = rv(); p[0] = rv();
  for (let i = 1; i < n; i++) ts[i] = ts[i - 1] + unzigzag(rv()) * 10;
  for (let i = 1; i < n; i++) p[i] = p[i - 1] + unzigzag(rv());
  for (let i = 0; i < n; i++) q[i] = rv();
  return { ts, p, q };
}

// ---------- strict MAXMA-200 engine (v15 definition, unchanged) ----------
// 只做多 1 口；tick 由下向上穿過當日 MAXMA 且溢價 <=20 才進場
// （跳空不追，須跌回 <=MAXMA 重新上穿），進場價=上穿 tick 實際價；
// 跌到當日 MAXMA-200（每日更新）以 tick 價出場，沒到續抱。
// MAXMA = max(MA5,MA10,MA20)，以該交易日之前已完成日收盤計。
function sessionOffsetFromTs(ts) {
  const mins = Math.floor((ts + 8 * 3600000) / 60000) % 1440;
  const secs = Math.floor(ts / 1000) % 60;
  if (mins >= 900) return mins - 900;
  if (mins < 300) return 540 + mins;
  if (mins === 300 && secs === 0) return 839;
  if (mins >= 525 && mins < 825) return 840 + mins - 525;
  if (mins === 825) return SESSION_MINUTES - 1;
  return -1;
}
function runStrict(days) {
  // days: [{date, complete, ts[], p[]}] ascending, all after EMBEDDED_LAST_DAY
  const closes = SEED.closes.slice();
  let prevPrice = SEED.prevPrice;
  let open = null; // {sMin, price, day}
  const trades = []; // [entrySMin, entryPrice, exitSMin, exitPrice]
  let lastLevel = null;
  let lastPrice = prevPrice;
  for (const day of days) {
    const c20 = closes.slice(-20);
    const ma = (k) => c20.slice(-k).reduce((a, b) => a + b, 0) / k;
    const level = Math.max(ma(5), ma(10), ma(20));
    lastLevel = level;
    const epochDay = epochDayOf(day.date);
    for (let i = 0; i < day.p.length; i++) {
      const price = day.p[i];
      if (open) {
        if (price <= level - 200) {
          const off = sessionOffsetFromTs(day.ts[i]);
          const sMin = epochDay * SESSION_MINUTES + off + (Math.floor(day.ts[i] / 1000) % 60) / 60;
          trades.push([+open.sMin.toFixed(3), open.price, +sMin.toFixed(3), price]);
          open = null;
        }
      } else if (prevPrice !== null && prevPrice <= level && price > level) {
        if (price - level <= 20) {
          const off = sessionOffsetFromTs(day.ts[i]);
          const sMin = epochDay * SESSION_MINUTES + off + (Math.floor(day.ts[i] / 1000) % 60) / 60;
          open = { sMin, price, day: day.date };
        }
      }
      prevPrice = price;
      lastPrice = price;
    }
    if (day.complete) closes.push(day.p[day.p.length - 1]);
  }
  return {
    trades,
    open: open ? { sMin: +open.sMin.toFixed(3), price: open.price, day: open.day } : null,
    lastLevel: lastLevel === null ? null : +lastLevel.toFixed(2),
    lastPrice,
  };
}

// ---------- main ----------
async function main() {
  fs.mkdirSync(TICK_DIR, { recursive: true });
  const prev = fs.existsSync(UPDATE_JSON)
    ? JSON.parse(fs.readFileSync(UPDATE_JSON, "utf8"))
    : null;
  const prevDays = new Map((prev?.days ?? []).map((d) => [d.date, d]));
  const lastComplete = [...prevDays.values()]
    .filter((d) => d.complete)
    .map((d) => d.date)
    .sort()
    .pop() ?? EMBEDDED_LAST_DAY;

  const now = taipeiNow();
  const today = fmtDay(now);
  // 夜盤檔約 05:10 發布；05:05 前不探測今日（夜盤進行中）。
  const candidateMax = now.getUTCHours() * 60 + now.getUTCMinutes() >= 305
    ? today
    : addDays(today, -1);
  let start = addDays(lastComplete, 1);
  // 期交所只保留約 30 個交易日；落後超過 40 日曆天就從 40 天前補，
  // 缺口會在 log 警告（嚴格版 level 將不準，需人工處理）。
  const floor = addDays(candidateMax, -40);
  if (start < floor) {
    console.log(`警告：落後超過期交所保留窗，${start}~${addDays(floor, -1)} 無法補抓`);
    start = floor;
  }
  console.log(`台北 ${today} ${String(now.getUTCHours()).padStart(2, "0")}:${String(now.getUTCMinutes()).padStart(2, "0")}；已完整至 ${lastComplete}，探測 ${start}~${candidateMax}`);

  const fetched = new Map(); // date -> parsed day
  for (let date = start; date <= candidateMax; date = addDays(date, 1)) {
    if (isWeekend(date)) continue;
    const zip = await fetchTaifexZip(date);
    if (!zip) {
      console.log(`${date}: 無檔案（休市或尚未發布）`);
      continue;
    }
    const parsed = parseRpt(date, unzipFirstEntry(zip));
    fetched.set(date, parsed);
    console.log(
      `${date}: ${parsed.contract} ticks=${parsed.ticks} vol=${parsed.volume} ` +
      `OHLC=${parsed.bars1d[0].o}/${parsed.bars1d[0].h}/${parsed.bars1d[0].l}/${parsed.bars1d[0].c} ` +
      (parsed.complete ? "完整" : "部分（夜盤）"),
    );
  }

  // 合併：已存的完整日不重抓；部分日被新抓的取代；新日加入。
  // 中間缺的平日若後面有檔案 = 休市，跳過（closes 序列不受影響）。
  const dayMeta = new Map(prevDays);
  let changed = false;
  for (const [date, parsed] of fetched) {
    const old = dayMeta.get(date);
    if (old && old.ticks === parsed.ticks && old.complete === parsed.complete) continue;
    const b64 = encodeTickDayB64(parsed.tickTs, parsed.tickP, parsed.tickQ);
    const tickPath = path.join(TICK_DIR, `${date}.bin.gz.b64`);
    if (!fs.existsSync(tickPath) || fs.readFileSync(tickPath, "utf8") !== b64) {
      fs.writeFileSync(tickPath, b64);
      changed = true;
    }
    dayMeta.set(date, {
      date,
      contract: parsed.contract,
      ticks: parsed.ticks,
      bars1m: parsed.bars1m.length,
      volume: parsed.volume,
      complete: parsed.complete,
      bar1d: parsed.bars1d[0],
      bars60m: parsed.bars60m,
      bars5m: parsed.bars5m,
    });
    changed = true;
  }

  const dates = [...dayMeta.keys()].sort();
  if (!dates.length) {
    console.log("無新資料，結束（不改檔案）");
    return;
  }

  // 嚴格版由種子重算全部更新日（tick 由存檔解碼，含部分日）。
  const strictDays = dates.map((date) => {
    const b64 = fs.readFileSync(path.join(TICK_DIR, `${date}.bin.gz.b64`), "utf8");
    const { ts, p } = decodeTickDayB64(b64);
    return { date, complete: dayMeta.get(date).complete, ts, p };
  });
  const strict = runStrict(strictDays);
  console.log(
    `嚴格版延伸：新平倉 ${strict.trades.length} 筆` +
    (strict.open ? `，持倉中 ${strict.open.day} 進場 ${strict.open.price}` : "，空手") +
    `，最後 MAXMA=${strict.lastLevel} 最後價=${strict.lastPrice}`,
  );

  const barRow = (b) => [b.s, b.day, b.ts, b.contract, b.o, b.h, b.l, b.c, b.v];
  const recent5mDates = dates.slice(-60);
  const update = {
    version: 1,
    embeddedLastDay: EMBEDDED_LAST_DAY,
    lastDay: dates[dates.length - 1],
    lastCompleteDay: dates.filter((d) => dayMeta.get(d).complete).pop() ?? null,
    days: dates.map((date) => {
      const d = dayMeta.get(date);
      return {
        date: d.date, contract: d.contract, ticks: d.ticks,
        bars1m: d.bars1m, volume: d.volume, complete: d.complete,
        bar1d: d.bar1d, bars60m: d.bars60m,
        // 5分K 只帶最近 60 個更新日（更早的由頁面讀 tick 彙整）。
        bars5m: recent5mDates.includes(date) ? d.bars5m : undefined,
      };
    }),
    bars1d: dates.map((date) => barRow(dayMeta.get(date).bar1d)),
    bars60m: dates.flatMap((date) => dayMeta.get(date).bars60m.map(barRow)),
    strict,
  };

  const prevComparable = prev ? { ...prev, generatedAt: undefined } : null;
  const nextComparable = { ...update, generatedAt: undefined };
  if (!changed && JSON.stringify(prevComparable) === JSON.stringify(nextComparable)) {
    console.log("資料無變化，結束（不改檔案）");
    return;
  }
  update.generatedAt = new Date().toISOString();
  fs.writeFileSync(UPDATE_JSON, JSON.stringify(update));
  console.log(`已寫入 data/update.json（至 ${update.lastDay}，完整至 ${update.lastCompleteDay}）`);
}

main().catch((e) => {
  console.error("更新失敗：", e);
  process.exit(1);
});
