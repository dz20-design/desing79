/**
 * NOVA MD5 Prediction — backend
 * Node.js 18+
 *
 * Keeps the existing API contract:
 *   GET /api/status
 *   GET /health
 *
 * The browser receives prediction/evaluation data only. Scoring and history
 * analysis remain on the server.
 */

"use strict";

const express = require("express");
const axios = require("axios");
const path = require("path");
const fs = require("fs");

const app = express();

const CONFIG = Object.freeze({
  PORT: toPositiveInt(process.env.PORT, 3000),
  API_URL: process.env.API_URL || "https://wtxmd52.tele68.com/v1/txmd5/sessions",
  POLL_MS: Math.max(3000, toPositiveInt(process.env.POLL_MS, 8000)),
  REQUEST_TIMEOUT_MS: Math.max(3000, toPositiveInt(process.env.REQUEST_TIMEOUT_MS, 12000)),
  HISTORY_LIMIT: Math.max(100, toPositiveInt(process.env.HISTORY_LIMIT, 500)),
  API_SESSION_LIMIT: Math.max(20, toPositiveInt(process.env.API_SESSION_LIMIT, 2000)),
  PATTERN_MIN_SUPPORT: Math.max(2, toPositiveInt(process.env.PATTERN_MIN_SUPPORT, 3)),
  PATTERN_MIN_CONFIDENCE: clamp(toFinite(process.env.PATTERN_MIN_CONFIDENCE, 65), 50, 95),
  INVERT_LOSS_LIMIT: Math.max(2, toPositiveInt(process.env.INVERT_LOSS_LIMIT, 2)),
  INVERT_MIN_SUPPORT: Math.max(2, toPositiveInt(process.env.INVERT_MIN_SUPPORT, 3)),
  INVERT_MIN_CONFIDENCE: clamp(toFinite(process.env.INVERT_MIN_CONFIDENCE, 70), 50, 95),
  MAX_RESPONSE_HISTORY: Math.max(10, toPositiveInt(process.env.MAX_RESPONSE_HISTORY, 100))
});

const HISTORY_FILE = path.join(__dirname, "data", "prediction-history.json");
const DATA_DIR = path.dirname(HISTORY_FILE);

app.disable("x-powered-by");
app.use(express.json({ limit: "32kb" }));
app.use(express.static(__dirname));

let cache = {
  sessions: [],
  updatedAt: null,
  lastSuccessAt: null,
  error: null,
  fetching: false
};

let predictions = [];
let lossStreak = 0;
let invertMode = false;
let lastSettledSession = null;
let invertReason = "Chưa có dấu hiệu cần đảo";

let analysisState = {
  status: "WAITING",
  statusLabel: "ĐANG PHÂN TÍCH",
  reason: "Chưa đủ dữ liệu để xác nhận cầu",
  formulaSide: null,
  formulaConfidence: 0,
  patternSide: null,
  patternConfidence: 0,
  patternSupport: 0,
  patternType: "INSUFFICIENT",
  patternReason: "Chưa đủ lịch sử nhận diện cầu",
  breakDetected: false
};

let pollTimer = null;
let pollInFlight = false;
let lastProcessedLatestId = null;

/* ------------------------------ Utilities ------------------------------ */

function toFinite(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function toPositiveInt(value, fallback) {
  const n = Number(value);
  return Number.isSafeInteger(n) && n > 0 ? n : fallback;
}

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function normalizeSide(value) {
  const side = String(value || "").trim().toUpperCase();
  if (side === "TAI" || side === "TÀI") return "TAI";
  if (side === "XIU" || side === "XỈU") return "XIU";
  return null;
}

function safeError(error) {
  if (error && error.response) {
    return `API trả về HTTP ${error.response.status}`;
  }
  if (error && error.code === "ECONNABORTED") {
    return "API phản hồi quá thời gian";
  }
  return error && error.message ? String(error.message).slice(0, 240) : "Không thể kết nối API";
}

function opposite(side) {
  if (side === "TAI") return "XIU";
  if (side === "XIU") return "TAI";
  return null;
}

function median(values) {
  if (!values.length) return 0;
  const sorted = values.slice().sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

/* ------------------------------- Persistence --------------------------- */

function readSaved() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    if (!fs.existsSync(HISTORY_FILE)) return;

    const raw = JSON.parse(fs.readFileSync(HISTORY_FILE, "utf8"));
    predictions = Array.isArray(raw.predictions)
      ? raw.predictions.filter(isValidSavedPrediction).slice(-CONFIG.HISTORY_LIMIT)
      : [];

    lossStreak = Math.max(0, toPositiveInt(raw.lossStreak, 0));
    invertMode = Boolean(raw.invertMode);
    lastSettledSession = Number.isFinite(Number(raw.lastSettledSession))
      ? Number(raw.lastSettledSession)
      : null;
    invertReason = typeof raw.invertReason === "string"
      ? raw.invertReason.slice(0, 500)
      : "Khôi phục trạng thái đảo đã lưu";

    lastProcessedLatestId = Number.isFinite(Number(raw.lastProcessedLatestId))
      ? Number(raw.lastProcessedLatestId)
      : null;
  } catch (error) {
    console.error("[STATE] Không đọc được lịch sử:", safeError(error));
  }
}

function isValidSavedPrediction(item) {
  return item &&
    Number.isFinite(Number(item.session)) &&
    ["TAI", "XIU"].includes(item.prediction) &&
    ["PENDING", "WIN", "LOSE"].includes(item.evaluation);
}

function saveState() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });

    const payload = {
      version: 2,
      savedAt: new Date().toISOString(),
      predictions: predictions.slice(-CONFIG.HISTORY_LIMIT),
      lossStreak,
      invertMode,
      lastSettledSession,
      lastProcessedLatestId,
      invertReason
    };

    const temporary = `${HISTORY_FILE}.tmp`;
    fs.writeFileSync(temporary, JSON.stringify(payload, null, 2), "utf8");
    fs.renameSync(temporary, HISTORY_FILE);
  } catch (error) {
    console.error("[STATE] Không lưu được lịch sử:", safeError(error));
  }
}

readSaved();

/* ------------------------------ API parsing ---------------------------- */

function extractSessionList(payload) {
  if (Array.isArray(payload)) return payload;
  if (!payload || typeof payload !== "object") return [];

  const candidates = [
    payload.list,
    payload.data,
    payload.sessions,
    payload.result,
    payload.data && payload.data.list,
    payload.data && payload.data.sessions
  ];

  return candidates.find(Array.isArray) || [];
}

function normalizeSessions(payload) {
  const list = extractSessionList(payload);
  const byId = new Map();

  for (const row of list) {
    if (!row || typeof row !== "object") continue;

    const id = Number(row.id ?? row.session ?? row.sessionId);
    const dicesRaw = row.dices ?? row.dice ?? row.diceValues;
    const dices = Array.isArray(dicesRaw) ? dicesRaw.map(Number) : [];
    const pointValue = row.point ?? row.total ?? row.sum;
    const point = pointValue == null
      ? dices.reduce((sum, value) => sum + value, 0)
      : Number(pointValue);
    const result = normalizeSide(
      row.resultTruyenThong ?? row.result ?? row.outcome ?? row.side
    );

    if (!Number.isSafeInteger(id) || id < 0) continue;
    if (!Number.isFinite(point) || point < 0) continue;
    if (dices.length !== 3 || !dices.every(v => Number.isInteger(v) && v >= 1 && v <= 6)) continue;
    if (!result) continue;

    // Dice total is authoritative when supplied values disagree.
    const diceTotal = dices.reduce((sum, value) => sum + value, 0);
    if (point !== diceTotal) continue;

    byId.set(id, { id, point, dices, result });
  }

  return Array.from(byId.values())
    .sort((a, b) => a.id - b.id)
    .slice(-CONFIG.API_SESSION_LIMIT);
}


/* ----------------------- NOVA Ensemble v3 -------------------------------
 * No formula can know the next fair dice result. This model ranks historical
 * tendencies, validates them walk-forward, and abstains from overstating edge.
 */
function wilsonLower(hits, total, z = 1.96) {
  if (!total) return 0;
  const p = hits / total, z2 = z * z;
  return (p + z2 / (2 * total) - z * Math.sqrt((p * (1 - p) + z2 / (4 * total)) / total)) / (1 + z2 / total);
}

function patternVote(history) {
  const seq = history.map(x => x.result);
  if (seq.length < 12) return null;
  const candidates = [];
  for (let n = 2; n <= 6; n++) {
    if (seq.length <= n + 5) continue;
    const key = seq.slice(-n).join(",");
    let tai = 0, xiu = 0;
    for (let i = 0; i + n < seq.length - 0; i++) {
      if (seq.slice(i, i+n).join(",") !== key) continue;
      const next = seq[i+n];
      if (next === "TAI") tai++; else xiu++;
    }
    const support = tai + xiu;
    if (support < 5) continue;
    const side = tai > xiu ? "TAI" : xiu > tai ? "XIU" : null;
    if (!side) continue;
    const hits = Math.max(tai, xiu);
    candidates.push({ side, support, rate: hits / support, type: `MẪU_${n}`, reason: `Mẫu ${n} nhịp, ${support} lần đối chiếu` });
  }
  candidates.sort((a,b) => (b.rate - a.rate) || (b.support-a.support));
  return candidates[0] || null;
}

function transitionVote(history) {
  if (history.length < 10) return null;
  const last = history[history.length - 1].result;
  let tai = 0, xiu = 0;
  for (let i=0; i<history.length-1; i++) {
    if (history[i].result !== last) continue;
    if (history[i+1].result === "TAI") tai++; else xiu++;
  }
  const support=tai+xiu;
  if (support < 6 || tai === xiu) return null;
  return { side: tai>xiu?"TAI":"XIU", support, rate: Math.max(tai,xiu)/support, type:"CHUYỂN_TIẾP", reason:`Sau ${last}, có ${support} lần quan sát` };
}

function recentVote(history) {
  const tail=history.slice(-30);
  if (tail.length < 15) return null;
  const tai=tail.filter(x=>x.result==="TAI").length, xiu=tail.length-tai;
  if (tai===xiu) return null;
  return { side:tai>xiu?"TAI":"XIU", support:tail.length, rate:Math.max(tai,xiu)/tail.length, type:"TẦN_SUẤT_30", reason:`Tần suất ${tail.length} phiên gần nhất` };
}

function modelCore(history) {
  if (!Array.isArray(history) || history.length < 15) return null;
  const votes=[patternVote(history), transitionVote(history), recentVote(history)].filter(Boolean);
  if (!votes.length) return null;
  const score={TAI:0,XIU:0}, support={TAI:0,XIU:0};
  for (const v of votes) {
    // Reliability is shrunk toward 50%; small samples cannot dominate.
    const weight=Math.max(0, (v.rate-0.5) * 2) * Math.sqrt(v.support/(v.support+12));
    score[v.side]+=weight;
    support[v.side]+=v.support;
  }
  if (Math.abs(score.TAI-score.XIU)<0.035) return {side:null, confidence:0, tested:0, votes, reason:"Các mô hình chưa tạo được độ lệch rõ"};
  const side=score.TAI>score.XIU?"TAI":"XIU";
  const total=score.TAI+score.XIU;
  const consensus=score[side]/Math.max(total,0.0001);
  const agreement=votes.filter(v=>v.side===side).length;
  return {
    side,
    confidence:Math.round(50+Math.min(12, (consensus-0.5)*24 + agreement*1.5)),
    tested:0,
    votes,
    reason:`${agreement}/${votes.length} mô hình nghiêng ${side}`
  };
}

function privateSignal(history) {
  const current=modelCore(history);
  if (!current || !current.side) return current;
  let tested=0, hits=0;
  const start=Math.max(20,history.length-251);
  for(let end=start;end<history.length-1;end++){
    const candidate=modelCore(history.slice(0,end+1));
    if(!candidate || !candidate.side) continue;
    tested++;
    if(candidate.side===history[end+1].result) hits++;
  }
  const rate=tested?hits/tested:0;
  const lower=tested>=30?wilsonLower(hits,tested):0;
  // Report observed walk-forward hit rate, not a fabricated probability.
  return {
    ...current,
    tested,
    hitRate:tested?Math.round(rate*100):0,
    lowerBound:tested?Math.round(lower*100):0,
    confidence:tested>=30?Math.round(rate*100):0
  };
}

function detectPattern(history) {
  const vote=patternVote(history);
  if (!vote) return {side:null,confidence:0,support:0,type:"INSUFFICIENT",reason:"Chưa đủ mẫu lặp để xác nhận"};
  return {
    side:vote.side,
    confidence:Math.round(vote.rate*100),
    support:vote.support,
    type:vote.type,
    reason:vote.reason
  };
}

function analyzeSignals(history) {
  const formula=privateSignal(history);
  const pattern=detectPattern(history);
  const strongPattern=Boolean(pattern.side && pattern.support>=8 && pattern.confidence>=58);
  const disagreement=Boolean(formula?.side && strongPattern && formula.side!==pattern.side);
  const breakDetected=disagreement && lossStreak>=1;
  let status="WAITING", reason="Chưa đủ dữ liệu kiểm định; không ép chọn cửa";
  if (invertMode) { status="INVERT"; reason=invertReason; }
  else if (breakDetected) { status="BROKEN"; reason="Các mô hình bất đồng sau chuỗi thua; ưu tiên đứng ngoài"; }
  else if (formula?.side && formula.tested>=30 && formula.lowerBound>50 && pattern.side===formula.side) {
    status="AGREE"; reason=`Đồng thuận ${formula.side}; kiểm định ${formula.tested} mẫu, hit-rate ${formula.hitRate}%`;
  } else if (formula?.side && pattern.side && formula.side!==pattern.side) {
    status="CONFLICT"; reason="Mô hình bất đồng; không phát tín hiệu cược";
  } else if (formula?.side) { status="FORMULA_ONLY"; reason="Có thiên hướng thống kê nhưng chưa đủ bằng chứng ngoài mẫu"; }

  analysisState={
    status,
    statusLabel:status==="AGREE"?"ĐỒNG THUẬN":status==="BROKEN"?"RỦI RO CAO":status==="INVERT"?"ĐANG ĐẢO":status==="CONFLICT"?"BẤT ĐỒNG":"ĐANG KIỂM ĐỊNH",
    reason,
    formulaSide:formula?.side||null,
    formulaConfidence:formula?.confidence||0,
    formulaTested:formula?.tested||0,
    formulaHitRate:formula?.hitRate||0,
    formulaLowerBound:formula?.lowerBound||0,
    formulaVotes:formula?.votes||[],
    patternSide:pattern.side,
    patternConfidence:pattern.confidence,
    patternSupport:pattern.support,
    patternType:pattern.type,
    patternReason:pattern.reason,
    breakDetected
  };
  return {formula,pattern,breakDetected};
}

/* ------------------------------ Evaluation ----------------------------- */

function settlePredictions(history) {
  const byId = new Map(history.map(session => [session.id, session]));
  let changed = false;

  const pending = predictions
    .filter(item => item.evaluation === "PENDING")
    .sort((a, b) => a.session - b.session);

  for (const prediction of pending) {
    const actual = byId.get(Number(prediction.session));
    if (!actual) continue;

    prediction.result = actual.result;
    prediction.evaluation = actual.result === prediction.prediction ? "WIN" : "LOSE";
    prediction.settledAt = new Date().toISOString();

    // Update streak once for each newly settled session.
    if (lastSettledSession === null || Number(prediction.session) > lastSettledSession) {
      lossStreak = prediction.evaluation === "WIN" ? 0 : lossStreak + 1;
      lastSettledSession = Number(prediction.session);
    }

    changed = true;
  }

  return changed;
}

function updateInvertDecision(signals) {
  // Keep legacy fields/API compatible, but never auto-invert on a losing streak.
  // Past losses do not make the opposite outcome more likely on independent dice.
  if (invertMode) {
    invertMode = false;
    invertReason = "Đã tắt đảo tự động: chuỗi thua không chứng minh cửa ngược có lợi thế";
  }
}

function createNextPrediction(history, signals) {
  if (!history.length) return false;

  const latest = history[history.length - 1];
  const nextSession = latest.id + 1;

  if (predictions.some(item => Number(item.session) === nextSession)) return false;

  const signal = signals.formula;
  // Abstain unless the model has enough out-of-sample observations and a
  // positive Wilson lower bound. No signal is better than invented certainty.
  if (!signal || !signal.side || signal.tested < 30 || signal.lowerBound <= 50) return false;
  if (signals.pattern.side && signals.pattern.side !== signal.side) return false;
  const prediction = signal.side;

  predictions.push({
    session: nextSession,
    prediction,
    result: "--",
    evaluation: "PENDING",
    confidence: signal.hitRate,
    confidenceSamples: signal.tested,
    confidenceLowerBound: signal.lowerBound,
    modelVotes: signal.votes,
    createdAt: new Date().toISOString(),
    invertMode,
    invertReason: invertMode ? invertReason : null,
    analysisStatus: analysisState.status,
    analysisReason: analysisState.reason,
    formulaSide: signal.side,
    patternSide: signals.pattern.side,
    patternConfidence: signals.pattern.confidence,
    patternSupport: signals.pattern.support,
    patternType: signals.pattern.type
  });

  predictions = predictions.slice(-CONFIG.HISTORY_LIMIT);
  return true;
}

/* ------------------------------ Polling -------------------------------- */

async function poll() {
  if (pollInFlight) return;
  pollInFlight = true;
  cache.fetching = true;

  try {
    const response = await axios.get(CONFIG.API_URL, {
      timeout: CONFIG.REQUEST_TIMEOUT_MS,
      responseType: "json",
      headers: {
        Accept: "application/json",
        "User-Agent": "NOVA-MD5/2.0"
      },
      maxContentLength: 5 * 1024 * 1024,
      maxBodyLength: 5 * 1024 * 1024
    });

    const sessions = normalizeSessions(response.data);
    if (!sessions.length) {
      throw new Error("API không trả về phiên hợp lệ hoặc cấu trúc JSON đã thay đổi");
    }

    const latest = sessions[sessions.length - 1];
    const latestChanged = latest.id !== lastProcessedLatestId;

    cache.sessions = sessions;
    cache.updatedAt = new Date().toISOString();
    cache.lastSuccessAt = cache.updatedAt;
    cache.error = null;

    const settledChanged = settlePredictions(sessions);
    const signals = analyzeSignals(sessions);
    updateInvertDecision(signals);

    let predictionCreated = false;
    if (latestChanged) {
      predictionCreated = createNextPrediction(sessions, signals);
      lastProcessedLatestId = latest.id;
    }

    if (settledChanged || predictionCreated || latestChanged) {
      saveState();
    }

    console.log(
      `[POLL] latest=${latest.id} rows=${sessions.length} ` +
      `status=${analysisState.status} invert=${invertMode} ` +
      `newPrediction=${predictionCreated}`
    );
  } catch (error) {
    cache.error = safeError(error);
    console.error("[POLL]", cache.error);
  } finally {
    cache.fetching = false;
    pollInFlight = false;
  }
}

function startPolling() {
  if (pollTimer) clearInterval(pollTimer);
  poll();
  pollTimer = setInterval(poll, CONFIG.POLL_MS);
}

/* ------------------------------ HTTP API ------------------------------- */

app.get("/api/status", (_req, res) => {
  const latest = cache.sessions.length
    ? cache.sessions[cache.sessions.length - 1]
    : null;

  const current = predictions.length
    ? predictions[predictions.length - 1]
    : null;
  const activePrediction = current && latest && Number(current.session) === Number(latest.id) + 1 &&
    current.evaluation === "PENDING" ? current : null;

  const history = predictions.slice(-CONFIG.MAX_RESPONSE_HISTORY).reverse();

  res.set("Cache-Control", "no-store");
  res.json({
    online: Boolean(cache.lastSuccessAt && !cache.error),
    updatedAt: cache.updatedAt,
    lastSuccessAt: cache.lastSuccessAt,
    error: cache.error,
    fetching: cache.fetching,
    latestSession: latest ? latest.id : null,
    currentPrediction: activePrediction ? {
      session: activePrediction.session,
      prediction: activePrediction.prediction,
      confidence: activePrediction.confidence,
      confidenceSamples: activePrediction.confidenceSamples || 0,
      confidenceLowerBound: activePrediction.confidenceLowerBound || 0,
      modelVotes: activePrediction.modelVotes || [],
      evaluation: activePrediction.evaluation,
      result: activePrediction.result,
      analysisStatus: activePrediction.analysisStatus || analysisState.status,
      analysisReason: activePrediction.analysisReason || analysisState.reason,
      invertReason: activePrediction.invertReason || (invertMode ? invertReason : null),
      formulaSide: activePrediction.formulaSide || analysisState.formulaSide,
      patternSide: activePrediction.patternSide || analysisState.patternSide,
      patternConfidence: activePrediction.patternConfidence ?? analysisState.patternConfidence,
      patternSupport: activePrediction.patternSupport ?? analysisState.patternSupport,
      invertMode: Boolean(activePrediction.invertMode)
    } : null,
    history: history.map(item => ({
      session: item.session,
      prediction: item.prediction,
      result: item.result,
      evaluation: item.evaluation,
      confidence: item.confidence,
      confidenceLowerBound: item.confidenceLowerBound || 0,
      invertMode: Boolean(item.invertMode),
      createdAt: item.createdAt,
      settledAt: item.settledAt || null
    })),
    invertMode,
    invertReason,
    analysis: analysisState,
    lossStreak,
    stats: {
      total: predictions.filter(item => item.evaluation !== "PENDING").length,
      wins: predictions.filter(item => item.evaluation === "WIN").length,
      losses: predictions.filter(item => item.evaluation === "LOSE").length,
      pending: predictions.filter(item => item.evaluation === "PENDING").length,
      winRate: (() => {
        const done = predictions.filter(item => item.evaluation === "WIN" || item.evaluation === "LOSE");
        return done.length ? Number((done.filter(item => item.evaluation === "WIN").length / done.length * 100).toFixed(2)) : 0;
      })()
    },
    modelNote: "Thống kê quá khứ không bảo đảm kết quả phiên sau. Hệ thống có thể không phát tín hiệu khi thiếu bằng chứng.",
    config: {
      pollMs: CONFIG.POLL_MS,
      patternMinSupport: CONFIG.PATTERN_MIN_SUPPORT,
      patternMinConfidence: CONFIG.PATTERN_MIN_CONFIDENCE,
      invertLossLimit: CONFIG.INVERT_LOSS_LIMIT,
      minWalkForwardSamples: 30,
      modelVersion: "NOVA-ENSEMBLE-3"
    }
  });
});

app.get("/health", (_req, res) => {
  res.json({
    ok: true,
    service: "NOVA MD5",
    uptime: Math.floor(process.uptime()),
    lastSuccessAt: cache.lastSuccessAt,
    fetching: cache.fetching
  });
});

app.get("/api/history", (_req, res) => {
  res.set("Cache-Control", "no-store");
  res.json({
    total: predictions.length,
    history: predictions.slice().reverse()
  });
});

app.use((error, _req, res, _next) => {
  console.error("[HTTP]", safeError(error));
  res.status(500).json({ error: "Lỗi máy chủ" });
});

/* ------------------------------ Startup -------------------------------- */

const server = app.listen(CONFIG.PORT, () => {
  console.log(`NOVA MD5 running on port ${CONFIG.PORT}`);
  console.log(`Source API: ${CONFIG.API_URL}`);
  console.log(`Polling interval: ${CONFIG.POLL_MS}ms`);
  startPolling();
});

function shutdown(signal) {
  console.log(`[SYSTEM] ${signal}: stopping`);
  if (pollTimer) clearInterval(pollTimer);
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(1), 5000).unref();
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
