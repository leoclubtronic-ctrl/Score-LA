import express from "express";
import http from "http";
import { Server } from "socket.io";
import axios from "axios";
import dotenv from "dotenv";

dotenv.config();

const API_BASE = process.env.API_FOOTBALL_BASE_URL || "https://v3.football.api-sports.io";
const API_KEY = process.env.API_FOOTBALL_KEY;
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS || 30000); // 30s
const PORT = process.env.PORT || 4000;

if (!API_KEY) {
  console.error("🔴 API_FOOTBALL_KEY não definida. Defina a variável de ambiente no Render ou em .env");
  // não exit para permitir deploy em Render sem a chave apenas para edição; mas as chamadas falharão
}

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" } });

// Histórico em memória: { teamName: [{ shotsOnGoal, dangerousAttacks, timestamp }, ...] }
const recentStats = new Map();

// Ajustes de alerta (você pode alterar)
const ALERT_WINDOW_MS = 5 * 60 * 1000; // janela de 5 minutos
const ALERT_MIN_SHOTS = Number(process.env.ALERT_MIN_SHOTS || 4);
const ALERT_MIN_DANGEROUS = Number(process.env.ALERT_MIN_DANGEROUS || 6);

// helpers API
async function getLiveMatches() {
  try {
    const res = await axios.get(`${API_BASE}/fixtures?live=all`, {
      headers: { "x-apisports-key": API_KEY },
      timeout: 10000,
    });
    return res.data?.response || [];
  } catch (err) {
    console.warn("warn: getLiveMatches failed", err?.message || err);
    return [];
  }
}

async function getMatchStats(fixtureId) {
  try {
    const res = await axios.get(`${API_BASE}/fixtures/statistics?fixture=${fixtureId}`, {
      headers: { "x-apisports-key": API_KEY },
      timeout: 10000,
    });
    return res.data?.response || [];
  } catch (err) {
    console.warn("warn: getMatchStats failed", err?.message || err);
    return [];
  }
}

// calcula índice de pressão simples (exemplo)
// aqui criamos um score baseado em shotsOnGoal + dangerousAttacks + escanteios (se quiser)
// score arbitrário escalado pra 0..100
function computePressureScore(statsSum) {
  const { shots, dangerous, corners } = statsSum;
  // peso: chutes ao gol 6, ataques perigosos 4, escanteios 2 (só como exemplo)
  const raw = shots * 6 + dangerous * 4 + corners * 2;
  // scale to 0..100 with a heuristic divisor
  const score = Math.min(100, Math.round((raw / 30) * 100));
  return score;
}

function addRecentRecord(team, record) {
  const now = Date.now();
  if (!recentStats.has(team)) recentStats.set(team, []);
  const arr = recentStats.get(team);
  arr.push({ ...record, timestamp: now });
  // remove registros antigos
  const filtered = arr.filter((r) => now - r.timestamp <= ALERT_WINDOW_MS);
  recentStats.set(team, filtered);
  return filtered;
}

function sumRecentStats(records) {
  return records.reduce(
    (acc, r) => {
      acc.shots += (r.shotsOnGoal || 0);
      acc.dangerous += (r.dangerousAttacks || 0);
      acc.corners += (r.corners || 0);
      return acc;
    },
    { shots: 0, dangerous: 0, corners: 0 }
  );
}

function checkAlertForTeam(team, totals) {
  if (totals.shots >= ALERT_MIN_SHOTS && totals.dangerous >= ALERT_MIN_DANGEROUS) {
    const score = computePressureScore({ shots: totals.shots, dangerous: totals.dangerous, corners: totals.corners });
    return {
      team,
      totals,
      score,
      message: `⚠️ ${team} está atacando forte — ${totals.shots} chutes ao gol e ${totals.dangerous} ataques perigosos nos últimos ${ALERT_WINDOW_MS / 60000} min.`,
      timestamp: Date.now(),
    };
  }
  return null;
}

// poller principal
let pollerHandle = null;
async function pollAndEmit() {
  const liveMatches = await getLiveMatches();

  const payload = [];

  await Promise.all(
    liveMatches.map(async (m) => {
      const fixtureId = m.fixture.id;
      const stats = await getMatchStats(fixtureId);

      // stats é um array; cada item corresponde a um time com array statistics
      // vamos extrair alguns tipos comuns: Shots on Goal, Dangerous Attacks, Corners
      const teamStats = stats.map((s) => {
        const statObj = {};
        (s.statistics || []).forEach((item) => {
          const key = (item.type || "").toLowerCase();
          // Normalize a few tipos comuns
          if (key.includes("shots on goal")) statObj.shotsOnGoal = Number(item.value || 0);
          if (key.includes("dangerous attacks") || key.includes("dangerous_attacks")) statObj.dangerousAttacks = Number(item.value || 0);
          if (key.includes("corner") || key.includes("corners")) statObj.corners = Number(item.value || 0);
          // outros tipos podem ser adicionados
        });
        return {
          team: s.team?.name || "unknown",
          ...statObj,
        };
      });

      // Atualiza histórico e verifica alertas por time
      for (const t of teamStats) {
        const recs = addRecentRecord(t.team, { shotsOnGoal: t.shotsOnGoal || 0, dangerousAttacks: t.dangerousAttacks || 0, corners: t.corners || 0 });
        const totals = sumRecentStats(recs);
        const alert = checkAlertForTeam(t.team, totals);
        if (alert) {
          // emite alerta via Socket.IO
          io.emit("alert", alert);
          console.log("ALERT EMIT:", alert.message, "score:", alert.score);
          // limpa histórico deste time para evitar spam imediato
          recentStats.set(t.team, []);
        }
      }

      payload.push({
        fixture: {
          id: fixtureId,
          teams: `${m.teams.home.name} vs ${m.teams.away.name}`,
          league: m.league?.name,
          time: m.fixture?.status?.elapsed,
          status: m.fixture?.status?.short,
        },
        stats: teamStats,
      });
    })
  );

  // envia snapshot geral pra todos clientes conectados
  if (payload.length) {
    io.emit("live_stats", { timestamp: Date.now(), matches: payload });
  }
}

io.on("connection", (socket) => {
  console.log("Client connected:", socket.id);

  // envia snapshot inicial simples
  socket.emit("info", { msg: "connected", now: Date.now() });

  socket.on("subscribe", (data) => {
    // opcional: cliente pode pedir para monitorar times específicos futuramente
    if (data?.team) socket.join(`team:${data.team}`);
  });

  socket.on("disconnect", () => {
    console.log("Client disconnected:", socket.id);
  });
});

// start poller
function startPoller() {
  if (pollerHandle) return;
  pollerHandle = setInterval(() => {
    pollAndEmit().catch((err) => console.error("poll error", err?.message || err));
  }, POLL_INTERVAL_MS);
  // run immediately once
  pollAndEmit().catch((err) => console.error("poll error", err?.message || err));
}

app.get("/", (req, res) => res.send("⚽ futebol-realtime server is running"));

server.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
  startPoller();
});
