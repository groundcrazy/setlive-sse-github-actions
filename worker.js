require("dotenv").config();
const { createClient } = require("@supabase/supabase-js");

const {
  SUPABASE_URL,
  SUPABASE_SERVICE_ROLE_KEY,
  SETLIVE_API_KEY,
} = process.env;

const API_URL =
  "https://setlive.myanmarnode.com/api/v1/twod-result-stream";
const TABLE_NAME = "twod_live_stream";
const ROW_ID = 1;
const TIMEZONE = "Asia/Yangon";
const RECONNECT_DELAY_MS = 5000;
const SESSION_MONITOR_INTERVAL_MS = 1000;

// Each GitHub Actions run handles the session that is active at launch.
// Times are Myanmar time (Asia/Yangon), Monday-Friday.
const SESSIONS = [
  { name: "SESSION_1", start: "09:25", stop: "09:31" },
  { name: "SESSION_2", start: "11:00", stop: "12:02" },
  { name: "SESSION_3", start: "13:55", stop: "14:01" },
  { name: "SESSION_4", start: "15:45", stop: "16:31" },
];

if (!SUPABASE_URL || !SUPABASE_SERVICE_ROLE_KEY || !SETLIVE_API_KEY) {
  console.error(
    "Missing SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY, or SETLIVE_API_KEY."
  );
  process.exit(1);
}

const supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY, {
  auth: { autoRefreshToken: false, persistSession: false },
});

function getMyanmarTime() {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: TIMEZONE,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    weekday: "short",
    hourCycle: "h23",
  }).formatToParts(new Date());

  const get = (type) => parts.find((p) => p.type === type)?.value;
  return {
    date: `${get("year")}-${get("month")}-${get("day")}`,
    hour: Number(get("hour")),
    minute: Number(get("minute")),
    weekday: get("weekday"),
    text: `${get("hour")}:${get("minute")}`,
  };
}

function minutesOf(hhmm) {
  const [h, m] = hhmm.split(":").map(Number);
  return h * 60 + m;
}

function normalizeLineEndings(text, final = false) {
  return text.replace(/\r\n/g, "\n").replace(final ? /\r/g : /\r(?!$)/g, "\n");
}

function getActiveSession(time = getMyanmarTime()) {
  if (["Sat", "Sun"].includes(time.weekday)) return null;
  const now = time.hour * 60 + time.minute;
  return SESSIONS.find(
    (s) => now >= minutesOf(s.start) && now < minutesOf(s.stop)
  ) || null;
}

async function updateStatus(status) {
  const { error } = await supabase
    .from(TABLE_NAME)
    .update({
      connection_status: status,
      updated_at: new Date().toISOString(),
    })
    .eq("id", ROW_ID);

  if (error) console.error("Status update error:", error.message);
}

async function saveLiveData(payload) {
  const liveValue = payload?.data?.live;
  if (liveValue === undefined || liveValue === null) {
    console.warn("SSE event has no data.live; skipped.");
    return;
  }

  const { error } = await supabase
    .from(TABLE_NAME)
    .upsert(
      {
        id: ROW_ID,
        live: String(liveValue),
        raw_json: payload,
        connection_status: "connected",
        updated_at: new Date().toISOString(),
      },
      { onConflict: "id" }
    );

  if (error) console.error("Supabase save error:", error.message);
  else console.log("2D Live updated:", liveValue);
}

async function processSSEEvent(eventText) {
  let eventName = "message";
  const dataLines = [];

  for (const line of eventText.split("\n")) {
    if (line.startsWith(":")) continue;
    if (line.startsWith("event:")) {
      eventName = line.slice(6).trim();
      continue;
    }
    if (line.startsWith("data:")) dataLines.push(line.slice(5).trimStart());
  }

  if (eventName === "ping" || dataLines.length === 0) return;
  if (eventName !== "update" && eventName !== "message") return;

  try {
    await saveLiveData(JSON.parse(dataLines.join("\n")));
  } catch (error) {
    console.error("SSE JSON parse error:", error.message);
  }
}

async function readSSEStream(response, signal, session) {
  if (!response.body) throw new Error("Empty SSE response");

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";

  try {
    while (!signal.aborted && getActiveSession()?.name === session.name) {
      const { done, value } = await reader.read();
      if (done) break;

      buffer += decoder.decode(value, { stream: true });
      buffer = normalizeLineEndings(buffer);

      let separatorIndex;
      while ((separatorIndex = buffer.indexOf("\n\n")) !== -1) {
        const eventText = buffer.slice(0, separatorIndex);
        buffer = buffer.slice(separatorIndex + 2);
        await processSSEEvent(eventText);
      }
    }

    buffer += decoder.decode();
    buffer = normalizeLineEndings(buffer, true);
    if (buffer.trim()) await processSSEEvent(buffer);
  } finally {
    try { await reader.cancel(); } catch {}
    try { reader.releaseLock(); } catch {}
  }
}

let activeController = null;
let running = true;

async function connectSSE(session) {
  const controller = new AbortController();
  activeController = controller;

  const monitor = setInterval(() => {
    if (!running || getActiveSession()?.name !== session.name) {
      controller.abort();
    }
  }, SESSION_MONITOR_INTERVAL_MS);

  try {
    console.log(`Connecting to SetLive SSE for ${session.name}...`);
    const response = await fetch(API_URL, {
      method: "GET",
      headers: {
        "X-API-Key": SETLIVE_API_KEY,
        Accept: "text/event-stream",
        "Cache-Control": "no-cache",
      },
      signal: controller.signal,
    });

    if (!response.ok) throw new Error(`SetLive HTTP ${response.status}`);
    console.log("SetLive SSE connected.");
    await updateStatus("connected");
    await readSSEStream(response, controller.signal, session);
    if (!controller.signal.aborted) await updateStatus("disconnected");
  } finally {
    clearInterval(monitor);
    if (activeController === controller) activeController = null;
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function main() {
  const now = getMyanmarTime();
  console.log(`Myanmar time: ${now.date} ${now.text} (${now.weekday})`);

  if (["Sat", "Sun"].includes(now.weekday)) {
    console.log("Weekend: no SSE connection.");
    return;
  }

  // Each scheduled workflow is intended for a session start. Exit if GitHub
  // starts the job after that session has already ended; do not drift into a
  // later session and create overlapping workers.
  const session = getActiveSession();
  if (!session) {
    console.log("No session is active right now; exiting.");
    return;
  }

  console.log(`${session.name} active: ${session.start}-${session.stop} Myanmar time.`);

  while (running && getActiveSession()?.name === session.name) {
    try {
      await connectSSE(session);
    } catch (error) {
      if (!running || error.name === "AbortError") break;
      console.error("SSE connection error:", error.message);
      await updateStatus("disconnected");
    }

    if (running && getActiveSession()?.name === session.name) {
      console.log(`Reconnecting in ${RECONNECT_DELAY_MS / 1000}s...`);
      await sleep(RECONNECT_DELAY_MS);
    }
  }

  await updateStatus("disconnected");
  console.log(`${session.name} ended. Worker exiting.`);
}

function shutdown(signal) {
  console.log(`Received ${signal}; shutting down.`);
  running = false;
  if (activeController) activeController.abort();
}
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

main().catch(async (error) => {
  console.error("Fatal worker error:", error);
  try { await updateStatus("disconnected"); } catch {}
  process.exitCode = 1;
});
