require("dotenv").config();

const { createClient } = require("@supabase/supabase-js");

// ==================================================
// CONFIGURATION
// ==================================================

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

// Myanmar Time (UTC+06:30)
const SESSION_WINDOWS = [
  {
    name: "MORNING",
    label: "11:30 AM - 12:03 PM",
    start: 11 * 60 + 30,
    end: 12 * 60 + 3,
  },
  {
    name: "AFTERNOON",
    label: "03:30 PM - 04:33 PM",
    start: 15 * 60 + 30,
    end: 16 * 60 + 33,
  },
];

const RECONNECT_DELAY_MS = 5000;
const SESSION_MONITOR_INTERVAL_MS = 5000;
const FETCH_TIMEOUT_MS = 15000;

// ==================================================
// VALIDATE ENVIRONMENT
// ==================================================

if (
  !SUPABASE_URL ||
  !SUPABASE_SERVICE_ROLE_KEY ||
  !SETLIVE_API_KEY
) {
  console.error(
    "Missing environment variables:",
    "SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY, SETLIVE_API_KEY"
  );

  process.exit(1);
}

// ==================================================
// SUPABASE CLIENT
// ==================================================

const supabase = createClient(
  SUPABASE_URL,
  SUPABASE_SERVICE_ROLE_KEY,
  {
    auth: {
      autoRefreshToken: false,
      persistSession: false,
    },
  }
);

// ==================================================
// TIME HELPERS
// ==================================================

function getMyanmarTime() {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: TIMEZONE,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    weekday: "short",
    hourCycle: "h23",
  }).formatToParts(new Date());

  const get = (type) =>
    parts.find((part) => part.type === type)?.value;

  return {
    date: `${get("year")}-${get("month")}-${get("day")}`,
    hour: Number(get("hour")),
    minute: Number(get("minute")),
    second: Number(get("second")),
    weekday: get("weekday"),
  };
}

function formatMyanmarTime() {
  const time = getMyanmarTime();

  return `${time.date} ${String(time.hour).padStart(2, "0")}:${String(
    time.minute
  ).padStart(2, "0")}:${String(time.second).padStart(2, "0")}`;
}

function isBusinessDay(time = getMyanmarTime()) {
  return !["Sat", "Sun"].includes(time.weekday);
}

function findSession(time = getMyanmarTime()) {
  if (!isBusinessDay(time)) {
    return null;
  }

  const minutes = time.hour * 60 + time.minute;

  return (
    SESSION_WINDOWS.find(
      (session) =>
        minutes >= session.start && minutes < session.end
    ) || null
  );
}

function isSessionOpen() {
  return findSession() !== null;
}

// ==================================================
// DATABASE STATUS
// ==================================================

async function updateStatus(status) {
  try {
    const { error } = await supabase
      .from(TABLE_NAME)
      .update({
        connection_status: status,
        updated_at: new Date().toISOString(),
      })
      .eq("id", ROW_ID);

    if (error) {
      console.error(
        `[${formatMyanmarTime()}] Status Error:`,
        error.message
      );
    }
  } catch (error) {
    console.error("Status Error:", error.message);
  }
}

// ==================================================
// SAVE LIVE DATA
// ==================================================

async function saveLiveData(payload) {
  const liveValue = payload?.data?.live;

  if (liveValue === undefined || liveValue === null) {
    console.warn(
      `[${formatMyanmarTime()}] Update has no data.live; skipped.`
    );
    return;
  }

  try {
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
        {
          onConflict: "id",
        }
      );

    if (error) {
      throw error;
    }

    console.log(
      `[${formatMyanmarTime()}] 2D Live Updated: ${liveValue}`
    );
  } catch (error) {
    console.error(
      `[${formatMyanmarTime()}] Save Error:`,
      error.message
    );
  }
}

// ==================================================
// SSE EVENT PARSER
// ==================================================

async function processSSEEvent(eventText) {
  let eventName = "message";
  const dataLines = [];

  for (const line of eventText.split(/\r?\n/)) {
    if (line.startsWith(":")) {
      continue;
    }

    if (line.startsWith("event:")) {
      eventName = line.slice(6).trim();
      continue;
    }

    if (line.startsWith("data:")) {
      dataLines.push(line.slice(5).replace(/^ /, ""));
    }
  }

  if (dataLines.length === 0) {
    return;
  }

  const dataText = dataLines.join("\n");

  // Heartbeats must never overwrite the last 2D result.
  if (eventName === "ping") {
    console.log(`[${formatMyanmarTime()}] SSE ping`);
    return;
  }

  let payload;

  try {
    payload = JSON.parse(dataText);
  } catch (error) {
    console.error(
      `[${formatMyanmarTime()}] JSON Parse Error:`,
      error.message
    );
    return;
  }

  // Accept only the expected result-update events.
  if (eventName !== "update" && eventName !== "message") {
    console.log(
      `[${formatMyanmarTime()}] Ignored SSE event: ${eventName}`
    );
    return;
  }

  await saveLiveData(payload);
}

// ==================================================
// READ SSE STREAM
// ==================================================

async function readSSEStream(response, signal) {
  if (!response.body) {
    throw new Error("Empty SSE response body");
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();

  let buffer = "";

  try {
    while (!signal.aborted && isSessionOpen()) {
      const { done, value } = await reader.read();

      if (done) {
        break;
      }

      buffer += decoder.decode(value, {
        stream: true,
      });

      // Normalize CRLF and CR to LF.
      buffer = buffer.replace(/\r\n/g, "\n").replace(/\r/g, "\n");

      let separatorIndex;

      while ((separatorIndex = buffer.indexOf("\n\n")) !== -1) {
        const eventText = buffer.slice(0, separatorIndex);

        buffer = buffer.slice(separatorIndex + 2);

        await processSSEEvent(eventText);
      }
    }

    buffer += decoder.decode();

    if (buffer.trim()) {
      await processSSEEvent(buffer);
    }
  } finally {
    try {
      await reader.cancel();
    } catch {
      // Stream may already be closed.
    }

    try {
      reader.releaseLock();
    } catch {
      // Lock may already be released.
    }
  }
}

// ==================================================
// CONNECT TO SETLIVE SSE
// ==================================================

let activeController = null;

async function connectSSE() {
  const controller = new AbortController();

  activeController = controller;

  const timeout = setTimeout(() => {
    controller.abort(
      new Error("SetLive connection timed out")
    );
  }, FETCH_TIMEOUT_MS);

  const scheduleMonitor = setInterval(() => {
    if (!running || !isSessionOpen()) {
      console.log(
        `[${formatMyanmarTime()}] Session ended. Closing SSE...`
      );

      controller.abort();
    }
  }, SESSION_MONITOR_INTERVAL_MS);

  try {
    console.log(
      `[${formatMyanmarTime()}] Connecting to SetLive API...`
    );

    const response = await fetch(API_URL, {
      method: "GET",
      headers: {
        "X-API-Key": SETLIVE_API_KEY,
        Accept: "text/event-stream",
        "Cache-Control": "no-cache",
      },
      signal: controller.signal,
    });

    if (!response.ok) {
      throw new Error(`SetLive HTTP ${response.status}`);
    }

    const contentType = response.headers.get("content-type") || "";

    if (!contentType.includes("text/event-stream")) {
      throw new Error(
        `Unexpected content type: ${contentType || "unknown"}`
      );
    }

    console.log(
      `[${formatMyanmarTime()}] SetLive SSE Connected`
    );

    await updateStatus("connected");

    await readSSEStream(response, controller.signal);
  } finally {
    clearTimeout(timeout);
    clearInterval(scheduleMonitor);

    if (activeController === controller) {
      activeController = null;
    }
  }
}

// ==================================================
// MAIN WORKER
// ==================================================

let running = true;

const sleep = (ms) =>
  new Promise((resolve) => setTimeout(resolve, ms));

async function startWorker() {
  console.log("==========================================");
  console.log("       SETLIVE SCHEDULED WORKER");
  console.log("==========================================");
  console.log("Timezone       : Asia/Yangon (UTC+06:30)");
  console.log("Trading days   : Monday-Friday");
  console.log("Morning        : 11:30 AM - 12:03 PM");
  console.log("Afternoon      : 03:30 PM - 04:33 PM");
  console.log("Reconnect      : 5 seconds");
  console.log("==========================================");

  while (running) {
    const time = getMyanmarTime();
    const session = findSession(time);

    if (!session) {
      const reason = isBusinessDay(time)
        ? "Outside scheduled session"
        : "Weekend";

      console.log(
        `[${formatMyanmarTime()}] ${reason}. Worker exiting.`
      );

      await updateStatus("disconnected");
      return;
    }

    console.log(
      `[${formatMyanmarTime()}] ${session.name} SESSION ACTIVE (${session.label})`
    );

    while (
      running &&
      findSession()?.name === session.name
    ) {
      try {
        await connectSSE();
      } catch (error) {
        if (!running) {
          break;
        }

        if (error.name === "AbortError") {
          // Normal when the session ends or the worker shuts down.
          if (!isSessionOpen()) {
            break;
          }

          console.warn(
            `[${formatMyanmarTime()}] SSE request aborted.`
          );
        } else {
          console.error(
            `[${formatMyanmarTime()}] SSE Error:`,
            error.message
          );
        }

        await updateStatus("disconnected");
      }

      if (
        running &&
        findSession()?.name === session.name
      ) {
        console.log(
          `[${formatMyanmarTime()}] Reconnecting in 5 seconds...`
        );

        await sleep(RECONNECT_DELAY_MS);
      }
    }

    await updateStatus("disconnected");

    console.log(
      `[${formatMyanmarTime()}] ${session.name} session ended.`
    );

    return;
  }
}

// ==================================================
// GRACEFUL SHUTDOWN
// ==================================================

function shutdown(signal) {
  if (!running) {
    return;
  }

  console.log(
    `[${formatMyanmarTime()}] Received ${signal}. Shutting down...`
  );

  running = false;

  if (activeController) {
    activeController.abort();
  }
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

// ==================================================
// START
// ==================================================

startWorker().catch(async (error) => {
  console.error("Fatal Worker Error:", error);

  await updateStatus("disconnected");

  process.exitCode = 1;
});
