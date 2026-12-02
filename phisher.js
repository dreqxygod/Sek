
const http = require("http");
const WebSocket = require("ws");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const PORT = process.env.PORT || 10000;
const ADMIN_TOKEN = process.env.ADMIN_TOKEN;

// No Render, configure um Persistent Disk montado em /var/data.
const DATA_FILE =
  process.env.DATA_FILE || path.join(__dirname, "data", "applications.json");

const MAX_APPLICATIONS = 5000;
const MAX_MESSAGE_SIZE = 16 * 1024;
const RATE_LIMIT = 5;
const RATE_WINDOW = 60 * 1000;

const ALLOWED_PLATFORMS = [
  "Instagram",
  "TikTok",
  "Facebook",
  "Roblox"
];

if (!ADMIN_TOKEN || ADMIN_TOKEN.length < 32) {
  console.error("Configure ADMIN_TOKEN com pelo menos 32 caracteres.");
  process.exit(1);
}

let applications = [];
const admins = new Set();
const rateLimits = new Map();

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function safeString(value, maxLength = 300) {
  if (typeof value !== "string") return "";
  return value.trim().slice(0, maxLength);
}

function validEmail(email) {
  if (!email) return true;
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email);
}

function validProfile(profile) {
  if (!profile) return true;

  try {
    const url = new URL(profile);
    return url.protocol === "https:" || url.protocol === "http:";
  } catch {
    return false;
  }
}

function getClientIP(ws) {
  return ws._socket?.remoteAddress || "unknown";
}

function checkRateLimit(ip) {
  const now = Date.now();
  let entry = rateLimits.get(ip);

  if (!entry || now - entry.start > RATE_WINDOW) {
    entry = { start: now, count: 0 };
  }

  entry.count++;
  rateLimits.set(ip, entry);

  return entry.count <= RATE_LIMIT;
}

function safeTokenCompare(received) {
  if (typeof received !== "string") return false;

  const a = Buffer.from(received);
  const b = Buffer.from(ADMIN_TOKEN);

  if (a.length !== b.length) return false;

  return crypto.timingSafeEqual(a, b);
}

async function loadApplications() {
  try {
    await fs.promises.mkdir(path.dirname(DATA_FILE), {
      recursive: true
    });

    const content = await fs.promises.readFile(DATA_FILE, "utf8");
    const parsed = JSON.parse(content);

    applications = Array.isArray(parsed) ? parsed : [];

    console.log(`Carregadas ${applications.length} candidaturas.`);
  } catch (error) {
    if (error.code !== "ENOENT") {
      console.error("Erro ao carregar candidaturas:", error);
    }

    applications = [];
  }
}

let saveQueue = Promise.resolve();

function saveApplications() {
  const snapshot = JSON.stringify(applications, null, 2);
  const tempFile = DATA_FILE + ".tmp";

  saveQueue = saveQueue.then(async () => {
    await fs.promises.mkdir(path.dirname(DATA_FILE), {
      recursive: true
    });

    await fs.promises.writeFile(tempFile, snapshot, "utf8");
    await fs.promises.rename(tempFile, DATA_FILE);
  }).catch(error => {
    console.error("Erro ao salvar candidaturas:", error);
  });

  return saveQueue;
}

function createApplication(platform, rawData) {
  if (!ALLOWED_PLATFORMS.includes(platform)) {
    return null;
  }

  if (!rawData || typeof rawData !== "object" || Array.isArray(rawData)) {
    return null;
  }

  const username = safeString(rawData.username, 40);
  const email = safeString(rawData.email, 120);
  const profile = safeString(rawData.profile, 500);
  const audience = safeString(rawData.audience, 40);

  if (username.length < 2) return null;
  if (!validEmail(email)) return null;
  if (!validProfile(profile)) return null;

  return {
    id: crypto.randomUUID(),
    platform,
    data: {
      username,
      email,
      profile,
      audience
    },
    createdAt: new Date().toISOString()
  };
}

function broadcastToAdmins(message) {
  const serialized = JSON.stringify(message);

  for (const admin of admins) {
    if (admin.readyState === WebSocket.OPEN) {
      admin.send(serialized);
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === "/" || req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({
      status: "online",
      service: "T7 WebSocket",
      applications: applications.length
    }));
  }

  res.writeHead(404);
  res.end("Not found");
});

const wss = new WebSocket.Server({
  noServer: true,
  maxPayload: MAX_MESSAGE_SIZE
});

server.on("upgrade", (request, socket, head) => {
  const pathname = new URL(
    request.url,
    `http://${request.headers.host || "localhost"}`
  ).pathname;

  if (pathname !== "/ws") {
    socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
    socket.destroy();
    return;
  }

  wss.handleUpgrade(request, socket, head, ws => {
    wss.emit("connection", ws, request);
  });
});

wss.on("connection", ws => {
  ws.isAdmin = false;

  send(ws, {
    type: "connected",
    service: "T7"
  });

  ws.on("message", async rawMessage => {
    let message;

    try {
      message = JSON.parse(rawMessage.toString());
    } catch {
      send(ws, {
        type: "error",
        message: "Invalid JSON."
      });
      return;
    }

    if (!message || typeof message !== "object") return;

    // Autenticação do painel administrativo.
    if (message.type === "admin_auth") {
      if (!safeTokenCompare(message.token)) {
        send(ws, {
          type: "admin_auth_failed",
          message: "Invalid administrator token."
        });

        ws.close(1008, "Unauthorized");
        return;
      }

      ws.isAdmin = true;
      admins.add(ws);

      send(ws, {
        type: "admin_authenticated",
        applications
      });

      console.log("Painel administrativo conectado.");
      return;
    }

    // Recebimento de candidatura.
    if (message.type === "application") {
      const ip = getClientIP(ws);

      if (!checkRateLimit(ip)) {
        send(ws, {
          type: "error",
          message: "Too many submissions. Try again later."
        });
        return;
      }

      const application = createApplication(
        message.platform,
        message.data
      );

      if (!application) {
        send(ws, {
          type: "error",
          message: "Invalid application data."
        });
        return;
      }

      applications.unshift(application);

      if (applications.length > MAX_APPLICATIONS) {
        applications = applications.slice(0, MAX_APPLICATIONS);
      }

      await saveApplications();

      // Confirma o recebimento para a página que enviou.
      send(ws, {
        type: "application_received",
        id: application.id
      });

      // Envia a candidatura para todos os painéis autenticados.
      broadcastToAdmins({
        type: "new_application",
        application
      });

      console.log(
        `Nova candidatura: ${application.platform} - ${application.data.username}`
      );

      return;
    }

    send(ws, {
      type: "error",
      message: "Unknown message type."
    });
  });

  ws.on("close", () => {
    admins.delete(ws);
  });

  ws.on("error", error => {
    console.error("WebSocket error:", error.message);
    admins.delete(ws);
  });
});

async function start() {
  await loadApplications();

  server.listen(PORT, "0.0.0.0", () => {
    console.log(`T7 WebSocket online na porta ${PORT}`);
    console.log("Endpoint: /ws");
    console.log(`Arquivo de dados: ${DATA_FILE}`);
  });
}

start().catch(error => {
  console.error("Falha ao iniciar servidor:", error);
  process.exit(1);
});
