const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;

const clients = new Map();

const server = http.createServer((req, res) => {
  if (req.url === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      ok: true,
      service: "SWD-L WebRTC signaling server",
      clients: clients.size,
      time: new Date().toISOString()
    }));
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not found");
});

const wss = new WebSocket.Server({ server });

function send(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function sendToClient(clientId, payload) {
  const target = clients.get(clientId);
  if (!target) return false;

  send(target.ws, payload);
  return true;
}

function broadcastToChannel(channelName, payload, exceptClientId = null) {
  for (const [clientId, client] of clients.entries()) {
    if (client.channelName === channelName && clientId !== exceptClientId) {
      send(client.ws, payload);
    }
  }
}

wss.on("connection", (ws) => {
  let currentClientId = "";

  ws.on("message", (raw) => {
    let data;

    try {
      data = JSON.parse(raw.toString());
    } catch {
      send(ws, { type: "error", message: "Invalid JSON" });
      return;
    }

    if (data.type === "join") {
      currentClientId = data.clientId || `client-${Date.now()}-${Math.random()}`;

      clients.set(currentClientId, {
        ws,
        clientId: currentClientId,
        role: data.role || "receiver",
        channelName: data.channelName || "Kanał A",
        joinedAt: Date.now(),
      });

      send(ws, {
        type: "joined",
        clientId: currentClientId,
        channelName: data.channelName || "Kanał A",
      });

      broadcastToChannel(
        data.channelName || "Kanał A",
        {
          type: "peer-joined",
          clientId: currentClientId,
          role: data.role || "receiver",
        },
        currentClientId
      );

      return;
    }

    if (!currentClientId) {
      send(ws, { type: "error", message: "Join first" });
      return;
    }

    const currentClient = clients.get(currentClientId);

    if (!currentClient) {
      send(ws, { type: "error", message: "Client not registered" });
      return;
    }

    const payload = {
      ...data,
      fromClientId: currentClientId,
      fromRole: currentClient.role,
      channelName: currentClient.channelName,
    };

    if (data.toClientId) {
      const delivered = sendToClient(data.toClientId, payload);

      if (!delivered) {
        send(ws, {
          type: "error",
          message: `Target client not found: ${data.toClientId}`,
        });
      }

      return;
    }

    if (
      data.type === "offer" ||
      data.type === "answer" ||
      data.type === "ice-candidate" ||
      data.type === "receiver-ready" ||
      data.type === "live-start" ||
      data.type === "live-stop"
    ) {
      broadcastToChannel(currentClient.channelName, payload, currentClientId);
    }
  });

  ws.on("close", () => {
    if (!currentClientId) return;

    const currentClient = clients.get(currentClientId);

    if (currentClient) {
      broadcastToChannel(
        currentClient.channelName,
        {
          type: "peer-left",
          clientId: currentClientId,
        },
        currentClientId
      );
    }

    clients.delete(currentClientId);
  });

  ws.on("error", () => {
    if (currentClientId) {
      clients.delete(currentClientId);
    }
  });
});

server.listen(PORT, () => {
  console.log(`SWD-L signaling server running on port ${PORT}`);
});
