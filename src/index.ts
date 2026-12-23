import type http from "http";
import type { Duplex } from "stream";
import { defineServer, defineRoom } from "colyseus";
import { WebSocketServer } from "ws";
import { OnlineChessRoom, PrivateChessRoom } from "./rooms/ChessRoom";
import { JsonMatchManager } from "./jsonMatchManager";

const jsonMatches = new JsonMatchManager();
const jsonWss = new WebSocketServer({ noServer: true });

jsonWss.on("connection", (ws, req) => {
  try {
    const url = new URL(req.url || "/ws", "http://localhost");
    const roomId = url.searchParams.get("roomId") || "";
    const token = url.searchParams.get("token") || "";
    jsonMatches.attachWebSocket(roomId, token, ws);
  } catch {
    ws.close(4000, "Invalid connection query");
  }
});

async function readJsonBody(
  req: http.IncomingMessage & { body?: unknown }
): Promise<Record<string, unknown>> {
  if (req.body && typeof req.body === "object") {
    return req.body as Record<string, unknown>;
  }
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer | string) => {
      chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
    });
    req.on("end", () => {
      try {
        const raw = Buffer.concat(chunks).toString("utf8").trim();
        resolve(raw ? (JSON.parse(raw) as Record<string, unknown>) : {});
      } catch {
        resolve({});
      }
    });
    req.on("error", () => resolve({}));
  });
}

const server = defineServer({
  rooms: {
    online_chess: defineRoom(OnlineChessRoom).filterBy([
      "timeControl",
      "entryFee",
    ]),
    private_chess: defineRoom(PrivateChessRoom),
  },
  express: (app) => {
    app.get("/health", (_req, res) => {
      res.status(200).json({
        status: "ok",
        service: "chess-saga-colyseus",
        activeJsonRooms: jsonMatches.activeRoomCount,
        uptimeSeconds: Math.floor(process.uptime()),
        timestamp: Date.now(),
      });
    });

    app.get("/", (_req, res) => {
      res.status(200).json({
        name: "Chess Saga: Story of Kings - Colyseus Server",
        status: "online",
        health: "/health",
        wsEndpoint: "/ws",
      });
    });

    // Pure-JSON matchmaking endpoints for Flutter (Android 10+ safe, zero native FFI)
    app.post("/api/match/online", async (req, res) => {
      try {
        const body = await readJsonBody(req);
        const result = jsonMatches.joinOrCreateOnline(body);
        res.status(200).json(result);
      } catch (err) {
        const message = err instanceof Error ? err.message : "Matchmaking failed";
        res.status(500).json({ error: message });
      }
    });

    app.post("/api/match/private/create", async (req, res) => {
      try {
        const body = await readJsonBody(req);
        const result = jsonMatches.createPrivate(body);
        res.status(200).json(result);
      } catch (err) {
        const message =
          err instanceof Error ? err.message : "Could not create room";
        res.status(500).json({ error: message });
      }
    });

    app.post("/api/match/private/join", async (req, res) => {
      const body = await readJsonBody(req);
      const result = jsonMatches.joinPrivate(body);
      if (!result.ok) {
        res.status(result.statusCode).json({ error: result.error });
		res.status((result as any).statusCode).json({ error: (result as any).error });
		
        return;
      }
      res.status(200).json(result.data);
    });

    app.post("/api/match/reconnect", async (req, res) => {
      const body = await readJsonBody(req);
      const result = jsonMatches.reconnect(body);
      if (!result.ok) {
        res.status(result.statusCode).json({ error: result.error });
        return;
      }
      res.status(200).json(result.data);
    });
  },
});

const port = Number(process.env.PORT || 2567);

server.listen(port).then(() => {
  // Attach plain-JSON WebSocket upgrade routing on `/ws` alongside Colyseus
  const httpServer = (
    server as unknown as { transport?: { server?: http.Server } }
  ).transport?.server;

  if (httpServer) {
    const colyseusUpgradeListeners = httpServer
      .listeners("upgrade")
      .slice() as Array<
      (req: http.IncomingMessage, socket: Duplex, head: Buffer) => void
    >;
    httpServer.removeAllListeners("upgrade");

    httpServer.on(
      "upgrade",
      (req: http.IncomingMessage, socket: Duplex, head: Buffer) => {
        const url = new URL(req.url || "/", "http://localhost");
        if (url.pathname === "/ws") {
          jsonWss.handleUpgrade(req, socket, head, (ws) => {
            jsonWss.emit("connection", ws, req);
          });
          return;
        }
        for (const listener of colyseusUpgradeListeners) {
          listener.call(httpServer, req, socket, head);
        }
      }
    );
  }

  console.log(
    `[ChessSaga] Colyseus 0.18 + JSON /ws server listening on port ${port}`
  );
});

export default server;
