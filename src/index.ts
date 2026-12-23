import { defineServer, defineRoom } from "colyseus";
import { OnlineChessRoom, PrivateChessRoom } from "./rooms/ChessRoom";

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
        uptimeSeconds: Math.floor(process.uptime()),
        timestamp: Date.now(),
      });
    });

    app.get("/", (_req, res) => {
      res.status(200).json({
        name: "Chess Saga: Story of Kings - Colyseus Server",
        status: "online",
        health: "/health",
      });
    });
  },
});

const port = Number(process.env.PORT || 2567);

server.listen(port).then(() => {
  console.log(`[ChessSaga] Colyseus 0.18 server listening on port ${port}`);
});

export default server;
