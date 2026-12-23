import crypto from "crypto";
import { Chess } from "chess.js";
import type { WebSocket } from "ws";

export type SideCode = "w" | "b";
export type ColorPref = "white" | "black" | "random";

interface CapturedPieceInfo {
  role: string;
  color: SideCode;
}

interface JsonSeat {
  seatToken: string;
  reconnectToken: string;
  playerId: string;
  username: string;
  avatarId: string;
  countryCode: string;
  colorPref: ColorPref;
  side: SideCode | null;
  connected: boolean;
  voluntaryLeave: boolean;
  ws: WebSocket | null;
  disconnectTimer: ReturnType<typeof setTimeout> | null;
}

interface JoinPlayerInput {
  playerId: string;
  username: string;
  avatarId: string;
  countryCode: string;
  colorPref: ColorPref;
}

const VALID_TIME_CONTROLS = [3, 5, 10, 30];
const VALID_ENTRY_FEES = [10, 50, 100, 250, 500];
const PRIVATE_CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const RECONNECT_GRACE_SECONDS = 45;

function randomToken(): string {
  return crypto.randomBytes(16).toString("hex");
}

function normalizeColorPref(raw: unknown): ColorPref {
  if (raw === "white" || raw === "w") return "white";
  if (raw === "black" || raw === "b") return "black";
  return "random";
}

function sanitizePlayerInput(body: Record<string, unknown>): JoinPlayerInput {
  return {
    playerId: String(body.playerId || `guest_${randomToken().slice(0, 8)}`),
    username: String(body.username || "Player").trim().slice(0, 20) || "Player",
    avatarId: String(body.avatarId || "lena"),
    countryCode: String(body.countryCode || "US").toUpperCase().slice(0, 4),
    colorPref: normalizeColorPref(body.colorPref),
  };
}

function assignPlayerSides(
  first: JsonSeat,
  second: JsonSeat
): { white: JsonSeat; black: JsonSeat } {
  const a = first.colorPref;
  const b = second.colorPref;

  if (a === "white" && b !== "white") return { white: first, black: second };
  if (a === "black" && b !== "black") return { white: second, black: first };
  if (b === "white" && a !== "white") return { white: second, black: first };
  if (b === "black" && a !== "black") return { white: first, black: second };

  return Math.random() < 0.5
    ? { white: first, black: second }
    : { white: second, black: first };
}

class JsonChessRoom {
  readonly roomId: string;
  readonly isPrivate: boolean;
  readonly timeControlMinutes: number;
  readonly entryFee: number;
  readonly winPrize: number;
  readonly createdAt: number = Date.now();

  status: "waiting" | "playing" | "finished" = "waiting";
  private chess = new Chess();
  private seats: JsonSeat[] = [];
  private whiteSeat: JsonSeat | null = null;
  private blackSeat: JsonSeat | null = null;

  private whiteMs: number;
  private blackMs: number;
  private lastTickAt = 0;
  private clockInterval: ReturnType<typeof setInterval> | null = null;
  private cleanupTimer: ReturnType<typeof setTimeout> | null = null;

  private moveCount = 0;
  private lastMoveFrom: string | null = null;
  private lastMoveTo: string | null = null;
  private lastMovePromotion: string | null = null;
  private capturedWhite: CapturedPieceInfo[] = [];
  private capturedBlack: CapturedPieceInfo[] = [];

  private drawOfferByToken: string | null = null;
  private winnerId: string | null = null;
  private winnerSide: SideCode | null = null;
  private endReason: string | null = null;

  private readonly onDisposeCallback: (roomId: string) => void;

  constructor(params: {
    roomId: string;
    isPrivate: boolean;
    timeControlMinutes: number;
    entryFee: number;
    onDispose: (roomId: string) => void;
  }) {
    this.roomId = params.roomId;
    this.isPrivate = params.isPrivate;
    this.timeControlMinutes = params.timeControlMinutes;
    this.entryFee = params.entryFee;
    this.winPrize = params.entryFee * 2;
    this.whiteMs = this.timeControlMinutes * 60 * 1000;
    this.blackMs = this.timeControlMinutes * 60 * 1000;
    this.onDisposeCallback = params.onDispose;

    // Auto-dispose stale waiting room after 2.5 minutes if nobody joins
    this.cleanupTimer = setTimeout(() => {
      if (this.status === "waiting") {
        this.dispose();
      }
    }, 150_000);
  }

  get seatCount(): number {
    return this.seats.length;
  }

  hasPlayerId(playerId: string): boolean {
    return this.seats.some((s) => s.playerId === playerId);
  }

  findSeatByToken(token: string): JsonSeat | undefined {
    return this.seats.find(
      (s) => s.seatToken === token || s.reconnectToken === token
    );
  }

  addSeat(input: JoinPlayerInput): JsonSeat {
    if (this.seats.length >= 2 || this.status !== "waiting") {
      throw new Error("Room full");
    }

    const seat: JsonSeat = {
      seatToken: randomToken(),
      reconnectToken: `${this.roomId}:${randomToken()}`,
      playerId: input.playerId,
      username: input.username,
      avatarId: input.avatarId,
      countryCode: input.countryCode,
      colorPref: input.colorPref,
      side: null,
      connected: false,
      voluntaryLeave: false,
      ws: null,
      disconnectTimer: null,
    };

    this.seats.push(seat);

    if (this.seats.length === 2) {
      this.startMatch();
    }

    return seat;
  }

  attachSocket(token: string, ws: WebSocket): boolean {
    const seat = this.findSeatByToken(token);
    if (!seat) return false;

    const wasDisconnected =
      this.status === "playing" && !seat.connected && seat.disconnectTimer !== null;

    if (seat.disconnectTimer) {
      clearTimeout(seat.disconnectTimer);
      seat.disconnectTimer = null;
    }

    // Close any stale socket for this same seat cleanly
    if (seat.ws && seat.ws !== ws && seat.ws.readyState <= 1) {
      try {
        seat.ws.close(1000, "Replaced by newer connection");
      } catch {
        // ignore
      }
    }

    seat.ws = ws;
    seat.connected = true;
    seat.voluntaryLeave = false;

    ws.on("message", (rawData) => {
      try {
        const text = typeof rawData === "string" ? rawData : rawData.toString("utf8");
        const parsed = JSON.parse(text) as {
          type?: string;
          payload?: Record<string, unknown>;
        };
        this.handleClientMessage(seat, parsed.type || "", parsed.payload || {});
      } catch {
        this.sendToSeat(seat, "error", { message: "Invalid message format." });
      }
    });

    ws.on("close", () => {
      if (seat.ws === ws) {
        seat.ws = null;
        this.handleSocketClose(seat);
      }
    });

    ws.on("error", () => {
      // Handled on close
    });

    if (wasDisconnected) {
      this.broadcastExcept(seat, "opponent_reconnected", {
        playerId: seat.playerId,
      });
    }

    // Send immediate full snapshot (or match_start if already playing)
    if (this.status === "playing") {
      this.sendToSeat(seat, "match_start", this.buildStatePayload(seat));
      // Also notify the other seat if they were waiting in the lobby
      const other = this.otherSeat(seat);
      if (other && other.ws && other.connected && this.moveCount === 0) {
        this.sendToSeat(other, "match_start", this.buildStatePayload(other));
      }
    } else {
      this.sendToSeat(seat, "room_state", this.buildStatePayload(seat));
    }

    return true;
  }

  private startMatch(): void {
    if (this.seats.length < 2) return;
    if (this.cleanupTimer) {
      clearTimeout(this.cleanupTimer);
      this.cleanupTimer = null;
    }

    const assigned = assignPlayerSides(this.seats[0], this.seats[1]);
    assigned.white.side = "w";
    assigned.black.side = "b";
    this.whiteSeat = assigned.white;
    this.blackSeat = assigned.black;

    this.chess = new Chess();
    this.status = "playing";
    this.whiteMs = this.timeControlMinutes * 60 * 1000;
    this.blackMs = this.timeControlMinutes * 60 * 1000;
    this.lastTickAt = Date.now();
    this.moveCount = 0;
    this.capturedWhite = [];
    this.capturedBlack = [];
    this.drawOfferByToken = null;

    this.startClockLoop();

    for (const seat of this.seats) {
      this.sendToSeat(seat, "match_start", this.buildStatePayload(seat));
    }
  }

  private startClockLoop(): void {
    this.stopClockLoop();
    this.lastTickAt = Date.now();
    this.clockInterval = setInterval(() => {
      if (this.status !== "playing") {
        this.stopClockLoop();
        return;
      }

      const now = Date.now();
      const elapsed = Math.max(0, now - this.lastTickAt);
      this.lastTickAt = now;

      const activeTurn = this.chess.turn();
      if (activeTurn === "w") {
        this.whiteMs = Math.max(0, this.whiteMs - elapsed);
        if (this.whiteMs <= 0) {
          this.finishMatch(this.blackSeat?.playerId ?? null, "b", "Time's Up");
          return;
        }
      } else {
        this.blackMs = Math.max(0, this.blackMs - elapsed);
        if (this.blackMs <= 0) {
          this.finishMatch(this.whiteSeat?.playerId ?? null, "w", "Time's Up");
          return;
        }
      }

      this.broadcastAll("clock_sync", {
        whiteMs: this.whiteMs,
        blackMs: this.blackMs,
        turn: activeTurn,
        serverTime: now,
      });
    }, 1000);
  }

  private stopClockLoop(): void {
    if (this.clockInterval) {
      clearInterval(this.clockInterval);
      this.clockInterval = null;
    }
  }

  private handleClientMessage(
    seat: JsonSeat,
    type: string,
    payload: Record<string, unknown>
  ): void {
    switch (type) {
      case "ping":
        this.sendToSeat(seat, "pong", { t: Date.now() });
        break;
      case "request_state":
        this.sendToSeat(seat, "room_state", this.buildStatePayload(seat));
        break;
      case "move":
        this.handleMove(seat, payload);
        break;
      case "resign":
        this.handleResign(seat);
        break;
      case "draw_offer":
        this.handleDrawOffer(seat);
        break;
      case "draw_response":
        this.handleDrawResponse(seat, Boolean(payload.accept));
        break;
      case "leave":
        seat.voluntaryLeave = true;
        if (seat.ws && seat.ws.readyState <= 1) {
          try {
            seat.ws.close(1000, "Client left");
          } catch {
            // ignore
          }
        }
        break;
      default:
        break;
    }
  }

  private handleMove(seat: JsonSeat, payload: Record<string, unknown>): void {
    if (this.status !== "playing" || !seat.side) {
      this.sendToSeat(seat, "error", { message: "Match is not active." });
      return;
    }

    const currentTurn = this.chess.turn();
    if (seat.side !== currentTurn) {
      this.sendToSeat(seat, "error", { message: "It is not your turn." });
      return;
    }

    const from = String(payload.from || "").toLowerCase();
    const to = String(payload.to || "").toLowerCase();
    const promotion = payload.promotion
      ? String(payload.promotion).toLowerCase()
      : undefined;

    const now = Date.now();
    const elapsed = Math.max(0, now - this.lastTickAt);
    this.lastTickAt = now;
    if (currentTurn === "w") {
      this.whiteMs = Math.max(0, this.whiteMs - elapsed);
    } else {
      this.blackMs = Math.max(0, this.blackMs - elapsed);
    }

    let result: ReturnType<Chess["move"]>;
    try {
      result = this.chess.move({
        from,
        to,
        promotion: promotion as "q" | "r" | "b" | "n" | undefined,
      });
    } catch {
      this.sendToSeat(seat, "error", { message: "Illegal chess move." });
      this.sendToSeat(seat, "room_state", this.buildStatePayload(seat));
      return;
    }

    if (!result) {
      this.sendToSeat(seat, "error", { message: "Illegal chess move." });
      this.sendToSeat(seat, "room_state", this.buildStatePayload(seat));
      return;
    }

    this.moveCount += 1;
    this.lastMoveFrom = result.from;
    this.lastMoveTo = result.to;
    this.lastMovePromotion = result.promotion ?? null;
    this.drawOfferByToken = null;

    let capturedColor: SideCode | null = null;
    if (result.captured) {
      capturedColor = result.color === "w" ? "b" : "w";
      const info: CapturedPieceInfo = {
        role: result.captured,
        color: capturedColor,
      };
      if (capturedColor === "w") {
        this.capturedWhite.push(info);
      } else {
        this.capturedBlack.push(info);
      }
    }

    this.broadcastAll("move_applied", {
      fen: this.chess.fen(),
      turn: this.chess.turn(),
      from: result.from,
      to: result.to,
      promotion: result.promotion ?? null,
      captured: result.captured ?? null,
      capturedColor,
      isCheck: this.chess.isCheck(),
      whiteMs: this.whiteMs,
      blackMs: this.blackMs,
      moveCount: this.moveCount,
      moverId: seat.playerId,
      moverSide: seat.side,
      san: result.san,
      capturedWhite: this.capturedWhite,
      capturedBlack: this.capturedBlack,
    });

    if (this.chess.isCheckmate()) {
      this.finishMatch(seat.playerId, seat.side, "Checkmate");
    } else if (this.chess.isStalemate()) {
      this.finishMatch(null, null, "Stalemate");
    } else if (this.chess.isInsufficientMaterial()) {
      this.finishMatch(null, null, "Insufficient Material");
    } else if (this.chess.isThreefoldRepetition()) {
      this.finishMatch(null, null, "Threefold Repetition");
    } else if (this.chess.isDraw()) {
      this.finishMatch(null, null, "Draw");
    }
  }

  private handleResign(seat: JsonSeat): void {
    if (this.status !== "playing" || !seat.side) return;
    const oppSide: SideCode = seat.side === "w" ? "b" : "w";
    const opp = oppSide === "w" ? this.whiteSeat : this.blackSeat;
    this.finishMatch(opp?.playerId ?? null, oppSide, "Resignation");
  }

  private handleDrawOffer(seat: JsonSeat): void {
    if (this.status !== "playing" || this.drawOfferByToken) return;
    this.drawOfferByToken = seat.seatToken;
    this.broadcastExcept(seat, "draw_offered", {
      byPlayerId: seat.playerId,
      byUsername: seat.username,
    });
  }

  private handleDrawResponse(seat: JsonSeat, accept: boolean): void {
    if (this.status !== "playing" || !this.drawOfferByToken) return;
    if (this.drawOfferByToken === seat.seatToken) return;
    this.drawOfferByToken = null;
    if (accept) {
      this.finishMatch(null, null, "Draw Agreed");
    } else {
      this.broadcastAll("draw_declined", {});
    }
  }

  private handleSocketClose(seat: JsonSeat): void {
    seat.connected = false;

    if (this.status === "waiting") {
      this.seats = this.seats.filter((s) => s !== seat);
      if (this.seats.length === 0) {
        this.dispose();
      }
      return;
    }

    if (this.status === "finished") return;

    if (seat.voluntaryLeave) {
      this.handleResign(seat);
      return;
    }

    // Unexpected drop -> 45-second reconnection grace window
    this.broadcastExcept(seat, "opponent_disconnected", {
      playerId: seat.playerId,
      graceSeconds: RECONNECT_GRACE_SECONDS,
    });

    if (seat.disconnectTimer) clearTimeout(seat.disconnectTimer);
    seat.disconnectTimer = setTimeout(() => {
      seat.disconnectTimer = null;
      if (this.status === "playing" && !seat.connected && seat.side) {
        const oppSide: SideCode = seat.side === "w" ? "b" : "w";
        const opp = oppSide === "w" ? this.whiteSeat : this.blackSeat;
        this.finishMatch(
          opp?.playerId ?? null,
          oppSide,
          "Opponent Disconnected"
        );
      }
    }, RECONNECT_GRACE_SECONDS * 1000);
  }

  private finishMatch(
    winnerId: string | null,
    winnerSide: SideCode | null,
    reason: string
  ): void {
    if (this.status === "finished") return;
    this.status = "finished";
    this.stopClockLoop();
    for (const s of this.seats) {
      if (s.disconnectTimer) {
        clearTimeout(s.disconnectTimer);
        s.disconnectTimer = null;
      }
    }

    this.winnerId = winnerId;
    this.winnerSide = winnerSide;
    this.endReason = reason;
    this.drawOfferByToken = null;

    this.broadcastAll("match_over", {
      winnerId,
      winnerSide,
      reason,
      entryFee: this.entryFee,
      winPrize: this.winPrize,
      fen: this.chess.fen(),
      whiteMs: this.whiteMs,
      blackMs: this.blackMs,
    });

    // Clean up finished room after 60 seconds
    this.cleanupTimer = setTimeout(() => this.dispose(), 60_000);
  }

  dispose(): void {
    this.stopClockLoop();
    if (this.cleanupTimer) {
      clearTimeout(this.cleanupTimer);
      this.cleanupTimer = null;
    }
    for (const s of this.seats) {
      if (s.disconnectTimer) {
        clearTimeout(s.disconnectTimer);
        s.disconnectTimer = null;
      }
      if (s.ws && s.ws.readyState <= 1) {
        try {
          s.ws.close(1000, "Room closed");
        } catch {
          // ignore
        }
      }
      s.ws = null;
    }
    this.onDisposeCallback(this.roomId);
  }

  private otherSeat(seat: JsonSeat): JsonSeat | undefined {
    return this.seats.find((s) => s !== seat);
  }

  private sendToSeat(
    seat: JsonSeat,
    type: string,
    payload: Record<string, unknown>
  ): void {
    if (!seat.ws || seat.ws.readyState !== 1) return;
    try {
      seat.ws.send(JSON.stringify({ type, payload }));
    } catch {
      // ignore closed socket
    }
  }

  private broadcastAll(type: string, payload: Record<string, unknown>): void {
    for (const seat of this.seats) {
      this.sendToSeat(seat, type, payload);
    }
  }

  private broadcastExcept(
    except: JsonSeat,
    type: string,
    payload: Record<string, unknown>
  ): void {
    for (const seat of this.seats) {
      if (seat !== except) {
        this.sendToSeat(seat, type, payload);
      }
    }
  }

  private serializeSeat(seat: JsonSeat | null) {
    if (!seat) return null;
    return {
      playerId: seat.playerId,
      username: seat.username,
      avatarId: seat.avatarId,
      countryCode: seat.countryCode,
      side: seat.side,
      connected: seat.connected,
    };
  }

  private buildStatePayload(forSeat: JsonSeat): Record<string, unknown> {
    const drawOfferSeat = this.drawOfferByToken
      ? this.seats.find((s) => s.seatToken === this.drawOfferByToken)
      : null;

    return {
      roomId: this.roomId,
      isPrivate: this.isPrivate,
      status: this.status,
      timeControl: this.timeControlMinutes,
      entryFee: this.entryFee,
      winPrize: this.winPrize,
      fen: this.chess.fen(),
      turn: this.chess.turn(),
      isCheck: this.chess.isCheck(),
      whiteMs: this.whiteMs,
      blackMs: this.blackMs,
      moveCount: this.moveCount,
      lastMoveFrom: this.lastMoveFrom,
      lastMoveTo: this.lastMoveTo,
      lastMovePromotion: this.lastMovePromotion,
      capturedWhite: this.capturedWhite,
      capturedBlack: this.capturedBlack,
      mySide: forSeat.side,
      white: this.serializeSeat(this.whiteSeat),
      black: this.serializeSeat(this.blackSeat),
      drawOfferByPlayerId: drawOfferSeat?.playerId ?? null,
      winnerId: this.winnerId,
      winnerSide: this.winnerSide,
      endReason: this.endReason,
    };
  }
}

export class JsonMatchManager {
  private readonly rooms = new Map<string, JsonChessRoom>();

  get activeRoomCount(): number {
    return this.rooms.size;
  }

  private removeRoom = (roomId: string): void => {
    this.rooms.delete(roomId);
  };

  private generateSixCharCode(): string {
    for (let attempt = 0; attempt < 30; attempt++) {
      let code = "";
      for (let i = 0; i < 6; i++) {
        code +=
          PRIVATE_CODE_CHARS[
            Math.floor(Math.random() * PRIVATE_CODE_CHARS.length)
          ];
      }
      if (!this.rooms.has(code)) return code;
    }
    return randomToken().slice(0, 6).toUpperCase();
  }

  joinOrCreateOnline(body: Record<string, unknown>) {
    const input = sanitizePlayerInput(body);
    const rawTime = Number(body.timeControl);
    const timeControl = VALID_TIME_CONTROLS.includes(rawTime) ? rawTime : 3;
    const rawFee = Number(body.entryFee);
    const entryFee = VALID_ENTRY_FEES.includes(rawFee) ? rawFee : 10;

    // Look for a waiting public room matching timeControl + entryFee
    let targetRoom: JsonChessRoom | null = null;
    for (const room of this.rooms.values()) {
      if (
        !room.isPrivate &&
        room.status === "waiting" &&
        room.seatCount === 1 &&
        room.timeControlMinutes === timeControl &&
        room.entryFee === entryFee &&
        !room.hasPlayerId(input.playerId)
      ) {
        targetRoom = room;
        break;
      }
    }

    if (!targetRoom) {
      const roomId = `ONL_${Date.now().toString(36).toUpperCase()}_${randomToken()
        .slice(0, 4)
        .toUpperCase()}`;
      targetRoom = new JsonChessRoom({
        roomId,
        isPrivate: false,
        timeControlMinutes: timeControl,
        entryFee,
        onDispose: this.removeRoom,
      });
      this.rooms.set(roomId, targetRoom);
    }

    const seat = targetRoom.addSeat(input);
    return {
      roomId: targetRoom.roomId,
      seatToken: seat.seatToken,
      reconnectToken: seat.reconnectToken,
      status: targetRoom.status,
    };
  }

  createPrivate(body: Record<string, unknown>) {
    const input = sanitizePlayerInput(body);
    const rawTime = Number(body.timeControl);
    const timeControl = VALID_TIME_CONTROLS.includes(rawTime) ? rawTime : 10;
    const rawFee = Number(body.entryFee);
    const entryFee = Number.isFinite(rawFee) && rawFee > 0 ? rawFee : 50;

    const code = this.generateSixCharCode();
    const room = new JsonChessRoom({
      roomId: code,
      isPrivate: true,
      timeControlMinutes: timeControl,
      entryFee,
      onDispose: this.removeRoom,
    });
    this.rooms.set(code, room);

    const seat = room.addSeat(input);
    return {
      roomId: code,
      code,
      seatToken: seat.seatToken,
      reconnectToken: seat.reconnectToken,
      status: room.status,
    };
  }

  joinPrivate(body: Record<string, unknown>):
    | { ok: true; data: Record<string, unknown> }
    | { ok: false; statusCode: number; error: string } {
    const code = String(body.code || "")
      .trim()
      .toUpperCase();
    if (code.length !== 6) {
      return {
        ok: false,
        statusCode: 400,
        error: "Please enter a valid 6-character room code.",
      };
    }

    const room = this.rooms.get(code);
    if (!room || !room.isPrivate) {
      return { ok: false, statusCode: 404, error: "Room not found" };
    }
    if (room.status !== "waiting" || room.seatCount >= 2) {
      return { ok: false, statusCode: 409, error: "Room full" };
    }

    const input = sanitizePlayerInput(body);
    if (room.hasPlayerId(input.playerId)) {
      return {
        ok: false,
        statusCode: 400,
        error: "You cannot join your own room.",
      };
    }

    const seat = room.addSeat(input);
    return {
      ok: true,
      data: {
        roomId: room.roomId,
        code,
        seatToken: seat.seatToken,
        reconnectToken: seat.reconnectToken,
        status: room.status,
      },
    };
  }

  reconnect(body: Record<string, unknown>):
    | { ok: true; data: Record<string, unknown> }
    | { ok: false; statusCode: number; error: string } {
    const token = String(body.reconnectToken || "").trim();
    const sep = token.indexOf(":");
    if (sep <= 0) {
      return { ok: false, statusCode: 400, error: "Invalid reconnect token" };
    }
    const roomId = token.slice(0, sep);
    const room = this.rooms.get(roomId);
    if (!room || room.status === "finished") {
      return { ok: false, statusCode: 404, error: "Match session expired" };
    }
    const seat = room.findSeatByToken(token);
    if (!seat) {
      return { ok: false, statusCode: 404, error: "Seat not found" };
    }
    return {
      ok: true,
      data: {
        roomId: room.roomId,
        seatToken: seat.seatToken,
        reconnectToken: seat.reconnectToken,
        status: room.status,
      },
    };
  }

  attachWebSocket(roomId: string, token: string, ws: WebSocket): void {
    const room = this.rooms.get(roomId);
    if (!room) {
      ws.send(JSON.stringify({ type: "error", payload: { message: "Room not found" } }));
      ws.close(4004, "Room not found");
      return;
    }
    const ok = room.attachSocket(token, ws);
    if (!ok) {
      ws.send(JSON.stringify({ type: "error", payload: { message: "Invalid seat token" } }));
      ws.close(4003, "Invalid seat token");
    }
  }
}
