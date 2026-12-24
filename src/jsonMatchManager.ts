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
  readyAck: boolean;
  voluntaryLeave: boolean;
  drawOffersUsed: number;
  lastChatAt: number;
  lastSeenAt: number;
  ws: WebSocket | null;
  disconnectTimer: ReturnType<typeof setTimeout> | null;
  disconnectTickInterval: ReturnType<typeof setInterval> | null;
  disconnectDeadlineMs: number | null;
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
const MAX_DRAW_OFFERS_PER_PLAYER = 3;
const HEARTBEAT_STALE_MS = 10_000;
const READY_HANDSHAKE_TIMEOUT_MS = 1_500;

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
    avatarId: String(body.avatarId || "alexander"),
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

  status: "waiting" | "matching" | "playing" | "finished" = "waiting";
  private matchId: string | null = null;
  private matchStartedAt: number | null = null;

  private chess = new Chess();
  private seats: JsonSeat[] = [];
  private whiteSeat: JsonSeat | null = null;
  private blackSeat: JsonSeat | null = null;

  private whiteMs: number;
  private blackMs: number;
  private lastTickAt = 0;
  private clockInterval: ReturnType<typeof setInterval> | null = null;
  private readyFallbackTimer: ReturnType<typeof setTimeout> | null = null;
  private cleanupTimer: ReturnType<typeof setTimeout> | null = null;

  private moveCount = 0;
  private lastMoveFrom: string | null = null;
  private lastMoveTo: string | null = null;
  private lastMovePromotion: string | null = null;
  private capturedWhite: CapturedPieceInfo[] = [];
  private capturedBlack: CapturedPieceInfo[] = [];

  private drawOfferByToken: string | null = null;
  private rematchRequestedByToken: string | null = null;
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

    // Auto-dispose stale waiting room after 3.5 minutes if nobody joins
    this.cleanupTimer = setTimeout(() => {
      if (this.status === "waiting") {
        this.dispose();
      }
    }, 210_000);
  }

  get seatCount(): number {
    return this.seats.length;
  }

  get hasConnectedSeat(): boolean {
    return this.seats.some((s) => s.connected && s.ws !== null && s.ws.readyState === 1);
  }

  get isGhostWaitingRoom(): boolean {
    return (
      this.status === "waiting" &&
      this.seats.length <= 1 &&
      !this.hasConnectedSeat &&
      Date.now() - this.createdAt > 15_000
    );
  }

  hasPlayerId(playerId: string): boolean {
    return this.seats.some((s) => s.playerId === playerId);
  }

  removeWaitingPlayer(playerId: string): boolean {
    if (this.status !== "waiting") return false;
    const before = this.seats.length;
    this.seats = this.seats.filter((s) => s.playerId !== playerId);
    if (this.seats.length === 0 && before > 0) {
      this.dispose();
      return true;
    }
    return this.seats.length !== before;
  }

  findSeatByToken(token: string): JsonSeat | undefined {
    return this.seats.find(
      (s) => s.seatToken === token || s.reconnectToken === token
    );
  }

  private get anySeatDisconnected(): boolean {
    return this.seats.some((s) => !s.connected);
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
      readyAck: false,
      voluntaryLeave: false,
      drawOffersUsed: 0,
      lastChatAt: 0,
      lastSeenAt: Date.now(),
      ws: null,
      disconnectTimer: null,
      disconnectTickInterval: null,
      disconnectDeadlineMs: null,
    };

    this.seats.push(seat);

    if (this.seats.length === 2) {
      this.prepareSyncedMatch();
    }

    return seat;
  }

  private prepareSyncedMatch(): void {
    if (this.seats.length < 2 || this.status !== "waiting") return;
    if (this.cleanupTimer) {
      clearTimeout(this.cleanupTimer);
      this.cleanupTimer = null;
    }

    const assigned = assignPlayerSides(this.seats[0], this.seats[1]);
    assigned.white.side = "w";
    assigned.black.side = "b";
    this.whiteSeat = assigned.white;
    this.blackSeat = assigned.black;

    this.matchId = `M_${this.roomId}_${randomToken().slice(0, 6).toUpperCase()}`;
    this.status = "matching";

    // Safety fallback so a slow client never stalls matchmaking indefinitely
    this.readyFallbackTimer = setTimeout(() => {
      if (this.status === "matching") {
        this.finalizeSyncedMatchStart();
      }
    }, 5_000);
  }

  private triggerReadyHandshakeIfBothConnected(): void {
    if (this.status !== "matching" || this.seats.length < 2) return;
    const bothConnected = this.seats.every((s) => s.connected && s.ws !== null);
    if (!bothConnected) return;

    // Broadcast match_found with shared matchId & assigned colors so both clients ack match_ready
    for (const seat of this.seats) {
      this.sendToSeat(seat, "match_found", this.buildStatePayload(seat));
    }

    if (this.readyFallbackTimer) {
      clearTimeout(this.readyFallbackTimer);
    }
    this.readyFallbackTimer = setTimeout(() => {
      if (this.status === "matching") {
        this.finalizeSyncedMatchStart();
      }
    }, READY_HANDSHAKE_TIMEOUT_MS);
  }

  private finalizeSyncedMatchStart(): void {
    if (this.status !== "matching" || this.seats.length < 2) return;
    if (this.readyFallbackTimer) {
      clearTimeout(this.readyFallbackTimer);
      this.readyFallbackTimer = null;
    }

    this.chess = new Chess();
    this.status = "playing";
    this.whiteMs = this.timeControlMinutes * 60 * 1000;
    this.blackMs = this.timeControlMinutes * 60 * 1000;
    this.matchStartedAt = Date.now();
    this.lastTickAt = this.matchStartedAt;
    this.moveCount = 0;
    this.capturedWhite = [];
    this.capturedBlack = [];
    this.drawOfferByToken = null;

    this.startClockLoop();

    for (const seat of this.seats) {
      seat.lastSeenAt = this.matchStartedAt;
      this.sendToSeat(seat, "match_start", this.buildStatePayload(seat));
    }
  }

  attachSocket(token: string, ws: WebSocket): boolean {
    const seat = this.findSeatByToken(token);
    if (!seat) return false;

    const wasDisconnected =
      this.status === "playing" &&
      (!seat.connected || seat.disconnectTimer !== null);

    this.clearSeatDisconnectTimers(seat);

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
    seat.lastSeenAt = Date.now();

    ws.on("message", (rawData) => {
      seat.lastSeenAt = Date.now();
      try {
        const text =
          typeof rawData === "string" ? rawData : rawData.toString("utf8");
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
      this.lastTickAt = Date.now();
      this.broadcastExcept(seat, "opponent_reconnected", {
        playerId: seat.playerId,
      });
    }

    if (this.status === "playing") {
      this.sendToSeat(seat, "match_start", this.buildStatePayload(seat));
    } else if (this.status === "matching") {
      this.sendToSeat(seat, "room_state", this.buildStatePayload(seat));
      this.triggerReadyHandshakeIfBothConnected();
    } else {
      this.sendToSeat(seat, "room_state", this.buildStatePayload(seat));
    }

    return true;
  }

  private clearSeatDisconnectTimers(seat: JsonSeat): void {
    if (seat.disconnectTimer) {
      clearTimeout(seat.disconnectTimer);
      seat.disconnectTimer = null;
    }
    if (seat.disconnectTickInterval) {
      clearInterval(seat.disconnectTickInterval);
      seat.disconnectTickInterval = null;
    }
    seat.disconnectDeadlineMs = null;
  }

  private beginSeatDisconnectCountdown(seat: JsonSeat): void {
    if (this.status !== "playing") return;
    if (seat.disconnectTimer !== null) return; // already counting down

    seat.connected = false;
    const deadlineMs = Date.now() + RECONNECT_GRACE_SECONDS * 1000;
    seat.disconnectDeadlineMs = deadlineMs;

    this.broadcastExcept(seat, "opponent_disconnected", {
      playerId: seat.playerId,
      graceSeconds: RECONNECT_GRACE_SECONDS,
      remainingSeconds: RECONNECT_GRACE_SECONDS,
      deadlineMs,
    });

    // Live 1-second server countdown sync to waiting player
    seat.disconnectTickInterval = setInterval(() => {
      if (this.status !== "playing" || seat.connected) {
        this.clearSeatDisconnectTimers(seat);
        return;
      }
      const rem = Math.max(
        0,
        Math.ceil(((seat.disconnectDeadlineMs ?? Date.now()) - Date.now()) / 1000)
      );
      this.broadcastExcept(seat, "opponent_disconnected_tick", {
        playerId: seat.playerId,
        remainingSeconds: rem,
      });
    }, 1000);

    seat.disconnectTimer = setTimeout(() => {
      this.clearSeatDisconnectTimers(seat);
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

  private startClockLoop(): void {
    this.stopClockLoop();
    this.lastTickAt = Date.now();
    this.clockInterval = setInterval(() => {
      if (this.status !== "playing") {
        this.stopClockLoop();
        return;
      }

      const now = Date.now();

      // Detect stale silent network drops quickly via heartbeat timeout
      for (const seat of this.seats) {
        if (seat.connected && now - seat.lastSeenAt > HEARTBEAT_STALE_MS) {
          this.beginSeatDisconnectCountdown(seat);
        }
      }

      // Pause chess clocks while waiting for a disconnected player to rejoin
      if (this.anySeatDisconnected) {
        this.lastTickAt = now;
        return;
      }

      const elapsed = Math.max(0, now - this.lastTickAt);
      this.lastTickAt = now;

      const activeTurn = this.chess.turn();
      if (activeTurn === "w") {
        this.whiteMs = Math.max(0, this.whiteMs - elapsed);
        if (this.whiteMs <= 0) {
          this.finishMatch(this.blackSeat?.playerId ?? null, "b", "Time Out");
          return;
        }
      } else {
        this.blackMs = Math.max(0, this.blackMs - elapsed);
        if (this.blackMs <= 0) {
          this.finishMatch(this.whiteSeat?.playerId ?? null, "w", "Time Out");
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
        if (this.status === "playing" && !seat.connected) {
          this.markSeatReconnected(seat);
        }
        this.sendToSeat(seat, "pong", { t: Date.now() });
        break;
      case "match_ready":
        seat.readyAck = true;
        if (
          this.status === "matching" &&
          this.seats.length === 2 &&
          this.seats.every((s) => s.readyAck)
        ) {
          this.finalizeSyncedMatchStart();
        }
        break;
      case "client_paused":
        if (this.status === "playing") {
          this.beginSeatDisconnectCountdown(seat);
        }
        break;
      case "client_resumed":
        if (this.status === "playing") {
          this.markSeatReconnected(seat);
        }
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
      case "quick_chat":
        this.handleQuickChat(seat, payload);
        break;
      case "rematch_request":
        this.handleRematchRequest(seat);
        break;
      case "rematch_response":
        this.handleRematchResponse(seat, Boolean(payload.accept));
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

  private markSeatReconnected(seat: JsonSeat): void {
    const wasDown = !seat.connected || seat.disconnectTimer !== null;
    this.clearSeatDisconnectTimers(seat);
    seat.connected = true;
    seat.lastSeenAt = Date.now();
    if (wasDown) {
      this.lastTickAt = Date.now();
      this.broadcastExcept(seat, "opponent_reconnected", {
        playerId: seat.playerId,
      });
      this.sendToSeat(seat, "room_state", this.buildStatePayload(seat));
    }
  }

  private handleQuickChat(
    seat: JsonSeat,
    payload: Record<string, unknown>
  ): void {
    if (this.status !== "playing" && this.status !== "finished") return;
    const now = Date.now();
    if (now - seat.lastChatAt < 1000) return; // gentle anti-spam cooldown

    const text = String(payload.text || "").trim().slice(0, 48);
    if (!text) return;

    seat.lastChatAt = now;
    this.broadcastAll("quick_chat", {
      id: String(payload.id || ""),
      text,
      senderPlayerId: seat.playerId,
      senderSessionId: seat.seatToken,
      senderSide: seat.side,
      senderUsername: seat.username,
      timestamp: now,
    });
  }

  private handleRematchRequest(seat: JsonSeat): void {
    if (this.status !== "finished" || this.seats.length < 2) return;

    const other = this.otherSeat(seat);
    if (!other || !other.connected || !other.ws) {
      this.sendToSeat(seat, "rematch_declined", {
        byPlayerId: other?.playerId ?? null,
        byUsername: other?.username ?? "Opponent",
        reason: "Opponent left the room",
      });
      return;
    }

    // If opponent already requested rematch, start immediately!
    if (
      this.rematchRequestedByToken &&
      this.rematchRequestedByToken !== seat.seatToken
    ) {
      this.startRematch();
      return;
    }

    if (this.rematchRequestedByToken === seat.seatToken) return;
    this.rematchRequestedByToken = seat.seatToken;

    this.sendToSeat(other, "rematch_requested", {
      byPlayerId: seat.playerId,
      byUsername: seat.username,
    });
  }

  private handleRematchResponse(seat: JsonSeat, accept: boolean): void {
    if (this.status !== "finished") return;
    if (!this.rematchRequestedByToken) return;
    if (this.rematchRequestedByToken === seat.seatToken) return;

    const requester = this.seats.find(
      (s) => s.seatToken === this.rematchRequestedByToken
    );
    this.rematchRequestedByToken = null;

    if (accept) {
      this.startRematch();
    } else {
      this.broadcastAll("rematch_declined", {
        byPlayerId: seat.playerId,
        byUsername: seat.username,
        requesterPlayerId: requester?.playerId ?? null,
      });
    }
  }

  private startRematch(): void {
    if (this.seats.length < 2) return;
    if (this.cleanupTimer) {
      clearTimeout(this.cleanupTimer);
      this.cleanupTimer = null;
    }

    // Swap colors cleanly for fairness on rematch
    const prevWhite = this.whiteSeat ?? this.seats[0];
    const prevBlack = this.blackSeat ?? this.seats[1];
    prevBlack.side = "w";
    prevWhite.side = "b";
    this.whiteSeat = prevBlack;
    this.blackSeat = prevWhite;

    this.chess = new Chess();
    this.status = "playing";
    this.matchId = `M_${this.roomId}_${randomToken().slice(0, 6).toUpperCase()}`;
    this.matchStartedAt = Date.now();
    this.lastTickAt = this.matchStartedAt;
    this.whiteMs = this.timeControlMinutes * 60 * 1000;
    this.blackMs = this.timeControlMinutes * 60 * 1000;
    this.moveCount = 0;
    this.lastMoveFrom = null;
    this.lastMoveTo = null;
    this.lastMovePromotion = null;
    this.capturedWhite = [];
    this.capturedBlack = [];
    this.drawOfferByToken = null;
    this.rematchRequestedByToken = null;
    this.winnerId = null;
    this.winnerSide = null;
    this.endReason = null;

    for (const s of this.seats) {
      this.clearSeatDisconnectTimers(s);
      s.drawOffersUsed = 0;
      s.lastSeenAt = this.matchStartedAt;
    }

    this.startClockLoop();

    for (const s of this.seats) {
      this.sendToSeat(s, "rematch_started", this.buildStatePayload(s));
    }
  }

  private handleMove(seat: JsonSeat, payload: Record<string, unknown>): void {
    if (this.status !== "playing" || !seat.side) {
      this.sendToSeat(seat, "error", { message: "Match is not active." });
      return;
    }

    // Lock board while opponent is disconnected & reconnecting
    if (this.anySeatDisconnected) {
      this.sendToSeat(seat, "error", {
        message: "Waiting for opponent to reconnect.",
      });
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
    if (seat.drawOffersUsed >= MAX_DRAW_OFFERS_PER_PLAYER) {
      this.sendToSeat(seat, "error", {
        message: "No draw offers remaining.",
      });
      return;
    }

    seat.drawOffersUsed += 1;
    const remaining = Math.max(
      0,
      MAX_DRAW_OFFERS_PER_PLAYER - seat.drawOffersUsed
    );
    this.drawOfferByToken = seat.seatToken;

    this.sendToSeat(seat, "draw_offer_sent", {
      remaining,
      maxOffers: MAX_DRAW_OFFERS_PER_PLAYER,
    });

    this.broadcastExcept(seat, "draw_offered", {
      byPlayerId: seat.playerId,
      byUsername: seat.username,
    });
  }

  private handleDrawResponse(seat: JsonSeat, accept: boolean): void {
    if (this.status !== "playing" || !this.drawOfferByToken) return;
    if (this.drawOfferByToken === seat.seatToken) return;

    const requester = this.seats.find(
      (s) => s.seatToken === this.drawOfferByToken
    );
    this.drawOfferByToken = null;

    if (accept) {
      this.finishMatch(null, null, "Draw Agreed");
    } else {
      this.broadcastAll("draw_declined", {
        byPlayerId: seat.playerId,
        requesterPlayerId: requester?.playerId ?? null,
      });
    }
  }

  private handleSocketClose(seat: JsonSeat): void {
    seat.connected = false;

    if (this.status === "waiting" || this.status === "matching") {
      if (this.readyFallbackTimer) {
        clearTimeout(this.readyFallbackTimer);
        this.readyFallbackTimer = null;
      }
      this.seats = this.seats.filter((s) => s !== seat);
      if (this.seats.length === 0) {
        this.dispose();
      } else {
        this.status = "waiting";
      }
      return;
    }

    if (this.status === "finished") {
      if (this.rematchRequestedByToken) {
        this.rematchRequestedByToken = null;
        this.broadcastExcept(seat, "rematch_declined", {
          byPlayerId: seat.playerId,
          byUsername: seat.username,
          reason: "Opponent left the room",
        });
      }
      return;
    }

    if (seat.voluntaryLeave) {
      this.handleResign(seat);
      return;
    }

    // Immediate disconnect countdown broadcast (45s grace window)
    this.beginSeatDisconnectCountdown(seat);
  }

  private finishMatch(
    winnerId: string | null,
    winnerSide: SideCode | null,
    reason: string
  ): void {
    if (this.status === "finished") return;
    this.status = "finished";
    this.stopClockLoop();
    if (this.readyFallbackTimer) {
      clearTimeout(this.readyFallbackTimer);
      this.readyFallbackTimer = null;
    }
    for (const s of this.seats) {
      this.clearSeatDisconnectTimers(s);
    }

    this.winnerId = winnerId;
    this.winnerSide = winnerSide;
    this.endReason = reason;
    this.drawOfferByToken = null;

    this.broadcastAll("match_over", {
      matchId: this.matchId,
      winnerId,
      winnerSide,
      reason,
      entryFee: this.entryFee,
      winPrize: this.winPrize,
      fen: this.chess.fen(),
      whiteMs: this.whiteMs,
      blackMs: this.blackMs,
    });

    this.cleanupTimer = setTimeout(() => this.dispose(), 60_000);
  }

  dispose(): void {
    this.stopClockLoop();
    if (this.readyFallbackTimer) {
      clearTimeout(this.readyFallbackTimer);
      this.readyFallbackTimer = null;
    }
    if (this.cleanupTimer) {
      clearTimeout(this.cleanupTimer);
      this.cleanupTimer = null;
    }
    for (const s of this.seats) {
      this.clearSeatDisconnectTimers(s);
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
    const opp = this.otherSeat(forSeat);
    const oppRemSec =
      opp && !opp.connected && opp.disconnectDeadlineMs
        ? Math.max(0, Math.ceil((opp.disconnectDeadlineMs - Date.now()) / 1000))
        : 0;

    return {
      roomId: this.roomId,
      matchId: this.matchId ?? this.roomId,
      matchStartedAt: this.matchStartedAt,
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
      myDrawOffersRemaining: Math.max(
        0,
        MAX_DRAW_OFFERS_PER_PLAYER - forSeat.drawOffersUsed
      ),
      opponentDisconnectRemainingSec: oppRemSec,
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

    // 1. Prune ghost waiting rooms (unconnected > 15s) and clear any prior
    // abandoned waiting seat owned by this same playerId so queues stay clean.
    for (const room of Array.from(this.rooms.values())) {
      if (!room.isPrivate && room.status === "waiting") {
        if (room.isGhostWaitingRoom) {
          room.dispose();
        } else if (room.hasPlayerId(input.playerId)) {
          room.removeWaitingPlayer(input.playerId);
        }
      }
    }

    // 2. Find an active waiting public room matching timeControl + entryFee.
    // Prefer rooms with an already-connected WebSocket seat so two real players
    // searching simultaneously always join the exact same room.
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
        if (room.hasConnectedSeat) {
          targetRoom = room;
          break;
        }
        targetRoom ??= room;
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
    if (!token) {
      return { ok: false, statusCode: 400, error: "Missing reconnect token." };
    }
    const roomId = token.split(":")[0];
    const room = this.rooms.get(roomId);
    if (!room) {
      return { ok: false, statusCode: 404, error: "Match session expired." };
    }
    const seat = room.findSeatByToken(token);
    if (!seat) {
      return { ok: false, statusCode: 404, error: "Seat not found." };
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
    if (!room || !room.attachSocket(token, ws)) {
      try {
        ws.send(
          JSON.stringify({
            type: "error",
            payload: { message: "Room or session not found." },
          })
        );
      } catch {
        // ignore
      }
      ws.close(4004, "Room not found");
    }
  }
}
