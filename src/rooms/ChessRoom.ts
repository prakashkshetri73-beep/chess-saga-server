import { Room, Client, CloseCode } from "colyseus";
import { Chess } from "chess.js";

export type SideCode = "w" | "b";
export type ColorPref = "white" | "black" | "random";

export interface PlayerSeat {
  sessionId: string;
  playerId: string;
  username: string;
  avatarId: string;
  countryCode: string;
  colorPref: ColorPref;
  side: SideCode | null;
  connected: boolean;
}

export interface CapturedPieceInfo {
  role: string; // p | n | b | r | q
  color: SideCode;
}

export interface ChessJoinOptions {
  playerId?: string;
  username?: string;
  avatarId?: string;
  countryCode?: string;
  colorPref?: ColorPref;
  timeControl?: number; // minutes: 3, 5, 10, 30
  entryFee?: number;
  isPrivate?: boolean;
}

const VALID_TIME_CONTROLS = [3, 5, 10, 30];
const VALID_ENTRY_FEES = [10, 50, 100, 250, 500];
const PRIVATE_CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const RECONNECT_GRACE_SECONDS = 45;

const activePrivateCodes = new Set<string>();

function generateSixCharCode(): string {
  for (let attempt = 0; attempt < 25; attempt++) {
    let code = "";
    for (let i = 0; i < 6; i++) {
      const idx = Math.floor(Math.random() * PRIVATE_CODE_CHARS.length);
      code += PRIVATE_CODE_CHARS[idx];
    }
    if (!activePrivateCodes.has(code)) {
      activePrivateCodes.add(code);
      return code;
    }
  }
  const fallback = Math.random().toString(36).substring(2, 8).toUpperCase().padEnd(6, "X");
  activePrivateCodes.add(fallback);
  return fallback;
}

function normalizeColorPref(raw: unknown): ColorPref {
  if (raw === "white" || raw === "w") return "white";
  if (raw === "black" || raw === "b") return "black";
  return "random";
}

function assignPlayerSides(
  first: PlayerSeat,
  second: PlayerSeat
): { white: PlayerSeat; black: PlayerSeat } {
  const a = first.colorPref;
  const b = second.colorPref;

  if (a === "white" && b !== "white") {
    return { white: first, black: second };
  }
  if (a === "black" && b !== "black") {
    return { white: second, black: first };
  }
  if (b === "white" && a !== "white") {
    return { white: second, black: first };
  }
  if (b === "black" && a !== "black") {
    return { white: first, black: second };
  }

  // Both picked the same color or both picked random -> assign 50/50 randomly
  return Math.random() < 0.5
    ? { white: first, black: second }
    : { white: second, black: first };
}

export class ChessRoom extends Room {
  maxClients = 2;

  protected isPrivateRoom = false;
  protected timeControlMinutes = 3;
  protected entryFee = 10;
  protected winPrize = 20;

  protected status: "waiting" | "playing" | "finished" = "waiting";
  protected chess = new Chess();
  protected seats = new Map<string, PlayerSeat>();
  protected whiteSessionId: string | null = null;
  protected blackSessionId: string | null = null;

  protected whiteMs = 180_000;
  protected blackMs = 180_000;
  protected lastTickAt = 0;
  protected clockInterval: ReturnType<typeof setInterval> | null = null;

  protected moveCount = 0;
  protected lastMoveFrom: string | null = null;
  protected lastMoveTo: string | null = null;
  protected lastMovePromotion: string | null = null;
  protected capturedWhite: CapturedPieceInfo[] = [];
  protected capturedBlack: CapturedPieceInfo[] = [];

  protected drawOfferBySessionId: string | null = null;
  protected rematchRequestedBySessionId: string | null = null;
  protected winnerId: string | null = null;
  protected winnerSide: SideCode | null = null;
  protected endReason: string | null = null;

  onCreate(options: ChessJoinOptions): void {
    const rawTime = Number(options?.timeControl);
    this.timeControlMinutes = VALID_TIME_CONTROLS.includes(rawTime)
      ? rawTime
      : this.isPrivateRoom
      ? 10
      : 3;

    const rawFee = Number(options?.entryFee);
    this.entryFee = this.isPrivateRoom
      ? 50
      : VALID_ENTRY_FEES.includes(rawFee)
      ? rawFee
      : 10;
    this.winPrize = this.entryFee * 2;

    this.whiteMs = this.timeControlMinutes * 60 * 1000;
    this.blackMs = this.timeControlMinutes * 60 * 1000;

    this.setMetadata({
      timeControl: this.timeControlMinutes,
      entryFee: this.entryFee,
      isPrivate: this.isPrivateRoom,
    });

    this.registerHandlers();
  }

  private registerHandlers(): void {
    this.onMessage("request_state", (client) => {
      client.send("room_state", this.buildStatePayload(client.sessionId));
    });

    this.onMessage(
      "move",
      (
        client,
        payload: { from?: string; to?: string; promotion?: string }
      ) => {
        this.handleMove(client, payload);
      }
    );

    this.onMessage("resign", (client) => {
      this.handleResign(client);
    });

    this.onMessage("draw_offer", (client) => {
      this.handleDrawOffer(client);
    });

    this.onMessage("draw_response", (client, payload: { accept?: boolean }) => {
      this.handleDrawResponse(client, Boolean(payload?.accept));
    });

    this.onMessage(
      "quick_chat",
      (client, payload: { id?: string; text?: string }) => {
        const seat = this.seats.get(client.sessionId);
        if (!seat) return;
        const text = String(payload?.text || "").trim().slice(0, 48);
        if (!text) return;
        this.broadcast("quick_chat", {
          id: String(payload?.id || ""),
          text,
          senderPlayerId: seat.playerId,
          senderSessionId: client.sessionId,
          senderSide: seat.side,
          senderUsername: seat.username,
          timestamp: Date.now(),
        });
      }
    );

    this.onMessage("rematch_request", (client) => {
      if (this.status !== "finished" || this.seats.size < 2) return;
      const seat = this.seats.get(client.sessionId);
      if (!seat) return;
      if (
        this.rematchRequestedBySessionId &&
        this.rematchRequestedBySessionId !== client.sessionId
      ) {
        this.rematchRequestedBySessionId = null;
        this.startMatch();
        for (const c of this.clients) {
          c.send("rematch_started", this.buildStatePayload(c.sessionId));
        }
        return;
      }
      this.rematchRequestedBySessionId = client.sessionId;
      this.broadcast(
        "rematch_requested",
        { byPlayerId: seat.playerId, byUsername: seat.username },
        { except: client }
      );
    });

    this.onMessage(
      "rematch_response",
      (client, payload: { accept?: boolean }) => {
        if (this.status !== "finished" || !this.rematchRequestedBySessionId) {
          return;
        }
        if (this.rematchRequestedBySessionId === client.sessionId) return;
        this.rematchRequestedBySessionId = null;
        if (payload?.accept) {
          this.startMatch();
          for (const c of this.clients) {
            c.send("rematch_started", this.buildStatePayload(c.sessionId));
          }
        } else {
          const seat = this.seats.get(client.sessionId);
          this.broadcast("rematch_declined", {
            byPlayerId: seat?.playerId ?? null,
            byUsername: seat?.username ?? "Opponent",
          });
        }
      }
    );
  }

  onJoin(client: Client, options: ChessJoinOptions): void {
    // Reject if already full or already finished
    if (this.seats.size >= 2) {
      throw new Error("Room full");
    }

    const seat: PlayerSeat = {
      sessionId: client.sessionId,
      playerId: String(options?.playerId || client.sessionId),
      username: String(options?.username || "Player").slice(0, 20),
      avatarId: String(options?.avatarId || "alexander"),
      countryCode: String(options?.countryCode || "US").toUpperCase(),
      colorPref: normalizeColorPref(options?.colorPref),
      side: null,
      connected: true,
    };

    this.seats.set(client.sessionId, seat);

    if (this.seats.size === 1) {
      client.send("room_state", this.buildStatePayload(client.sessionId));
      return;
    }

    if (this.seats.size === 2) {
      this.startMatch();
    }
  }

  private startMatch(): void {
    const allSeats = Array.from(this.seats.values());
    if (allSeats.length < 2) return;

    const assigned = assignPlayerSides(allSeats[0], allSeats[1]);
    assigned.white.side = "w";
    assigned.black.side = "b";

    this.whiteSessionId = assigned.white.sessionId;
    this.blackSessionId = assigned.black.sessionId;

    this.chess = new Chess();
    this.status = "playing";
    this.whiteMs = this.timeControlMinutes * 60 * 1000;
    this.blackMs = this.timeControlMinutes * 60 * 1000;
    this.lastTickAt = Date.now();
    this.moveCount = 0;
    this.lastMoveFrom = null;
    this.lastMoveTo = null;
    this.lastMovePromotion = null;
    this.capturedWhite = [];
    this.capturedBlack = [];
    this.drawOfferBySessionId = null;

    this.lock();
    this.startClockLoop();

    for (const client of this.clients) {
      client.send("match_start", this.buildStatePayload(client.sessionId));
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
          const blackSeat = this.getSeatBySide("b");
          this.finishMatch(
            blackSeat?.playerId ?? null,
            "b",
            "Time's Up"
          );
          return;
        }
      } else {
        this.blackMs = Math.max(0, this.blackMs - elapsed);
        if (this.blackMs <= 0) {
          const whiteSeat = this.getSeatBySide("w");
          this.finishMatch(
            whiteSeat?.playerId ?? null,
            "w",
            "Time's Up"
          );
          return;
        }
      }

      this.broadcast("clock_sync", {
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

  private handleMove(
    client: Client,
    payload: { from?: string; to?: string; promotion?: string }
  ): void {
    if (this.status !== "playing") {
      client.send("error", { message: "Match is not active." });
      return;
    }

    const seat = this.seats.get(client.sessionId);
    if (!seat || !seat.side) return;

    const currentTurn = this.chess.turn();
    if (seat.side !== currentTurn) {
      client.send("error", { message: "It is not your turn." });
      return;
    }

    const from = String(payload?.from || "").toLowerCase();
    const to = String(payload?.to || "").toLowerCase();
    const promotion = payload?.promotion
      ? String(payload.promotion).toLowerCase()
      : undefined;

    // Deduct elapsed clock up to the exact moment the move arrived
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
      client.send("error", { message: "Illegal chess move." });
      client.send("room_state", this.buildStatePayload(client.sessionId));
      return;
    }

    if (!result) {
      client.send("error", { message: "Illegal chess move." });
      client.send("room_state", this.buildStatePayload(client.sessionId));
      return;
    }

    this.moveCount += 1;
    this.lastMoveFrom = result.from;
    this.lastMoveTo = result.to;
    this.lastMovePromotion = result.promotion ?? null;
    this.drawOfferBySessionId = null;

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

    this.broadcast("move_applied", {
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

    // Server-authoritative game-over checks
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

  private handleResign(client: Client): void {
    if (this.status !== "playing") return;
    const seat = this.seats.get(client.sessionId);
    if (!seat || !seat.side) return;
    const oppSide: SideCode = seat.side === "w" ? "b" : "w";
    const opp = this.getSeatBySide(oppSide);
    this.finishMatch(opp?.playerId ?? null, oppSide, "Resignation");
  }

  private handleDrawOffer(client: Client): void {
    if (this.status !== "playing") return;
    if (this.drawOfferBySessionId) return;
    const seat = this.seats.get(client.sessionId);
    if (!seat) return;

    this.drawOfferBySessionId = client.sessionId;
    this.broadcast(
      "draw_offered",
      {
        byPlayerId: seat.playerId,
        byUsername: seat.username,
      },
      { except: client }
    );
  }

  private handleDrawResponse(client: Client, accept: boolean): void {
    if (this.status !== "playing") return;
    if (!this.drawOfferBySessionId) return;
    if (this.drawOfferBySessionId === client.sessionId) return;

    this.drawOfferBySessionId = null;
    if (accept) {
      this.finishMatch(null, null, "Draw Agreed");
    } else {
      this.broadcast("draw_declined", {});
    }
  }

  private finishMatch(
    winnerId: string | null,
    winnerSide: SideCode | null,
    reason: string
  ): void {
    if (this.status === "finished") return;
    this.status = "finished";
    this.stopClockLoop();
    this.winnerId = winnerId;
    this.winnerSide = winnerSide;
    this.endReason = reason;
    this.drawOfferBySessionId = null;

    this.broadcast("match_over", {
      winnerId,
      winnerSide,
      reason,
      entryFee: this.entryFee,
      winPrize: this.winPrize,
      fen: this.chess.fen(),
      whiteMs: this.whiteMs,
      blackMs: this.blackMs,
    });
  }

  async onLeave(client: Client, code: number): Promise<void> {
    const seat = this.seats.get(client.sessionId);
    if (!seat) return;

    // Waiting lobby: remove seat immediately so room closes or waits cleanly
    if (this.status === "waiting") {
      this.seats.delete(client.sessionId);
      return;
    }

    if (this.status === "finished") {
      seat.connected = false;
      return;
    }

    // Voluntary leave during live match = immediate resign
    if (code === CloseCode.CONSENTED) {
      seat.connected = false;
      this.handleResign(client);
      return;
    }

    // Unexpected connection drop -> 45-second reconnection grace window
    seat.connected = false;
    this.broadcast(
      "opponent_disconnected",
      {
        playerId: seat.playerId,
        graceSeconds: RECONNECT_GRACE_SECONDS,
      },
      { except: client }
    );

    try {
      const reconnectedClient = await this.allowReconnection(
        client,
        RECONNECT_GRACE_SECONDS
      );
      seat.connected = true;
      this.broadcast(
        "opponent_reconnected",
        { playerId: seat.playerId },
        { except: reconnectedClient }
      );
      reconnectedClient.send(
        "room_state",
        this.buildStatePayload(reconnectedClient.sessionId)
      );
    } catch {
      // Grace period expired without reconnection -> opponent wins
      if (this.status === "playing" && seat.side) {
        const oppSide: SideCode = seat.side === "w" ? "b" : "w";
        const opp = this.getSeatBySide(oppSide);
        this.finishMatch(
          opp?.playerId ?? null,
          oppSide,
          "Opponent Disconnected"
        );
      }
    }
  }

  onDispose(): void {
    this.stopClockLoop();
    if (this.isPrivateRoom) {
      activePrivateCodes.delete(this.roomId);
    }
  }

  private getSeatBySide(side: SideCode): PlayerSeat | null {
    const sid = side === "w" ? this.whiteSessionId : this.blackSessionId;
    return sid ? this.seats.get(sid) ?? null : null;
  }

  private serializeSeat(seat: PlayerSeat | null) {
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

  private buildStatePayload(forSessionId: string) {
    const me = this.seats.get(forSessionId) ?? null;
    const white = this.getSeatBySide("w");
    const black = this.getSeatBySide("b");

    return {
      roomId: this.roomId,
      isPrivate: this.isPrivateRoom,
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
      mySide: me?.side ?? null,
      white: this.serializeSeat(white),
      black: this.serializeSeat(black),
      drawOfferByPlayerId: this.drawOfferBySessionId
        ? this.seats.get(this.drawOfferBySessionId)?.playerId ?? null
        : null,
      winnerId: this.winnerId,
      winnerSide: this.winnerSide,
      endReason: this.endReason,
    };
  }
}

export class OnlineChessRoom extends ChessRoom {
  override onCreate(options: ChessJoinOptions): void {
    this.isPrivateRoom = false;
    super.onCreate(options);
  }
}

export class PrivateChessRoom extends ChessRoom {
  override onCreate(options: ChessJoinOptions): void {
    this.isPrivateRoom = true;
    this.roomId = generateSixCharCode();
    this.setPrivate(true);
    super.onCreate(options);
  }
}
