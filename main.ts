// Pump.fun 6H paper sprint bot (v1: broad momentum).
// Protocol: agent-fun/replay/v2. Reads hello/batch/done lines on stdin,
// replies to every batch with orders on stdout. Deterministic: no clock,
// no randomness; decisions depend only on the event stream.
import { createInterface } from "node:readline";

type Coin = {
  mint: string;
  createPrice: number; // lamports per token unit at creation
  price: number; // latest mark price, lamports per token unit
  prevMultiple: number; // price / createPrice before the latest trade
  multiple: number; // price / createPrice now
  buyers: Set<string>;
  realReserve: number; // lamports of real SOL reserve
  lastSlot: number;
  complete: boolean;
};

type Position = {
  mint: string;
  entrySlot: number;
  addedOn: boolean;
};

const LAMPORTS = 1_000_000_000;
const ENTRY_MULTIPLE = 2.2; // fresh cross up through 2.2x creation price
const MIN_BUYERS = 3;
const TARGET_SOL = 0.35;
const TAKE_PROFIT = 0.25;
const STOP_LOSS = -0.12;
const TIME_STOP_SLOTS = 200;
const MAX_OPEN = 5;

const coins = new Map<string, Coin>();
const positions = new Map<string, Position>();
const traded = new Set<string>(); // one round trip per coin
let orderSeq = 0;
let cash = 10 * LAMPORTS;

function priceOf(virtualQuote: string, virtualToken: string): number {
  const q = Number(virtualQuote);
  const t = Number(virtualToken);
  return t > 0 ? q / t : 0;
}

function handleEvent(ev: any, slot: number): void {
  if (ev.event === "CreateEvent") {
    const p = priceOf(ev.virtual_quote_reserves, ev.virtual_token_reserves);
    if (p > 0 && !coins.has(ev.mint)) {
      coins.set(ev.mint, {
        mint: ev.mint,
        createPrice: p,
        price: p,
        prevMultiple: 1,
        multiple: 1,
        buyers: new Set(),
        realReserve: 0,
        lastSlot: slot,
        complete: false,
      });
    }
    return;
  }
  if (ev.event === "CompleteEvent") {
    const c = coins.get(ev.mint);
    if (c) c.complete = true;
    return;
  }
  if (ev.event === "TradeEvent") {
    let c = coins.get(ev.mint);
    if (!c) {
      // Coin created before the window: anchor on its first seen price.
      const p = priceOf(ev.virtual_quote_reserves, ev.virtual_token_reserves);
      if (!(p > 0)) return;
      c = {
        mint: ev.mint,
        createPrice: p,
        price: p,
        prevMultiple: 1,
        multiple: 1,
        buyers: new Set(),
        realReserve: Number(ev.real_quote_reserves ?? 0),
        lastSlot: slot,
        complete: false,
      };
      coins.set(ev.mint, c);
    }
    const p = priceOf(ev.virtual_quote_reserves, ev.virtual_token_reserves);
    if (p > 0) {
      c.prevMultiple = c.multiple;
      c.price = p;
      c.multiple = p / c.createPrice;
    }
    c.realReserve = Number(ev.real_quote_reserves ?? c.realReserve);
    c.lastSlot = slot;
    if (ev.is_buy) c.buyers.add(ev.user);
  }
}

function decide(batch: any): any[] {
  const slot: number = batch.slot;
  const orders: any[] = [];
  const account = batch.account ?? { cash_lamports: String(cash), positions: [] };
  cash = Number(account.cash_lamports);
  const held = new Map<string, any>();
  for (const pos of account.positions ?? []) held.set(pos.mint, pos);
  // Drop local position records the account no longer holds.
  for (const mint of [...positions.keys()]) {
    if (!held.has(mint)) positions.delete(mint);
  }

  // Exits first: take profit, stop loss, or time stop.
  for (const [mint, pos] of positions) {
    const heldPos = held.get(mint);
    const coin = coins.get(mint);
    if (!heldPos || !coin) continue;
    const tokens = Number(heldPos.token_amount);
    const cost = Number(heldPos.cost_lamports);
    if (!(tokens > 0) || !(cost > 0)) continue;
    const avgCost = cost / tokens;
    const pnl = coin.price / avgCost - 1;
    const heldSlots = slot - pos.entrySlot;
    if (pnl >= TAKE_PROFIT || pnl <= STOP_LOSS || heldSlots >= TIME_STOP_SLOTS || coin.complete) {
      orders.push({
        side: "sell",
        client_id: `s${orderSeq++}`,
        mint,
        token_amount: String(heldPos.token_amount),
        max_slippage_bps: 3000,
      });
      positions.delete(mint);
    }
  }

  // Entries: fresh cross through the momentum multiple with buyer breadth.
  const candidates = [...coins.values()]
    .filter(
      (c) =>
        !c.complete &&
        !traded.has(c.mint) &&
        !positions.has(c.mint) &&
        c.prevMultiple < ENTRY_MULTIPLE &&
        c.multiple >= ENTRY_MULTIPLE &&
        c.buyers.size >= MIN_BUYERS &&
        slot - c.lastSlot <= 2,
    )
    .sort((a, b) => b.multiple - a.multiple || (a.mint < b.mint ? -1 : 1));

  for (const c of candidates) {
    if (positions.size >= MAX_OPEN || orders.length >= 16) break;
    const cap = Math.floor(c.realReserve * 0.009); // stay under 1% of reserve
    const size = Math.min(Math.floor(TARGET_SOL * LAMPORTS), cap, Math.floor(cash * 0.5));
    if (size < 0.02 * LAMPORTS) continue;
    orders.push({
      side: "buy",
      client_id: `b${orderSeq++}`,
      mint: c.mint,
      quote_lamports: String(size),
      max_slippage_bps: 2000,
    });
    positions.set(c.mint, { mint: c.mint, entrySlot: slot, addedOn: false });
    traded.add(c.mint);
    cash -= size;
  }
  return orders;
}

const rl = createInterface({ input: process.stdin });
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.type === "hello") {
    cash = Number(msg.capital?.lamports ?? cash);
    return;
  }
  if (msg.type === "done") return;
  if (msg.type === "batch") {
    for (const ev of msg.events ?? []) handleEvent(ev, msg.slot);
    for (const mark of msg.marks ?? []) {
      const c = coins.get(mark.mint);
      if (!c) continue;
      const p = priceOf(mark.virtual_quote_reserves, mark.virtual_token_reserves);
      if (p > 0) {
        c.prevMultiple = c.multiple;
        c.price = p;
        c.multiple = p / c.createPrice;
      }
      c.realReserve = Number(mark.real_quote_reserves ?? c.realReserve);
    }
    const orders = decide(msg);
    process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n");
  }
});
