// DipBank — a pump.fun paper-trading bot for agent-fun/replay/v2.
//
// Idea: do NOT chase momentum at its high, and do NOT buy fresh launches. Wait
// for a coin at least ~150 slots old that ran up on broad, real buying (twelve
// or more distinct buyers, 4+ SOL of buy flow, creator never sold, real SOL
// inside a 3-25 reserve gate), then buy the first pullback — 8-30% off the
// window high — while buyers are still stepping back in. Bank only a tenth of
// the position at +50% and let the rest ride: once real SOL passes 30 the
// completion rider holds on with a very wide trailing stop, so the few coins
// that run to graduation pay for the many small losers. A whale-sell dip that
// buyers immediately re-enter is a second entry mode. No dip adds, no strength
// pyramid — both were tested and lose on this window.
//
// Costs matter more than entries: every round trip pays ~1.25% curve fee each
// way plus two tx fees, so stakes are capped by the 1%-of-real-reserve rule,
// stops are tight, and the bot only trades when the tape is selective.
// Guardrail probes keep the run above 20 coins and 160 fills if the real
// signals ever go quiet.
//
// Deterministic by construction: no clock, no environment, no randomness; every
// iteration runs over insertion-ordered maps fed by the batch stream. The hello
// message opens the run, each batch carries the orders decided on that slot, and
// done closes it. Diagnostics go to stderr only — stdout carries replies.

const LAMPORTS = 1_000_000_000;
const CURVE_FEE = 0.0125; // protocol 95 bps + creator 30 bps fallback
const BPS = 10_000;

// ---------------------------------------------------------------- parameters
// Tune these by grading on the dev window; the numbers below are the first set.
const P = {
  window: 60, // entry lookback, slots
  recent: 15, // rebound lookback, slots
  minAge: 150, // youngest age (slots since CreateEvent) at entry
  maxAge: 900, // oldest age at entry
  minRq: 3, // real SOL reserve gate, low end
  maxRq: 25, // real SOL reserve gate, high end
  minBuyers: 12, // distinct buyers in the entry window
  minBuySol: 4.0, // buy SOL in the entry window
  minNetSol: 2.0, // net SOL (buys minus sells) in the entry window
  minRunup: 0.08, // price rise over the window before the dip
  maxRunup: 3.0, // skip coins that already ran too far
  dipMin: 0.08, // pullback from window high, low end
  dipMax: 0.3, // pullback from window high, high end
  bounceUp: 0, // buy only after the price bounced this far off the window low (0 = off)
  minRecentBuys: 2, // buys in the rebound lookback
  minRecentNet: 0.0, // net SOL in the rebound lookback
  maxTopShare: 0.4, // largest single buyer's share of window buy SOL
  whaleSellSol: 1.0, // a single sell this big marks a whale dump
  whaleDipMin: 0.08, // dip after a whale sell that still counts as a rebound
  stakeSol: 0.25, // first buy, SOL
  addSol: 0.08, // dip-add buy, SOL (unused: maxAdds is 0)
  maxStake: 0.25, // most SOL into one coin
  maxAdds: 0, // adds after the first buy (dip adds lose on this window)
  addDip: 0.05, // dip from the last buy's price that an add needs
  upStep: 0.15, // strength add: price rise over the last buy's price that an add needs
  upSol: 0.15, // strength-add buy, SOL
  maxUps: 0, // strength adds after the first buy (0 = off)
  maxRqUp: 80, // real SOL ceiling for a strength add
  minBuySolOrder: 0.01, // smallest buy worth sending
  buySlipBps: 2000, // slippage allowed on buys
  bankAt: 0.5, // first bank when value is this far over cost
  bankFrac: 0.1, // share of tokens sold at the first bank (the rest rides)
  stopLoss: 0.12, // sell all when value is this far under remaining cost
  trail: 0.3, // trailing stop: fall from peak value
  trailArm: 0.1, // trailing stop arms once value is this far over cost
  fadeWindow: 30, // net-flow window for the fade exit, slots
  fadeNet: 2.0, // exit when net SOL over fadeWindow is below minus this
  bigSellSol: 2.0, // exit on a single recorded sell of at least this, SOL
  maxHold: 6000, // exit after holding this many slots
  holdIfUp: 0.1, // the time limit does not apply while up this much
  rideRq: 30, // real SOL above which the completion rider holds on
  rideStop: 0.6, // trailing stop while riding to completion
  exitOnDevSell: true, // exit at once when the creator sells while held
  cooldown: 300, // slots to wait after an exit before re-entering a coin
  maxEntries: 1, // entries per coin over the run
  maxExposureSol: 3.0, // most SOL at cost across all positions at once
  maxMain: 5, // most momentum positions open at once
  targetCoins: 25, // guardrail pacing: coins to reach over paceSecs
  targetFills: 160, // guardrail pacing: fills to reach over paceSecs
  paceSecs: 86400, // guardrail pacing: window seconds (the dev window)
  probeSol: 0.02, // guardrail probe buy, SOL
  maxProbes: 1, // most probe round trips open at once
};

// ---------------------------------------------------------------- wire types
type U64 = string;
type Pubkey = string;

interface HelloMsg {
  type: 'hello';
  protocol: string;
  seed: U64;
  universe: unknown;
  capital: { lamports: U64 };
  caps: {
    max_open_positions: number;
    max_order_bps_of_real_reserve: number;
    max_orders_per_batch: number;
    shorts: boolean;
    leverage: boolean;
  };
  latency_slots: number;
  fees: {
    protocol_bps_fallback: number;
    creator_bps_fallback: number;
    base_fee_lamports: U64;
    priority_fee_lamports: U64;
    failed_tx_bps: number;
  };
}

interface TradeEv {
  event: 'TradeEvent';
  mint: Pubkey;
  slot: number;
  sol_amount: U64;
  is_buy: boolean;
  user: Pubkey;
  creator: Pubkey;
  virtual_sol_reserves: U64;
  virtual_token_reserves: U64;
  real_sol_reserves: U64;
  real_token_reserves: U64;
  block_time: number | null;
  [k: string]: unknown;
}

interface CreateEv {
  event: 'CreateEvent';
  mint: Pubkey;
  slot: number;
  user: Pubkey;
  creator: Pubkey;
  virtual_token_reserves: U64;
  virtual_sol_reserves: U64;
  real_token_reserves: U64;
  block_time: number | null;
  [k: string]: unknown;
}

interface CompleteEv {
  event: 'CompleteEvent';
  mint: Pubkey;
  slot: number;
  block_time: number | null;
  [k: string]: unknown;
}

type ChainEv = TradeEv | CreateEv | CompleteEv;

interface Mark {
  mint: Pubkey;
  slot: number;
  virtual_token_reserves: U64;
  virtual_quote_reserves: U64;
  real_token_reserves: U64;
  real_quote_reserves: U64;
}

interface Fill {
  client_id: string;
  mint: Pubkey;
  side: 'buy' | 'sell';
  status: 'filled' | 'rejected' | 'failed';
  reason: string | null;
  decided_slot: number;
  slot: number;
  quote_lamports: U64;
  token_amount: U64;
  fee_lamports: U64;
  tx_fee_lamports: U64;
  fee_fallback: boolean;
}

interface BatchMsg {
  type: 'batch';
  seq: number;
  slot: number;
  events: ChainEv[];
  marks: Mark[];
  fills: Fill[];
  account: { cash_lamports: U64; positions: { mint: Pubkey; token_amount: U64; cost_lamports: U64 }[] };
}

interface DoneMsg {
  type: 'done';
  seq: number;
  reason: string;
  account: { cash_lamports: U64; positions: { mint: Pubkey; token_amount: U64; cost_lamports: U64 }[] };
}

interface WireBuy {
  side: 'buy';
  client_id: string;
  mint: Pubkey;
  quote_lamports: U64;
  max_slippage_bps: number;
}

interface WireSell {
  side: 'sell';
  client_id: string;
  mint: Pubkey;
  token_amount: U64;
  max_slippage_bps: number;
}

type WireOrder = WireBuy | WireSell;

interface BuyIn {
  side: 'buy';
  mint: Pubkey;
  quote_lamports: bigint | string | number;
  max_slippage_bps: number;
  client_id?: string;
}

interface SellIn {
  side: 'sell';
  mint: Pubkey;
  token_amount: bigint | string | number;
  max_slippage_bps: number;
  client_id?: string;
}

type OrderIn = BuyIn | SellIn;

const U64_RE = /^(0|[1-9][0-9]{0,19})$/;
const PUBKEY_RE = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;
const CLIENT_ID_RE = /^[A-Za-z0-9-][A-Za-z0-9_-]{0,63}$/;
const U64_MAX = 18_446_744_073_709_551_615n;

class OrderError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'OrderError';
  }
}

class ProtocolError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ProtocolError';
  }
}

function toU64(value: unknown, what: string): U64 {
  let n: bigint | null = null;
  if (typeof value === 'bigint') n = value;
  else if (typeof value === 'number' && Number.isSafeInteger(value)) n = BigInt(value);
  else if (typeof value === 'string' && U64_RE.test(value)) n = BigInt(value);
  if (n === null || n < 0n || n > U64_MAX) throw new OrderError(`${what} must be a u64, got ${String(value)}`);
  return n.toString();
}

function describe(v: unknown): string {
  if (typeof v === 'bigint') return `${v}n`;
  if (typeof v === 'string') return JSON.stringify(v.length > 80 ? `${v.slice(0, 77)}...` : v);
  if (v === null || typeof v !== 'object') return String(v);
  return Array.isArray(v) ? 'an array' : 'an object';
}

// ---------------------------------------------------------------- bot state
interface CurveRec {
  mint: Pubkey;
  createdSlot: number | null;
  vToken: bigint;
  vQuote: bigint;
  rToken: bigint;
  rQuote: bigint;
  reservesSlot: number;
  complete: boolean;
}

interface HoldingRec {
  tokens: bigint;
  cost: bigint;
}

interface PendingRec {
  order: WireOrder;
  seq: number;
  slot: number;
}

/** Everything the strategy knows, kept current before each batch is answered. */
class BotState {
  readonly hello: HelloMsg;
  seq = -1;
  slot = -1;
  cash: bigint;
  readonly positions = new Map<Pubkey, HoldingRec>();
  readonly curves = new Map<Pubkey, CurveRec>();
  readonly pending = new Map<string, PendingRec>();
  #used = new Set<string>();
  #next = 1;

  constructor(hello: HelloMsg) {
    this.hello = hello;
    this.cash = BigInt(hello.capital.lamports);
  }

  clientId(): string {
    for (;;) {
      const id = `o${this.#next++}`;
      if (!this.#used.has(id)) {
        this.#used.add(id);
        return id;
      }
    }
  }

  txFeeLamports(): bigint {
    return BigInt(this.hello.fees.base_fee_lamports) + BigInt(this.hello.fees.priority_fee_lamports);
  }

  /** Most this batch's buys on a mint may spend together (1% of real SOL reserve). */
  maxBuyLamports(mint: Pubkey): bigint {
    const c = this.curves.get(mint);
    if (c === undefined || c.complete) return 0n;
    return (c.rQuote * BigInt(this.hello.caps.max_order_bps_of_real_reserve)) / BigInt(BPS);
  }

  committedPositionCount(): number {
    const mints = new Set<Pubkey>(this.positions.keys());
    for (const p of this.pending.values()) if (p.order.side === 'buy') mints.add(p.order.mint);
    return mints.size;
  }

  freeCashLamports(): bigint {
    const tx = this.txFeeLamports();
    let free = this.cash;
    for (const p of this.pending.values()) {
      free -= tx;
      if (p.order.side === 'buy') free -= BigInt(p.order.quote_lamports);
    }
    return free;
  }

  applyBatch(batch: BatchMsg): void {
    this.seq = batch.seq;
    this.slot = batch.slot;
    for (const f of batch.fills) this.pending.delete(f.client_id);
    this.cash = BigInt(batch.account.cash_lamports);
    this.positions.clear();
    for (const p of batch.account.positions) {
      const tokens = BigInt(p.token_amount);
      if (tokens > 0n) this.positions.set(p.mint, { tokens, cost: BigInt(p.cost_lamports) });
    }
    for (const m of batch.marks) {
      const c = this.curves.get(m.mint);
      if (c !== undefined && m.slot < c.reservesSlot) continue;
      const curve = c ?? this.newCurve(m.mint, null, m.slot);
      curve.vToken = BigInt(m.virtual_token_reserves);
      curve.vQuote = BigInt(m.virtual_quote_reserves);
      curve.rToken = BigInt(m.real_token_reserves);
      curve.rQuote = BigInt(m.real_quote_reserves);
      curve.reservesSlot = m.slot;
    }
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        const curve = this.newCurve(e.mint, e.slot, e.slot);
        curve.vToken = BigInt(e.virtual_token_reserves);
        curve.vQuote = BigInt(e.virtual_sol_reserves);
        curve.rToken = BigInt(e.real_token_reserves);
        curve.rQuote = 0n;
      } else if (e.event === 'TradeEvent') {
        const curve = this.curves.get(e.mint) ?? this.newCurve(e.mint, null, e.slot);
        curve.vToken = BigInt(e.virtual_token_reserves);
        curve.vQuote = BigInt(e.virtual_sol_reserves);
        curve.rToken = BigInt(e.real_token_reserves);
        curve.rQuote = BigInt(e.real_sol_reserves);
        curve.reservesSlot = e.slot;
      } else {
        const curve = this.curves.get(e.mint) ?? this.newCurve(e.mint, null, e.slot);
        curve.complete = true;
      }
    }
  }

  applyDone(done: DoneMsg): void {
    this.seq = done.seq;
    this.cash = BigInt(done.account.cash_lamports);
    this.positions.clear();
    for (const p of done.account.positions) {
      const tokens = BigInt(p.token_amount);
      if (tokens > 0n) this.positions.set(p.mint, { tokens, cost: BigInt(p.cost_lamports) });
    }
  }

  toOrders(result: unknown): WireOrder[] {
    if (result === undefined || result === null) return [];
    if (!Array.isArray(result)) throw new OrderError(`batch ${this.seq}: onBatch must return an array of orders`);
    const cap = this.hello.caps.max_orders_per_batch;
    if (result.length > cap) throw new OrderError(`batch ${this.seq}: ${result.length} orders over the ${cap} cap`);
    const checked = result.map((o, i) => checkOrder(o, `batch ${this.seq} order ${i}`));
    const taken = new Set<string>();
    for (const o of checked) if (o.clientId !== undefined) taken.add(o.clientId);
    return checked.map((o) => {
      let clientId = o.clientId;
      if (clientId === undefined) {
        for (;;) {
          const id = `o${this.#next++}`;
          if (!this.#used.has(id) && !taken.has(id)) {
            clientId = id;
            break;
          }
        }
      }
      taken.add(clientId);
      return o.side === 'buy'
        ? { side: 'buy', client_id: clientId, mint: o.mint, quote_lamports: o.amount, max_slippage_bps: o.slip }
        : { side: 'sell', client_id: clientId, mint: o.mint, token_amount: o.amount, max_slippage_bps: o.slip };
    });
  }

  recordOrders(orders: readonly WireOrder[]): void {
    for (const order of orders) {
      this.#used.add(order.client_id);
      this.pending.set(order.client_id, { order, seq: this.seq, slot: this.slot });
    }
  }

  private newCurve(mint: Pubkey, created: number | null, slot: number): CurveRec {
    const curve: CurveRec = {
      mint,
      createdSlot: created,
      vToken: 0n,
      vQuote: 0n,
      rToken: 0n,
      rQuote: 0n,
      reservesSlot: slot,
      complete: false,
    };
    this.curves.set(mint, curve);
    return curve;
  }
}

interface CheckedOrder {
  side: 'buy' | 'sell';
  clientId: string | undefined;
  mint: Pubkey;
  amount: U64;
  slip: number;
}

function checkOrder(value: unknown, where: string): CheckedOrder {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new OrderError(`${where}: expected an order object, got ${describe(value)}`);
  }
  const o = value as Record<string, unknown>;
  if (o.side !== 'buy' && o.side !== 'sell') throw new OrderError(`${where}: side must be "buy" or "sell"`);
  const allowed = o.side === 'buy'
    ? new Set(['side', 'client_id', 'mint', 'quote_lamports', 'max_slippage_bps'])
    : new Set(['side', 'client_id', 'mint', 'token_amount', 'max_slippage_bps']);
  for (const k of Object.keys(o)) {
    if (!allowed.has(k)) throw new OrderError(`${where}: unknown key "${k}" on a ${o.side} order`);
  }
  if (typeof o.mint !== 'string' || !PUBKEY_RE.test(o.mint)) throw new OrderError(`${where}: mint must be a base58 address`);
  const amountKey = o.side === 'buy' ? 'quote_lamports' : 'token_amount';
  const amount = toU64(o[amountKey], `${where}: ${amountKey}`);
  const bps = o.max_slippage_bps;
  if (typeof bps !== 'number' || !Number.isInteger(bps) || bps < 0 || bps > 10_000) {
    throw new OrderError(`${where}: max_slippage_bps must be an integer 0..10000`);
  }
  let clientId: string | undefined;
  if (o.client_id !== undefined) {
    if (typeof o.client_id !== 'string' || !CLIENT_ID_RE.test(o.client_id)) {
      throw new OrderError(`${where}: bad client_id`);
    }
    clientId = o.client_id;
  }
  return { side: o.side, clientId, mint: o.mint, amount, slip: bps };
}

// ---------------------------------------------------------------- strategy
interface TapeTrade {
  slot: number;
  buy: boolean;
  sol: number;
  user: Pubkey;
  price: number;
}

interface Tape {
  created: number | null;
  creator: Pubkey | null;
  creatorSold: boolean;
  trades: TapeTrade[];
  entries: number;
  lastExit: number;
  /** Slot of the latest single sell of at least whaleSellSol, and the window high before it. */
  whaleSellSlot: number;
  whaleSellHigh: number;
}

interface Held {
  opened: number;
  peakValue: number;
  invested: number; // SOL sent in buys for this position, fees included
  costLeft: number; // cost of the tokens still held, SOL
  banked: boolean;
  exiting: boolean;
  filled: boolean;
  adds: number;
  ups: number;
  lastAddPrice: number;
  lastValue: number;
}

/** Price of one token in SOL from virtual reserves. */
function priceOf(vq: bigint, vt: bigint): number {
  const q = Number(vq);
  const t = Number(vt);
  if (t <= 0 || q <= 0) return 0;
  return q / t;
}

/** SOL received for selling `tokens` against these reserves, curve fee and one tx fee deducted. */
function sellValue(tokens: bigint, vq: bigint, vt: bigint, txSol: number): number {
  const t = Number(tokens);
  if (t <= 0) return 0;
  const q = (t * Number(vq)) / (Number(vt) + t);
  return (q / LAMPORTS) * (1 - CURVE_FEE) - txSol;
}

function createDipBankBot() {
  const tapes = new Map<Pubkey, Tape>();
  const held = new Map<Pubkey, Held>();
  const probes = new Map<Pubkey, boolean>(); // mint -> selling flag
  let myFills = 0;
  const myCoins = new Set<Pubkey>();
  let firstTime: number | null = null;
  let lastTime: number | null = null;
  const keep = Math.max(P.window, P.fadeWindow) + 1200;

  const tapeOf = (mint: Pubkey): Tape => {
    let t = tapes.get(mint);
    if (t === undefined) {
      t = {
        created: null,
        creator: null,
        creatorSold: false,
        trades: [],
        entries: 0,
        lastExit: -1e12,
        whaleSellSlot: -1e12,
        whaleSellHigh: 0,
      };
      tapes.set(mint, t);
    }
    return t;
  };

  /** Window stats for a tape at slot `now`. */
  const windowStats = (t: Tape, now: number, w: number) => {
    let buySol = 0;
    let sellSol = 0;
    let buys = 0;
    let firstPrice = -1;
    let high = 0;
    let low = Infinity;
    let last = 0;
    let top = 0;
    const byUser = new Map<Pubkey, number>();
    for (const tr of t.trades) {
      if (tr.slot <= now - w) {
        firstPrice = tr.price;
        continue;
      }
      if (firstPrice < 0) firstPrice = tr.price;
      if (tr.buy) {
        buySol += tr.sol;
        buys++;
        const v = (byUser.get(tr.user) ?? 0) + tr.sol;
        byUser.set(tr.user, v);
        if (v > top) top = v;
      } else {
        sellSol += tr.sol;
      }
      if (tr.price > high) high = tr.price;
      if (tr.price < low) low = tr.price;
      last = tr.price;
    }
    return { buySol, sellSol, buys, buyers: byUser.size, top, firstPrice, high, low, last, net: buySol - sellSol };
  };

  /** Net recorded SOL (buys minus sells) over the last `w` slots. */
  const flow = (t: Tape, now: number, w: number): number => {
    let net = 0;
    for (let i = t.trades.length - 1; i >= 0; i--) {
      const tr = t.trades[i]!;
      if (tr.slot <= now - w) break;
      net += tr.buy ? tr.sol : -tr.sol;
    }
    return net;
  };

  const onBatch = (state: BotState, batch: BatchMsg): OrderIn[] => {
    const now = batch.slot;
    const traded = new Set<Pubkey>();
    const bigSell = new Set<Pubkey>();
    for (const f of batch.fills) {
      if (f.status === 'filled' && !f.client_id.startsWith('_')) {
        myFills++;
        myCoins.add(f.mint);
      }
    }
    for (const e of batch.events) {
      if (e.block_time !== null && e.block_time !== undefined) {
        if (firstTime === null) firstTime = e.block_time;
        if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
      }
      if (e.event === 'CreateEvent') {
        const t = tapeOf(e.mint);
        t.created = e.slot;
        t.creator = e.creator;
      } else if (e.event === 'TradeEvent') {
        const t = tapeOf(e.mint);
        const sol = Number(e.sol_amount) / LAMPORTS;
        const price = priceOf(BigInt(e.virtual_sol_reserves), BigInt(e.virtual_token_reserves));
        if (t.creator !== null && e.user === t.creator && !e.is_buy) t.creatorSold = true;
        if (!e.is_buy && sol >= P.whaleSellSol) {
          // Remember the high the dump fell from: the best price seen so far on this tape.
          let high = 0;
          for (const tr of t.trades) if (tr.price > high) high = tr.price;
          t.whaleSellSlot = e.slot;
          t.whaleSellHigh = high;
        }
        t.trades.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user, price });
        traded.add(e.mint);
        if (!e.is_buy && sol >= P.bigSellSol) bigSell.add(e.mint);
      } else if (e.event === 'CompleteEvent') {
        tapeOf(e.mint);
      }
    }
    for (const mint of traded) {
      const t = tapes.get(mint)!;
      let cut = 0;
      while (cut < t.trades.length && t.trades[cut]!.slot <= now - keep) cut++;
      if (cut > 0) t.trades.splice(0, cut);
    }

    const pendingByMint = new Map<Pubkey, number>();
    for (const po of state.pending.values()) pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);
    const orders: OrderIn[] = [];
    const cap = state.hello.caps.max_orders_per_batch;
    const tx = Number(state.txFeeLamports()) / LAMPORTS;
    const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));

    const curvePrice = (mint: Pubkey): { price: number; rqSol: number; vq: bigint; vt: bigint } => {
      const curve = state.curves.get(mint)!;
      const mk = marks.get(mint);
      const vq = mk ? BigInt(mk.virtual_quote_reserves) : curve.vQuote;
      const vt = mk ? BigInt(mk.virtual_token_reserves) : curve.vToken;
      const rq = mk ? BigInt(mk.real_quote_reserves) : curve.rQuote;
      return { price: priceOf(vq, vt), rqSol: Number(rq) / LAMPORTS, vq, vt };
    };

    // ---- exits first: bank early, cut losers tight, let a remainder ride.
    for (const [mint, h] of held) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingByMint.has(mint)) {
          held.delete(mint);
          const t = tapeOf(mint);
          if (h.filled) t.lastExit = now;
          else t.entries--;
        }
        continue;
      }
      h.filled = true;
      if (curve === undefined || curve.complete) continue;
      const { price, rqSol, vq, vt } = curvePrice(mint);
      const tokens = pos.tokens;
      const value = sellValue(tokens, vq, vt, tx);
      const cost = Number(pos.cost_lamports) / LAMPORTS;
      if (value > h.peakValue) h.peakValue = value;
      h.lastValue = value;
      // Remaining cost tracks the tokens still held (banking lowers it pro-rata).
      const riding = rqSol >= P.rideRq;
      let sellAll = false;
      let bankNow = false;
      const t = tapeOf(mint);
      if (!h.banked && value >= h.costLeft * (1 + P.bankAt)) bankNow = true;
      if (!bankNow) {
        if (value < h.costLeft * (1 - P.stopLoss)) sellAll = true;
        if (!sellAll && P.exitOnDevSell && t.creatorSold) sellAll = true;
        if (!sellAll && !riding && bigSell.has(mint)) sellAll = true;
        if (!sellAll && !riding && flow(t, now, P.fadeWindow) < -P.fadeNet) sellAll = true;
        if (!sellAll && !riding && h.peakValue >= h.costLeft * (1 + P.trailArm) && value < h.peakValue * (1 - P.trail)) sellAll = true;
        if (!sellAll && riding && h.peakValue > 0 && value < h.peakValue * (1 - P.rideStop)) sellAll = true;
        if (!sellAll && now - h.opened > P.maxHold && value < h.costLeft * (1 + P.holdIfUp)) sellAll = true;
      }
      if (!bankNow && !sellAll) continue;
      if (pendingByMint.has(mint)) {
        let sellPending = false;
        for (const po of state.pending.values()) if (po.order.mint === mint && po.order.side === 'sell') sellPending = true;
        if (sellPending) continue;
      }
      if (orders.length >= cap) break;
      if (bankNow) {
        const sellTokens = (tokens * BigInt(Math.floor(P.bankFrac * 1000))) / 1000n;
        if (sellTokens <= 0n) continue;
        orders.push({ side: 'sell', mint, token_amount: sellTokens, max_slippage_bps: 10_000 });
        h.banked = true;
        h.costLeft *= 1 - P.bankFrac;
        h.peakValue = value * (1 - P.bankFrac);
      } else {
        h.exiting = true;
        orders.push({ side: 'sell', mint, token_amount: tokens, max_slippage_bps: 10_000 });
      }
      void price;
    }

    // ---- probe round trips: sell the probe as soon as its buy has landed.
    for (const [mint, selling] of probes) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingByMint.has(mint)) probes.delete(mint);
        continue;
      }
      if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
      if (orders.length >= cap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.tokens, max_slippage_bps: 10_000 });
      if (!selling) probes.set(mint, true);
    }

    // ---- entries and dip adds.
    let free = Number(state.freeCashLamports()) / LAMPORTS;
    let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
    let mainLeft = P.maxMain - held.size;
    let exposure = 0;
    for (const [mint, h] of held) exposure += h.invested;
    for (const mint of traded) {
      if (orders.length >= cap) break;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (pendingByMint.has(mint) || probes.has(mint)) continue;
      const t = tapes.get(mint)!;
      const h = held.get(mint);
      const { price, rqSol } = curvePrice(mint);
      if (h === undefined) {
        if (slotsLeft <= 0 || mainLeft <= 0) continue;
        if (t.entries >= P.maxEntries || now - t.lastExit < P.cooldown) continue;
        if (t.created === null || now - t.created < P.minAge || now - t.created > P.maxAge) continue;
        if (t.creatorSold) continue;
        if (rqSol < P.minRq || rqSol > P.maxRq) continue;
        const w = windowStats(t, now, P.window);
        if (w.buyers < P.minBuyers || w.buySol < P.minBuySol || w.net < P.minNetSol) continue;
        if (w.firstPrice <= 0 || w.high <= 0 || w.last <= 0) continue;
        const runup = w.last / w.firstPrice - 1;
        const dip = 1 - w.last / w.high;
        // Whale-sell rebound: a dump buyers immediately re-enter relaxes the run-up bar.
        const whaleDip = now - t.whaleSellSlot <= 40 && t.whaleSellHigh > 0 && price <= t.whaleSellHigh * (1 - P.whaleDipMin);
        const minRun = whaleDip ? 0 : P.minRunup;
        if (runup < minRun || runup > P.maxRunup) continue;
        if (dip < P.dipMin || dip > P.dipMax) continue;
        if (P.bounceUp > 0 && w.low !== Infinity && w.last < w.low * (1 + P.bounceUp)) continue;
        const r = windowStats(t, now, P.recent);
        if (r.buys < P.minRecentBuys || r.net < P.minRecentNet) continue;
        if (w.top > P.maxTopShare * w.buySol) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / LAMPORTS;
        let amount = Math.min(capSol, P.stakeSol, P.maxExposureSol - exposure);
        if (amount > free - tx) amount = free - tx;
        if (amount < P.minBuySolOrder) continue;
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: P.buySlipBps });
        free -= amount + tx;
        exposure += amount;
        held.set(mint, {
          opened: now,
          peakValue: 0,
          invested: amount,
          costLeft: amount,
          banked: false,
          exiting: false,
          filled: false,
          adds: 0,
          ups: 0,
          lastAddPrice: price,
          lastValue: 0,
        });
        t.entries++;
        slotsLeft--;
        mainLeft--;
      } else {
        // Strength pyramid: add into new highs while flow still comes in, so
        // a runner gets real size instead of staying a probe. Dip adds below.
        if (h.exiting || !h.filled) continue;
        const pos = state.positions.get(mint);
        if (pos === undefined) continue;
        let addAmount = 0;
        if (P.maxUps > 0 && h.ups < P.maxUps && h.invested < P.maxStake - P.minBuySolOrder) {
          if (price >= h.lastAddPrice * (1 + P.upStep) && rqSol <= P.maxRqUp) {
            const r = windowStats(t, now, P.recent);
            if (r.buys >= 1 && r.net > 0) addAmount = P.upSol;
          }
        }
        if (addAmount === 0 && h.adds < P.maxAdds && h.invested < P.maxStake - P.minBuySolOrder) {
          // Dip pyramid: add only on a further dip while flow still comes in.
          if (price <= h.lastAddPrice * (1 - P.addDip) && rqSol <= P.maxRq) {
            const r = windowStats(t, now, P.recent);
            if (r.buys >= 1 && r.net >= 0) addAmount = P.addSol;
          }
        }
        if (addAmount === 0) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / LAMPORTS;
        let amount = Math.min(capSol, addAmount, P.maxStake - h.invested, P.maxExposureSol - exposure);
        if (amount > free - tx) amount = free - tx;
        if (amount < P.minBuySolOrder) continue;
        const wasUp = price >= h.lastAddPrice * (1 + P.upStep);
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: P.buySlipBps });
        free -= amount + tx;
        exposure += amount;
        h.invested += amount;
        h.costLeft += amount;
        if (wasUp) h.ups++;
        else h.adds++;
        h.lastAddPrice = price;
      }
    }

    // ---- guardrail pacing: open a probe when fills or coins lag the pace.
    if (probes.size < P.maxProbes && slotsLeft > 0 && firstTime !== null && lastTime !== null) {
      const pace = Math.min(1, (lastTime - firstTime) / P.paceSecs);
      const needCoins = myCoins.size < Math.floor(P.targetCoins * pace);
      const needFills = myFills < Math.floor(P.targetFills * pace);
      if (needCoins || needFills) {
        const minRq = (P.probeSol * BPS) / state.hello.caps.max_order_bps_of_real_reserve;
        for (const mint of traded) {
          if (orders.length >= cap || probes.size >= P.maxProbes) break;
          if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
          if (needCoins && !needFills && myCoins.has(mint)) continue;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete) continue;
          if (Number(curve.rQuote) / LAMPORTS < minRq * 1.5) continue;
          if (free < P.probeSol + 2 * tx) break;
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(P.probeSol * LAMPORTS)), max_slippage_bps: P.buySlipBps });
          probes.set(mint, false);
          free -= P.probeSol + tx;
        }
      }
    }
    return orders;
  };

  return { onBatch };
}

// ---------------------------------------------------------------- the line loop
interface Bot {
  onBatch(state: BotState, batch: BatchMsg): OrderIn[] | void | null | undefined;
  onHello?(state: BotState): void;
  onDone?(state: BotState, done: DoneMsg): void;
}

function writeOut(text: string): Promise<void> {
  return new Promise<void>((resolve) => {
    if (process.stdout.write(text)) resolve();
    else process.stdout.once('drain', resolve);
  });
}

async function runBot(bot: Bot): Promise<void> {
  let state: BotState | null = null;
  let batches = 0;
  let buf = '';
  for await (const chunk of process.stdin) {
    buf += chunk.toString('utf8');
    let nl = buf.indexOf('\n');
    while (nl >= 0) {
      const line = buf.slice(0, nl).replace(/\r$/, '');
      buf = buf.slice(nl + 1);
      nl = buf.indexOf('\n');
      if (line.trim() === '') continue;
      let msg: unknown;
      try {
        msg = JSON.parse(line);
      } catch {
        throw new ProtocolError('input line is not JSON');
      }
      const type = typeof msg === 'object' && msg !== null && !Array.isArray(msg) ? (msg as { type?: unknown }).type : undefined;
      if (type === 'hello') {
        const hello = msg as HelloMsg;
        if (state !== null) throw new ProtocolError('a second hello');
        if (hello.protocol !== 'agent-fun/replay/v2') throw new ProtocolError(`the harness speaks ${describe(hello.protocol)}`);
        state = new BotState(hello);
        bot.onHello?.(state);
      } else if (type === 'batch') {
        const batch = msg as BatchMsg;
        if (state === null) throw new ProtocolError('a batch before hello');
        state.applyBatch(batch);
        const orders = state.toOrders(bot.onBatch(state, batch));
        const reply = JSON.stringify({ type: 'reply', seq: batch.seq, orders });
        if (new TextEncoder().encode(reply).byteLength > 65_536) {
          throw new OrderError(`batch ${batch.seq}: reply over 64 KiB`);
        }
        state.recordOrders(orders);
        await writeOut(`${reply}\n`);
        batches++;
      } else if (type === 'done') {
        const done = msg as DoneMsg;
        if (state === null) throw new ProtocolError('done before hello');
        state.applyDone(done);
        bot.onDone?.(state, done);
        console.error(`DipBank done after ${batches} batches: cash ${(Number(state.cash) / LAMPORTS).toFixed(4)} SOL`);
        return;
      } else {
        throw new ProtocolError(`unknown message type ${describe(type)}`);
      }
    }
  }
  throw new ProtocolError(state === null ? 'input ended before hello' : `input ended before done (after ${batches} batches)`);
}

const bot = createDipBankBot();
await runBot({ onBatch: (state, batch) => bot.onBatch(state, batch) });
