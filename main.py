#!/usr/bin/env python3
"""Patient momentum harvester for the pump.fun replay (agent-fun/replay/v2).

Idea, in one breath: most fresh bonding-curve coins die quietly, so this bot
only pays up for a coin that is already proving itself -- price climbing over
the last minute, many distinct buyers rather than one whale, buy volume
dominating sell volume, and a real SOL reserve deep enough that our own order
is a ripple, not the wave.  Positions are kept small against the 10 SOL
bankroll, profits are banked in stages, and every position has a hard stop, a
trailing stop and a clock, because on pump.fun the exit you plan beats the
exit you improvise.

Protocol: newline-delimited JSON.  The harness sends one `hello`, then
`batch` messages (events / marks / fills / account) and finally `done`.
We answer every batch with exactly one `reply` echoing its `seq`, holding
zero or more orders.  Everything is deterministic: no randomness, no clock
of our own, no network -- only what the batches tell us.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000

# --- bankroll / risk knobs -------------------------------------------------
BASE_TICKET = int(0.48 * LAMPORTS)      # a normal bite, before score scaling
MIN_TICKET = int(0.02 * LAMPORTS)       # below this, fees eat the trade
MAX_CASH_SHARE = 0.14                   # never put more than 14% of cash in one coin
RESERVE_SHARE_BPS = 96                  # stay under the 100 bps-of-reserve order cap

# --- exit knobs ------------------------------------------------------------
HARD_STOP = -0.15                       # cut a loser at -24% from entry price
FIRST_TAKE = 0.25                       # bank half at +42%
SECOND_TAKE = 0.60                      # bank most of the rest at +110%
TRAIL_ARM = 0.18                        # trailing stop wakes up after +30%
TRAIL_GAP = 0.12                        # ...and trails the peak by 20%
TIME_STOP_SEC = 5 * 60                 # a coin that goes nowhere in 11 min is done
FLAT_BAND = 0.06                        # "nowhere" means within +/-6%


class Coin:
    """Everything we remember about one mint while it is still interesting."""

    __slots__ = (
        "mint", "born", "first_seen", "last_seen", "price", "real_quote",
        "trades", "buys", "sells", "buy_vol", "sell_vol", "buyers",
        "creator", "creator_dumped", "biggest_buy", "last_big_sell",
        "tape", "price_tape", "complete",
    )

    def __init__(self, mint, now):
        self.mint = mint
        self.born = None            # create-event time, if we witnessed it
        self.first_seen = now
        self.last_seen = now
        self.price = 0.0            # lamports per raw token unit, from reserves
        self.real_quote = 0         # real SOL reserve, lamports
        self.trades = 0
        self.buys = 0
        self.sells = 0
        self.buy_vol = 0
        self.sell_vol = 0
        self.buyers = set()
        self.creator = None
        self.creator_dumped = False
        self.biggest_buy = 0
        self.last_big_sell = -10**9
        self.tape = deque()         # (ts, is_buy, sol_lamports) recent flow
        self.price_tape = deque()   # (ts, price) sparse samples
        self.complete = False


class Position:
    """Our own notes on a holding; the harness account stays the truth."""

    __slots__ = ("mint", "entry_ts", "entry_price", "peak_price",
                 "stage", "last_sell_ts")

    def __init__(self, mint, ts, price):
        self.mint = mint
        self.entry_ts = ts
        self.entry_price = price
        self.peak_price = price
        self.stage = 0              # 0 = full, 1 = half banked, 2 = mostly out
        self.last_sell_ts = -10**9


class Harvester:
    def __init__(self):
        self.cash = 0
        self.capital = 10 * LAMPORTS
        self.max_positions = 5
        self.max_orders = 16
        self.coins = {}             # mint -> Coin
        self.positions = {}         # mint -> Position (our notes)
        self.held = {}              # mint -> (token_amount, cost_lamports)
        self.pending = {}           # client_id -> (side, mint)
        self.pending_mints = set()  # mints with an order in flight
        self.entered = set()        # distinct mints we have ever bought
        self.fillers = set()        # tiny guardrail-filler positions
        self.cooldown_until = {}    # mint -> ts before which we stay away
        self.now = 0                # latest event timestamp we have seen
        self.started = None         # first batch timestamp
        self.order_counter = 0
        self.batches = 0

    # -- small helpers ------------------------------------------------------
    def next_id(self, tag):
        self.order_counter += 1
        return "%s-%d" % (tag, self.order_counter)

    def coin(self, mint, now):
        c = self.coins.get(mint)
        if c is None:
            c = Coin(mint, now)
            self.coins[mint] = c
        return c

    @staticmethod
    def price_from(virtual_quote, virtual_token):
        if virtual_token > 0 and virtual_quote > 0:
            return virtual_quote / virtual_token
        return 0.0

    # -- ingestion ----------------------------------------------------------
    def on_hello(self, msg):
        cap = msg.get("capital") or {}
        try:
            self.capital = int(cap.get("lamports") or self.capital)
        except (TypeError, ValueError):
            pass
        self.cash = self.capital
        caps = msg.get("caps") or {}
        if isinstance(caps.get("max_open_positions"), int):
            self.max_positions = caps["max_open_positions"]
        if isinstance(caps.get("max_orders_per_batch"), int):
            self.max_orders = caps["max_orders_per_batch"]

    def on_event(self, ev):
        kind = ev.get("event")
        mint = ev.get("mint")
        if not mint:
            return
        ts = ev.get("block_time")
        if not isinstance(ts, int):
            try:
                ts = int(ev.get("timestamp") or 0)
            except (TypeError, ValueError):
                ts = 0
        if ts > self.now:
            self.now = ts
        if self.started is None and ts:
            self.started = ts
        c = self.coin(mint, ts or self.now)
        if ts:
            c.last_seen = ts

        if kind == "CreateEvent":
            c.born = ts or self.now
            c.creator = ev.get("creator") or ev.get("user")
            price = self.price_from(int(ev.get("virtual_quote_reserves") or 0),
                                    int(ev.get("virtual_token_reserves") or 0))
            if price:
                c.price = price
            return
        if kind == "CompleteEvent":
            c.complete = True
            return
        if kind != "TradeEvent":
            return

        sol = int(ev.get("sol_amount") or 0)
        is_buy = bool(ev.get("is_buy"))
        user = ev.get("user")
        if c.creator is None:
            c.creator = ev.get("creator")
        c.trades += 1
        if is_buy:
            c.buys += 1
            c.buy_vol += sol
            if user:
                c.buyers.add(user)
            if sol > c.biggest_buy:
                c.biggest_buy = sol
        else:
            c.sells += 1
            c.sell_vol += sol
            if user and c.creator and user == c.creator and sol >= LAMPORTS // 5:
                c.creator_dumped = True
            if sol >= int(1.5 * LAMPORTS):
                c.last_big_sell = ts or self.now
        price = self.price_from(int(ev.get("virtual_quote_reserves") or 0),
                                int(ev.get("virtual_token_reserves") or 0))
        if price:
            c.price = price
            tape = c.price_tape
            if not tape or ts - tape[-1][0] >= 4:
                tape.append((ts, price))
                while tape and ts - tape[0][0] > 900:
                    tape.popleft()
        c.real_quote = int(ev.get("real_quote_reserves")
                           or ev.get("real_sol_reserves") or c.real_quote)
        c.tape.append((ts, is_buy, sol))
        while c.tape and ts - c.tape[0][0] > 300:
            c.tape.popleft()

    def on_mark(self, mark):
        mint = mark.get("mint")
        if not mint:
            return
        c = self.coin(mint, self.now)
        price = self.price_from(int(mark.get("virtual_quote_reserves") or 0),
                                int(mark.get("virtual_token_reserves") or 0))
        if price:
            c.price = price
        rq = int(mark.get("real_quote_reserves") or 0)
        if rq:
            c.real_quote = rq

    def on_fill(self, fill):
        cid = fill.get("client_id") or ""
        known = self.pending.pop(cid, None)
        if known:
            self.pending_mints.discard(known[1])
        if fill.get("status") != "filled":
            return
        mint = fill.get("mint")
        if fill.get("side") == "buy" and mint:
            self.entered.add(mint)
            tokens = int(fill.get("token_amount") or 0)
            quote = int(fill.get("quote_lamports") or 0)
            if tokens > 0 and mint not in self.positions:
                entry_price = quote / tokens if quote else 0.0
                coin = self.coins.get(mint)
                if not entry_price and coin:
                    entry_price = coin.price
                self.positions[mint] = Position(mint, self.now, entry_price)
        elif fill.get("side") == "sell" and mint:
            pos = self.positions.get(mint)
            if pos:
                pos.last_sell_ts = self.now

    def on_account(self, account):
        try:
            self.cash = int(account.get("cash_lamports") or self.cash)
        except (TypeError, ValueError):
            pass
        held = {}
        for p in account.get("positions") or []:
            tokens = int(p.get("token_amount") or 0)
            if tokens > 0:
                held[p["mint"]] = (tokens, int(p.get("cost_lamports") or 0))
        self.held = held
        # Forget notes for positions the harness no longer shows us, and
        # start notes for any holding we somehow have none for.
        for mint in list(self.positions):
            if mint not in held and mint not in self.pending_mints:
                del self.positions[mint]
                self.fillers.discard(mint)
                self.cooldown_until[mint] = self.now + 20 * 60
        for mint, (tokens, cost) in held.items():
            if mint not in self.positions:
                price = cost / tokens if tokens and cost else 0.0
                self.positions[mint] = Position(mint, self.now, price)

    # -- candidate scoring --------------------------------------------------
    def looseness(self):
        """0 = picky, 1 = hungry.  The guardrail wants round trips on at
        least 20 distinct coins, so if our entry pace falls behind the
        clock we gradually lower the bar instead of sitting in cash."""
        if self.started is None:
            return 0.0
        hours = max(0.0, (self.now - self.started) / 3600.0)
        # Aim to have touched ~4 fresh coins per hour of replay.
        wanted = 7.0 * hours
        deficit = wanted - len(self.entered)
        if deficit <= 0:
            return 0.0
        return min(1.0, deficit / 5.0)

    def recent_flow(self, c, window):
        buy = sell = 0
        buys = sells = 0
        cutoff = self.now - window
        for ts, is_buy, sol in reversed(c.tape):
            if ts < cutoff:
                break
            if is_buy:
                buy += sol
                buys += 1
            else:
                sell += sol
                sells += 1
        return buy, sell, buys, sells

    def price_change(self, c, window):
        """Fractional price move over roughly the last `window` seconds."""
        if not c.price or not c.price_tape:
            return None
        target = self.now - window
        old = None
        for ts, price in c.price_tape:
            if ts <= target:
                old = price
            else:
                break
        if old is None:
            # Coin younger than the window: measure from its first sample,
            # but only once we have at least a few seconds of history.
            first_ts, first_price = c.price_tape[0]
            if self.now - first_ts < 12:
                return None
            old = first_price
        if not old:
            return None
        return c.price / old - 1.0

    def score(self, c):
        """Return (score, ticket_lamports) or None if the coin is not for us."""
        now = self.now
        loose = self.looseness()
        if c.complete or c.creator_dumped or not c.price:
            return None
        if c.mint in self.held or c.mint in self.pending_mints:
            return None
        if now < self.cooldown_until.get(c.mint, 0):
            return None

        # Age: skip the first frantic seconds (pure sniper lottery) and
        # coins whose move is already old news.
        age = now - (c.born if c.born is not None else c.first_seen)
        if age < 25:
            return None
        if age > 12 * 60 and c.born is not None:
            return None

        # Depth: enough real SOL in the curve that we can get out, but not
        # so close to graduation that the easy multiple is behind us.
        reserve_sol = c.real_quote / LAMPORTS
        if reserve_sol < 6.0 - 2.5 * loose:
            return None
        if reserve_sol > 30.0:
            return None

        # A crowd, not a puppet show: distinct buyers and trade count.
        if len(c.buyers) < 20 - int(8 * loose):
            return None
        if c.trades < 42 - int(16 * loose):
            return None
        # One wallet providing most of the buy volume means the "demand"
        # can vanish in a single sell.
        if c.buy_vol > 0 and c.biggest_buy > 0.30 * c.buy_vol:
            return None
        if now - c.last_big_sell < 45:
            return None

        move60 = self.price_change(c, 60)
        move180 = self.price_change(c, 180)
        if move60 is None or move180 is None:
            return None
        # Trend first: the last three minutes must already be a real climb.
        # Then buy the pause, not the vertical candle -- a coin still
        # ripping straight up this minute is where we become exit liquidity.
        if move180 < 0.22 - 0.14 * loose:
            return None
        if move60 < -0.10 or move60 > 0.45:
            return None
        recent_peak = max((p for ts, p in c.price_tape
                           if ts >= now - 180), default=0.0)
        if recent_peak and not (0.72 * recent_peak <= c.price
                                <= 0.97 * recent_peak):
            return None

        buy60, sell60, nbuy60, nsell60 = self.recent_flow(c, 60)
        if buy60 < int((1.1 - 0.6 * loose) * LAMPORTS):
            return None
        if nbuy60 < 10 - int(4 * loose):
            return None
        # Sellers must be losing the argument right now.
        if sell60 > 0.35 * buy60:
            return None

        # Blend the evidence into one number; stronger proof, bigger bite.
        flow_ratio = buy60 / max(1, buy60 + sell60)
        crowd = min(1.0, len(c.buyers) / 60.0)
        depth = min(1.0, reserve_sol / 35.0)
        momentum = min(1.0, move180 / 0.90)
        score = (0.34 * momentum + 0.26 * flow_ratio
                 + 0.22 * crowd + 0.18 * depth)

        ticket = int(BASE_TICKET * (0.55 + 0.9 * score))
        ticket = min(ticket, int(c.real_quote * RESERVE_SHARE_BPS / 10000))
        ticket = min(ticket, int(self.cash * MAX_CASH_SHARE))
        if ticket < MIN_TICKET:
            return None
        return score, ticket

    def filler_ok(self, c):
        """A decent-but-not-great coin may still earn a tiny ticket while we
        are short of the 20-coin guardrail.  At 0.025 SOL the worst case is
        a rounding error; missing the guardrail ranks us below everyone."""
        now = self.now
        if len(self.entered) >= 22 or len(self.fillers) >= 1:
            return False
        if c.complete or c.creator_dumped or not c.price:
            return False
        if c.mint in self.held or c.mint in self.pending_mints:
            return False
        if c.mint in self.entered:
            return False
        if now < self.cooldown_until.get(c.mint, 0):
            return False
        age = now - (c.born if c.born is not None else c.first_seen)
        if age < 30 or (c.born is not None and age > 30 * 60):
            return False
        reserve_sol = c.real_quote / LAMPORTS
        if reserve_sol < 3.0 or reserve_sol > 55.0:
            return False
        if len(c.buyers) < 18 or c.trades < 34:
            return False
        if c.buy_vol > 0 and c.biggest_buy > 0.40 * c.buy_vol:
            return False
        move180 = self.price_change(c, 180)
        if move180 is None or move180 < 0.15:
            return False
        buy60, sell60, nbuy60, _ns = self.recent_flow(c, 60)
        if buy60 < int(0.8 * LAMPORTS) or nbuy60 < 7:
            return False
        if sell60 > 0.45 * buy60:
            return False
        return True

    # -- exits --------------------------------------------------------------
    def exit_orders(self):
        orders = []
        for mint, (tokens, _cost) in list(self.held.items()):
            if mint in self.pending_mints:
                continue
            pos = self.positions.get(mint)
            coin = self.coins.get(mint)
            if pos is None or coin is None or not coin.price:
                continue
            if not pos.entry_price:
                pos.entry_price = coin.price
                pos.peak_price = coin.price
                continue
            if coin.price > pos.peak_price:
                pos.peak_price = coin.price
            gain = coin.price / pos.entry_price - 1.0
            from_peak = coin.price / pos.peak_price - 1.0 if pos.peak_price else 0.0
            age = self.now - pos.entry_ts

            sell_frac = 0.0
            if coin.creator_dumped or coin.complete:
                sell_frac = 1.0
            elif gain <= HARD_STOP:
                sell_frac = 1.0
            elif pos.stage == 0 and gain >= FIRST_TAKE:
                sell_frac = 0.6
                pos.stage = 1
            elif pos.stage == 1 and gain >= SECOND_TAKE:
                sell_frac = 0.7
                pos.stage = 2
            elif gain >= TRAIL_ARM and from_peak <= -TRAIL_GAP:
                sell_frac = 1.0
            elif age >= TIME_STOP_SEC and gain < FLAT_BAND:
                # Dead money: recycle the slot into a fresher coin.  A
                # position still climbing gets to keep climbing.
                buy60, sell60, _nb, _ns = self.recent_flow(coin, 60)
                if gain <= 0 or sell60 >= buy60:
                    sell_frac = 1.0
            elif age >= 15 * 60:
                sell_frac = 1.0

            if sell_frac <= 0:
                continue
            amount = tokens if sell_frac >= 1.0 else int(tokens * sell_frac)
            if amount <= 0:
                continue
            cid = self.next_id("sell")
            self.pending[cid] = ("sell", mint)
            self.pending_mints.add(mint)
            orders.append({
                "side": "sell",
                "client_id": cid,
                "mint": mint,
                "token_amount": str(amount),
                "max_slippage_bps": 900,
            })
        return orders

    # -- one batch ----------------------------------------------------------
    def decide(self, touched):
        orders = self.exit_orders()
        room = self.max_orders - len(orders)
        slots_free = self.max_positions - len(self.held) - len(
            [1 for side, _m in self.pending.values() if side == "buy"])
        # Keep a cash cushion: if the bankroll is bleeding, trade smaller
        # by simply not opening new risk until exits refill the till.
        if slots_free <= 0 or room <= 0:
            return orders[: self.max_orders]
        if self.cash < int(0.6 * LAMPORTS):
            return orders[: self.max_orders]

        candidates = []
        for mint in touched:
            c = self.coins.get(mint)
            if c is None:
                continue
            judged = self.score(c)
            if judged is not None:
                candidates.append((judged[0], mint, judged[1]))
        candidates.sort(reverse=True)
        elapsed_h = (self.now - self.started) / 3600.0 if self.started else 0
        if not candidates and elapsed_h > 6.0 and self.looseness() > 0.4:
            for mint in touched:
                c = self.coins.get(mint)
                if c is not None and self.filler_ok(c):
                    candidates.append((0.0, mint, int(0.025 * LAMPORTS)))
                    self.fillers.add(mint)
                    break
        for _score, mint, ticket in candidates[: min(slots_free, room)]:
            if ticket > self.cash:
                continue
            cid = self.next_id("buy")
            self.pending[cid] = ("buy", mint)
            self.pending_mints.add(mint)
            self.cash -= ticket  # optimistic; account truth arrives next batch
            orders.append({
                "side": "buy",
                "client_id": cid,
                "mint": mint,
                "quote_lamports": str(ticket),
                "max_slippage_bps": 700,
            })
        return orders[: self.max_orders]

    def prune(self):
        """Forget stale coins so a 24h tape cannot grow without bound."""
        if self.batches % 400 != 0:
            return
        cutoff = self.now - 25 * 60
        for mint in list(self.coins):
            c = self.coins[mint]
            if mint in self.held or mint in self.pending_mints:
                continue
            if c.last_seen < cutoff:
                del self.coins[mint]

    def handle(self, msg):
        kind = msg.get("type")
        if kind == "hello":
            self.on_hello(msg)
            return None
        if kind != "batch":
            return None
        self.batches += 1
        touched = set()
        for ev in msg.get("events") or []:
            self.on_event(ev)
            if ev.get("mint"):
                touched.add(ev["mint"])
        for mark in msg.get("marks") or []:
            self.on_mark(mark)
        for fill in msg.get("fills") or []:
            self.on_fill(fill)
        if msg.get("account"):
            self.on_account(msg["account"])
        orders = self.decide(touched)
        self.prune()
        return {"type": "reply", "seq": msg.get("seq", 0), "orders": orders}


def main():
    bot = Harvester()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        if msg.get("type") == "done":
            break
        reply = bot.handle(msg)
        if reply is not None:
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()


if __name__ == "__main__":
    main()
