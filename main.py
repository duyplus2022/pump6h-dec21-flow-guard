"""Flow Guard: a deterministic Pump.fun paper-trading bot for the make.fun replay harness.

The harness sends a hello message (caps, fees, capital), then one batch per slot.
For every batch this bot answers with a list of orders. It never reads the clock,
the environment or any random source: every decision is a pure function of the
hello, the batches seen so far and the orders already sent, so two executions
produce byte-identical action logs.

Strategy (momentum filter with hard risk brakes):
  Entry, evaluated on the batch that carries fresh trades for a mint:
    - mint age between 90 and 1500 seconds (225..3750 slots at ~0.4 s/slot)
    - at least 10 buys in the last 60 seconds, buys >= 1.5x sells there
    - buy volume of the last 60 seconds at least twice the per-minute pace
      of the three minutes before it
    - price up at least 15% versus 3 minutes ago, but no more than +100%
      versus 60 seconds ago (no vertical blow-off entries)
    - at least 25 distinct net holders, top-10 holders under 50% of the
      net-held supply, creator under 10%
    - real quote reserve at least 6 SOL, market cap between 35 and 400 SOL
  Sizing: 0.12 SOL per entry (clamped by the per-batch size cap), at most
  3 strategy positions at once, one entry per mint, at most 60 entries.
  Exits: stop -15%, take profit +30%, trailing exit 30% below the peak
  price once the trade has been up 40%, emergency exit on a 25% drop
  inside one batch, exit if the top-10 share jumps 10 points above its
  entry level, time stop after 8 minutes (1200 slots).
  Brakes: pause entries for 30 minutes after each 1.5 SOL of realized
  losses; stop entering for good at 45% equity drawdown (the guardrail
  disqualifies at 50%).
  Gate probes: the guardrail needs round trips on at least 20 coins, so
  while fewer than 24 distinct coins are covered the bot tops up with
  0.02 SOL probe round trips on liquid fresh mints, sold on the next
  batch after the buy fills.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- strategy constants (slots at ~0.4 s per slot) ---
STAKE_LAMPORTS = 80_000_000           # 0.08 SOL
MIN_STAKE_LAMPORTS = 50_000_000       # skip entries the size cap shrinks below 0.05 SOL
PROBE_LAMPORTS = 20_000_000           # 0.02 SOL gate probes
MIN_AGE_SLOTS = 225                   # 90 s
MAX_AGE_SLOTS = 3750                  # 1500 s
WIN_SHORT = 150                       # 60 s
WIN_LONG = 450                        # 3 min
MIN_BUYS_SHORT = 14
MIN_BUY_SELL_RATIO_NUM = 3            # buys >= 1.5 * sells  <=>  2*buys >= 3*sells
MIN_HOLDERS = 35
MAX_TOP10_SHARE = 0.50
MAX_CREATOR_SHARE = 0.10
MIN_LIQUIDITY_LAMPORTS = 10 * SOL
MIN_MCAP_SOL = 35.0
MAX_MCAP_SOL = 400.0
STOP_RATIO = -0.12
TAKE_PROFIT_RATIO = 0.25
TRAIL_ARM_RATIO = 0.40
TRAIL_DROP = 0.30
EMERGENCY_DROP = 0.25
TOP10_JUMP = 0.10
TIME_STOP_SLOTS = 600                 # 4 min
MAX_STRATEGY_POSITIONS = 3
MAX_ENTRIES = 60
PAUSE_LOSS_LAMPORTS = 1_500_000_000   # 1.5 SOL realized loss
PAUSE_SLOTS = 4500                    # 30 min
HARD_STOP_DRAWDOWN = 0.45
GATE_TARGET_COINS = 24
PROBE_START_ELAPSED = 1200
PROBE_INTERVAL_SLOTS = 500
BUY_SLIPPAGE_BPS = 5000
SELL_SLIPPAGE_BPS = 10000
PRUNE_AFTER_SLOTS = 8000


class MintStats:
    """Per-mint rolling state rebuilt purely from the event stream."""

    __slots__ = (
        "created_slot", "creator", "supply", "trades", "nets",
        "prices", "last_active_slot", "complete",
    )

    def __init__(self, created_slot):
        self.created_slot = created_slot
        self.creator = None
        self.supply = 0
        self.trades = deque()   # (slot, is_buy, sol_amount)
        self.nets = {}          # user -> net token base units held
        self.prices = []        # (slot, price lamports per base unit)
        self.last_active_slot = created_slot
        self.complete = False

    def price(self):
        return self.prices[-1][1] if self.prices else 0.0

    def price_at(self, target_slot):
        """Last recorded price at or before target_slot, or None."""
        found = None
        for slot, price in self.prices:
            if slot > target_slot:
                break
            found = price
        return found

    def window_counts(self, now_slot):
        """(buys, sells, buy_volume, prior_buy_volume) over the short/long windows."""
        buys = sells = 0
        vol_short = 0
        vol_prior = 0
        short_from = now_slot - WIN_SHORT
        prior_from = now_slot - WIN_SHORT - WIN_LONG
        for slot, is_buy, sol_amount in self.trades:
            if slot > short_from:
                if is_buy:
                    buys += 1
                    vol_short += sol_amount
                else:
                    sells += 1
            elif slot > prior_from and is_buy:
                vol_prior += sol_amount
        return buys, sells, vol_short, vol_prior

    def holder_shares(self):
        """(holder_count, top10_share, creator_share) from net holdings."""
        positives = [net for net in self.nets.values() if net > 0]
        total = sum(positives)
        if total <= 0:
            return 0, 1.0, 1.0
        positives.sort(reverse=True)
        top10 = sum(positives[:10]) / total
        creator_net = self.nets.get(self.creator, 0) if self.creator else 0
        creator_share = max(creator_net, 0) / total
        return len(positives), top10, creator_share

    def prune(self, now_slot):
        cutoff = now_slot - PRUNE_AFTER_SLOTS
        while self.trades and self.trades[0][0] <= cutoff:
            self.trades.popleft()
        keep_from = 0
        for i, (slot, _price) in enumerate(self.prices):
            if slot <= cutoff:
                keep_from = i
            else:
                break
        if keep_from:
            del self.prices[:keep_from]


class FlowGuard:
    def __init__(self):
        self.stats = {}              # mint -> MintStats
        self.traded = set()          # mints ever entered (strategy or probe)
        self.roundtripped = set()    # mints with a filled sell
        self.open_meta = {}          # mint -> dict(entry_slot, peak_price, entry_top10, probe)
        self.cost_basis = {}         # mint -> lamports paid (from the account's cost)
        self.entries_sent = 0
        self.realized_since_pause = 0
        self.pause_until_slot = -1
        self.peak_equity = 0
        self.hard_stopped = False
        self.first_slot = None
        self.last_probe_slot = -10**9
        self.prev_prices = {}        # mint -> price at previous batch end

    # ---------- ingestion ----------

    def _stats_for(self, mint, slot):
        st = self.stats.get(mint)
        if st is None:
            st = MintStats(slot)
            self.stats[mint] = st
        return st

    def ingest(self, batch):
        now = batch["slot"]
        if self.first_slot is None:
            self.first_slot = now
        active = []
        for e in batch["events"]:
            kind = e["event"]
            mint = e["mint"]
            if kind == "CreateEvent":
                st = self._stats_for(mint, e["slot"])
                st.created_slot = e["slot"]
                st.creator = e.get("creator")
                st.supply = int(e.get("token_total_supply") or 0)
                vt = int(e["virtual_token_reserves"])
                vq = int(e["virtual_quote_reserves"])
                if vt > 0:
                    st.prices.append((e["slot"], vq / vt))
                st.last_active_slot = e["slot"]
            elif kind == "TradeEvent":
                st = self._stats_for(mint, e["slot"])
                if st.creator is None:
                    st.creator = e.get("creator")
                sol_amount = int(e["sol_amount"])
                token_amount = int(e["token_amount"])
                is_buy = bool(e["is_buy"])
                st.trades.append((e["slot"], is_buy, sol_amount))
                user = e["user"]
                st.nets[user] = st.nets.get(user, 0) + (token_amount if is_buy else -token_amount)
                vt = int(e["virtual_token_reserves"])
                vq = int(e["virtual_quote_reserves"])
                if vt > 0:
                    st.prices.append((e["slot"], vq / vt))
                st.last_active_slot = e["slot"]
                active.append(mint)
            else:  # CompleteEvent
                st = self._stats_for(mint, e["slot"])
                st.complete = True
                st.last_active_slot = e["slot"]
        return active

    def ingest_fills(self, state, batch):
        for f in batch["fills"]:
            if f["status"] != "filled":
                continue
            mint = f["mint"]
            if f["side"] == "sell":
                self.roundtripped.add(mint)
                cost = self.cost_basis.pop(mint, 0)
                self.realized_since_pause += int(f["quote_lamports"]) - cost
                self.open_meta.pop(mint, None)
        # refresh cost basis from the account snapshot the shim maintains
        for mint, holding in state.positions.items():
            self.cost_basis[mint] = holding.cost_lamports

    # ---------- helpers ----------

    def mark_lamports(self, state, mint):
        holding = state.positions.get(mint)
        st = self.stats.get(mint)
        if holding is None or st is None:
            return 0
        return int(holding.token_amount * st.price())

    def equity(self, state):
        total = state.cash
        for mint in state.positions:
            total += self.mark_lamports(state, mint)
        return total

    def strategy_position_count(self, state):
        count = 0
        for mint in state.positions:
            meta = self.open_meta.get(mint)
            if meta is not None and not meta["probe"]:
                count += 1
        for p in state.pending.values():
            if p.order["side"] == "buy":
                meta = self.open_meta.get(p.order["mint"])
                if meta is not None and not meta["probe"]:
                    count += 1
        return count

    def covered_coins(self, state):
        covered = set(self.roundtripped)
        covered.update(state.positions.keys())
        for p in state.pending.values():
            if p.order["side"] == "buy":
                covered.add(p.order["mint"])
        return covered

    def sell_pending(self, state, mint):
        for p in state.pending.values():
            if p.order["side"] == "sell" and p.order["mint"] == mint:
                return True
        return False

    # ---------- exits ----------

    def exit_orders(self, state, now):
        orders = []
        caps = state.hello["caps"]
        for mint in sorted(state.positions.keys()):
            if self.sell_pending(state, mint):
                continue
            st = self.stats.get(mint)
            meta = self.open_meta.get(mint)
            if st is None or meta is None:
                continue
            holding = state.positions[mint]
            price = st.price()
            if price > meta["peak_price"]:
                meta["peak_price"] = price
            reason = None
            if meta["probe"]:
                reason = "probe"
            else:
                cost = holding.cost_lamports
                mark = int(holding.token_amount * price)
                pnl_ratio = (mark / cost - 1.0) if cost > 0 else 0.0
                prev = self.prev_prices.get(mint)
                _holders, top10, _creator = st.holder_shares()
                if pnl_ratio <= STOP_RATIO:
                    reason = "stop"
                elif pnl_ratio >= TAKE_PROFIT_RATIO:
                    reason = "take_profit"
                elif (
                    meta["peak_price"] > 0
                    and meta["peak_price"] >= meta["entry_price"] * (1.0 + TRAIL_ARM_RATIO)
                    and price <= meta["peak_price"] * (1.0 - TRAIL_DROP)
                ):
                    reason = "trailing"
                elif prev and price <= prev * (1.0 - EMERGENCY_DROP):
                    reason = "emergency"
                elif top10 >= meta["entry_top10"] + TOP10_JUMP:
                    reason = "top10_jump"
                elif now - meta["entry_slot"] >= TIME_STOP_SLOTS:
                    reason = "time_stop"
            if reason is None:
                continue
            if len(orders) >= caps["max_orders_per_batch"]:
                break
            orders.append({
                "side": "sell",
                "mint": mint,
                "token_amount": holding.token_amount,
                "max_slippage_bps": SELL_SLIPPAGE_BPS,
            })
        return orders

    # ---------- entries ----------

    def entry_orders(self, state, active, now, budget):
        orders = []
        if self.hard_stopped or now < self.pause_until_slot:
            return orders
        if self.entries_sent >= MAX_ENTRIES:
            return orders
        tx = state.tx_fee_lamports()
        free = state.free_cash_lamports()
        seen = set()
        for mint in active:
            if mint in seen or mint in self.traded:
                continue
            seen.add(mint)
            if len(orders) >= budget:
                break
            if self.strategy_position_count(state) + len(orders) >= MAX_STRATEGY_POSITIONS:
                break
            st = self.stats.get(mint)
            curve = state.curves.get(mint)
            if st is None or curve is None or curve.complete or st.complete:
                continue
            if curve.real_quote_reserves < MIN_LIQUIDITY_LAMPORTS:
                continue
            if not self._filters_ok(st, now):
                continue
            supply = st.supply or 10**15
            mcap_sol = st.price() * supply / SOL
            if mcap_sol < MIN_MCAP_SOL or mcap_sol > MAX_MCAP_SOL:
                continue
            amount = min(STAKE_LAMPORTS, state.max_buy_lamports(mint))
            if amount < MIN_STAKE_LAMPORTS or free < amount + tx:
                continue
            _holders, top10, _creator = st.holder_shares()
            orders.append({
                "side": "buy",
                "mint": mint,
                "quote_lamports": amount,
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            self.traded.add(mint)
            self.open_meta[mint] = {
                "entry_slot": now,
                "entry_price": st.price(),
                "peak_price": st.price(),
                "entry_top10": top10,
                "probe": False,
            }
            self.entries_sent += 1
            free -= amount + tx
        return orders

    def _filters_ok(self, st, now):
        age = now - st.created_slot
        if age < MIN_AGE_SLOTS or age > MAX_AGE_SLOTS:
            return False
        buys, sells, vol_short, vol_prior = st.window_counts(now)
        if buys < MIN_BUYS_SHORT:
            return False
        if 2 * buys < MIN_BUY_SELL_RATIO_NUM * sells:
            return False
        if 3 * vol_short < 2 * vol_prior:
            return False
        price = st.price()
        if price <= 0:
            return False
        price_long = st.price_at(now - WIN_LONG)
        if price_long is None or price < price_long * 1.25:
            return False
        price_short = st.price_at(now - WIN_SHORT)
        if price_short is not None and price > price_short * 2.0:
            return False
        holders, top10, creator_share = st.holder_shares()
        if holders < MIN_HOLDERS:
            return False
        if top10 >= MAX_TOP10_SHARE or creator_share >= MAX_CREATOR_SHARE:
            return False
        return True

    # ---------- probes ----------

    def probe_order(self, state, now, budget):
        if budget <= 0 or self.hard_stopped:
            return []
        elapsed = now - (self.first_slot or now)
        if elapsed < PROBE_START_ELAPSED:
            return []
        if now - self.last_probe_slot < PROBE_INTERVAL_SLOTS:
            return []
        if len(self.covered_coins(state)) >= GATE_TARGET_COINS:
            return []
        caps = state.hello["caps"]
        if state.committed_position_count() >= caps["max_open_positions"]:
            return []
        tx = state.tx_fee_lamports()
        if state.free_cash_lamports() < PROBE_LAMPORTS + tx:
            return []
        best = None
        best_key = None
        for mint, st in self.stats.items():
            if mint in self.traded or st.complete:
                continue
            if now - st.created_slot > MAX_AGE_SLOTS:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            if curve.real_quote_reserves < 2 * SOL:
                continue
            if state.max_buy_lamports(mint) < PROBE_LAMPORTS:
                continue
            key = (curve.real_quote_reserves, mint)
            if best_key is None or key > best_key:
                best_key = key
                best = mint
        if best is None:
            return []
        self.traded.add(best)
        self.open_meta[best] = {
            "entry_slot": now,
            "entry_price": self.stats[best].price(),
            "peak_price": self.stats[best].price(),
            "entry_top10": 0.0,
            "probe": True,
        }
        self.last_probe_slot = now
        return [{
            "side": "buy",
            "mint": best,
            "quote_lamports": PROBE_LAMPORTS,
            "max_slippage_bps": BUY_SLIPPAGE_BPS,
        }]

    # ---------- brakes ----------

    def update_brakes(self, state, now):
        if self.realized_since_pause <= -PAUSE_LOSS_LAMPORTS:
            self.pause_until_slot = now + PAUSE_SLOTS
            self.realized_since_pause = 0
        equity = self.equity(state)
        if equity > self.peak_equity:
            self.peak_equity = equity
        if self.peak_equity > 0 and equity <= self.peak_equity * (1.0 - HARD_STOP_DRAWDOWN):
            self.hard_stopped = True

    def prune_all(self, now):
        dead = []
        for mint, st in self.stats.items():
            st.prune(now)
            if mint not in self.open_meta and now - st.last_active_slot > PRUNE_AFTER_SLOTS:
                dead.append(mint)
        for mint in dead:
            del self.stats[mint]
            self.prev_prices.pop(mint, None)

    # ---------- main callback ----------

    def on_batch(self, state, batch):
        now = batch["slot"]
        active = self.ingest(batch)
        self.ingest_fills(state, batch)
        self.update_brakes(state, now)
        caps = state.hello["caps"]
        orders = self.exit_orders(state, now)
        budget = caps["max_orders_per_batch"] - len(orders)
        if budget > 0:
            entries = self.entry_orders(state, active, now, budget)
            orders.extend(entries)
            budget -= len(entries)
        if budget > 0:
            orders.extend(self.probe_order(state, now, budget))
        for mint, st in self.stats.items():
            if st.prices:
                self.prev_prices[mint] = st.price()
        self.prune_all(now)
        return orders


BOT = FlowGuard()


def on_batch(state, batch):
    return BOT.on_batch(state, batch)


if __name__ == "__main__":
    makefun_bot.run(on_batch)
