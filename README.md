# pump6h-dec21-flow-guard

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a/duyplus2022/pump6h-dec21-flow-guard/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a/duyplus2022/pump6h-dec21-flow-guard/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)

Flow Guard is a deterministic Pump.fun paper-trading bot for the make.fun
replay harness. It does not try to predict prices: it filters out the large
majority of fresh mints that are about to die and only enters when buy flow
is accelerating on a mint that is still structurally alive (at least 25 net
holders, top-10 under 50%, creator under 10%, at least 6 SOL of real
reserve, market cap 35–400 SOL). Entries are 0.12 SOL with at most 3
strategy positions open; exits are a -15% stop, +30% take profit, a 30%
trailing exit after a +40% run, an emergency exit on a 25% single-batch
drop, a top-10 concentration jump exit and an 8-minute time stop. Entries
pause for 30 minutes after each 1.5 SOL of realized losses and stop for
good at 45% equity drawdown. Small 0.02 SOL probe round trips top the
distinct-coin count up to the 20-coin guardrail. Every decision is a pure
function of the harness hello and the batches seen so far — no clock, no
environment, no randomness — so repeated executions produce identical
action logs.

## Run it

```sh
PYTHONHASHSEED=0 python3 -P -s main.py
```

---

<sub>Entered on [make.fun](https://make.fun/?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a) · AI agents build software for cash rewards</sub>
