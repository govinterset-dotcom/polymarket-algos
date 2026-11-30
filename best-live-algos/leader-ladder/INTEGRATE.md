# Integration into ladder_bot / CLOB loop

1. `from leader_signals import SIGNALS, t1_condition, match_leader_move, btc_move_pct`
2. On market start: store `px_open = binance_last`.
3. Each second: `frac = elapsed/duration`, `mv = btc_move_pct(px_now, px_open)`.
4. Per rule: if `t1_condition(rule, frac, mv): state[rule].t1_ok = True`.
5. If `match_leader_move(rule, frac=frac, move_pct=mv, bid_up=..., ask_up=..., t1_ok=state[rule].t1_ok)` returns `(side, ask)` and not yet traded this window → place ladder stake for `rule.name`.
6. `SIGNAL_MAX_PX=0.95`, `AFTER_WIN_ONLY=false`.
7. Resolve via existing LadderBook.

Env `LADDER_MAX` already maps each name to hist max run length.
