"""Forward-only paper accounts (模拟盘): one fixed pool, one app rule, shared cash.

An account trades only sessions that open after it was created. Each settled close produces the
orders for the next open, and fills follow strategy.backtest: entries and signal / time exits at
the next open, a gap through the stop fills at that open, a bar touching both stop and target
counts the stop, fees and slippage on every fill. Leverage above 1x lets gross exposure exceed
equity; the borrowed cash accrues interest per calendar day. Fractional shares; no broker.
With leverage_mode 'regime' the gross cap follows the market environment read at each close
(backend/regime.py): tailwind = the account's leverage, neutral = 1x, headwind = 0.5x. The cap
limits new entries only; open positions keep their own stops and exits.
"""
import datetime as dt
import json
import math
import threading
import time
import uuid
from contextlib import closing

import market
import range_band
import regime
from control_pool import POOLS
from scorecards import daily_rows
from strategy import HORIZONS, STRATEGIES, reward_for, score_factors, signals
from us_sessions import NY, bounds

VERSION = 'paper-1'
HORIZON = 'medium'
SETTLE = 45 * 60   # same delay the close-of-session research queue waits for final daily bars
RETRY = 600        # seconds between automatic attempts while data is not ready
BENCHMARK = 'SPY'
MIN_FILL = 10.0    # dollars; a smaller remaining capacity is logged as skipped, not filled
LOG_KEEP = 250
FIELDS = {
    'capital': (5000, 100, 1e7), 'risk_pct': (1, .1, 3), 'position_cap': (25, 5, 100),
    'leverage': (1, 1, 3), 'margin_rate': (6, 0, 20), 'fee_bps': (10, 0, 200), 'slippage_bps': (5, 0, 200),
}
POOL_LABELS = {'stock': '美股 60 只', 'etf': 'ETF 15 只'}
MODES = {'fixed': '固定倍数', 'regime': '按市场环境'}
NAMES = {s['id']: s['name'] for s in STRATEGIES}
LOCK = threading.Lock()        # one advance at a time; also guards stop / delete against a running advance
GUARD = threading.Lock()
RUNNING = set()


def init():
    with closing(market.db()) as db, db:
        db.execute('CREATE TABLE IF NOT EXISTS paper_accounts(id TEXT PRIMARY KEY, created REAL, payload TEXT)')


# ---- calendar --------------------------------------------------------------------------------
def _days(day, step):
    for k in range(1, 12):
        other = day + dt.timedelta(days=step * k)
        if bounds(other):
            return other
    raise ValueError('交易日历只覆盖 2026–2028 年')


def opened_session(now):
    """Latest session whose open is at or before `now`; its close may still be ahead."""
    today = now.astimezone(NY).date()
    for k in range(12):
        day = today - dt.timedelta(days=k)
        window = bounds(day)
        if window and window[0] <= now:
            return day
    raise ValueError('交易日历只覆盖 2026–2028 年')


def settled(day, now):
    window = bounds(day)
    return bool(window) and now >= window[1] + dt.timedelta(seconds=SETTLE)


def latest_settled(now):
    day = opened_session(now)
    return day if settled(day, now) else _days(day, -1)


def next_session(day):
    return _days(day, 1)


def sessions_between(first, last):
    """Sessions d with first < d <= last."""
    out, day = [], first
    while day < last:
        day = next_session(day)
        if day <= last:
            out.append(day)
    return out


# ---- storage ---------------------------------------------------------------------------------
def save(acc):
    with closing(market.db()) as db, db:
        db.execute('INSERT OR REPLACE INTO paper_accounts VALUES(?,?,?)',
                   (acc['id'], acc['created'], json.dumps(acc, allow_nan=False)))


def load(ident):
    with closing(market.db()) as db:
        row = db.execute('SELECT payload FROM paper_accounts WHERE id=?', (str(ident),)).fetchone()
    if not row:
        raise ValueError('模拟盘不存在')
    return json.loads(row[0])


def all_accounts():
    with closing(market.db()) as db:
        return [json.loads(r[0]) for r in db.execute('SELECT payload FROM paper_accounts ORDER BY created DESC')]


# ---- accounts --------------------------------------------------------------------------------
def setup(body):
    pool = body.get('pool', 'stock')
    strategy = body.get('strategy', 'trend')
    if pool not in POOLS:
        raise ValueError('未知标的池')
    if strategy not in NAMES:
        raise ValueError('未知策略')
    params = {}
    for key, (default, low, high) in FIELDS.items():
        value = float(body.get(key, default))
        if not math.isfinite(value) or not low <= value <= high:
            raise ValueError('参数超出范围：' + key)
        params[key] = value
    mode = body.get('leverage_mode', 'fixed')
    if mode not in MODES:
        raise ValueError('未知杠杆方式')
    if mode == 'regime' and params['leverage'] <= regime.NEUTRAL:
        raise ValueError('按市场环境调杠杆时，顺风倍数需大于 1 倍')
    name = str(body.get('name') or '').strip()
    if len(name) > 40:
        raise ValueError('名称最多 40 个字')
    lev = f"{params['leverage']:g} 倍" if mode == 'fixed' else f"按环境 {regime.HEADWIND:g}–{params['leverage']:g} 倍"
    default = f"{NAMES[strategy]} · {POOL_LABELS.get(pool, pool)} · {lev}"
    return dict(params, pool=pool, strategy=strategy, horizon=HORIZON, leverage_mode=mode), name or default


def create(body, now=None, start=True):
    params, name = setup(body)
    now = now or dt.datetime.now(NY)
    anchor = opened_session(now)
    acc = dict(id=uuid.uuid4().hex[:12], created=time.time(), version=VERSION, name=name, params=params,
               anchor=anchor.isoformat(), last_processed=anchor.isoformat(), status='active',
               cash=params['capital'], positions={}, pending=None, benchmark=None,
               equity=[], trades=[], log=[], totals=dict(fees=0.0, interest=0.0),
               message=None, last_attempt=None, updated=None)
    save(acc)
    if start:
        launch(acc['id'])
    return public(acc, now)


def launch(ident):
    with GUARD:
        if ident in RUNNING:
            return False
        RUNNING.add(ident)

    def work():
        try:
            advance(ident)
        except Exception as exc:  # keep the account readable; surface the reason on the page
            print('模拟盘更新失败：' + str(exc), flush=True)
            try:
                with LOCK:
                    acc = load(ident)
                    acc['message'] = '更新失败：' + str(exc)
                    save(acc)
            except ValueError:
                pass
        finally:
            with GUARD:
                RUNNING.discard(ident)
    threading.Thread(target=work, daemon=True).start()
    return True


def refresh(ident):
    acc = load(ident)
    if acc['status'] != 'active':
        raise ValueError('模拟盘已停止')
    launch(ident)
    return public(load(ident))


def _locked(ident, change):
    if not LOCK.acquire(timeout=3):
        raise ValueError('模拟盘正在更新，请稍后再试')
    try:
        return change(ident)
    finally:
        LOCK.release()


def stop(ident):
    def change(i):
        acc = load(i)
        acc['status'] = 'stopped'
        acc['message'] = '已停止：不再处理新的交易日，持仓保留为最后一次收盘的估值'
        save(acc)
        return public(acc)
    return _locked(ident, change)


def delete(ident):
    def change(i):
        load(i)
        with closing(market.db()) as db, db:
            db.execute('DELETE FROM paper_accounts WHERE id=?', (i,))
        return {'deleted': i}
    return _locked(ident, change)


def run_due(now=None):
    """Advance every active account that is behind; called by the close-of-session queue."""
    now = now or dt.datetime.now(NY)
    target = latest_settled(now).isoformat()
    for acc in all_accounts():
        behind = acc['last_processed'] < target or not acc.get('pending')
        if acc['status'] == 'active' and behind and time.time() - (acc.get('last_attempt') or 0) >= RETRY:
            with GUARD:
                if acc['id'] in RUNNING:
                    continue
                RUNNING.add(acc['id'])
            try:
                advance(acc['id'], now)
            except Exception as exc:
                print('模拟盘更新失败：' + str(exc), flush=True)
            finally:
                with GUARD:
                    RUNNING.discard(acc['id'])


# ---- data ------------------------------------------------------------------------------------
def load_histories(pool, target):
    """Recent daily bars fetched after `target` settled; the evening scans usually leave them cached."""
    ready = (bounds(target)[1] + dt.timedelta(seconds=SETTLE)).timestamp()
    bars, problems = {}, {}
    for symbol in dict.fromkeys([BENCHMARK, *POOLS[pool]]):
        try:
            h = market.history(symbol, '1d', not_before=ready, ttl=20 * 3600)
        except ValueError as exc:
            problems[symbol] = str(exc)
            continue
        if h['stale']:
            problems[symbol] = h['error'] or '行情过期'
            continue
        bars[symbol] = h['bars']
    if BENCHMARK not in bars:
        raise ValueError('基准 SPY 日线不可用：' + problems.get(BENCHMARK, '未知原因'))
    return bars, problems


# ---- engine ----------------------------------------------------------------------------------
class Book:
    """Signals and bars of one advance, indexed by session date."""

    def __init__(self, acc, bars):
        self.acc, self.p = acc, acc['params']
        self.groups = POOLS[self.p['pool']]
        self.tables = {}
        for symbol in self.groups:
            if symbol not in bars:
                continue
            series = bars[symbol]
            sig, features = signals(series, HORIZON, self.p['strategy'])
            index = {d: i for i, d in enumerate(daily_rows(series, False))}
            self.tables[symbol] = dict(bars=series, sig=sig, features=features, index=index)
        self.warm = HORIZONS[HORIZON]['slow']  # same as strategy.backtest; scores read 0 until slow + 5
        self.env = None  # {date: regime reading} for leverage_mode 'regime'
        self.vix = None  # {date: VIX close} for the display-only range band
        self.show_range = True  # research replays switch the display band off for speed
        self._ranges = {}

    def leverage(self, day):
        """Gross cap for the open after `day` and the environment reading behind it."""
        if self.p.get('leverage_mode', 'fixed') != 'regime':
            return self.p['leverage'], None
        reading = (self.env or {}).get(day)
        if not reading:  # missing environment data never adds borrowing
            return min(regime.NEUTRAL, self.p['leverage']), dict(state='unknown', label='环境数据缺失')
        return regime.multiplier(reading['state'], self.p['leverage']), reading

    def bar(self, symbol, day):
        t = self.tables.get(symbol)
        i = t and t['index'].get(day)
        return None if i is None else t['bars'][i]

    def observe(self, symbol, day):
        """The rule's reading at a settled close, or None when the bar is missing or still warming up."""
        t = self.tables.get(symbol)
        i = t and t['index'].get(day)
        if i is None or i < self.warm:
            return None
        x = t['sig'][i]
        score = sum(f['points'] for f in score_factors(t['bars'], t['features'], t['sig'], HORIZON, i))
        return dict(enter=bool(x['enter']), exit=bool(x['exit']), atr=x['atr'], score=score, close=t['bars'][i]['close'])

    def range_for(self, symbol, day):
        """Display-only high / low band for the session after `day` (range_band.py); None while warming up."""
        t = self.tables.get(symbol)
        i = t and t['index'].get(day)
        if not self.show_range or i is None:
            return None
        if symbol not in self._ranges:
            # The cached 10-year span warms the model up; the band of a session still uses only prior bars.
            series = market.with_long_history(symbol, '1d', t['bars'])
            out = range_band.bands(series, vix=self.vix, day=lambda b: regime.day_of(b['time']))['by_index']
            self._ranges[symbol] = {b['time']: out[k + 1] for k, b in enumerate(series)}
        band = self._ranges[symbol].get(t['bars'][i]['time'])
        return band and dict(hi=band['hi'], lo=band['lo'], vix=band['vix'])

    def plan(self, day):
        """Orders for the open after `day`, frozen when that close is processed."""
        positions, hold = self.acc['positions'], HORIZONS[HORIZON]['hold']
        entries, exits, missing = [], [], []
        for symbol, group in self.groups.items():
            seen = self.observe(symbol, day)
            if not seen:
                missing.append(symbol)
                continue
            if symbol in positions:
                if seen['exit']:
                    exits.append(dict(symbol=symbol, reason='signal'))
            elif seen['enter'] and not seen['exit']:
                entries.append(dict(symbol=symbol, group=group, score=seen['score'], atr=seen['atr'], close=seen['close']))
        for symbol, pos in positions.items():
            if pos['held'] + 1 >= hold and all(x['symbol'] != symbol for x in exits):
                exits.append(dict(symbol=symbol, reason='time'))
        entries.sort(key=lambda x: (-x['score'], x['symbol']))
        for order in entries + exits:
            order['range'] = self.range_for(order['symbol'], day)
        leverage, env = self.leverage(day)
        return dict(asof=day, created=time.time(), entries=entries, exits=exits, missing=missing,
                    leverage=leverage, env=env)


def mark_value(acc):
    slip, fee = acc['params']['slippage_bps'] / 1e4, acc['params']['fee_bps'] / 1e4
    return acc['cash'] + sum(p['qty'] * p['last_close'] * (1 - slip) * (1 - fee) for p in acc['positions'].values())


def step(acc, book, day, prev, pending):
    p = acc['params']
    fee, slip = p['fee_bps'] / 1e4, p['slippage_bps'] / 1e4
    limits = HORIZONS[HORIZON]
    reward = reward_for(p['strategy'], HORIZON)
    lev = pending.get('leverage', p['leverage'])  # frozen at the previous close with the plan
    positions, totals = acc['positions'], acc['totals']
    log = dict(date=day, processed_at=time.time(), buys=[], sells=[], skipped=[], notes=[])
    if pending.get('env'):
        log['notes'].append(f"市场环境 {pending['env']['label']}：新开仓总敞口上限 {lev:g} 倍")
    exited = set()

    # Borrowed cash accrues interest for the calendar days since the previous close.
    gap = (dt.date.fromisoformat(day) - dt.date.fromisoformat(prev)).days
    if acc['cash'] < -.005 and p['margin_rate']:  # ignore float dust when 1x spends cash to the cent
        interest = -acc['cash'] * p['margin_rate'] / 100 * gap / 365
        acc['cash'] -= interest
        totals['interest'] += interest

    def sell(symbol, raw, reason):
        pos = positions.pop(symbol)
        fill = max(1e-6, raw * (1 - slip))
        proceeds = pos['qty'] * fill * (1 - fee)
        pnl = proceeds - pos['cost']
        acc['cash'] += proceeds
        totals['fees'] += pos['qty'] * fill * fee
        exited.add(symbol)
        acc['trades'].append(dict(date=day, side='sell', symbol=symbol, group=pos['group'], reason=reason, price=fill,
                                  qty=pos['qty'], fee=pos['qty'] * fill * fee, pnl=pnl,
                                  r=pnl / pos['risk'] if pos['risk'] > 0 else None, entry_date=pos['entry_date'],
                                  entry=pos['entry'], held=pos['held']))
        log['sells'].append(symbol)

    # A price basis change (split re-adjustment) rescales the position instead of booking a fake loss.
    for symbol, pos in positions.items():
        bar = book.bar(symbol, pos['entry_date'])
        if bar and abs(bar['open'] / pos['entry_open'] - 1) > .02:
            ratio = bar['open'] / pos['entry_open']
            for key in ('entry', 'entry_open', 'stop', 'initial_stop', 'last_close'):
                pos[key] *= ratio
            if pos['target'] is not None:
                pos['target'] *= ratio
            pos['qty'] /= ratio
            log['notes'].append(f'{symbol} 历史价格基准变化 ×{ratio:.4f}（拆股或复权），已按比例调整持仓')

    for pos in positions.values():
        pos['held'] += 1
    signal_exits = {x['symbol'] for x in pending['exits'] if x['reason'] == 'signal'}

    # 1. At the open: gap stop, gap above target, rule exit, holding limit.
    for symbol, pos in list(positions.items()):
        bar = book.bar(symbol, day)
        if not bar:
            log['notes'].append(f'{symbol} 缺少 {day} 日线，沿用上一收盘估值，未检查止损')
            continue
        if bar['open'] <= pos['stop']:
            sell(symbol, bar['open'], 'gap_stop')
        elif pos['target'] is not None and bar['open'] >= pos['target']:
            sell(symbol, pos['target'], 'take_profit')
        elif symbol in signal_exits:
            sell(symbol, bar['open'], 'signal')
        elif pos['held'] >= limits['hold']:
            sell(symbol, bar['open'], 'time')

    # 2. Entries from the previous close, best score first, sized on equity at the open.
    opens = {s: (book.bar(s, day) or {}).get('open') or pos['last_close'] for s, pos in positions.items()}
    gross = sum(pos['qty'] * opens[s] for s, pos in positions.items())
    equity_open = acc['cash'] + gross
    for order in pending['entries']:
        symbol = order['symbol']
        if symbol in positions or symbol in exited:
            continue
        bar = book.bar(symbol, day)
        if not bar:
            log['skipped'].append(dict(symbol=symbol, why='当日无行情'))
            continue
        price = bar['open'] * (1 + slip)
        distance = max(order['atr'] * limits['atr'], price * .015)
        stop = max(1e-6, price - distance)
        per_risk = price * (1 + fee) - stop * (1 - slip) * (1 - fee)
        want = min(equity_open * p['risk_pct'] / 100 / per_risk, equity_open * p['position_cap'] / 100 / (price * (1 + fee)))
        room = lev * equity_open - gross
        if lev <= 1:
            room = min(room, acc['cash'])
        qty = min(want, max(0.0, room) / (price * (1 + fee)))
        if equity_open <= 0 or qty * price < MIN_FILL:
            log['skipped'].append(dict(symbol=symbol, why='仓位容量已满'))
            continue
        cost = qty * price * (1 + fee)
        acc['cash'] -= cost
        gross += qty * bar['open']
        totals['fees'] += qty * price * fee
        positions[symbol] = dict(symbol=symbol, group=order['group'], qty=qty, entry=price, entry_open=bar['open'],
                                 entry_date=day, stop=stop, initial_stop=stop,
                                 target=price + reward * distance if reward else None, cost=cost, risk=qty * per_risk,
                                 held=0, score=order['score'], last_close=bar['close'])
        acc['trades'].append(dict(date=day, side='buy', symbol=symbol, group=order['group'], reason='signal',
                                  price=price, qty=qty, fee=qty * price * fee, pnl=None, r=None, score=order['score']))
        log['buys'].append(symbol)

    # 3. Inside the bar: stop first, then target (no optimistic intraday path).
    for symbol, pos in list(positions.items()):
        bar = book.bar(symbol, day)
        if not bar:
            continue
        if bar['low'] <= pos['stop']:
            sell(symbol, pos['stop'], 'stop_loss')
        elif pos['target'] is not None and bar['high'] >= pos['target']:
            sell(symbol, pos['target'], 'take_profit')
        else:
            pos['last_close'] = bar['close']

    value = mark_value(acc)
    spy = book.spy.get(day)
    acc['equity'].append(dict(date=day, equity=value, cash=acc['cash'],
                              gross=sum(x['qty'] * x['last_close'] for x in positions.values()),
                              positions=len(positions), leverage=lev,
                              benchmark=p['capital'] * spy['close'] / acc['benchmark']['base'] if spy else None))
    acc['log'] = (acc['log'] + [log])[-LOG_KEEP:]
    if value <= 0:
        acc['status'] = 'stopped'
        acc['message'] = '账户权益归零，已停止'


def advance(ident, now=None, loader=None):
    now = now or dt.datetime.now(NY)
    with LOCK:
        acc = load(ident)
        if acc['status'] != 'active':
            return public(acc, now)
        anchor = dt.date.fromisoformat(acc['anchor'])
        target = latest_settled(now)
        if target < anchor:
            acc['message'] = f'等待 {anchor} 收盘数据稳定后（收盘后约 45 分钟）生成第一批开盘计划'
            acc['last_attempt'] = time.time()
            save(acc)
            return public(acc, now)
        if acc['last_processed'] >= target.isoformat() and acc.get('pending'):
            return public(acc, now)
        acc['last_attempt'] = time.time()
        try:
            bars, problems = (loader or load_histories)(acc['params']['pool'], target)
        except ValueError as exc:
            acc['message'] = str(exc)
            save(acc)
            return public(acc, now)
        book = Book(acc, bars)
        book.spy = daily_rows(bars[BENCHMARK], False)
        # The environment also feeds the VIX buckets of the display band; only regime mode reports problems.
        env_bars, env_problems = regime.load(target)
        book.vix = regime.vix_closes(env_bars)
        if acc['params'].get('leverage_mode') == 'regime':
            try:
                book.env = regime.states(env_bars) if len(env_bars) == len(regime.SYMBOLS) else {}
            except (KeyError, ValueError, ZeroDivisionError):
                book.env = {}
            problems.update({'环境 ' + k: v for k, v in env_problems.items()})
        if acc['benchmark'] is None:
            if acc['anchor'] not in book.spy:
                acc['message'] = f"基准 SPY 缺少 {acc['anchor']} 日线，稍后重试"
                save(acc)
                return public(acc, now)
            acc['benchmark'] = dict(symbol=BENCHMARK, base=book.spy[acc['anchor']]['close'])
            capital = acc['params']['capital']
            acc['equity'].append(dict(date=acc['anchor'], equity=capital, cash=capital, gross=0, positions=0,
                                      benchmark=capital))
        prev = acc['last_processed']
        for day in sessions_between(dt.date.fromisoformat(prev), target):
            day = day.isoformat()
            if day not in book.spy:
                acc['message'] = f'基准 SPY 尚无 {day} 日线，稍后重试'
                break
            pending = acc['pending'] if acc['pending'] and acc['pending']['asof'] == prev else book.plan(prev)
            step(acc, book, day, prev, pending)
            acc['last_processed'] = prev = day
            acc['pending'] = None
            if acc['status'] != 'active':
                break
        else:
            acc['message'] = None
        if acc['status'] == 'active' and (not acc['pending'] or acc['pending']['asof'] != acc['last_processed']):
            acc['pending'] = book.plan(acc['last_processed'])
        if problems:
            names = '、'.join(sorted(problems)[:6])
            acc['message'] = (acc['message'] + '；' if acc['message'] else '') + f'{len(problems)} 个标的行情不可用：{names}'
        acc['updated'] = time.time()
        save(acc)
        return public(acc, now)


# ---- views -----------------------------------------------------------------------------------
def summary(acc):
    p = acc['params']
    capital = p['capital']
    curve = acc['equity']
    value = curve[-1]['equity'] if curve else capital
    peak, drawdown = capital, 0.0
    for point in curve:
        peak = max(peak, point['equity'])
        drawdown = max(drawdown, 1 - point['equity'] / peak)
    closed = [t for t in acc['trades'] if t['side'] == 'sell']
    rs = [t['r'] for t in closed if t['r'] is not None]
    slip, fee = p['slippage_bps'] / 1e4, p['fee_bps'] / 1e4
    open_pnl = sum(x['qty'] * x['last_close'] * (1 - slip) * (1 - fee) - x['cost'] for x in acc['positions'].values())
    bench = curve[-1].get('benchmark') if curve else None
    gross = curve[-1]['gross'] if curve else 0
    return dict(equity=value, return_pct=100 * (value / capital - 1),
                benchmark_return_pct=100 * (bench / capital - 1) if bench else None,
                max_drawdown_pct=100 * drawdown, closed=len(closed),
                win_rate=100 * sum(t['pnl'] > 0 for t in closed) / len(closed) if closed else None,
                avg_r=sum(rs) / len(rs) if rs else None, realized=sum(t['pnl'] for t in closed), open_pnl=open_pnl,
                fees=acc['totals']['fees'], interest=acc['totals']['interest'],
                exposure_pct=100 * gross / value if value > 0 else None, cash=acc['cash'],
                positions=len(acc['positions']), sessions=max(0, len(curve) - 1))


def public(acc, now=None):
    now = now or dt.datetime.now(NY)
    out = {k: v for k, v in acc.items() if k != 'log'}
    out['log'] = list(reversed(acc['log'][-60:]))
    out['summary'] = summary(acc)
    out['pool_label'] = POOL_LABELS.get(acc['params']['pool'], acc['params']['pool'])
    out['strategy_name'] = NAMES.get(acc['params']['strategy'], acc['params']['strategy'])
    out['mode_label'] = MODES[acc['params'].get('leverage_mode', 'fixed')]
    out['updating'] = acc['id'] in RUNNING
    try:
        target = latest_settled(now)
        last = dt.date.fromisoformat(acc['last_processed'])
        out['behind'] = len(sessions_between(last, target)) if target > last else 0
        following = next_session(last)
        out['next_open'] = dict(date=following.isoformat(), at=bounds(following)[0].timestamp())
    except ValueError:
        out['behind'], out['next_open'] = None, None
    return out


def list_accounts():
    rows = []
    for acc in all_accounts():
        rows.append(dict(id=acc['id'], name=acc['name'], created=acc['created'], status=acc['status'],
                         anchor=acc['anchor'], last_processed=acc['last_processed'], params=acc['params'],
                         summary=summary(acc), updating=acc['id'] in RUNNING))
    return dict(accounts=rows, defaults={k: v[0] for k, v in FIELDS.items()},
                limits={k: [v[1], v[2]] for k, v in FIELDS.items()}, pools=POOL_LABELS,
                strategies=[dict(id=s['id'], name=s['name']) for s in STRATEGIES], modes=MODES,
                regime=dict(neutral=regime.NEUTRAL, headwind=regime.HEADWIND), version=VERSION)


init()
