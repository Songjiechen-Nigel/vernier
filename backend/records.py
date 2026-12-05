"""Saved experiment records: one record per distinct input, lists that tell records apart, deletion on request."""
import hashlib
import json
import sqlite3
from contextlib import closing

import market

TABLES = ('runs', 'portfolio_runs')
SLOTS = 8   # strategies summarised per strategy-lab record


def signature(**parts):
    """Same inputs and the same data snapshot give the same signature; a new rule version gives a new one."""
    return hashlib.sha256(json.dumps(parts, sort_keys=True, allow_nan=False).encode()).hexdigest()[:24]


def existing(table, sig):
    if table not in TABLES:
        raise ValueError('未知记录表')
    with closing(market.db()) as db:
        row = db.execute(f"SELECT id FROM {table} WHERE json_extract(payload,'$.signature')=? "
                         'ORDER BY created DESC LIMIT 1', (sig,)).fetchone()
    return row[0] if row else None


def delete(table, ident):
    if table not in TABLES:
        raise ValueError('未知记录表')
    with closing(market.db()) as db, db:
        removed = db.execute(f'DELETE FROM {table} WHERE id=?', (ident,)).rowcount
        if table == 'runs':
            try:
                db.execute('DELETE FROM basket_snapshots WHERE id=?', (ident,))
            except sqlite3.OperationalError:   # no basket has been saved yet
                pass
    if not removed:
        raise ValueError('记录不存在')
    return dict(ok=True, id=ident)


def _extract(table, paths, limit):
    """Read a few fields of each record in one pass; payloads also hold trades and price snapshots."""
    with closing(market.db()) as db:
        rows = db.execute(f"SELECT id, created, json_extract(payload, {', '.join('?' * len(paths))}) FROM {table} "
                          'ORDER BY created DESC LIMIT ?', (*paths, limit)).fetchall()
    return [(ident, created, json.loads(values)) for ident, created, values in rows]


def strategy_runs(limit=60):
    head = ['$.symbol', '$.horizon', '$.params', '$.kind', '$.requested_dates', '$.start', '$.end',
            '$.coverage', '$.results[0].full.start', '$.results[0].full.end']
    tail = [f'$.results[{i}].{field}' for i in range(SLOTS) for field in ('name', 'checks.status', 'test.trades')]
    out = []
    for ident, created, values in _extract('runs', head + tail, limit):
        symbol, horizon, params, kind, dates, start, end, coverage, first, last = values[:len(head)]
        strategies = [dict(name=values[k], status=values[k + 1], trades=values[k + 2])
                      for k in range(len(head), len(values), 3) if values[k]]
        out.append(dict(id=ident, created=created, symbol=symbol, horizon=horizon, params=params or {},
                        kind=kind or 'single', dates=dates or {}, start=start or first, end=end or last,
                        coverage=coverage, strategies=strategies))
    return out


def portfolio_runs(limit=60):
    paths = ['$.groups', '$.params', '$.start', '$.end', '$.sessions', '$.benchmark', '$.version',
             '$.results.topk.metrics', '$.results.limited.metrics',
             '$.benchmark_curve[0].value', '$.benchmark_curve[#-1].value']
    out = []
    for ident, created, values in _extract('portfolio_runs', paths, limit):
        groups, params, start, end, sessions, benchmark, version, topk, limited, first, last = values
        out.append(dict(id=ident, created=created, groups=groups or {}, params=params or {}, start=start, end=end,
                        sessions=sessions, benchmark=benchmark, version=version,
                        topk=_brief(topk, sessions, benchmark), limited=_brief(limited, sessions, benchmark),
                        benchmark_return_pct=100 * (last / first - 1) if first and last else None))
    return out


def _brief(metrics, sessions, benchmark):
    out = {k: (metrics or {}).get(k) for k in ('return_pct', 'cagr_pct', 'drawdown_pct', 'exposure_pct')}
    years = (sessions or 0) / (365 if benchmark == 'BTC-USD' else 252)
    if out['cagr_pct'] is None and out['return_pct'] is not None and years >= .5 and out['return_pct'] > -100:
        # Records saved before portfolio-1.3 have no yearly rate; same formula as portfolio.annualized.
        out['cagr_pct'] = 100 * ((1 + out['return_pct'] / 100) ** (1 / years) - 1)
    return out
