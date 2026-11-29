"""Persist lightweight score snapshots and refresh them with one bounded worker."""
import json
import math
import threading
import time
import uuid
from contextlib import closing

import market
import hotlist
from control_pool import POOLS, VERSION as POOL_VERSION
import scorecards
from market_context import read_benchmark, relative_strength
from strategy import ENTRY_FILTERS, HORIZONS, RANKING_STRATEGIES, RULES, STRATEGIES, plan
from universe import directory

INTERVALS = ('1d', '1h')
GROUPS = ('stock', 'etf', 'crypto')
SORTS = ('score', 'change', 'price', 'asof', 'symbol', 'cap', 'relative_strength', 'hot_priority', 'hot_move', 'hot_dollars', 'hot_rvol')
STRATEGY_IDS = {s['id'] for s in STRATEGIES}
_job_lock = threading.Lock()
_stop = threading.Event()
_job = None

def observe(symbol, interval):
    return record_history(market.history(symbol, interval))

def record_history(h):
    """Index a history read so radar rows reuse chart data."""
    symbol, interval = h['symbol'], h['interval']
    bars = h['bars']
    row = dict(
        price=bars[-1]['close'], change=100*(bars[-1]['close']/bars[-2]['close']-1),
        asof=h['last_bar_at'], bar_end=h['bar_end_at'], fetched_at=h['fetched_at'],
        source=h['source'], delay=h['delay'], stale=h['stale'], error=h['error'],
        plans={name: {sid: plan(bars,name,sid) for sid in STRATEGY_IDS}
               for name, spec in HORIZONS.items() if spec['interval'] == interval},
    )
    if interval == '1d':
        row['daily_closes'] = {date:bar['close'] for date,bar in
                               scorecards.daily_rows(bars[-26:],h['asset']=='crypto').items()}
    with closing(market.db()) as connection, connection:
        connection.execute('INSERT OR REPLACE INTO scan_results VALUES(?,?,?)',
                           (symbol, interval, json.dumps(row, allow_nan=False)))
    return row

def record_failure(symbol, interval, error):
    with closing(market.db()) as connection, connection:
        existing = connection.execute('SELECT payload FROM scan_results WHERE symbol=? AND interval=?',
                                      (symbol, interval)).fetchone()
        row = json.loads(existing[0]) if existing else {}
        row.update(error=str(error), stale=True)
        connection.execute('INSERT OR REPLACE INTO scan_results VALUES(?,?,?)',
                           (symbol, interval, json.dumps(row)))

def result_cache(interval):
    with closing(market.db()) as connection:
        return {symbol: json.loads(payload) for symbol, payload in
                connection.execute('SELECT symbol,payload FROM scan_results WHERE interval=?', (interval,))}

def job_status():
    with _job_lock:
        return {k:v for k,v in _job.items() if k!='scope_symbols'} if _job else None

def listing(group, horizon, strategy, search='', sort='score', desc=True, page=1, size=30, include_review=False, focus='all', hot=False):
    if group not in GROUPS or horizon not in HORIZONS or strategy not in STRATEGY_IDS or sort not in SORTS or focus not in ('all','setups','risk'):
        raise ValueError('未知筛选条件')
    market_type = 'crypto' if group == 'crypto' else 'us'
    catalog = directory(market_type)
    hot_data=hotlist.lookup(catalog) if hot and group=='stock' else None
    hot_rows=hot_data['items'] if hot_data else {}
    interval = HORIZONS[horizon]['interval']
    scores = result_cache(interval)
    daily = {} if market_type=='crypto' else scores if interval=='1d' else result_cache('1d')
    benchmark = read_benchmark() if market_type=='us' and any(x.get('daily_closes') for x in daily.values()) else {'stale': True}
    pool = [x for x in catalog['items'] if x['asset'] == group]
    excluded = sum(bool(x.get('review')) for x in pool)
    query = search.casefold().strip()
    rows = []
    for item in pool:
        if hot_data and item['symbol'] not in hot_rows:
            continue
        if not include_review and item.get('review'):
            continue
        if query and query not in (item['symbol']+' '+item['name']).casefold():
            continue
        props = scores.get(item['symbol'], {})
        row = dict(item, **{k: v for k, v in props.items() if k not in ('plans','daily_closes')})
        if hot_data:
            hot_row=hot_rows[item['symbol']]
            row.update(hot_priority=hot_row['priority'],hot_move=hot_row['change'],
                       hot_dollars=hot_row['dollar_volume'],hot_rvol=hot_row['rvol'],
                       hot_bucket=hot_row['bucket'])
        # Rows cached before a variant existed fall back to its base rule's identical score; a variant
        # that filters entries has its own eligibility, so it waits for the next scan instead.
        plans = props.get('plans', {}).get(horizon, {})
        p = plans.get(strategy) or (None if strategy in ENTRY_FILTERS else plans.get(RULES[strategy]))
        if props.get('error'):
            state = 'error'
        elif not p:
            state = 'pending'
        elif market.stale_bar(props['bar_end'], interval, group=='crypto', props['fetched_at']):
            state = 'stale'
        elif p['score'] is None:
            state = 'insufficient'
        else:
            state = 'ready'
        row.update(state=state, plan=p if state=='ready' else None,
                   score=p['score'] if state=='ready' else None)
        day = daily.get(item['symbol'], {})
        if (not benchmark['stale'] and day.get('daily_closes')
                and not market.stale_bar(day['bar_end'],'1d',False,day['fetched_at'],day['error'])):
            row['relative_strength'] = relative_strength(day['daily_closes'], benchmark['closes'])
        risk = item.get('review') or (state=='ready' and p['entry']<p['slow'] and p['fast']<p['slow'])
        row['watch'] = 'risk' if risk else 'setups' if state=='ready' and p['eligible'] else None
        rows.append(row)
    coverage = {state:sum(row['state']==state for row in rows)
                for state in ('ready','stale','pending','error','insufficient')}
    watch_counts = {key:sum(x['watch']==key for x in rows) for key in ('setups','risk')}
    leaders = sorted((x for x in rows if x['state']=='ready' and not x.get('review')
                      and (x.get('relative_strength') or 0)>0),
                     key=lambda x:(-x['relative_strength'],x['symbol']))[:5]
    if focus!='all':
        rows = [row for row in rows if row['watch']==focus]
    key = 'market_cap' if sort=='cap' else sort
    known = [x for x in rows if x.get(key) is not None]
    unknown = [x for x in rows if x.get(key) is None]
    known.sort(key=lambda x:x['symbol'])
    known.sort(key=lambda x:x[key], reverse=desc)
    unknown.sort(key=lambda x:x['symbol'])
    ordered = known + unknown
    pages = max(1, math.ceil(len(rows)/size))
    page = min(max(1,page),pages)
    return dict(items=ordered[(page-1)*size:page*size], page=page, pages=pages, count=len(rows),
                group_total=len(pool), excluded=excluded, coverage=coverage, covered_total=sum(coverage.values()),
                watch_counts=watch_counts,
                hot={k:v for k,v in hot_data.items() if k!='items'}|{'count':len(hot_rows)} if hot_data else None,
                leaders=leaders, benchmark_date=benchmark.get('date') if not benchmark['stale'] else None, directory={
                    k:v for k,v in catalog.items() if k!='items'
                }, job=job_status())

def launch(group, horizon, symbols=None, include_review=False, strategy='chan', hot=False, *, daily=None):
    if group not in GROUPS or horizon not in HORIZONS or strategy not in STRATEGY_IDS:
        raise ValueError('未知市场或周期')
    catalog = directory('crypto' if group=='crypto' else 'us')
    eligible = {x['symbol'] for x in catalog['items'] if x['asset']==group
                and (include_review or not x.get('review'))}
    if hot and group!='stock':
        raise ValueError('热门榜目前支持美股')
    hot_data=hotlist.lookup(catalog) if hot else None
    if hot_data:
        eligible.intersection_update(hot_data['items'])
    if symbols is not None:
        if not isinstance(symbols,list) or len(symbols)>100 or any(not isinstance(s,str) for s in symbols):
            raise ValueError('扫描请求超出范围')
        eligible.intersection_update(symbols)
    if daily and not hot:
        eligible = set(POOLS[group])
    if daily and hot and (hot_data['basis']!='closed' or hot_data['date']!=daily):
        raise ValueError('当日热门榜尚未发布')
    if not eligible:
        raise ValueError('热门榜暂时没有合格候选' if hot else '没有可扫描的标的')
    interval = HORIZONS[horizon]['interval']
    # Continue a partially completed pass, prioritizing symbols without recent data.
    cache = result_cache(interval)
    now = time.time()
    limit = 7200 if group!='crypto' and interval=='1d' else 600
    queue = list(eligible)
    if symbols is None and not hot and not daily:
        queue = [s for s in queue if s not in cache or cache[s].get('error')
                 or (interval=='1d' and not cache[s].get('daily_closes'))
                 or now-cache[s].get('fetched_at',0)>limit
                 or market.stale_bar(cache[s]['bar_end'], interval, group=='crypto', cache[s]['fetched_at'], now=now)]
    if hot_data:
        queue.sort(key=lambda s:hot_data['items'][s]['priority'])
    else:
        queue.sort(key=lambda s:(s in cache,cache.get(s,{}).get('fetched_at',0),s))
    global _job
    with _job_lock:
        if _job and _job['state'] in ('running','stopping'):
            raise ValueError('已有扫描运行中')
        _stop.clear()
        _job = dict(id=uuid.uuid4().hex[:12], group=group, interval=interval,
                    horizon=horizon,strategy=strategy, scope='hot' if hot else 'fixed' if daily else 'page' if symbols is not None else 'group',
                    daily=daily,scope_symbols=sorted(eligible),started=time.time(),state='running',
                    total=len(queue), done=0, errors=0, current=None)
        snapshot = {k:v for k,v in _job.items() if k!='scope_symbols'}
    directory_info = {k:v for k,v in catalog.items() if k!='items'}
    if daily:
        directory_info.update(fixed_pool_version=POOL_VERSION if not hot else None,scheduled_session=daily)
    if hot_data:
        directory_info['candidate_date']=hot_data['date']
        directory_info['candidate_basis']=hot_data['basis']
    threading.Thread(target=run,args=(queue,interval,directory_info),daemon=True).start()
    return snapshot

def run(queue, interval, directory_info):
    state = 'complete'
    reference, error = {}, None
    try:
        if interval=='1d':
            reference,error=scorecards.read_reference(_job['group'])
            if error and 'HTTP 429' in error:
                state='rate_limited'
                return
        for symbol in queue:
            if _stop.is_set():
                state = 'stopped'
                break
            error = None
            with _job_lock:
                _job['current'] = symbol
            try:
                error = observe(symbol, interval)['error']
            except (ValueError, KeyError, OSError) as exc:
                error = str(exc)
                record_failure(symbol, interval, error)
            with _job_lock:
                _job['done'] += 1
                _job['errors'] += bool(error)
            if error and 'HTTP 429' in error:
                state = 'rate_limited'
                break
    finally:
        with _job_lock:
            state = state if _job['done']==_job['total'] or state!='complete' else 'failed'
            job = dict(_job,state=state,current=None)
        try:
            rows=result_cache(interval)
            jobs=[job] if not job.get('daily') else [
                dict(job,strategy=spec['id'],id=job['id'] if spec['id']==job['strategy'] else job['id']+'-'+spec['id'])
                for spec in RANKING_STRATEGIES
            ]
            cards=[scorecards.save_scan(entry,rows,reference,error,directory_info) for entry in jobs]
            ident=job['id']
        except Exception as exc:
            with _job_lock:
                _job.update(state='failed',current=None,archive_error=str(exc))
        else:
            with _job_lock:
                _job.update(state=state,current=None,scorecard_id=ident,scorecard_ids=cards)

def stop():
    with _job_lock:
        if _job and _job['state']=='running':
            _job['state'] = 'stopping'
            _stop.set()
        return {k:v for k,v in _job.items() if k!='scope_symbols'} if _job else None
