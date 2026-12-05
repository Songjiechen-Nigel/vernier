"""Run one close-of-session research queue while Vernier is awake."""
import datetime as dt
import json
import time
from contextlib import closing

import market
import paper
import replay
import scorecards
import screening
import selection
from strategy import RANKING_STRATEGIES
from control_pool import POOLS, VERSION as POOL_VERSION
from us_sessions import CALENDAR_SOURCE, NY, due_session

SCOPES = (('fixed-stock','stock',False), ('fixed-etf','etf',False), ('hot','stock',True))
ROTATION = (('rotation-stock','stock',False), ('rotation-etf','etf',False))
CRYPTO = (('crypto30','crypto',False),)
ROTATION_SIZE = {'stock': 60, 'etf': 30}
RETRY_SECONDS = 600
MAX_ATTEMPTS = 3


def read_tasks(day):
    if not day:
        return {}
    with closing(market.db()) as db:
        return {scope:json.loads(raw) for scope,raw in db.execute(
            'SELECT scope,payload FROM research_tasks WHERE day=?',(day,)
        )}


def write_task(day, scope, task):
    with closing(market.db()) as db, db:
        db.execute('INSERT OR REPLACE INTO research_tasks VALUES(?,?,?,?)',
                   (day,scope,time.time(),json.dumps(task)))


def recent_cycle():
    with closing(market.db()) as db:
        row=db.execute("SELECT max(day) FROM research_tasks WHERE scope IN ('fixed-stock','fixed-etf','hot')").fetchone()
    return row[0] if row else None


def status():
    day=due_session(dt.datetime.now(NY)) or recent_cycle()
    rows=read_tasks(day)
    crypto_day = utc_day()
    tasks = {scope:rows.get(scope) for scope,_,_ in SCOPES + ROTATION}
    tasks['crypto30'] = read_tasks(crypto_day).get('crypto30')
    return dict(day=day, crypto_day=crypto_day, tasks=tasks,
                scan=screening.job_status(), control_version=POOL_VERSION,
                pools=POOLS, calendar=CALENDAR_SOURCE, supported_through=2028)


def finish_queued(day, scope, task):
    """Recover completed archives even if Vernier restarted after the scan."""
    try:
        card=scorecards.get_card(task['id'])
    except ValueError:
        card=None
    if card:
        try:
            cards = [card] + [scorecards.get_card(task['id']+'-'+r['id']) for r in RANKING_STRATEGIES if r['id'] != card['strategy']]
            failed = {r['symbol']:r.get('error') or r['state'] for c in cards for r in c['entries'] if r['state']!='ready'}
            blockers = list(dict.fromkeys(reason for c in cards for reason in c['blockers']))
            task.update(ready=card['total']-len(failed),total=card['total'],failed=failed,
                        state='retry' if failed or blockers else 'complete',
                        message=' · '.join(blockers) or ('部分标的待补数' if failed else '各规则已归档'))
        except ValueError:
            task.update(state='retry',message='归档未完整完成')
    else:
        task.update(state='retry',message='上一次扫描尚未归档')
    write_task(day,scope,task)
    return task


def utc_day(now=None):
    now = now or dt.datetime.now(dt.timezone.utc)
    return (now.astimezone(dt.timezone.utc).date()-dt.timedelta(days=1)).isoformat()


def rotation_symbols(group, scope, day):
    catalog = screening.directory('us')
    if catalog.get('error') or catalog.get('fallback'):
        raise ValueError('全市场目录不可用，等待重试')
    symbols = sorted(x['symbol'] for x in catalog['items'] if x['asset']==group and
                     not x.get('review') and x['symbol'] not in POOLS[group])
    with closing(market.db()) as db:
        row = db.execute('SELECT payload FROM research_tasks WHERE scope=? AND day<? ORDER BY day DESC LIMIT 1',
                         (scope,day)).fetchone()
    previous = (json.loads(row[0]).get('symbols') or []) if row else []
    cursor = previous[-1] if previous else ''
    return ([s for s in symbols if s>cursor]+[s for s in symbols if s<=cursor])[:ROTATION_SIZE[group]]


def priority_symbols():
    with closing(market.db()) as db:
        names = {s for s, in db.execute('SELECT DISTINCT symbol FROM candidate_lists')}
        for raw, in db.execute('SELECT payload FROM paper_accounts'):
            acc = json.loads(raw)
            if acc['status']=='active':
                names.update(acc['positions'])
    return names


def collect(day, tasks, scopes=SCOPES):
    for scope, group, hot in scopes:
        task=tasks.get(scope,{})
        if task.get('state')=='queued':
            task=finish_queued(day,scope,task)
        if task.get('state')=='complete' or task.get('attempts',0)>=MAX_ATTEMPTS:
            continue
        if time.time()-task.get('started',0)<RETRY_SECONDS:
            continue
        attempt=dict(task,attempts=task.get('attempts',0)+1,started=time.time(),state='queued')
        try:
            options = {}
            if scope.startswith('rotation-'):
                symbols = task.get('symbols') or rotation_symbols(group,scope,day)
                attempt['symbols'] = symbols
                options.update(batch=scope,symbols=symbols)
            elif scope=='crypto30':
                options['batch'] = scope
            elif scope.startswith('fixed-'):
                options['priority'] = priority_symbols()
            if task.get('failed') and not hot and scope!='crypto30':
                options['retry_symbols'] = set(task['failed'])
            job=screening.launch(group,'medium',hot=hot,daily=day,**options)
            attempt['total'] = len(attempt.get('symbols') or []) or task.get('total') or job['total']
            attempt['id']=job['id']
        except ValueError as exc:
            if '已有扫描' in str(exc):
                return 'busy'
            attempt.update(state='retry',message=str(exc))
        write_task(day,scope,attempt)
        return 'started'
    return 'done'


def pending_evaluations(reference, tasks, day):
    with closing(market.db()) as db:
        rows=db.execute('SELECT payload FROM scorecards WHERE created>=? ORDER BY created',
                        (time.time()-95*86400,)).fetchall()
        filled={(ident,window):len(json.loads(raw)['returns']) for ident,window,raw in
                db.execute('SELECT o.id,o.horizon,o.payload FROM scorecard_outcomes o '
                           'JOIN scorecards s ON o.id=s.id WHERE s.created>=?',(time.time()-95*86400,))}
    for raw, in rows:
        card=json.loads(raw)
        if card['blockers'] or card['scope'].startswith('rotation-') or card['group']=='crypto' or 'eval:'+card['id'] in tasks:
            continue
        windows=scorecards.outcome_windows(card,reference)
        if any(filled.get((card['id'],n),0)<card['ready'] for n in windows):
            try:
                scorecards.launch_evaluation(card['id'])
            except ValueError:
                return
            write_task(day,'eval:'+card['id'],dict(state='attempted',started=time.time()))
            return


def refresh_selection(now):
    # A daytime restart may still produce the latest ranking. Entry-window checks keep it historical.
    day=paper.latest_settled(now).isoformat()
    state=selection.status()
    if state['expected']!=day or (state['snapshot'] or {}).get('date')==day:
        return
    attempt=read_tasks(day).get('candidate-queue',{})
    if (attempt.get('attempts',0)<MAX_ATTEMPTS and time.time()-attempt.get('started',0)>=RETRY_SECONDS
            and (state['job'] or {}).get('state')!='running'):
        selection.launch()
        write_task(day,'candidate-queue',dict(attempts=attempt.get('attempts',0)+1,started=time.time()))


def tick():
    now=dt.datetime.now(NY)
    refresh_selection(now)
    day=due_session(now)
    scan=screening.job_status()
    replay_job=replay.status()
    if (scan and scan['state'] in ('running','stopping')) or (replay_job and replay_job['state']=='running'):
        return
    if scorecards.is_evaluating():
        return
    if day:
        tasks=read_tasks(day)
        if collect(day,tasks)!='done':
            return
    crypto_day=utc_day()
    if collect(crypto_day, read_tasks(crypto_day), CRYPTO)!='done':
        return
    if day:
        if collect(day,tasks,ROTATION)!='done':
            return
        reference,_=scorecards.read_reference('stock')
        if max(reference,default=None)==day:
            pending_evaluations(reference,tasks,day)


def run_paper(stop):
    while not stop.wait(15):
        try:
            paper.run_due()
        except Exception as exc:
            print('模拟盘收盘任务：'+str(exc),flush=True)


def run(stop):
    while not stop.wait(10):
        try:
            tick()
        except Exception as exc:
            print('收盘研究任务：'+str(exc),flush=True)
