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
import workspace
from control_pool import POOLS, VERSION as POOL_VERSION
from us_sessions import CALENDAR_SOURCE, NY, due_session

SCOPES = (('fixed-stock','stock',False), ('fixed-etf','etf',False), ('hot','stock',True))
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
    return dict(day=day, tasks={scope:rows.get(scope) for scope,_,_ in SCOPES},
                scan=screening.job_status(), control_version=POOL_VERSION,
                pools=POOLS, calendar=CALENDAR_SOURCE, supported_through=2028)


def finish_queued(day, scope, task):
    """Recover completed archives even if Vernier restarted after the scan."""
    try:
        card=scorecards.get_card(task['id'])
    except ValueError:
        card=None
    if card:
        suffixes=('', '-trend', '-breakout')
        try:
            if any(scorecards.get_card(task['id']+s)['blockers'] for s in suffixes):
                task.update(state='retry',message='榜单覆盖不足或日期未对齐',ready=card['ready'],total=card['total'])
            else:
                task.update(state='complete',message='三套规则已归档',ready=card['ready'],total=card['total'])
        except ValueError:
            task.update(state='retry',message='归档未完整完成')
    else:
        task.update(state='retry',message='上一次扫描尚未归档')
    write_task(day,scope,task)
    return task


def collect(day, tasks):
    for scope, group, hot in SCOPES:
        task=tasks.get(scope,{})
        if task.get('state')=='queued':
            task=finish_queued(day,scope,task)
        if task.get('state')=='complete' or task.get('attempts',0)>=MAX_ATTEMPTS:
            continue
        if time.time()-task.get('started',0)<RETRY_SECONDS:
            continue
        attempt=dict(attempts=task.get('attempts',0)+1,started=time.time(),state='queued')
        try:
            job=screening.launch(group,'medium',hot=hot,daily=day)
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
        if card['blockers'] or card['group']=='crypto' or 'eval:'+card['id'] in tasks:
            continue
        windows=scorecards.outcome_windows(card,reference)
        if any(filled.get((card['id'],n),0)<card['ready'] for n in windows):
            try:
                scorecards.launch_evaluation(card['id'])
            except ValueError:
                return
            write_task(day,'eval:'+card['id'],dict(state='attempted',started=time.time()))
            return


def tick():
    day=due_session(dt.datetime.now(NY))
    if not day:
        return
    scan=screening.job_status()
    replay_job=replay.status()
    if (scan and scan['state'] in ('running','stopping')) or (replay_job and replay_job['state']=='running'):
        return
    if scorecards.is_evaluating():
        return
    tasks=read_tasks(day)
    reference, _=scorecards.read_reference('stock')
    if max(reference,default=None)!=day:
        return
    if collect(day,tasks)=='done':
        attempt=tasks.get('candidate-queue',{})
        state=selection.status()
        saved=(state['snapshot'] or {}).get('date')
        if (saved!=day and workspace.has_candidates() and attempt.get('attempts',0)<MAX_ATTEMPTS
                and time.time()-attempt.get('started',0)>=RETRY_SECONDS
                and (state['job'] or {}).get('state')!='running'):
            selection.launch()
            write_task(day,'candidate-queue',dict(attempts=attempt.get('attempts',0)+1,started=time.time()))
        # Paper accounts read the bars the scans just refreshed, so they advance after the scans.
        paper.run_due()
        pending_evaluations(reference,tasks,day)


def run(stop):
    while not stop.wait(10):
        try:
            tick()
        except Exception as exc:
            print('收盘研究任务：'+str(exc),flush=True)
