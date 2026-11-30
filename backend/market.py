"""Public, read-only market adapters with explicit freshness and durable cache."""
import concurrent.futures
import datetime as dt
import json
import math
import re
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path
from zoneinfo import ZoneInfo
from strategy import validate_bars, HORIZONS
from universe import find
from us_sessions import bounds

ROOT=Path(__file__).resolve().parents[1]
DATA=ROOT/'data';DATA.mkdir(exist_ok=True)
DB=DATA/'research.sqlite'
UNIVERSE=[{'symbol':s,'name':n,'asset':'crypto' if s.endswith('-USD') else 'etf' if s in ('SPY','QQQ') else 'stock'} for s,n in [('SPY','S&P 500 ETF'),('QQQ','Nasdaq 100 ETF'),('NVDA','NVIDIA'),('AAPL','Apple'),('MSFT','Microsoft'),('AMZN','Amazon'),('META','Meta Platforms'),('GOOGL','Alphabet'),('AMD','AMD'),('TSLA','Tesla'),('BTC-USD','Bitcoin'),('ETH-USD','Ethereum'),('SOL-USD','Solana')]]
LOCKS={};GUARD=threading.Lock();COIN_LOCK=threading.Lock();COIN_LAST=0
YAHOO_LOCK=threading.Lock()
YAHOO_LAST=0

def db():
 c=sqlite3.connect(str(DB),timeout=20);c.execute('PRAGMA journal_mode=WAL');c.execute('PRAGMA busy_timeout=20000');return c

def init():
 with db() as c:
  c.execute('CREATE TABLE IF NOT EXISTS cache(key TEXT PRIMARY KEY, fetched REAL, payload TEXT)')
  c.execute('CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, created REAL, payload TEXT)')
  c.execute('CREATE TABLE IF NOT EXISTS documents(id TEXT PRIMARY KEY, created REAL, name TEXT, content TEXT)')
  c.execute('CREATE TABLE IF NOT EXISTS scan_results(symbol TEXT, interval TEXT, payload TEXT, PRIMARY KEY(symbol,interval))')
  c.execute('CREATE TABLE IF NOT EXISTS scorecards(id TEXT PRIMARY KEY, created REAL, payload TEXT)')
  c.execute('CREATE TABLE IF NOT EXISTS scorecard_outcomes(id TEXT, horizon INTEGER, payload TEXT, PRIMARY KEY(id,horizon))')
  c.execute('CREATE TABLE IF NOT EXISTS portfolio_runs(id TEXT PRIMARY KEY, created REAL, payload TEXT)')
  c.execute('CREATE TABLE IF NOT EXISTS replay_runs(id TEXT PRIMARY KEY, created REAL, payload TEXT, snapshot BLOB)')
  c.execute('CREATE TABLE IF NOT EXISTS research_tasks(day TEXT, scope TEXT, at REAL, payload TEXT, PRIMARY KEY(day,scope))')
  c.execute('CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, payload TEXT)')
  c.execute('CREATE TABLE IF NOT EXISTS candidate_lists(name TEXT,symbol TEXT,added REAL,PRIMARY KEY(name,symbol))')
  c.execute('CREATE TABLE IF NOT EXISTS candidate_observations(symbol TEXT,day TEXT,payload TEXT,PRIMARY KEY(symbol,day))')
  c.execute('CREATE TABLE IF NOT EXISTS candidate_alerts(symbol TEXT,day TEXT,created REAL,payload TEXT,PRIMARY KEY(symbol,day))')
  c.execute('CREATE TABLE IF NOT EXISTS flow_archive(source TEXT,symbol TEXT,stamp INTEGER,payload TEXT,PRIMARY KEY(source,symbol,stamp))')

def get_json(url):
 global COIN_LAST,YAHOO_LAST
 if 'coinbase.com' in url:
  with COIN_LOCK:
   time.sleep(max(0,.38-(time.monotonic()-COIN_LAST)));COIN_LAST=time.monotonic()
 if 'finance.yahoo.com' in url:
  with YAHOO_LOCK:
   time.sleep(max(0,.85-(time.monotonic()-YAHOO_LAST)));YAHOO_LAST=time.monotonic()
 for attempt in range(2):
  try:
   req=urllib.request.Request(url,headers={'User-Agent':'Mozilla/5.0 (Vernier local research)','Accept':'application/json'})
   with urllib.request.urlopen(req,timeout=12) as r:return json.load(r)
  except Exception as exc:
   if getattr(exc,'code',None) in (400,401,403,404,429) or attempt:raise
   time.sleep(.4)

def bar_end(t,interval,crypto):
 if crypto:return t+(3600 if interval=='1h' else 86400)
 date=dt.datetime.fromtimestamp(t,ZoneInfo('America/New_York'))
 hours=bounds(date.date())
 end=(hours[1] if hours else date.replace(hour=16,minute=0,second=0,microsecond=0)).timestamp()
 step={'5m':300,'1h':3600}.get(interval)
 return min(t+step,end) if step else end

# Research span. Yahoo serves ~10 years of daily and ~730 days of hourly bars from the same endpoint
# (range=max silently downgrades daily to monthly). Crypto trades 24/7, so one year of hourly
# Coinbase candles (~8,760) already exceeds two years of US session hours and keeps paging short.
LONG_RANGE={'1d':'10y','1h':'730d'}
LONG_KEEP={'us':{'1d':3660*86400,'1h':730*86400},'crypto':{'1d':3650*86400,'1h':365*86400}}

def yahoo(symbol,interval,long=False):
 span=LONG_RANGE[interval] if long else ('2y' if interval=='1d' else '60d')
 query=urllib.parse.urlencode({'range':span,'interval':interval,'events':'div,splits','includePrePost':'false'})
 data=get_json('https://query1.finance.yahoo.com/v8/finance/chart/'+urllib.parse.quote(symbol)+'?'+query)
 if not data.get('chart',{}).get('result'):raise ValueError('Yahoo 无有效结果')
 result=data['chart']['result'][0];q=result['indicators']['quote'][0];bars=[];now=time.time()
 for i,t in enumerate(result.get('timestamp',[])):
  if bar_end(t,interval,False)>now:continue
  b={'time':t}
  try:b.update({k:float(q[k][i]) for k in ['open','high','low','close','volume']})
  except (TypeError,IndexError):continue
  bars.append(b)
 validate_bars(bars)
 # Never mix adjusted close with unadjusted OHLC. Exclude dividend total-return claims.
 return {'bars':bars,'source':'Yahoo Finance · 公开接口','delay':'非保证实时 · 延迟未知','adjustment':'供应商原始 OHLC，未计现金分红；拆股及异常缺口需复核','currency':result['meta'].get('currency','USD'),'events':result.get('events',{}),'quote':{'price':result['meta'].get('regularMarketPrice'),'time':result['meta'].get('regularMarketTime')}}

def coinbase(symbol,interval,keep=None,since=None):
 """Completed candles in 280-candle pages, newest first.

 keep: seconds of history to page back (default three pages, ~840 candles); paging stops early
 once a page is empty because the product was not listed yet.
 since: incremental refresh; only pages newer than this timestamp are requested.
 """
 seconds=3600 if interval=='1h' else 86400;end=int(time.time())//seconds*seconds;bars={}
 pages=3 if keep is None else math.ceil(keep/(280*seconds))
 for k in range(pages if since is None else 10**6):
  finish=end-k*280*seconds;start=finish-280*seconds
  if since is not None and finish<=since:break
  query=urllib.parse.urlencode({'granularity':seconds,'start':dt.datetime.fromtimestamp(start,dt.timezone.utc).isoformat(),'end':dt.datetime.fromtimestamp(finish,dt.timezone.utc).isoformat()})
  rows=get_json('https://api.exchange.coinbase.com/products/'+symbol+'/candles?'+query)
  if not isinstance(rows,list):raise ValueError('Coinbase 数据异常')
  if not rows and k>0 and keep is not None:break
  for row in rows:
   t,low,high,op,cl,vol=row
   if start<=t<end:bars[t]={'time':int(t),'open':float(op),'high':float(high),'low':float(low),'close':float(cl),'volume':float(vol)}
 ordered=sorted(bars.values(),key=lambda b:b['time'])
 if since is None:validate_bars(ordered)
 return {'bars':ordered,'source':'Coinbase Exchange','delay':'公开现货行情 · 单一交易所','adjustment':'USD 现货，不含杠杆 / 资金费','currency':'USD','events':{},'quote':None}

def cached(key,ttl,fetch,not_before=None):
 with GUARD:lock=LOCKS.setdefault(key,threading.Lock())
 with lock:
  with db() as c:row=c.execute('SELECT fetched,payload FROM cache WHERE key=?',(key,)).fetchone()
  if row and (not_before is None or row[0]>=not_before) and time.time()-row[0]<ttl:return json.loads(row[1]),row[0],None
  try:
   value=fetch();at=time.time()
   with db() as c:c.execute('INSERT OR REPLACE INTO cache VALUES(?,?,?)',(key,at,json.dumps(value,allow_nan=False)))
   return value,at,None
  except Exception as e:
   label=f'HTTP {e.code}' if hasattr(e,'code') else type(e).__name__
   if row:return json.loads(row[1]),row[0],label+' · 更新失败，保留缓存'
   raise ValueError('公开数据暂不可用：'+label) from e

def stale_bar(end, interval, crypto, fetched, error=None, now=None):
 now = time.time() if now is None else now
 if error or now - fetched > (900 if interval == '1h' else 26*3600):
  return True
 if crypto:
  return now-end > seconds_for(interval)*2
 # Approximate regular-session freshness without calling holidays data for each symbol.
 et = ZoneInfo('America/New_York')
 current = dt.datetime.fromtimestamp(now, et)
 closed = dt.datetime.fromtimestamp(end, et)
 weekdays = sum((closed.date()+dt.timedelta(days=i)).weekday()<5
                for i in range(1, min(15, (current.date()-closed.date()).days)+1))
 if (current.date()-closed.date()).days > 7 or weekdays > 1:
  return True
 if interval == '1h':
  return current.weekday()<5 and ((
   current.date()==closed.date() and 11<=current.hour<17 and now-end>2*3600
  ) or (current.date()!=closed.date() and current.hour>=12))
 return current.weekday()<5 and current.hour>=18 and current.date()!=closed.date()

# Provider boundary: the active US provider is public Yahoo.
def public_us_history(symbol, interval, long=False):
 return yahoo(symbol.replace('.', '-'), interval, long)

def peek(key,max_age=None):
 """Read a cached value without fetching; None when missing or older than max_age."""
 with db() as c:row=c.execute('SELECT fetched,payload FROM cache WHERE key=?',(key,)).fetchone()
 if not row or (max_age is not None and time.time()-row[0]>=max_age):return None
 return json.loads(row[1])

def extend(previous,fresh,keep):
 """Merge newer bars into an older long history, trimmed to `keep` seconds.

 Returns None when there is no overlapping bar to anchor on, or when overlapping closes differ
 by more than 0.5% (for example a split re-adjusted the vendor's history); callers then refetch.
 """
 if not previous or not fresh:return None
 old={b['time']:b for b in previous}
 overlap=[(old[b['time']],b) for b in fresh if b['time'] in old]
 if not overlap or any(abs(a['close']/b['close']-1)>.005 for a,b in overlap):return None
 merged={**old,**{b['time']:b for b in fresh}}
 newest=max(merged)
 out=[merged[t] for t in sorted(merged) if t>=newest-keep]
 validate_bars(out)
 return out

def with_long_history(symbol,interval,bars):
 """`bars` extended back with the cached research span when both agree; never fetches, never adds newer bars."""
 item=find(symbol);cached=peek('bars:'+symbol+':'+interval+':long')
 if not item or not cached or not bars:return bars
 try:merged=extend(cached['bars'],bars,LONG_KEEP['crypto' if item['asset']=='crypto' else 'us'][interval])
 except ValueError:return bars
 return [b for b in merged if b['time']<=bars[-1]['time']] if merged else bars

def merge_events(*sources):
 out={}
 for events in sources:
  for kind,items in (events or {}).items():out.setdefault(kind,{}).update(items)
 return out

def long_fetch(symbol,interval,crypto,short_key,long_key,ttl):
 keep=LONG_KEEP['crypto' if crypto else 'us'][interval]
 previous=peek(long_key)
 if previous:
  if crypto:
   fresh=coinbase(symbol,interval,since=previous['bars'][-1]['time']-3*seconds_for(interval))
  else:
   # The screener's recent span, when it is at least as fresh as this request needs, costs no request.
   fresh=peek(short_key,ttl)
  merged=extend(previous['bars'],fresh['bars'] if fresh else None,keep)
  if merged:
   meta={k:v for k,v in (fresh or {}).items() if k not in ('bars','events','span')}
   return {**previous,**meta,'bars':merged,'events':merge_events(previous.get('events'),(fresh or {}).get('events')),'span':'long'}
 value=coinbase(symbol,interval,keep=keep) if crypto else public_us_history(symbol,interval,long=True)
 return dict(value,span='long')

def history(symbol,interval,not_before=None,long=False,ttl=None):
 """Bars plus freshness metadata. long=True is the research span (separate cache, ~10y daily)."""
 item=find(symbol)
 if not item or interval not in ('1d','1h'):raise ValueError('不支持的标的或周期')
 crypto=item['asset']=='crypto';ttl=ttl or (120 if interval=='1h' else 600)
 short_key='bars:'+symbol+':'+interval;long_key=short_key+':long'
 if long:
  value,fetched,error=cached(long_key,ttl,lambda:long_fetch(symbol,interval,crypto,short_key,long_key,ttl),not_before)
 else:
  value,fetched,error=cached(short_key,ttl,lambda:coinbase(symbol,interval) if crypto else public_us_history(symbol,interval),not_before)
 result=dict(value)
 end=bar_end(value['bars'][-1]['time'],interval,crypto)
 stale=stale_bar(end,interval,crypto,fetched,error)
 gaps=sum(1 for a,b in zip(value['bars'],value['bars'][1:]) if crypto and b['time']-a['time']>seconds_for(interval))
 result.update({'symbol':symbol,'interval':interval,'fetched_at':fetched,'last_bar_at':value['bars'][-1]['time'],'bar_end_at':end,'asset':item['asset'],'stale':stale,'error':error,'gaps':gaps,'count':len(value['bars']),'read_only':True})
 return result

def seconds_for(interval):return 3600 if interval=='1h' else 86400

def parse_feed_time(value):
 # Python 3.9 accepts only 3 or 6 fractional digits in fromisoformat.
 raw=re.sub(r'\.(\d+)(?=Z|[+-]\d\d:\d\d$)',lambda m:'.'+m[1].ljust(6,'0')[:6],value).replace('Z','+00:00')
 stamp=dt.datetime.fromisoformat(raw)
 if stamp.tzinfo is None:raise ValueError('Ticker timestamp lacks timezone')
 return stamp.timestamp()

def parse_ticker(x):
 result={k:float(x[k]) for k in ('price','bid','ask')}
 if any(not math.isfinite(v) or v<=0 for v in result.values()) or result['bid']>result['ask']:raise ValueError('Invalid ticker prices')
 result['time']=parse_feed_time(x['time'])
 if result['time']>time.time()+60:raise ValueError('Ticker timestamp is in the future')
 return result

def ticker(symbol):
 item=find(symbol)
 if not item:raise ValueError('未知标的')
 if item['asset']=='crypto':
  def fetch():
   x=get_json('https://api.exchange.coinbase.com/products/'+symbol+'/ticker')
   return parse_ticker(x)
  v,at,err=cached('ticker:'+symbol,5,fetch)
  return dict(v,source='Coinbase',fetched_at=at,stale=bool(err) or time.time()-v['time']>60,error=err,kind='public_poll')
 h=history(symbol,'1h');q=h['quote'] or {}
 return dict(q,source='Yahoo',fetched_at=h['fetched_at'],stale=h['stale'],error=h['error'],kind='delayed')

def screen(horizon,strategy):
 if horizon not in HORIZONS:raise ValueError('未知周期')
 def one(item):
  try:
   from screening import observe
   row=observe(item['symbol'],HORIZONS[horizon]['interval'])
   p=dict(row['plans'][horizon][strategy]);h=row
   if h['stale']:p.update(eligible=False,score=None,breakdown=[],action='数据过期',reason='暂停新入场判断，等待数据恢复')
   return dict(item,price=h['price'],change=h['change'],plan=p,stale=h['stale'],source=h['source'],asof=h['asof'],error=h['error'])
  except Exception as e:return dict(item,error=str(e),stale=True,plan=None)
 with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:rows=list(pool.map(one,UNIVERSE))
 return {'items':rows,'horizon':horizon,'at':time.time(),'universe_note':'固定关注池，不代表全市场；现存标的存在幸存者偏差。'}

init()
