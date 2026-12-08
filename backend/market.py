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
import zlib
from pathlib import Path
from strategy import BarRangeError, validate_bars, HORIZONS
from universe import find
from us_sessions import HOLIDAYS, NY, bounds

ROOT=Path(__file__).resolve().parents[1]
DATA=ROOT/'data';DATA.mkdir(exist_ok=True)
DB=DATA/'research.sqlite'
DEFAULT_ETFS=('SPY','QQQ','SMH','SOXX')
UNIVERSE=[{'symbol':s,'name':n,'asset':'crypto' if s.endswith('-USD') else 'etf' if s in DEFAULT_ETFS else 'stock'} for s,n in [
 ('SPY','S&P 500 ETF'),('QQQ','Nasdaq 100 ETF'),('SMH','VanEck Semiconductor ETF'),('SOXX','iShares Semiconductor ETF'),
 ('NVDA','NVIDIA'),('AAPL','Apple'),('MSFT','Microsoft'),('AMZN','Amazon'),('META','Meta Platforms'),('GOOGL','Alphabet'),
 ('AMD','AMD'),('INTC','Intel'),('TSLA','Tesla'),('JPM','JPMorgan Chase'),('MSTR','Strategy'),('CRCL','Circle Internet Group'),
 ('SPCX','SpaceX'),('BTC-USD','Bitcoin'),('ETH-USD','Ethereum'),('SOL-USD','Solana'),('ADA-USD','Cardano')]]
LOCKS={};GUARD=threading.Lock();COIN_LOCK=threading.Lock();COIN_LAST=0
YAHOO_LOCK=threading.Lock()
YAHOO_LAST=0

def db():
 c=sqlite3.connect(str(DB),timeout=20);c.execute('PRAGMA journal_mode=WAL');c.execute('PRAGMA busy_timeout=20000');return c

# Cache rows are zlib-compressed JSON behind a 2-byte tag (bars repeat the same keys, so they shrink ~5x).
# Rows written before 2026-12-02 are plain JSON text; unpack reads both, and each refresh rewrites one.
PACKED=b'z1'
def pack(value):return PACKED+zlib.compress(json.dumps(value,allow_nan=False,separators=(',',':')).encode(),6)
def unpack(raw):
 if isinstance(raw,memoryview):raw=bytes(raw)
 if isinstance(raw,bytes):return json.loads(zlib.decompress(raw[2:]) if raw.startswith(PACKED) else raw)
 return json.loads(raw)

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
 date=dt.datetime.fromtimestamp(t,NY)
 hours=bounds(date.date())
 end=(hours[1] if hours else date.replace(hour=16,minute=0,second=0,microsecond=0)).timestamp()
 step={'5m':300,'1h':3600}.get(interval)
 return min(t+step,end) if step else end

def daily_session_open(crypto,now=None):
 if crypto:return True
 current=dt.datetime.fromtimestamp(time.time() if now is None else now,NY)
 window=bounds(current.date())
 return bool(window and window[0]<=current<window[1])

def opening_price(t,price):
 try:price=float(price)
 except (TypeError,ValueError):return None
 return {'time':int(t),'open':price} if math.isfinite(price) and price>0 else None

# Research span. Yahoo serves ~10 years of daily and ~730 days of hourly bars from the same endpoint
# (range=max silently downgrades daily to monthly). Crypto trades 24/7, so one year of hourly
# Coinbase candles (~8,760) already exceeds two years of US session hours and keeps paging short.
LONG_RANGE={'1d':'10y','1h':'730d'}
LONG_KEEP={'us':{'1d':3660*86400,'1h':730*86400},'crypto':{'1d':3650*86400,'1h':365*86400}}

def patch_close(t,i,q,meta,interval):
 """A finished daily row whose only gap is the close, filled from the regular-session price in the same response.

 Yahoo sometimes publishes the evening's daily row with open / high / low / volume but close = null
 while meta already holds the official close (regularMarketTime at or after that session's end, same
 day). The patched bar keeps high / low around open and close and carries patched='close'; the next
 refresh replaces it once Yahoo finalises the row. Anything else stays skipped.
 """
 if interval!='1d':return None
 try:
  row={k:q[k][i] for k in ('open','high','low','close','volume')}
 except (KeyError,IndexError):return None
 price,at=meta.get('regularMarketPrice'),meta.get('regularMarketTime')
 if row['close'] is not None or not isinstance(price,(int,float)) or not isinstance(at,(int,float)):return None
 if any(not isinstance(row[k],(int,float)) or not math.isfinite(row[k]) or row[k]<=0 for k in ('open','high','low')):return None
 if not math.isfinite(price) or price<=0:return None
 if not (bar_end(t,'1d',False)<=at and dt.datetime.fromtimestamp(at,NY).date()==dt.datetime.fromtimestamp(t,NY).date()):return None
 volume=row['volume'] if isinstance(row['volume'],(int,float)) else meta.get('regularMarketVolume')
 if not isinstance(volume,(int,float)) or not math.isfinite(volume) or volume<0:return None
 op,cl=float(row['open']),float(price)
 return {'time':t,'open':op,'high':max(float(row['high']),op,cl),'low':min(float(row['low']),op,cl),'close':cl,
         'volume':float(volume),'patched':'close'}

def yahoo_chart(symbol,interval,long=False):
 span=LONG_RANGE[interval] if long else ('2y' if interval=='1d' else '60d')
 query=urllib.parse.urlencode({'range':span,'interval':interval,'events':'div,splits','includePrePost':'false'})
 data=get_json('https://query1.finance.yahoo.com/v8/finance/chart/'+urllib.parse.quote(symbol)+'?'+query)
 if not data.get('chart',{}).get('result'):raise ValueError('Yahoo 无有效结果')
 return data['chart']['result'][0]

def yahoo(symbol,interval,long=False):
 result=yahoo_chart(symbol,interval,long);q=result['indicators']['quote'][0];bars=[];now=time.time();daily_open=None
 for i,t in enumerate(result.get('timestamp',[])):
  if t>now:continue
  if bar_end(t,interval,False)>now:
   if interval=='1d' and daily_session_open(False,now):
    try:daily_open=opening_price(t,q['open'][i])
    except IndexError:pass
   continue
  b={'time':t}
  try:b.update({k:float(q[k][i]) for k in ['open','high','low','close','volume']})
  except (TypeError,IndexError):
   b=patch_close(t,i,q,result['meta'],interval)
   if not b:continue
  bars.append(b)
 validate_bars(bars)
 # Never mix adjusted close with unadjusted OHLC. Exclude dividend total-return claims.
 return {'bars':bars,'daily_open':daily_open,'source':'Yahoo Finance · 公开接口','delay':'非保证实时 · 延迟未知','adjustment':'供应商原始 OHLC，未计现金分红；拆股及异常缺口需复核','currency':result['meta'].get('currency','USD'),'events':result.get('events',{}),'quote':{'price':result['meta'].get('regularMarketPrice'),'time':result['meta'].get('regularMarketTime')}}

def coinbase(symbol,interval,keep=None,since=None):
 """Completed candles in 280-candle pages, newest first.

 keep: seconds of history to page back (default three pages, ~840 candles); paging stops early
 once a page is empty because the product was not listed yet.
 since: incremental refresh; only pages newer than this timestamp are requested.
 """
 seconds=3600 if interval=='1h' else 86400;now=int(time.time());end=now//seconds*seconds;bars={};daily_open=None
 pages=3 if keep is None else math.ceil(keep/(280*seconds))
 for k in range(pages if since is None else 10**6):
  finish=end-k*280*seconds;start=finish-280*seconds
  if since is not None and finish<=since:break
  request_end=now if k==0 and interval=='1d' else finish
  query=urllib.parse.urlencode({'granularity':seconds,'start':dt.datetime.fromtimestamp(start,dt.timezone.utc).isoformat(),'end':dt.datetime.fromtimestamp(request_end,dt.timezone.utc).isoformat()})
  rows=get_json('https://api.exchange.coinbase.com/products/'+symbol+'/candles?'+query)
  if not isinstance(rows,list):raise ValueError('Coinbase 数据异常')
  if not rows and k>0 and keep is not None:break
  for row in rows:
   t,low,high,op,cl,vol=row
   if start<=t<end:bars[t]={'time':int(t),'open':float(op),'high':float(high),'low':float(low),'close':float(cl),'volume':float(vol)}
   elif k==0 and interval=='1d' and t==end:daily_open=opening_price(t,op)
 ordered=sorted(bars.values(),key=lambda b:b['time'])
 if since is None:validate_bars(ordered)
 return {'bars':ordered,'daily_open':daily_open,'source':'Coinbase Exchange','delay':'公开现货行情 · 单一交易所','adjustment':'USD 现货，不含杠杆 / 资金费','currency':'USD','events':{},'quote':None}

def cached(key,ttl,fetch,not_before=None):
 with GUARD:lock=LOCKS.setdefault(key,threading.Lock())
 with lock:
  with db() as c:row=c.execute('SELECT fetched,payload FROM cache WHERE key=?',(key,)).fetchone()
  if row and (not_before is None or row[0]>=not_before) and time.time()-row[0]<ttl:return unpack(row[1]),row[0],None
  try:
   value=fetch();at=time.time()
   with db() as c:c.execute('INSERT OR REPLACE INTO cache VALUES(?,?,?)',(key,at,pack(value)))
   return value,at,None
  except Exception as e:
   label=f'HTTP {e.code}' if hasattr(e,'code') else type(e).__name__
   if isinstance(e,BarRangeError):label=str(e)
   if row:return unpack(row[1]),row[0],label+' · 更新失败，保留缓存'
   raise ValueError('公开数据暂不可用：'+label) from e

def stale_bar(end, interval, crypto, fetched, error=None, now=None):
 now = time.time() if now is None else now
 if error or now - fetched > (900 if interval == '1h' else 26*3600):
  return True
 if crypto:
  return now-end > seconds_for(interval)*2
 current = dt.datetime.fromtimestamp(now, NY)
 closed = dt.datetime.fromtimestamp(end, NY)
 if interval=='1d' and current.year in HOLIDAYS:
  for offset in range(8):
   day=current.date()-dt.timedelta(days=offset)
   if day.year not in HOLIDAYS:break
   window=bounds(day)
   if window and current>=window[1]+dt.timedelta(minutes=45):return closed.date()<day
 # Fall back to weekdays outside the published calendar, and for hourly freshness.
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
 return unpack(row[1])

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

def recover_coinbase(symbol, interval, cache_key):
 """Refresh the recent closed candles and merge them into the same chart cache."""
 previous=peek(cache_key)
 if previous:
  step=seconds_for(interval)
  last=previous['bars'][-1]['time']
  end=int(time.time())//step*step
  if end-last<=280*step:
   # One overlapping page repairs old holes as well as bars that closed while offline.
   fresh=coinbase(symbol,interval,since=end-280*step)
   merged=extend(previous['bars'],fresh['bars'],839*step)
   if merged:
    return dict(fresh,bars=merged)
 return coinbase(symbol,interval)

def recent_crypto_gaps(bars,interval,now):
 step=seconds_for(interval)
 end=int(now)//step*step
 window=24 if interval=='1h' else 7
 # Do not count periods before the first known candle of a newly listed market.
 start=max(bars[0]['time'],end-window*step)
 available={b['time'] for b in bars if start<=b['time']<end}
 return dict(interval=interval,expected=max(0,(end-start)//step),missing=sum(t not in available for t in range(start,end,step)))

def history(symbol,interval,not_before=None,long=False,ttl=None,recover=False):
 """Bars plus freshness metadata. long=True is the research span (separate cache, ~10y daily)."""
 item=find(symbol)
 if not item or interval not in ('1d','1h'):raise ValueError('不支持的标的或周期')
 crypto=item['asset']=='crypto';ttl=ttl or (120 if interval=='1h' else 600)
 short_key='bars:'+symbol+':'+interval;long_key=short_key+':long'
 if long:
  value,fetched,error=cached(long_key,ttl,lambda:long_fetch(symbol,interval,crypto,short_key,long_key,ttl),not_before)
 else:
  if crypto and recover:
   value,fetched,error=cached(short_key,min(ttl,20),lambda:recover_coinbase(symbol,interval,short_key),not_before)
  else:
   value,fetched,error=cached(short_key,ttl,lambda:coinbase(symbol,interval) if crypto else public_us_history(symbol,interval),not_before)
 result=dict(value)
 end=bar_end(value['bars'][-1]['time'],interval,crypto)
 stale=stale_bar(end,interval,crypto,fetched,error)
 daily_open=value.get('daily_open') if interval=='1d' else None
 now=time.time()
 if not (daily_open and not stale and daily_session_open(crypto,now)
         and end<=daily_open['time']<=now<bar_end(daily_open['time'],'1d',crypto)
         and math.isfinite(daily_open['open']) and daily_open['open']>0):daily_open=None
 gaps=sum(1 for a,b in zip(value['bars'],value['bars'][1:]) if crypto and b['time']-a['time']>seconds_for(interval))
 result.update({'symbol':symbol,'interval':interval,'fetched_at':fetched,'last_bar_at':value['bars'][-1]['time'],'bar_end_at':end,'asset':item['asset'],'stale':stale,'error':error,'gaps':gaps,'count':len(value['bars']),'read_only':True,'daily_open':daily_open})
 if crypto:result['recent_closed']=recent_crypto_gaps(value['bars'],interval,now)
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
