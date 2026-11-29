import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'backend'))
import market

DAY=86400

def bars(start,n,price=100.0,step=DAY):
 return [{'time':start+i*step,'open':price+i,'high':price+i+1,'low':price+i-1,'close':price+i,'volume':1000.0} for i in range(n)]

class LongHistoryTests(unittest.TestCase):
 def setUp(self):
  self.temp=tempfile.TemporaryDirectory();self.original=market.DB
  market.DB=Path(self.temp.name)/'test.sqlite';market.init()
 def tearDown(self):market.DB=self.original;self.temp.cleanup()
 def seed(self,key,value,age):
  with market.db() as c:c.execute('INSERT OR REPLACE INTO cache VALUES(?,?,?)',(key,time.time()-age,json.dumps(value)))

 def test_yahoo_requests_long_ranges_only_when_asked(self):
  urls=[]
  def fake(url):
   urls.append(url);raise ValueError('stop')
  with patch.object(market,'get_json',side_effect=fake):
   for args in [('SPY','1d'),('SPY','1d',True),('SPY','1h'),('SPY','1h',True)]:
    with self.assertRaises(ValueError):market.yahoo(*args)
  self.assertEqual([u.split('range=')[1].split('&')[0] for u in urls],['2y','10y','60d','730d'])

 def test_coinbase_long_paging_stops_before_listing(self):
  calls=[]
  def fake(url):
   calls.append(url)
   if len(calls)>2:return []
   end=int(time.time())//DAY*DAY-(len(calls)-1)*280*DAY
   return [[end-k*DAY-DAY,99,101,100,100,5] for k in range(280)]
  with patch.object(market,'get_json',side_effect=fake):
   value=market.coinbase('BTC-USD','1d',keep=3650*DAY)
  self.assertEqual(len(calls),3);self.assertEqual(len(value['bars']),560)

 def test_coinbase_incremental_requests_one_page(self):
  calls=[]
  def fake(url):
   calls.append(url);end=int(time.time())//DAY*DAY
   return [[end-k*DAY-DAY,99,101,100,100,5] for k in range(5)]
  with patch.object(market,'get_json',side_effect=fake):
   value=market.coinbase('BTC-USD','1d',since=int(time.time())-3*DAY)
  self.assertEqual(len(calls),1);self.assertEqual(len(value['bars']),5)

 def test_extend_merges_trims_and_refuses_mismatch(self):
  old=bars(0,10);new=bars(8*DAY,5,price=108)
  merged=market.extend(old,new,keep=100*DAY)
  self.assertEqual(len(merged),13);self.assertEqual(merged[-1]['time'],12*DAY)
  self.assertEqual(len(market.extend(old,new,keep=5*DAY)),6)
  split=bars(8*DAY,5,price=54)  # history re-adjusted 2:1 since the old fetch
  self.assertIsNone(market.extend(old,split,keep=100*DAY))
  self.assertIsNone(market.extend(old,bars(20*DAY,3),keep=100*DAY))

 def test_long_history_refreshes_from_fresh_screener_cache_without_request(self):
  now=int(time.time())//DAY*DAY
  long_bars=bars(now-2000*DAY,1800)
  recent=[dict(b) for b in long_bars[-400:]]+bars(now-200*DAY,5,price=long_bars[-1]['close']+1)
  self.seed('bars:SPY:1d:long',{'bars':long_bars,'source':'Yahoo','events':{'dividends':{'1':{'amount':1}}}},age=30*DAY)
  self.seed('bars:SPY:1d',{'bars':recent,'source':'Yahoo','events':{'dividends':{'2':{'amount':1}}}},age=60)
  with patch.object(market,'public_us_history',side_effect=AssertionError('should not fetch')):
   h=market.history('SPY','1d',long=True)
  self.assertEqual(h['count'],1805);self.assertEqual(h['span'],'long')
  self.assertEqual(set(h['events']['dividends']),{'1','2'})

 def test_long_history_refetches_when_screener_cache_is_stale(self):
  now=int(time.time())//DAY*DAY
  self.seed('bars:SPY:1d:long',{'bars':bars(now-2000*DAY,1800),'source':'Yahoo'},age=30*DAY)
  self.seed('bars:SPY:1d',{'bars':bars(now-500*DAY,400),'source':'Yahoo'},age=5*DAY)
  full={'bars':bars(now-3000*DAY,2500),'source':'Yahoo','events':{}}
  with patch.object(market,'public_us_history',return_value=full) as fetch:
   h=market.history('SPY','1d',long=True)
  fetch.assert_called_once_with('SPY','1d',long=True);self.assertEqual(h['count'],2500)

 def test_standard_history_keeps_separate_cache(self):
  now=int(time.time())//DAY*DAY
  self.seed('bars:SPY:1d:long',{'bars':bars(now-2000*DAY,1800),'source':'Yahoo'},age=10)
  self.seed('bars:SPY:1d',{'bars':bars(now-500*DAY,400),'source':'Yahoo'},age=10)
  self.assertEqual(market.history('SPY','1d')['count'],400)
  self.assertEqual(market.history('SPY','1d',long=True)['count'],1800)

if __name__=='__main__':unittest.main()
