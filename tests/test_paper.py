import datetime as dt
import math
from pathlib import Path
import random
import sys
import tempfile
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'backend'))
import market
import paper
import strategy as s
from us_sessions import NY, bounds

DAYS = [d for d in (dt.date(2026, 1, 2) + dt.timedelta(days=k) for k in range(363)) if bounds(d)]


def at(day, hour, minute=0):
    return dt.datetime.combine(dt.date.fromisoformat(day), dt.time(hour, minute), NY)


def series(seed=5, scale=1.0):
    r, last, out = random.Random(seed), 100.0, []
    for i, day in enumerate(DAYS):
        op = last
        cl = max(5, op + math.sin(i / 8) * 1.6 + .1 + r.uniform(-1.5, 1.5))
        hi, lo = max(op, cl) + r.uniform(.2, 1.5), max(.5, min(op, cl) - r.uniform(.2, 1.5))
        out.append(dict(time=int(bounds(day)[0].timestamp()), open=op * scale, high=hi * scale, low=lo * scale,
                        close=cl * scale, volume=1e6))
        last = max(5, cl + r.uniform(-.8, .8))
    return out


def upto(bars, day):
    return [b for b in bars if dt.datetime.fromtimestamp(b['time'], NY).date().isoformat() <= day]


class PaperTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = patch.object(market, 'DB', Path(self.tmp.name) / 'paper.sqlite')
        self.db.start()
        # Every advance reads the environment (VIX buckets of the display band); never the network here.
        self.env = patch.object(paper.regime, 'load', return_value=({}, {}))
        self.env.start()
        market.init()
        paper.init()

    def tearDown(self):
        self.env.stop()
        self.db.stop()
        self.tmp.cleanup()

    def account(self, pool, body, created, data):
        with patch.object(paper, 'POOLS', pool):
            acc = paper.create(dict(body, pool='stock'), now=created, start=False)
        return acc['id']

    def advance(self, ident, pool, now, data):
        loader = lambda _pool, target: ({k: upto(v, target.isoformat()) for k, v in data.items()}, {})
        with patch.object(paper, 'POOLS', pool):
            return paper.advance(ident, now, loader)

    def test_calendar_anchor_and_settle(self):
        self.assertEqual(paper.opened_session(at('2026-11-29', 12)).isoformat(), '2026-11-27')
        self.assertEqual(paper.opened_session(at('2026-11-30', 8)).isoformat(), '2026-11-27')
        self.assertEqual(paper.opened_session(at('2026-11-30', 11)).isoformat(), '2026-11-30')
        self.assertEqual(paper.latest_settled(at('2026-11-30', 11)).isoformat(), '2026-11-27')
        self.assertEqual(paper.latest_settled(at('2026-11-30', 16, 50)).isoformat(), '2026-11-30')
        self.assertEqual([d.isoformat() for d in paper.sessions_between(dt.date(2026, 11, 25), dt.date(2026, 11, 30))],
                         ['2026-11-27', '2026-11-30'])

    def test_matches_backtest_fills_for_one_symbol(self):
        bars = series()
        pool = {'stock': {'AAA': '测试'}}
        data = {'SPY': series(9), 'AAA': bars}
        for rule in ('trend', 'trend_runner', 'breakout'):
            ident = self.account(pool, dict(strategy=rule), at('2026-04-01', 18), data)
            acc = self.advance(ident, pool, at('2026-12-30', 18), data)
            index = {dt.datetime.fromtimestamp(b['time'], NY).date().isoformat(): i for i, b in enumerate(bars)}
            ref = s.backtest(upto(bars, '2026-12-30'), 'medium', rule, capital=5000, start_index=index['2026-04-02'])
            day = lambda t: dt.datetime.fromtimestamp(t, NY).date().isoformat()
            want = [(day(t['entry_time']), day(t['exit_time']), round(t['entry'], 6), round(t['exit'], 6), round(t['pnl'], 6))
                    for t in ref['trades'] if t['reason'] != 'end_of_test']
            got = [(t['entry_date'], t['date'], round(t['entry'], 6), round(t['price'], 6), round(t['pnl'], 6))
                   for t in acc['trades'] if t['side'] == 'sell']
            self.assertGreaterEqual(len(want), 3, rule)
            self.assertEqual(got, want, rule)
            self.assertTrue(all(t['date'] > '2026-04-01' for t in acc['trades']))
            self.assertEqual(acc['pending']['asof'], '2026-12-30')
            self.assertEqual(acc['equity'][0], dict(date='2026-04-01', equity=5000, cash=5000, gross=0, positions=0,
                                                    benchmark=5000))

    def test_orders_wait_for_a_settled_close_and_stay_forward(self):
        pool = {'stock': {'AAA': '测试'}}
        data = {'SPY': series(9), 'AAA': series()}
        ident = self.account(pool, {}, at('2026-04-01', 11), data)
        acc = self.advance(ident, pool, at('2026-04-01', 11), data)
        self.assertIsNone(acc['pending'])
        self.assertIn('等待', acc['message'])
        acc = self.advance(ident, pool, at('2026-04-01', 17), data)
        self.assertEqual((acc['pending']['asof'], acc['last_processed'], acc['trades']), ('2026-04-01', '2026-04-01', []))
        acc = self.advance(ident, pool, at('2026-04-06', 18), data)
        self.assertEqual(acc['last_processed'], '2026-04-06')
        self.assertEqual([p['date'] for p in acc['equity']], ['2026-04-01', '2026-04-02', '2026-04-06'])  # Apr 3 is Good Friday

    def test_plan_carries_the_display_range_band(self):
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from test_range_band import walk
        with patch.object(paper, 'POOLS', {'stock': {'AAA': '测试'}}):
            params, _ = paper.setup(dict(strategy='trend_runner'))
            book = paper.Book(dict(params=params, positions={}), {'AAA': walk(600)})
        days = list(book.tables['AAA']['index'])
        self.assertIsNone(book.range_for('AAA', days[100]))  # still warming up
        band = book.range_for('AAA', days[-1])
        self.assertEqual(set(band), {'hi', 'lo', 'vix'})
        self.assertTrue(band['lo'][0] < band['lo'][1] < band['lo'][2] and band['hi'][0] < band['hi'][1] < band['hi'][2])
        self.assertLess(band['lo'][1], band['hi'][1])  # pre-open quantiles of two variables may overlap at the edges
        for k in range(len(days) - 60, len(days)):
            plan = book.plan(days[k])
            self.assertTrue(all('range' in o for o in plan['entries'] + plan['exits']))
        book.show_range = False
        self.assertIsNone(book.range_for('AAA', days[-1]))

    def test_leverage_caps_gross_and_charges_interest(self):
        base = series(3)
        data = {'SPY': series(9), **{k: [dict(b, open=b['open'] * m, high=b['high'] * m, low=b['low'] * m, close=b['close'] * m)
                                         for b in base] for k, m in (('AAA', 1), ('BBB', 2), ('CCC', 3), ('DDD', 4))}}
        pool = {'stock': dict.fromkeys(('AAA', 'BBB', 'CCC', 'DDD'), '测试')}
        for lev in (1, 2):
            ident = self.account(pool, dict(strategy='trend_runner', risk_pct=3, position_cap=100, leverage=lev),
                                 at('2026-03-02', 18), data)
            acc = self.advance(ident, pool, at('2026-12-30', 18), data)
            ratio = max(p['gross'] / p['equity'] for p in acc['equity'])
            self.assertTrue(any(t['side'] == 'buy' for t in acc['trades']))
            if lev == 1:
                self.assertGreaterEqual(min(p['cash'] for p in acc['equity']), -1e-6)
                self.assertEqual(acc['totals']['interest'], 0)
            else:
                self.assertGreater(ratio, 1.05)
                self.assertGreater(acc['totals']['interest'], 0)
            # Opening exposure never exceeds the cap; closes may drift with prices.
            self.assertLess(ratio, lev * 1.25)

    def test_regime_mode_follows_the_environment(self):
        base = series(3)
        data = {'SPY': series(9), **{k: [dict(b, open=b['open'] * m, high=b['high'] * m, low=b['low'] * m, close=b['close'] * m)
                                         for b in base] for k, m in (('AAA', 1), ('BBB', 2), ('CCC', 3), ('DDD', 4))}}
        pool = {'stock': dict.fromkeys(('AAA', 'BBB', 'CCC', 'DDD'), '测试')}
        body = dict(strategy='trend_runner', risk_pct=3, position_cap=100)
        with self.assertRaises(ValueError):
            paper.setup(dict(leverage_mode='regime', leverage=1))
        rising = [dict(b, open=100 * 1.002 ** i, high=100 * 1.002 ** i, low=100 * 1.002 ** i, close=100 * 1.002 ** i)
                  for i, b in enumerate(series())]
        flat = lambda v: [dict(b, open=v, high=v, low=v, close=v, volume=0) for b in rising]

        def run(env_bars, **extra):
            ident = self.account(pool, dict(body, **extra), at('2026-03-02', 18), data)
            with patch.object(paper.regime, 'load', return_value=(env_bars, {})):
                return self.advance(ident, pool, at('2026-12-30', 18), data)

        calm = {'RSP': rising, '^VIX': flat(15), '^VIX3M': flat(18)}
        fear = {'RSP': rising, '^VIX': flat(20), '^VIX3M': flat(18)}
        start = min(paper.regime.states(calm))  # first complete reading (20 weeks of RSP)
        tail = run(calm, leverage=2, leverage_mode='regime')
        before = {p['leverage'] for p in tail['equity'][1:] if p['date'] <= start}
        after = {p['leverage'] for p in tail['equity'][1:] if p['date'] > start}
        self.assertEqual((before, after), ({1}, {2}))  # no reading yet -> 1x; calm uptrend -> 2x
        self.assertEqual((tail['pending']['leverage'], tail['pending']['env']['state']), (2, 'tailwind'))
        self.assertTrue(any(p['gross'] / p['equity'] > 1.05 for p in tail['equity'] if p['date'] > start))
        # Inverted VIX curve: headwind, half exposure for new entries and never borrowing.
        afraid = run(fear, leverage=2, leverage_mode='regime')
        self.assertEqual({p['leverage'] for p in afraid['equity'][1:] if p['date'] > start}, {.5})
        self.assertGreaterEqual(min(p['cash'] for p in afraid['equity']), -1e-6)
        self.assertEqual(afraid['totals']['interest'], 0)
        # Positions opened during the 1x warm-up keep their own exits; once they are gone, gross stays <= 0.5x.
        late = [p for p in afraid['equity'] if p['date'] > '2026-10-01']
        self.assertLess(max(p['gross'] / p['equity'] for p in late), .5 * 1.25)
        # Environment data unavailable: 1x, no borrowing, and the plan says so.
        blind = run({}, leverage=2, leverage_mode='regime')
        self.assertEqual(blind['pending']['env']['state'], 'unknown')
        self.assertEqual({p['leverage'] for p in blind['equity'][1:]}, {1})
        self.assertGreaterEqual(min(p['cash'] for p in blind['equity']), -1e-6)

    def test_split_readjustment_rescales_position(self):
        pool = {'stock': {'AAA': '测试'}}
        bars = series()
        data = {'SPY': series(9), 'AAA': bars}
        ident = self.account(pool, dict(strategy='trend_runner'), at('2026-04-01', 18), data)
        day = None
        for d in DAYS[DAYS.index(dt.date(2026, 4, 2)):]:
            acc = self.advance(ident, pool, at(d.isoformat(), 18), data)
            if acc['positions']:
                day = d
                break
        self.assertIsNotNone(day)
        before = acc['summary']['equity']
        qty = acc['positions']['AAA']['qty']
        split = {'SPY': data['SPY'], 'AAA': [dict(b, open=b['open'] / 4, high=b['high'] / 4, low=b['low'] / 4,
                                                  close=b['close'] / 4) for b in bars]}
        following = DAYS[DAYS.index(day) + 1].isoformat()
        acc = self.advance(ident, pool, at(following, 18), split)
        if acc['positions']:
            self.assertAlmostEqual(acc['positions']['AAA']['qty'], qty * 4)
        self.assertTrue(any('价格基准变化' in n for n in acc['log'][0]['notes']))
        self.assertLess(abs(acc['summary']['equity'] / before - 1), .2)

    def test_validation_stop_and_delete(self):
        with self.assertRaises(ValueError):
            paper.setup(dict(leverage=4))
        with self.assertRaises(ValueError):
            paper.setup(dict(pool='crypto'))
        params, name = paper.setup({})
        self.assertEqual((params['capital'], params['leverage'], params['risk_pct']), (5000, 1, 1))
        self.assertIn('1 倍', name)
        ident = paper.create({}, now=at('2026-04-01', 18), start=False)['id']
        self.assertEqual(paper.stop(ident)['status'], 'stopped')
        with self.assertRaises(ValueError):
            paper.refresh(ident)
        self.assertEqual(paper.advance(ident, at('2026-05-01', 18))['last_processed'], '2026-04-01')
        self.assertEqual(paper.list_accounts()['accounts'][0]['id'], ident)
        paper.delete(ident)
        with self.assertRaises(ValueError):
            paper.load(ident)


if __name__ == '__main__':
    unittest.main()
