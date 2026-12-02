import {useEffect, useRef, useState} from 'react';
import {createChart, LineSeries} from 'lightweight-charts';
import {Activity, ClipboardList, FlaskConical, LoaderCircle, Play} from 'lucide-react';
import type {DataHook, Payload} from './research';
import {chartOptions, palette} from './theme';

type Request = (path:string, body?:Payload)=>Promise<any>;
const markets:Record<string,string> = {stock:'美股', etf:'ETF', crypto:'Crypto'};
const horizons:Record<string,string> = {short:'短期',medium:'中期',long:'长期'};
const strategies:Record<string,string> = {trend:'双均线',trend_runner:'双均线 · 不设止盈',trend_aligned:'双均线 · 趋势对齐',breakout:'20 周期突破',macd_zero:'MACD 零轴下金叉',chan:'分型回踩'};
const coverage:Record<string,string> = {
  ready:'有效', pending:'待扫描', stale:'过期', error:'读取异常', insufficient:'样本不足',
  gap:'交易日缺口', unaligned:'日期不一致',
};
const fills:Record<string,string> = {
  rank:'按排名买入', rebalance:'排名调仓', signal_or_time:'信号或持有期', gap_stop:'跳空止损',
  stop_loss:'触及止损', take_profit:'触及止盈', end:'期末平仓',
};
const pct=(value?:number)=>value==null?'—':(value>0?'+':'')+value.toFixed(2)+'%';
const pp=(value?:number)=>value==null?'—':(value>0?'+':'')+value.toFixed(2)+' pp';
const number=(value?:number)=>value==null?'—':value.toLocaleString('en-US',{maximumFractionDigits:2});
const local=(t:number)=>new Date(t*1000).toLocaleString('zh-CN',{
  timeZone:'America/New_York',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false,
});

export function Scorecards({useData, request}: {useData:DataHook;request:Request}) {
  const list=useData('/scorecards',5000);
  const [id,setId]=useState('');
  const [busy,setBusy]=useState(false);
  const [problem,setProblem]=useState('');
  const [showMissed,setShowMissed]=useState(false);
  const selected=list.data?.find((x:Payload)=>x.id===id)??list.data?.[0];
  const detail=useData(selected?'/scorecards/'+selected.id:'/scorecards',3500);
  const card=selected&&detail.data?.id===selected.id?detail.data:null;
  const [offset,setOffset]=useState(0);
  const rows:Payload[] = card?.entries??[];
  const visible=showMissed?rows.filter(row=>row.state!=='ready'):[...rows].sort(
    (a,b)=>(b.score??-1)-(a.score??-1)||a.symbol.localeCompare(b.symbol));
  const running=card?.evaluation?.state==='running';

  async function evaluate() {
    if (!card||busy||running) return;
    setProblem(''); setBusy(true);
    try {await request('/scorecards/evaluate',{id:card.id});detail.refresh();}
    catch (ex) {setProblem(ex instanceof Error?ex.message:'评估失败');}
    finally {setBusy(false);}
  }

  return <div className="evaluation-layout">
    <section className="panel">
      <div className="panel-title"><h2><ClipboardList size={18}/>扫描成绩单</h2>
        <small>每次手动扫描自动归档</small></div>
      <div className="evaluation-body">
        {list.error&&<p className="notice error" role="alert">{list.error}</p>}
        {list.data?.length?<label>榜单记录
          <select aria-label="榜单记录" value={selected.id} onChange={e=>{
            setId(e.target.value);setShowMissed(false);setOffset(0);setProblem('');
          }}>
            {list.data.map((item:Payload)=><option key={item.id} value={item.id}>
              {local(item.created)} ET · {markets[item.group]} · {horizons[item.horizon]} · {item.scope==='fixed'?'固定池':item.scope==='hot'?'热门批次':item.scope==='page'?'本页':'全组'} · {item.ready}/{item.total}
            </option>)}
          </select></label>:<p>{list.loading?'正在读取扫描记录…':'还没有成绩单。到「机会雷达」完成一次手动扫描即可。'}</p>}
        {selected&&<div className="evidence-cards">
          <div><span>已对齐有效</span><b>{selected.ready} / {selected.total}</b></div>
          <div><span>榜单状态</span><b className={selected.blockers.length?'amber':'green'}>{selected.blockers.length?'部分榜单／仅归档':'可前瞻评估'}</b></div>
          <div><span>对照基准 · 收盘</span><b>{selected.reference} · {selected.date??'—'}</b></div>
        </div>}
        {selected&&<div className="score-audit">
          <small>{strategies[selected.strategy]} · {selected.version} · {selected.directory.source} · {selected.scope==='fixed'?'固定池 · '+selected.directory.fixed_pool_version:selected.scope==='hot'?'仅热门候选 · '+(selected.directory.candidate_date??'—'):selected.scope==='page'?'扫描本页范围':'扫描全组范围'}</small>
          <progress aria-label="有效数据覆盖" max={Math.max(selected.total,1)} value={selected.ready}/>
          <div className="coverage-counters">{Object.entries(coverage).map(([key,label])=>
            <span key={key}>{label} <b>{selected.coverage[key]??0}</b></span>)}</div>
          {selected.blockers.map((reason:string)=><div className="amber" key={reason}>{reason}</div>)}
        </div>}
      </div>
    </section>
    {selected&&<section className="panel">
      <div className="panel-title"><h2><Activity size={17}/>未来收益验证</h2>
        <button className="button ghost" disabled={!card||busy||running||!!selected.blockers.length} onClick={evaluate}>
          {busy||running?<LoaderCircle className="spin" size={15}/>:<Play size={15}/>}
          {running?'评估中':'检查并回填收益'}
        </button>
      </div>
      <div className="evaluation-body">
        <p className="subtle">从榜单保存后的首个可参与开盘计，用 5、10、20 个完整交易日后的收盘价评估。收益仅用于检验排名，未扣交易成本。</p>
        {card?.evaluation&&<p>{card.evaluation.state==='running'?
          `已检查 ${card.evaluation.done}/${card.evaluation.total}`:card.evaluation.message}</p>}
        {(problem||detail.error)&&<p className="notice error" role="alert">{problem||detail.error}</p>}
      </div>
      {card&&<div className="table-wrap"><table><thead><tr>
        <th>观察窗口</th><th>评估状态</th><th>有效样本</th><th>Rank IC</th><th>高／低分组</th><th>组间差</th><th>高分超额</th>
      </tr></thead><tbody>{card.results.map((row:Payload)=><tr key={row.horizon}>
        <td><b>{row.horizon} 日</b>{row.exit&&<small>{row.entry} 至 {row.exit}</small>}</td>
        <td>{row.status}</td><td>{row.n} / {card.ready}</td>
        <td>{row.rank_ic==null?'—':row.rank_ic.toFixed(3)}</td>
        <td>{pct(row.top)} / {pct(row.bottom)}</td><td>{pp(row.spread)}</td><td>{pp(row.excess)}</td>
      </tr>)}</tbody></table></div>}
      <div className="panel-foot">Rank IC 衡量评分与未来收益排名的相关性。高低组各取约四分之一，并列分数整组保留。</div>
    </section>}
    {card&&<section className="panel">
      <div className="panel-title"><h2>评分与缺口明细</h2><label className="checkbox">
        <input type="checkbox" checked={showMissed} onChange={e=>{setShowMissed(e.target.checked);setOffset(0);}}/>只看缺项
      </label></div>
      <div className="table-wrap"><table><thead><tr><th>标的</th><th>评分</th><th>状态</th><th>缺失交易日／异常</th><th>数据来源</th></tr></thead>
        <tbody>{visible.slice(offset,offset+30).map((row)=><tr key={row.symbol}>
          <td><b>{row.symbol}</b></td><td>{row.score??'—'}</td><td>{coverage[row.state]}</td>
          <td>{row.gaps?.join('、')||row.error||'—'}</td><td>{row.source??'—'}</td>
        </tr>)}</tbody></table></div>
      <div className="radar-footer"><span>{visible.length?offset+1:0}–{Math.min(offset+30,visible.length)} / {visible.length}</span>
        <div className="scan-buttons"><button className="button ghost" disabled={!offset} onClick={()=>setOffset(offset-30)}>上一页</button>
          <button className="button ghost" disabled={offset+30>=visible.length} onClick={()=>setOffset(offset+30)}>下一页</button></div></div>
    </section>}
  </div>;
}

const numericFields=[
  ['capital','初始资金 / USD',10000,100],['top_k','最多同时持仓',3,2],
  ['rebalance','调仓间隔 / 日',5,1],['replacements','每期最多替换',1,1],
  ['min_score','最低机会分',50,0],['risk_pct','单笔风险 / %',.5,.1],
  ['position_cap','单仓上限 / %',25,1],['group_cap','风险组上限 / %',50,1],
  ['fee_bps','单边手续费 / bps',10,1],['slippage_bps','单边滑点 / bps',5,1],
] as const;
const initialParams=Object.fromEntries(numericFields.map(([key,,value])=>[key,value]));
const seriesColors={topk:palette.amber,limited:palette.up,benchmark:palette.steel};
function PortfolioChart({result}:{result:Payload}) {
  const ref=useRef<HTMLDivElement>(null);
  useEffect(()=>{
    if(!ref.current)return;
    const chart=createChart(ref.current,chartOptions());
    const lines=[
      [result.results.topk.equity,seriesColors.topk],
      [result.results.limited.equity,seriesColors.limited],
      [result.benchmark_curve,seriesColors.benchmark],
    ] as const;
    for(const [data,color] of lines){
      chart.addSeries(LineSeries,{color,lineWidth:2,priceLineVisible:false,lineStyle:color===seriesColors.benchmark?2:0}).setData(data);
    }
    chart.timeScale().fitContent();
    return ()=>chart.remove();
  },[result]);
  return <div ref={ref} className="evaluation-chart"/>;
}

export function PortfolioLab({useData,request}: {useData:DataHook;request:Request}) {
  const [universe,setUniverse]=useState('SPY:美国股票\nQQQ:美国股票\nIWM:美国股票\nGLD:黄金\nTLT:国债');
  const [params,setParams]=useState<Payload>({...initialParams,horizon:'medium',strategy:'trend',start:'',end:''});
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState('');
  const [result,setResult]=useState<Payload|null>(null);
  const [variant,setVariant]=useState('limited');
  const runs=useData('/portfolio');
  function update(key:string,value:number|string) {setParams(previous=>({...previous,[key]:value}));}
  async function run() {
    setError('');setBusy(true);
    try {
      const parsed=universe.split(/\n/).filter(line=>line.trim()).map(line=>{
        const [symbol,group,...rest]=line.split(/[:：]/);
        if(!symbol.trim()||!group?.trim()||rest.length)throw new Error('每行填写一个「代码:风险组」。');
        return {symbol:symbol.trim(),group:group.trim()};
      });
      setResult(await request('/portfolio',{...params,universe:parsed}));
      runs.refresh();
    } catch(ex) {
      setError(ex instanceof Error?ex.message:'组合回测失败');
    } finally {setBusy(false);}
  }
  async function load(id:string) {
    setError('');setBusy(true);
    try {
      const saved=await request('/portfolio/'+id);
      setResult(saved);setParams(saved.params);
      setUniverse(Object.entries(saved.groups).map(([s,g])=>s+':'+g).join('\n'));
    } catch(ex) {
      setError(ex instanceof Error?ex.message:'无法载入记录');
    } finally {setBusy(false);}
  }

  return <div className="evaluation-layout">
    <div className="portfolio-layout">
      <section className="panel portfolio-form">
        <div className="panel-title"><h2><FlaskConical size={18}/>组合参数</h2></div>
        <div className="evaluation-body">
          <label>标的与风险组
            <textarea aria-label="标的与风险组" rows={5} value={universe} onChange={e=>setUniverse(e.target.value)}/>
          </label>
          <p className="fineprint">每行一个「代码:风险组」，最多 20 个。把有敞口重叠的 ETF 和个股填进同一组。可使用同一交易日历的美股与 ETF，或单独使用 Crypto。</p>
          <div className="form-grid">
            <label>周期<select value={params.horizon} onChange={e=>update('horizon',e.target.value)}>
              <option value="medium">中期日线</option><option value="long">长期日线</option>
            </select></label>
            <label>评分策略<select value={params.strategy} onChange={e=>update('strategy',e.target.value)}>
              {Object.entries(strategies).map(([id,name])=><option value={id} key={id}>{name}</option>)}
            </select></label>
            {numericFields.map(([key,label,,step])=><label key={key}>{label}
              <input type="number" step={step} value={params[key]} onChange={e=>update(key,e.target.value)}/>
            </label>)}
            {['start','end'].map((key,i)=><label key={key}>{i?'结束日期':'开始日期'}
              <input type="date" value={params[key]} onChange={e=>update(key,e.target.value)}/>
            </label>)}
          </div>
          <button className="button primary full" disabled={busy} onClick={run}>
            {busy?<LoaderCircle size={16} className="spin"/>:<Play size={16}/>} {busy?'正在取数或回放…':'对比两种调仓'}
          </button>
          {error&&<div className="notice error" role="alert">{error}</div>}
        </div>
      </section>
      <div className="evaluation-layout">
        {result?<><section className="panel">
          <div className="panel-title"><h2>组合净值</h2><small>{result.sessions} 个交易日</small></div>
          <div className="evaluation-body chart-legend">
            <span style={{color:seriesColors.topk}}>标准 Top-K</span><span style={{color:seriesColors.limited}}>低换手</span>
            <span style={{color:seriesColors.benchmark}}>{result.benchmark} 买入持有</span>
          </div>
          <PortfolioChart result={result}/>
          <div className="panel-foot">{result.start} 至 {result.end} · 数据快照 {result.snapshot_hash.slice(0,12)}</div>
        </section>
        <section className="panel">
          <div className="panel-title"><h2>同一资金与成本对比</h2></div>
          <div className="table-wrap"><table><thead><tr><th>版本</th><th>净收益</th><th>最大回撤</th><th>累计换手</th><th>调仓卖出</th><th>最高组占比</th><th>手续费</th></tr></thead>
            <tbody>{['topk','limited'].map(id=>{
              const m=result.results[id].metrics;
              return <tr key={id}><td><b>{id==='limited'?'低换手':'标准 Top-K'}</b></td>
                <td>{pct(m.return_pct)}</td><td>{number(m.drawdown_pct)}%</td><td>{number(m.turnover_pct)}%</td>
                <td>{m.rotations}</td><td>{m.max_group_exposure_pct==null?'—':number(m.max_group_exposure_pct)+'%'}</td><td>${number(m.fees)}</td></tr>;
            })}</tbody></table></div>
          <div className="panel-foot">累计换手 = 双边成交额 / 期间平均净值。风控退出每日检查，定期调仓只限制排名换仓。风险组上限在买入时检查，持有期间可能随价格漂移。</div>
        </section>
        <section className="panel">
          <div className="panel-title"><h2>模拟成交</h2><select aria-label="成交版本" value={variant} onChange={e=>setVariant(e.target.value)}>
            <option value="limited">低换手</option><option value="topk">标准 Top-K</option>
          </select></div>
          <div className="table-wrap"><table><thead><tr><th>日期</th><th>标的</th><th>操作</th><th>成交价</th><th>净盈亏</th></tr></thead>
            <tbody>{[...result.results[variant].trades].slice(-12).reverse().map((t:Payload,i:number)=>
              <tr key={i}><td>{t.date}</td><td>{t.symbol}<small>{t.group}</small></td><td>{fills[t.reason]}</td><td>${number(t.price)}</td><td>{number(t.pnl)}</td></tr>
            )}</tbody></table></div>
          <div className="panel-foot">按前一日收盘评分、下一日开盘模拟成交。固定标的池存在选样偏差，标的重叠按手动风险组估计。</div>
        </section></>:<section className="panel empty-lab">
          <FlaskConical size={35}/><h2>比较排名换仓与低换手</h2>
          <p>用同一批历史数据和共享现金比较收益、回撤与换手。</p>
        </section>}
      </div>
    </div>
    <section className="panel">
      <div className="panel-title"><h2>已保存组合回测</h2></div>
      <div className="evaluation-body saved-portfolios">{runs.data?.map((item:Payload)=>
        <button key={item.id} className="button ghost" disabled={busy} onClick={()=>load(item.id)}>
          {local(item.created)} · {Object.keys(item.groups).join(' / ')}
        </button>)}</div>
    </section>
  </div>;
}
