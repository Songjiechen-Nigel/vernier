import React, {useState,useEffect,useRef} from 'react';
import {createRoot} from 'react-dom/client';
import {createChart,CandlestickSeries,BarSeries,LineSeries,HistogramSeries,AreaSeries,createSeriesMarkers,type UTCTimestamp} from 'lightweight-charts';
import {Activity,ArrowRight,BarChart3,Bell,Bookmark,BookOpen,Check,ChevronRight,ClipboardCheck,ClipboardList,Clock,Database,Download,ExternalLink,FileText,FlaskConical,Gauge,Layers,LoaderCircle,Play,Radar,Radio,RefreshCw,Search,ShieldCheck,Sigma,SlidersHorizontal,Target,Trash2,TrendingUp,TriangleAlert,Upload,Wallet,Waves,X,CircleHelp,Zap} from 'lucide-react';
import {ChainContext, DecisionCard, MarketPulse, ScoreBreakdown, Screener} from './research';
import {Scorecards} from './evaluation';
import {PortfolioLab} from './portfolio';
import {VernierMark} from './logo';
import {alpha, chartOptions, easternTime, palette, resultChartOptions} from './theme';
import {attachFootprint, compact, type FpInfo} from './footprint';
import {bollinger, density, divergences, gmma, lastTimeAt, macd, rsi, stage, STAGE_NAMES, type Bar} from './indicators';
import '@fontsource/barlow-condensed/latin-500.css';
import '@fontsource/barlow-condensed/latin-600.css';
import '@fontsource/barlow-condensed/latin-700.css';
import '@fontsource/ibm-plex-mono/latin-400.css';
import '@fontsource/ibm-plex-mono/latin-500.css';
import '@fontsource/ibm-plex-mono/latin-600.css';
import '@fontsource/ibm-plex-sans/latin-400.css';
import '@fontsource/ibm-plex-sans/latin-500.css';
import '@fontsource/ibm-plex-sans/latin-600.css';
const CandidateQueue=React.lazy(()=>import('./workspace').then(module=>({default:module.CandidateQueue})));
const SymbolSearch=React.lazy(()=>import('./workspace').then(module=>({default:module.SymbolSearch})));
const MarketFlow=React.lazy(()=>import('./market-flow').then(module=>({default:module.MarketFlow})));
const SelectionLab=React.lazy(()=>import('./selection').then(module=>({default:module.SelectionLab})));
const PaperLab=React.lazy(()=>import('./paper').then(module=>({default:module.PaperLab})));
const FactorLab=React.lazy(()=>import('./factors').then(module=>({default:module.FactorLab})));
import './style.css';
type Any=Record<string,any>;
const fmt=(n:any,d=2)=>n==null||!Number.isFinite(Number(n))?'—':Number(n).toLocaleString('en-US',{minimumFractionDigits:d,maximumFractionDigits:d});
const pct=(n:any)=>n==null||!Number.isFinite(Number(n))?'—':`${n>=0?'+':''}${fmt(n)}%`;
const date=(t:number)=>t?new Date(t*1000).toLocaleString('zh-CN',{timeZone:'America/New_York',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false}):'—';
const day=(t:number)=>new Date(t*1000).toISOString().slice(0,10);
const tone=(n:any)=>n==null?'':n>=0?'green':'red';
const signed=(n:any,d=2)=>n==null?'—':`${n>=0?'+':''}${fmt(n,d)}`;
// Holdout per-side cost at which average R reaches zero (cost sweep; old runs have none).
const breakEven=(c:Any)=>!c?'—':c.state==='crossed'?`≈${fmt(c.break_even_bps,0)} bps`:c.state==='above'?`>${fmt(c.tested_bps,0)} bps`:c.state==='none'?'毛利 ≤ 0':'—';
const store={
 get(key:string,fallback:any){try{const v=localStorage.getItem(key);return v==null?fallback:JSON.parse(v);}catch{return fallback;}},
 set(key:string,value:any){try{localStorage.setItem(key,JSON.stringify(value));}catch{/* storage unavailable */}},
};
async function api(path:string,body?:Any){const r=await fetch('/api'+path,{...(body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{})});const data=await r.json();if(!r.ok)throw new Error(data.error||'请求失败');return data;}
function useData(path:string, interval=0) {
 const [state,setState]=useState<{path:string;data:any;error:string;loading:boolean}>({
  path,data:null,error:'',loading:true,
 });
 const [revision,setRevision]=useState(0);
 useEffect(()=>{
  let active=true;
  let busy=false;
  const fetchData=async()=>{
   if(busy)return;
   busy=true;
   try{
    const data=await api(path);
    if(active)setState({path,data,error:'',loading:false});
   }catch(e){
    if(active)setState(previous=>({path,data:previous.path===path?previous.data:null,
     error:e instanceof Error?e.message:'请求失败',loading:false}));
   }finally{busy=false;}
  };
  fetchData();
  const timer=interval?setInterval(fetchData,interval):undefined;
  return()=>{active=false;if(timer)clearInterval(timer);};
 },[path,interval,revision]);
 const visible=state.path===path?state:{data:null,error:'',loading:true};
 return {...visible,refresh:()=>setRevision(value=>value+1)};
}
function useQuote(symbol:string){const {data,error}=useData('/ticker?symbol='+symbol,10000);const [tick,setTick]=useState<any>(null);const [connected,setConnected]=useState(false);const [now,setNow]=useState(Date.now());useEffect(()=>{setTick(null);setConnected(false);if(!symbol.endsWith('-USD'))return;let ws:WebSocket;let retry:any;let stopped=false;const connect=()=>{ws=new WebSocket('wss://ws-feed.exchange.coinbase.com');ws.onopen=()=>{ws.send(JSON.stringify({type:'subscribe',product_ids:[symbol],channels:['ticker','heartbeat']}));};ws.onmessage=e=>{try{const d=JSON.parse(e.data);if(d.type==='ticker'&&d.product_id===symbol){const p=Number(d.price),t=Date.parse(d.time);if(Number.isFinite(p)&&p>0&&Number.isFinite(t)){setTick({price:p,time:t/1000,received:Date.now()});setConnected(true);}}}catch{}};ws.onerror=()=>{setConnected(false);ws.close();};ws.onclose=()=>{setConnected(false);if(!stopped)retry=setTimeout(connect,5000);};};connect();const clock=setInterval(()=>setNow(Date.now()),5000);return()=>{stopped=true;clearTimeout(retry);clearInterval(clock);ws?.close();};},[symbol]);const live=connected&&tick&&now-tick.received<30000&&now-tick.time*1000<60000;return {quote:live?tick:data,live,error};}
function Pill({children,tone='muted'}:{children:React.ReactNode,tone?:string}){return <span className={'pill '+tone}>{children}</span>}
function Empty({text}:{text:string}){return <div className="empty"><Database size={22}/><span>{text}</span></div>}

// Chart studies from piecioshka/tradingview-pine-scripts; computed in the browser on completed bars only.
const STUDIES=[['stage','阶段','K 线按阶段着色：1 筑底 · 2 多头 · 3 转弱 · 4 空头；按当前图表周期计算'],['range','区间带','仅日线 · 当天最高 / 最低价的 80% 概率区间，从当天开盘价起算；只作参考，不参与信号或成交'],['bb','布林带','20 · 2σ 均值回归通道'],['gmma','GMMA','顾比 6 短 + 6 长 EMA'],['density','吸筹 / 派发','放量小实体且创 10 根新低 / 新高'],['footprint','足迹','成交量足迹 · 各价位的主动卖 × 主动买与右侧可见区间分布；Crypto 有逐笔记录的 K 线为精确值，其余按 1 分钟等更细 K 线估算。放大可看每格数字'],['rsi','RSI','副图 · 14，含常规背离'],['macd','MACD','副图 · 12 / 26 / 9']] as const;
const TIMEFRAMES=[['1h','1H'],['4h','4H'],['1d','1D'],['1w','1W']] as const;
const tfLabel=(tf?:string)=>TIMEFRAMES.find(([id])=>id===tf)?.[1]??'—';
// Candle Stage colors: basing amber, advancing green (stretched ice, exhausted violet), fading steel, declining red.
const STAGE_COLORS:Record<string,string>={'1A':palette.amber,'1B':palette.amber,'2A':palette.up,'2B':palette.up,'2C':palette.ice,'2D':palette.violet,'3A':palette.steel,'3B':palette.slate,'4A':palette.down,'4B':palette.down,'4C':palette.copper,NA:palette.text};
const stageTone=(id?:string|null)=>id?({'1':'gold','2':'lime-bg','3':'steel','4':'red-bg'} as Any)[id[0]]??'steel':'steel';

function RangeLegend({band,daily}:{band:Any,daily:boolean}){
 if(!daily)return <span className="subtle">区间带仅日线</span>;
 if(!band?.series?.length)return <span className="subtle">区间带 · 历史不足</span>;
 const now=band.today??band.next;
 if(!now)return <span className="subtle">区间带 · 当前预测暂不可用</span>;
 const label=band.today?'今日 · 开盘价':band.session_open?'今日 · 前收盘价':'次日 · 前收盘价';
 const cov=band.today?band.coverage:band.close_coverage;
 const tip='最高价和最低价各自的 80% 区间。中位数 高 '+fmt(now.hi[1])+' · 低 '+fmt(now.lo[1])+'。'+
  (band.session_open&&!band.today?'开盘价未到，暂用前收盘价。':'')+
  (now.vix?'区间宽度按 '+now.vix+' 档的历史误差。':'')+
  (cov?'同口径近 '+cov.count+' 日实际命中率，高 '+Math.round(100*cov.high)+'%，低 '+Math.round(100*cov.low)+'%。':'')+
  '区间只用于观察。';
 return <span className="range-legend" title={tip}><i className="legend-dot copper-bg"/><i className="legend-dot ice"/>{label}<span>高 {fmt(now.hi[0])}–{fmt(now.hi[2])}</span><span>低 {fmt(now.lo[0])}–{fmt(now.lo[2])}</span>{cov&&<span className="subtle">命中 {Math.round(100*cov.high)}% / {Math.round(100*cov.low)}%</span>}</span>;
}

const FP_SOURCE:Any={'1m':'1 分钟','5m':'5 分钟','15m':'15 分钟','1h':'1 小时'};
const FP_RECORDER:Any={live:'逐笔记录在线',connecting:'记录器连接中',disconnected:'记录器断开 · 重连中',restarting:'记录器重启中',feed_error:'记录器数据源异常',error:'记录器异常',idle:'记录器未启动'};
// Volume footprint status: how many candles in view are exact (recorded trades) vs estimated, and the hovered candle.
function FootprintBadge({info,tf,crypto}:{info:FpInfo,tf:string,crypto:boolean}){
 const digits=info.step>0?Math.max(0,Math.min(8,Math.ceil(-Math.log10(info.step)-1e-9))):2;
 const price=(p:number|null)=>p==null?'—':p.toLocaleString('en-US',{minimumFractionDigits:digits,maximumFractionDigits:digits});
 const h=info.hover;const delta=h?h.buy-h.sell:0;const cover=h?.bar_volume&&!h.forming?(h.buy+h.sell)/h.bar_volume:null;
 const how=!h?'':h.exact?`逐笔精确 · ${(h.trades??0).toLocaleString('en-US')} 笔`:h.source?`${FP_SOURCE[h.source]??h.source} K 线 ×${h.subs} 估算${h.adjusted?' · 已按小时量校准':''}`:'无细分数据';
 const rec=info.recorder;
 return <div className="fp-badge" role="status">
  <div><b>足迹</b>{info.step>0&&<span>步长 {price(info.step)}</span>}{info.exact>0&&<span className="green">逐笔精确 {info.exact}</span>}{Object.entries(info.approx).map(([s,n])=><span key={s} className="amber">{FP_SOURCE[s]??s}估算 {n}</span>)}{info.empty>0&&<span className="subtle">无数据 {info.empty}</span>}{info.loading?<span className="subtle">载入中…</span>:info.pending>0?<span className="subtle">待载入 {info.pending}</span>:null}{crypto&&rec?.recorded&&<span className={rec.state==='live'?'green':'amber'} title={rec.error??''}>{FP_RECORDER[rec.state]??rec.state}</span>}{!crypto&&<span className="subtle" title="美股没有免费的带主动方向的逐笔成交；按分钟 K 线的涨跌方向和价格区间分配，并按每小时成交量校准">美股为估算</span>}{info.error&&<span className="red">{info.error}</span>}</div>
  {h&&<div className="fp-hover"><span>{['1h','4h'].includes(tf)?date(h.time)+' ET':day(h.time)}</span><span className={h.exact?'green':'amber'}>{how}</span><span>买 {compact(h.buy)}</span><span>卖 {compact(h.sell)}</span><span className={delta>=0?'green':'red'}>Δ {delta>0?'+':''}{compact(delta)}</span><span>POC {price(h.poc)}</span>{cover!=null&&<span className="subtle" title="足迹合计 ÷ 这根 K 线的成交量；美股日线差额主要是开盘 / 收盘集合竞价，分钟线里没有">占 K 线量 {Math.round(100*cover)}%</span>}<span className="subtle">{info.unit}</span></div>}
 </div>;
}

function PriceChart({data,symbol,studies}:{data:Any,symbol:string,studies:string[]}){
 const ref=useRef<HTMLDivElement>(null);
 const subPanes=['rsi','macd'].filter(x=>studies.includes(x));
 const showFp=studies.includes('footprint');
 const [fp,setFp]=useState<FpInfo|null>(null);
 // The chart is rebuilt on every data refresh; keep the user's zoom for the same symbol and timeframe.
 const zoom=useRef<{key:string;from:number;to:number;len:number}|null>(null);
 useEffect(()=>{
  if(!ref.current||!data?.bars?.length)return;
  const bars:Bar[]=data.bars;const closes=bars.map(b=>b.close);const forming:Bar|null=data.forming||null;
  const intraday=data.interval==='1h'||data.interval==='4h';const et:Any=symbol.endsWith('-USD')&&!intraday?{}:easternTime(intraday);
  const chart=createChart(ref.current,chartOptions({rightPriceScale:{scaleMargins:{top:.12,bottom:.25}},timeScale:{timeVisible:intraday,...et.timeScale},...(et.localization?{localization:et.localization}:{}),crosshair:{mode:0}}));
  // With the footprint on, thin OHLC bars leave each slot free for the volume-at-price drawing.
  const candles=showFp?chart.addSeries(BarSeries,{upColor:palette.up,downColor:palette.down,thinBars:true}):chart.addSeries(CandlestickSeries,{upColor:palette.up,downColor:palette.down,borderVisible:false,wickUpColor:palette.up,wickDownColor:palette.down});
  // The forming bucket of an aggregated timeframe is drawn hollow-dim and never feeds a study.
  const dim=(b:Bar)=>{const c=alpha(b.close>=b.open?palette.up:palette.down,.38);return {...b,color:c,wickColor:c};};
  const staged=studies.includes('stage')?stage(bars).stage:null;
  // Stage colors: a falling bar of the same stage is drawn at reduced strength, as in the source study.
  const paint=(b:Bar,i:number)=>{const id=staged?.[i];if(!id)return b;const c=alpha(STAGE_COLORS[id],b.close>=(bars[i-1]?.close??b.open)?.95:.5);return {...b,color:c,wickColor:c,borderColor:c};};
  candles.setData([...bars.map(paint),...(forming?[dim(forming)]:[])] as any);
  const line=(values:(number|null)[],color:string,options:Any={},pane=0)=>{
   const series=chart.addSeries(LineSeries,{color,lineWidth:1,priceLineVisible:false,lastValueVisible:false,crosshairMarkerVisible:false,...options},pane);
   series.setData(values.flatMap((v,i)=>v==null?[]:[{time:bars[i].time as UTCTimestamp,value:v}]));
   return series;
  };
  if(studies.includes('gmma')){const g=gmma(closes);g.long.forEach(v=>line(v,alpha(palette.copper,.5)));g.short.forEach(v=>line(v,alpha(palette.slate,.6)));}
  // Range band: per-bar 80% bands of the day's high (copper) and low (ice), outer edge solid, inner dotted.
  const band=studies.includes('range')?data.range:null;
  if(band?.series?.length){
   const rows=[...band.series,...(band.today?[band.today]:[])];
   const edge=(pick:(r:Any)=>number,color:string,style=0)=>chart.addSeries(LineSeries,{color,lineWidth:1,lineStyle:style,priceLineVisible:false,lastValueVisible:false,crosshairMarkerVisible:false}).setData(rows.map((r:Any)=>({time:r.time as UTCTimestamp,value:pick(r)})));
   edge(r=>r.hi[2],alpha(palette.copper,.75));edge(r=>r.hi[0],alpha(palette.copper,.45),1);
   edge(r=>r.lo[0],alpha(palette.ice,.75));edge(r=>r.lo[2],alpha(palette.ice,.45),1);
  }
  if(studies.includes('bb')){const b=bollinger(closes);line(b.upper,alpha(palette.violet,.8));line(b.lower,alpha(palette.violet,.8));line(b.mid,alpha(palette.violet,.45),{lineStyle:2});}
  chart.addSeries(LineSeries,{color:palette.ice,lineWidth:1,priceLineVisible:false,lastValueVisible:false}).setData(data.indicators.fast);
  chart.addSeries(LineSeries,{color:palette.amber,lineWidth:1,priceLineVisible:false,lastValueVisible:false}).setData(data.indicators.slow);
  const vol=chart.addSeries(HistogramSeries,{priceFormat:{type:'volume'},priceScaleId:'vol',lastValueVisible:false,priceLineVisible:false});
  vol.priceScale().applyOptions({scaleMargins:{top:.85,bottom:0}});
  vol.setData([...bars,...(forming?[forming]:[])].map((b:Any)=>({time:b.time,value:b.volume,color:alpha(b.close>=b.open?palette.up:palette.down,b===forming?.1:.22)})));
  const marks:Any[]=data.pivots.map((p:Any)=>({time:p.time,position:'belowBar',color:palette.steel,shape:'circle',size:.5,text:''}));
  if(studies.includes('density'))density(bars).forEach((v,i)=>{if(v)marks.push(v>0?{time:bars[i].time,position:'belowBar',color:palette.ice,shape:'arrowUp',size:.9,text:''}:{time:bars[i].time,position:'aboveBar',color:palette.copper,shape:'arrowDown',size:.9,text:''});});
  createSeriesMarkers(candles,marks.sort((x,y)=>x.time-y.time) as any);
  if(data.plan){
   candles.createPriceLine({price:data.plan.stop,color:palette.down,lineWidth:1,lineStyle:2,axisLabelVisible:true,title:'参考止损'});
   if(data.plan.target!=null)candles.createPriceLine({price:data.plan.target,color:palette.up,lineWidth:1,lineStyle:2,axisLabelVisible:true,title:'参考止盈'});
  }
  subPanes.forEach((study,k)=>{
   const pane=k+1;
   if(study==='rsi'){
    const r=rsi(closes);const series=line(r,palette.textBright,{lastValueVisible:true,priceFormat:{type:'custom',formatter:(n:number)=>n.toFixed(1)},autoscaleInfoProvider:()=>({priceRange:{minValue:0,maxValue:100}})},pane);
    [[70,palette.down],[50,palette.steel],[30,palette.up]].forEach(([level,color])=>series.createPriceLine({price:level as number,color:alpha(color as string,.5),lineWidth:1,lineStyle:2,axisLabelVisible:false}));
    const div=divergences(bars,r).flatMap((v,i)=>v?[v>0?{time:bars[i].time,position:'belowBar',color:palette.up,shape:'arrowUp',size:.8,text:''}:{time:bars[i].time,position:'aboveBar',color:palette.down,shape:'arrowDown',size:.8,text:''}]:[]);
    createSeriesMarkers(series,div as any);
   }else{
    const m=macd(closes);
    const hist=chart.addSeries(HistogramSeries,{priceLineVisible:false,lastValueVisible:false},pane);
    hist.setData(m.hist.flatMap((v,i)=>{if(v==null)return [];const prev=m.hist[i-1]??v;const strong=v>=0?v>=prev:v<=prev;return [{time:bars[i].time as UTCTimestamp,value:v,color:alpha(v>=0?palette.up:palette.down,strong?.55:.25)}];}));
    line(m.macd,palette.ice,{},pane);line(m.signal,palette.amber,{lineStyle:2},pane);
   }
  });
  // Sub-panes keep ~128 px whatever the breakpoint height of the price pane.
  chart.panes().forEach((pane,k)=>pane.setStretchFactor(k?1:3.4));
  const view=symbol+'|'+(data.tf??data.interval),total=bars.length+(forming?1:0),kept=zoom.current?.key===view?zoom.current:null;
  // Following the latest bar: new bars push the window right; looking at history: the same bars stay in view.
  const shift=kept&&kept.to>=kept.len-1?total-kept.len:0;
  chart.timeScale().setVisibleLogicalRange(kept?{from:kept.from+shift,to:kept.to+shift}:{from:Math.max(0,bars.length-115),to:bars.length+5});
  const remember=(r:Any|null)=>{if(r)zoom.current={key:view,from:r.from,to:r.to,len:total};};
  chart.timeScale().subscribeVisibleLogicalRangeChange(remember);
  const stopFp=showFp?attachFootprint(chart,candles,[...bars,...(forming?[forming]:[])],symbol,data.tf??data.interval,forming?.time??null,setFp):null;
  return()=>{stopFp?.();chart.remove();};
 },[data,symbol,studies.join()]);
 return <div className="price-chart crt" style={{'--sub':subPanes.length} as React.CSSProperties}><div className="chart-canvas" ref={ref}/>{showFp&&fp&&<FootprintBadge info={fp} tf={data?.tf??data?.interval} crypto={symbol.endsWith('-USD')}/>}</div>;
}

function EquityChart({result,split,benchmark}:{result:Any,split?:number,benchmark:boolean}){
 const ref=useRef<HTMLDivElement>(null);
 useEffect(()=>{
  if(!ref.current||!result)return;
  const chart=createChart(ref.current,resultChartOptions({rightPriceScale:{scaleMargins:{top:.08,bottom:.26}}}));
  const equity=chart.addSeries(AreaSeries,{lineColor:palette.amber,topColor:alpha(palette.amber,.22),bottomColor:alpha(palette.amber,0),lineWidth:2});
  equity.setData(result.equity);
  if(benchmark)chart.addSeries(LineSeries,{color:palette.steel,lineWidth:1,lineStyle:2,priceLineVisible:false,lastValueVisible:false}).setData(result.benchmark);
  let peak=-Infinity;
  const drawdown=result.equity.map((p:Any)=>{peak=Math.max(peak,p.value);return {time:p.time,value:peak>0?100*(p.value/peak-1):0,color:alpha(palette.down,.32)};});
  const dd=chart.addSeries(HistogramSeries,{priceScaleId:'dd',priceLineVisible:false,lastValueVisible:false,priceFormat:{type:'custom',formatter:(n:number)=>n.toFixed(1)+'%'}});
  dd.priceScale().applyOptions({scaleMargins:{top:.82,bottom:0}});
  dd.setData(drawdown);
  if(split&&result.equity.some((p:Any)=>p.time===split))createSeriesMarkers(equity,[{time:split as UTCTimestamp,position:'aboveBar',color:palette.ice,shape:'arrowDown',text:'留出期 ▸'}]);
  chart.timeScale().fitContent();
  return()=>chart.remove();
 },[result,split,benchmark]);
 return <div className="equity-chart crt" ref={ref}/>;
}

const navGroups=[
 {code:'01',label:'观测',en:'OBSERVE',items:[['overview','市场总览',Activity],['screener','机会雷达',Radar],['flow','市场流向',Waves],['onchain','链上环境',Radio]]},
 {code:'02',label:'选股',en:'SELECT',items:[['selection','基本面选股',TrendingUp],['queue','候选队列',Bookmark]]},
 {code:'03',label:'回测',en:'BACKTEST',hint:'规则在历史上赚不赚钱',items:[['backtest','策略实验室',FlaskConical],['portfolio','组合回测',BarChart3]]},
 {code:'04',label:'排序',en:'RANKING',hint:'分数能不能给股票排序',items:[['factors','因子实验室',Sigma],['scorecards','榜单成绩单',ClipboardList]]},
 {code:'05',label:'前瞻',en:'FORWARD',hint:'开户之后还灵不灵',items:[['paper','模拟盘',Wallet]]},
 {code:'06',label:'工具',en:'UTILITY',items:[['options','期权风险透镜',Gauge],['library','研究资料库',BookOpen],['alerts','价格提醒',Bell]]},
] as const;
const navItems=navGroups.flatMap(g=>g.items.map(([id,title,Icon],i)=>({id,title,Icon,group:g,code:g.en.slice(0,3)+'-'+String(i+1).padStart(2,'0')})));
const pageNotes:Record<string,string>={overview:'行情、收盘确认信号与参考仓位',screener:'按市场、周期与策略扫描候选',selection:'财务分位、波段入场与止损',queue:'观察列表与收盘触发快照',flow:'板块广度、同刻量能与 Crypto 逐笔',scorecards:'收盘采集 · 每份排名之后的真实表现',factors:'截面 Rank IC · 尝试记录 · 留出期锁定',portfolio:'一笔钱按排名轮动 · 与买入持有对照 · 固定池回放',paper:'只记开户之后的交易日 · 收盘出信号、次日开盘成交',backtest:'同一历史快照 · 统一成本 · 留出期体检',library:'研究资料与策略规则',onchain:'公开日度数据 · 按网络比较',options:'期权结构与事件观察',alerts:'参考价触发条件'};

const guideSteps=[
 ['screener','扫描','机会雷达','按市场与周期扫描，筛出「条件成立」的标的；同分不分先后。'],
 ['backtest','回测','策略实验室','同一历史快照并排比较全部规则，看体检单，不只看胜率。'],
 ['paper','前瞻','模拟盘','开户之后每天按规则记账，检验历史结果在新数据上是否还成立。'],
 ['alerts','跟踪','价格提醒','保存参考价，触发后人工复核；不会自动下单。'],
] as const;
function Guide({go,close}:{go:(page:string)=>void;close:()=>void}){
 return <section className="panel guide" aria-label="快速上手">
  <div className="panel-title"><h2><Zap size={16}/>快速上手</h2><span className="plate">OPERATING SEQUENCE</span><button className="icon-button" aria-label="收起快速上手" onClick={close}><X size={15}/></button></div>
  <ol className="guide-steps">{guideSteps.map(([page,verb,name,text],i)=><li key={page}>
   <button onClick={()=>go(page)}>
    <span className="guide-index">{String(i+1).padStart(2,'0')}</span>
    <span className="guide-verb">{verb}</span>
    <b>{name}</b>
    <small>{text}</small>
    <span className="guide-go">前往 <ChevronRight size={14}/></span>
   </button>
  </li>)}</ol>
  <div className="panel-foot">信号只读已完成 K 线 · 回测在下一根开盘成交并计入成本 · 不连接券商、不自动交易。想知道某个分数能不能排序，用因子实验室。点右上角 <CircleHelp size={12}/> 可再次打开本指引。</div>
 </section>;
}

function TickerTape({items,onPick}:{items:Any[];onPick:(row:Any)=>void}){
 if(!items.length)return null;
 const row=(hidden:boolean)=>items.map(r=><button key={(hidden?'b':'a')+r.symbol} tabIndex={hidden?-1:0} aria-hidden={hidden||undefined} aria-label={`${r.symbol} ${fmt(r.price)} ${r.error?'数据异常':pct(r.change)}，打开图表`} onClick={()=>onPick(r)}>
  <b>{r.symbol.replace('-USD','')}</b><span>{fmt(r.price)}</span><em className={r.error?'amber':tone(r.change)}>{r.error?'ERR':pct(r.change)}</em>
 </button>);
 return <div className="tape" aria-label="关注池行情带"><span className="tape-label">TAPE</span><div className="tape-window"><div className="tape-track" style={{animationDuration:Math.max(30,items.length*5)+'s'}}>{row(false)}{row(true)}</div></div></div>;
}

const route=()=>{const [raw,query='']=location.hash.replace(/^#\/?/,'').split('?');const params=new URLSearchParams(query);
 // 样本研究 was split up: its replay is a tab of 组合回测 and its nightly collection heads 榜单成绩单.
 const path=raw==='replay'?'portfolio':raw;if(raw==='replay')params.set('tab','replay');
 return {page:navItems.some(x=>x.id===path)?path:'overview',params};};
function App(){
 const radarMemory=useRef<Any>({});
 const health=useData('/health',60000);
 const troubles:string[]=health.error?['服务连不上，页面上的数据不会再更新']:health.data?.problems??[];
 const [radarOrder,setRadarOrder]=useState<Any[]>([]);
 const [page,setPageState]=useState(()=>route().page);
 const [portfolioTab,setPortfolioTabState]=useState(()=>route().params.get('tab')??'');
 const setPage=(next:string)=>{setPageState(next);if(route().page!==next)window.history.pushState(null,'','#/'+next);};
 const setPortfolioTab=(tab:string)=>{setPortfolioTabState(tab);window.history.replaceState(null,'','#/portfolio'+(tab?'?tab='+tab:''));};
 useEffect(()=>{const sync=()=>{const r=route();setPageState(r.page);setPortfolioTabState(r.params.get('tab')??'');};window.addEventListener('popstate',sync);window.addEventListener('hashchange',sync);return()=>{window.removeEventListener('popstate',sync);window.removeEventListener('hashchange',sync);};},[]);const [symbol,setSymbol]=useState('BTC-USD');const [horizon,setHorizon]=useState('medium');const [strategy,setStrategy]=useState('trend');const [filter,setFilter]=useState('all');const [custom,setCustom]=useState<Any[]>([]);const [account,setAccount]=useState(10000);const [risk,setRisk]=useState(.5);const [toast,setToast]=useState('');
 const alertData=useData('/alerts',15000);const alerts:Any[]=alertData.data?.alerts??[];
 const [guide,setGuide]=useState<boolean>(()=>!store.get('vector-guide-dismissed',false));
 const config=useData('/config');const screen=useData('/screen?horizon='+horizon+'&strategy='+strategy,120000);const signalTf=config.data?.horizons?.[horizon]?.interval??(horizon==='short'?'1h':'1d');const [tf,setTf]=useState<string|null>(null);const chartTf=tf??signalTf;const [studies,setStudies]=useState<string[]>(()=>store.get('vector-studies',[]));const toggleStudy=(id:string)=>setStudies(x=>{const next=x.includes(id)?x.filter(y=>y!==id):[...x,id];store.set('vector-studies',next);return next;});const forcedStudy=strategy==='macd_zero'?'macd':'';const shownStudies=forcedStudy&&!studies.includes(forcedStudy)?[...studies,forcedStudy]:studies;const hist=useData('/history?symbol='+symbol+'&horizon='+horizon+'&strategy='+strategy+(chartTf!==signalTf?'&tf='+chartTf:''),120000);const histKey=symbol+'|'+horizon+'|'+strategy;const kept=useRef<{key:string;data:Any}|null>(null);if(hist.data)kept.current={key:histKey,data:hist.data};const histData=hist.data??(kept.current?.key===histKey?kept.current.data:null);const {quote,live,error:quoteError}=useQuote(symbol);const [clock,setClock]=useState(new Date());
 const workspace=useData('/workspace',15000);
 const [searchOpen,setSearchOpen]=useState(false);
 const [symbolTabs,setSymbolTabs]=useState(['BTC-USD']);
 useEffect(()=>{
  const shortcut=(event:KeyboardEvent)=>{
   if ((event.metaKey||event.ctrlKey)&&event.key.toLowerCase()==='k'&&!event.repeat) {
    event.preventDefault();
    setSearchOpen(open=>!open);
   }
  };
  window.addEventListener('keydown',shortcut);
  return ()=>window.removeEventListener('keydown',shortcut);
 },[]);
 useEffect(()=>setSymbolTabs(tabs=>tabs.includes(symbol)?tabs:[...tabs,symbol].slice(-8)),[symbol]);
 useEffect(()=>{window.scrollTo({top:0});},[page]);
 function closeSymbolTab(key:string){
  const remaining=symbolTabs.filter(item=>item!==key);
  if (remaining.length===0) return;
  setSymbolTabs(remaining);
  if (key===symbol) setSymbol(remaining[remaining.length-1]);
 }
 const notify=(s:string)=>{setToast(s);setTimeout(()=>setToast(''),5500)};
 const toggleGuide=(open:boolean)=>{setGuide(open);store.set('vector-guide-dismissed',!open);if(open)setPage('overview');};
 useEffect(()=>{const t=setInterval(()=>setClock(new Date()),1000);return()=>clearInterval(t)},[]);
 useEffect(()=>{
  const rows=workspace.data?.alerts;
  if (!rows?.length) return;
  const key='vector-seen-close-alerts';
  const seen:string[]=store.get(key,[]);
  const ids=rows.map((row:Any)=>row.date+':'+row.symbol);
  const fresh=rows.filter((row:Any)=>!seen.includes(row.date+':'+row.symbol)&&Date.now()/1000-row.created<3600);
  store.set(key,ids);
  if (fresh.length) notify('收盘候选已确认 · '+fresh.map((row:Any)=>row.symbol).slice(0,4).join('、'));
 },[workspace.data]);
 // Alerts used to live in each browser's storage; move them to the server once, then keep none locally.
 useEffect(()=>{const local=store.get('vector-alerts',[]);if(!Array.isArray(local)||!local.length)return;api('/alerts/import',{items:local}).then(()=>{store.set('vector-alerts',[]);alertData.refresh();}).catch(()=>{});},[]);
 // The server checks the levels; each device only announces hits it has not shown yet.
 useEffect(()=>{const hits=alerts.filter(a=>a.status!=='watching'&&a.hit_time&&Date.now()/1000-a.hit_time<6*3600);if(!hits.length)return;const key='vector-seen-alert-hits';const seen:string[]=store.get(key,[]);const fresh=hits.filter(a=>!seen.includes(a.id));store.set(key,hits.map(a=>a.id));if(fresh.length)notify(fresh.map(a=>`${a.symbol} 触及${a.status==='stop'?'止损':'止盈'}参考价 ${fmt(a.hit_price)}`).join('；')+'，请人工复核');},[alertData.data]);
 const removeAlert=async(id:string)=>{try{await api('/alerts/'+encodeURIComponent(id)+'/delete',{});alertData.refresh();}catch(e:any){notify(e.message)}};
 const allRows:Any[]=screen.data?.items||[];
 const rows=allRows.filter((r:Any)=>(filter==='all'||r.asset===filter));const universe=[...(config.data?.universe||[]),...custom.filter(r=>!config.data?.universe.some((x:Any)=>x.symbol===r.symbol))];const selected=universe.find((r:Any)=>r.symbol===symbol);const plan=histData?.plan;const price=quote?.price||histData?.forming?.close||histData?.bars?.at(-1)?.close;const fresh=histData&&!histData.stale&&!hist.error;const viewBars:Bar[]=hist.data?[...hist.data.bars,...(hist.data.forming?[hist.data.forming]:[])]:[];const stageNow=(()=>{const bars=hist.data?.bars;if(!studies.includes('stage')||!bars?.length)return null;const s=stage(bars);const id=s.stage.at(-1);return id?{id,ext:s.extension.at(-1)??null}:null;})();const lastAt=price&&viewBars.length?lastTimeAt(viewBars,price,hist.data?.forming?1:0):null;const lastAgo=lastAt==null?0:viewBars.length-lastAt-(hist.data?.forming?1:0);const match=allRows.filter((r:Any)=>r.plan?.eligible&&!r.stale).length;const bad=allRows.filter((r:Any)=>r.stale).length;
 const counts=(config.data?.universe||[]).reduce((acc:Any,r:Any)=>{acc[r.asset==='crypto'?'crypto':'equity']=(acc[r.asset==='crypto'?'crypto':'equity']||0)+1;return acc;},{});
 const radarIndex=radarOrder.findIndex(row=>row.symbol===symbol);
 const select=(r:Any,backtest=false,navigation:Any[]=[])=>{setRadarOrder(navigation);if(navigation.length)radarMemory.current.anchor=r.symbol;setCustom(old=>old.some(x=>x.symbol===r.symbol)?old:[...old,r]);setSymbol(r.symbol);setPage(backtest?'backtest':'overview')};
 const saveAlert=async()=>{if(plan?.score==null||!fresh||selected?.review)return;try{await api('/alerts',{symbol,stop:plan.stop,target:plan.target,horizon});alertData.refresh();notify('已保存参考价提醒 · 服务端检查，页面关闭也会在这台 Mac 上弹通知')}catch(e:any){notify(e.message)}};
 const current=navItems.find(x=>x.id===page)!;
 const watching=alerts.filter(a=>a.status==='watching').length;
 // Phones get a bottom tab bar with labels instead of the icon rail; the rest sits under 更多.
 const [more,setMore]=useState(false);
 const go=(id:string)=>{setPage(id);setMore(false);};
 const tabIds=['overview','screener','paper','alerts'];
 return <div className="app-shell">
  <aside className="sidebar">
   <div className="brand"><VernierMark/><div><span className="brand-name">VERNIER</span><small>RESEARCH CALIPER</small></div></div>
   <nav aria-label="主导航">{navGroups.map(g=><div className="nav-group" key={g.code}>
    <div className="nav-label" title={'hint' in g?g.hint:undefined}><span>{g.code}</span>{g.label}<small>{g.en}</small></div>
    {g.items.map(([id,title,Icon])=><button key={id} className={page===id?'active':''} aria-label={title} aria-current={page===id?'page':undefined} onClick={()=>setPage(id)}><Icon size={17}/><span className="nav-text">{title}</span>{id==='alerts'&&watching>0&&<span className="nav-count">{watching}</span>}</button>)}
   </div>)}</nav>
   <div className="sidebar-bottom"><span className="motto" title="先让自己不会被击败，再等待可以取胜的机会"><b>先为不可胜</b><small>孙子 · 形篇 — 先控风险，再等机会</small></span><span title={troubles.join('；')}><i className={'status-dot'+(troubles.length?' bad':'')}/>{troubles.length?'后台有任务停了':'本地运行 · 只读研究'}</span><small>BUILD 0.5 · NO BROKER LINK</small></div>
  </aside>
  <nav className="tabbar" aria-label="手机导航">
   {tabIds.map(id=>{const item=navItems.find(x=>x.id===id)!;const Icon=item.Icon;return <button key={id} className={page===id&&!more?'active':''} aria-current={page===id?'page':undefined} onClick={()=>go(id)}><Icon size={19}/><span>{item.title}</span>{id==='alerts'&&watching>0&&<i className="tab-count">{watching}</i>}</button>;})}
   <button className={more||!tabIds.includes(page)?'active':''} aria-expanded={more} onClick={()=>setMore(x=>!x)}><Layers size={19}/><span>更多</span></button>
  </nav>
  {more&&<div className="more-sheet" role="dialog" aria-label="全部页面"><div className="more-backdrop" onClick={()=>setMore(false)}/><div className="more-panel">{navGroups.map(g=><div key={g.code}><div className="nav-label"><span>{g.code}</span>{g.label}{'hint' in g&&<small>{g.hint}</small>}</div><div className="more-grid">{g.items.map(([id,title,Icon])=><button key={id} className={page===id?'active':''} onClick={()=>go(id)}><Icon size={17}/>{title}</button>)}</div></div>)}</div></div>}
  <div className="main-shell">
   <header className="topbar">
    <div className="breadcrumbs"><span className="crumb-sys">SYS</span><ChevronRight size={13}/>{current.group.label}<ChevronRight size={13}/><span>{current.title}</span></div>
    <div className="top-right">
     <span className="clock"><small>NYC</small>{clock.toLocaleTimeString('en-GB',{timeZone:'America/New_York'})}</span>
     <span className="divider"/>
     <Pill tone="lime"><ShieldCheck size={12}/> 研究模式 · READ-ONLY</Pill>
     <button className="search-trigger" aria-label="快速搜索（⌘K）" onClick={()=>setSearchOpen(true)}><Search size={15}/><span>搜索标的</span><kbd>⌘K</kbd></button>
     <button className="icon-button" aria-label="快速上手指引" onClick={()=>toggleGuide(true)}><CircleHelp size={18}/></button>
     <button className="icon-button" aria-label="查看价格提醒" onClick={()=>setPage('alerts')}><Bell size={18}/>{watching>0&&<i className="bell-dot"/>}</button>
    </div>
   </header>
   <TickerTape items={allRows.filter(r=>r.price!=null)} onPick={r=>{setSymbol(r.symbol);setPage('overview');}}/>
   <main>
    {troubles.length>0&&<div className="notice" role="alert"><TriangleAlert size={16}/><span>{troubles.join('；')}</span></div>}
    <div className="page-heading">
     <div><span className="eyebrow">MODULE {current.group.code} · {current.code} · {current.group.en}</span><h1>{current.title}</h1><p>{pageNotes[page]}</p></div>
     <div className="heading-actions"><button className="button ghost" onClick={()=>{screen.refresh();hist.refresh();notify('正在重新读取行情；供应商缓存窗口内复用数据')}}><RefreshCw size={15}/>刷新行情</button>{page!=='backtest'&&<button className="button primary" onClick={()=>setPage('backtest')}><FlaskConical size={15}/>策略回测</button>}</div>
    </div>
    {['overview','backtest'].includes(page)&&radarIndex>=0&&<div className="scan-buttons">
      <button className="button ghost" disabled={radarIndex===0} onClick={()=>select(radarOrder[radarIndex-1],page==='backtest',radarOrder)}>上一只</button>
      <button className="button ghost" onClick={()=>{radarMemory.current.anchor=symbol;setPage('screener');}}>返回榜单 · {symbol} · {radarIndex+1}/{radarOrder.length}</button>
      <button className="button ghost" disabled={radarIndex+1===radarOrder.length} onClick={()=>select(radarOrder[radarIndex+1],page==='backtest',radarOrder)}>下一只</button>
    </div>}
    {page==='overview'&&guide&&<Guide go={setPage} close={()=>toggleGuide(false)}/>}
    {['overview','screener'].includes(page)&&<MarketPulse useData={useData}/>}
    {page==='overview'&&<div className="summary-grid">
     <div className="summary-card"><span>关注市场 <Layers size={15}/></span><div className="metric">{config.data?.universe.length||'—'} <small>个标的</small></div><p>{counts.equity??'—'} 美股 / ETF · {counts.crypto??'—'} Crypto</p></div>
     <div className="summary-card"><span>满足入场条件 <Target size={15}/></span><div className="metric green">{screen.loading?'—':match}<small> / {allRows.length||'—'}</small></div><p>规则条件数，不代表预测胜率</p></div>
     <div className="summary-card"><span>数据完整性 <Database size={15}/></span><div className={'metric '+(bad?'amber':'')}>{screen.loading?'读取中':bad?`${bad} 异常`:'已检查'}<small>{screen.loading?'':' / 关注池'}</small></div><p>美股延迟未知 · Crypto 单交易所</p></div>
     <div className="summary-card accent-card"><span>单笔计划风险 <ShieldCheck size={15}/></span><div className="metric">{risk}<small>%</small></div><p>无杠杆 · 现货 / 正股 · 止损非保证</p></div>
    </div>}
    {['overview','screener'].includes(page)&&<div className="toolbar"><div className="segments" role="group" aria-label="持有周期">{[['short','短期','1–5 日'],['medium','中期 · 波段','2–8 周'],['long','长期','3–9 月']].map(([id,label,span])=><button key={id} className={id===horizon?'selected':''} aria-pressed={id===horizon} onClick={()=>setHorizon(id)}>{label}<small>{span}</small></button>)}</div><div className="toolbar-right"><span className="subtle">观察规则</span><select aria-label="选择观察策略" value={strategy} onChange={e=>setStrategy(e.target.value)}>{config.data?.strategies.map((x:Any)=><option key={x.id} value={x.id}>{x.name}</option>)}</select></div></div>}
    {page==='overview'&&symbolTabs.length>1&&<div className="symbol-tabs" aria-label="已打开标的">{symbolTabs.map(key=><span className={'symbol-tab '+(symbol===key?'active':'')} key={key}><button aria-pressed={symbol===key} onClick={()=>setSymbol(key)}>{key}</button><button className="icon-button" aria-label={'关闭 '+key} onClick={()=>closeSymbolTab(key)}><X size={13}/></button></span>)}</div>}
    {page==='overview'&&<><div className="market-layout">
     <section className="panel watchlist"><div className="panel-title"><h2>自选市场</h2><Pill>{rows.length}</Pill></div><div className="mini-segments">{[['all','全部'],['stock','美股'],['etf','ETF'],['crypto','Crypto']].map(([id,t])=><button key={id} className={filter===id?'active':''} aria-pressed={filter===id} onClick={()=>setFilter(id)}>{t}</button>)}</div><div className="watch-rows">{screen.loading&&!rows.length?<Empty text="正在读取公开行情…"/>:rows.map((r:Any)=><button key={r.symbol} className={'watch-row '+(symbol===r.symbol?'selected':'')} onClick={()=>setSymbol(r.symbol)}><span className={'asset-icon '+r.asset}>{r.symbol==='BTC-USD'?'₿':r.symbol==='ETH-USD'?'Ξ':r.symbol.slice(0,1)}</span><span className="watch-name"><b>{r.symbol.replace('-USD','')}</b><small>{r.name}</small></span><span className="watch-price"><b>{fmt(r.price)}</b><small className={r.error?'amber':tone(r.change)}>{r.error?'数据异常':pct(r.change)}</small></span>{r.plan?.eligible&&!r.stale&&<i className="setup-lamp" title="入场条件成立"/>}</button>)}</div><div className="panel-foot">变动按最近两根已完成 K 线计算 · <i className="setup-lamp inline"/> 条件成立</div></section>
     <section className="panel chart-panel"><div className="chart-heading"><div><div className="chart-symbol">{symbol.replace('-USD',' / USD')} <Pill>{selected?.asset==='crypto'?'CRYPTO':'US EQUITY'}</Pill><a title="在 TradingView 打开" aria-label="在 TradingView 打开" href={'https://www.tradingview.com/chart/?symbol='+encodeURIComponent(symbol.endsWith('-USD')?'COINBASE:'+symbol.replace('-',''):symbol)} target="_blank" rel="noreferrer"><ExternalLink size={14}/></a></div><div className="price-line">${fmt(price)} <span className="subtle">USD</span></div>{viewBars.length>0&&price&&<div className="last-at" title="Last Time at Price：向前找最近一根最高–最低价覆盖现价的 K 线">{lastAt==null?<>回看 {viewBars.length} 根 {tfLabel(hist.data?.interval)} 未到过此价</>:<>上次到此价 <b>{['1h','4h'].includes(hist.data?.interval)?date(viewBars[lastAt].time)+' ET':day(viewBars[lastAt].time)}</b> · {lastAgo} 根 {tfLabel(hist.data?.interval)} 前</>}</div>}</div><div className="feed-state"><Pill tone={live?'lime':quoteError||quote?.stale?'red':'amber'}><i className={'lamp '+(live?'on':quoteError||quote?.stale?'err':'warn')}/>{live?'WebSocket 实时':quoteError?'报价不可用':quote?.stale?'报价过期':symbol.endsWith('-USD')?'公开轮询':'延迟未知'}</Pill><small>报价 {date(quote?.time)} ET</small></div></div><div className="chart-toolbar"><div className="tf-switch" role="group" aria-label="图表周期">{TIMEFRAMES.map(([id,label])=><button key={id} className={id===chartTf?'selected':''} aria-pressed={id===chartTf} title={id===signalTf?'信号周期：观察方案按此周期收盘计算':'只切换图表视图，观察方案不变'} onClick={()=>setTf(id===signalTf?null:id)}>{label}{id===signalTf&&<i className="sig-mark" aria-label="信号周期"/>}</button>)}</div><div className="chart-studies" role="group" aria-label="图表指标"><span className="subtle">指标</span>{STUDIES.map(([id,label,hint])=><button key={id} title={id===forcedStudy?'当前观察规则基于 MACD，固定显示':hint} disabled={id===forcedStudy} aria-pressed={shownStudies.includes(id)} className={shownStudies.includes(id)?'on':''} onClick={()=>toggleStudy(id)}><i className="lamp"/>{label}</button>)}</div></div><div className="chart-legend"><span><i className="legend-dot ice"/>EMA {config.data?.horizons[horizon]?.fast}</span><span><i className="legend-dot gold"/>EMA {config.data?.horizons[horizon]?.slow}</span><span><i className="legend-dot steel"/>底分型确认</span>{studies.includes('stage')&&stageNow&&<span title="延伸 = 离 SMA50 的百分比 ÷ ATR14 占价格的百分比；7 倍以上为过度延伸，11 倍以上为衰竭"><i className={'legend-dot '+stageTone(stageNow.id)}/>阶段 {stageNow.id} {STAGE_NAMES[stageNow.id]} · 延伸 {stageNow.ext==null?'—':stageNow.ext.toFixed(1)+'×'}</span>}{shownStudies.includes('range')&&<RangeLegend band={hist.data?.range} daily={hist.data?.interval==='1d'}/>}{studies.includes('bb')&&<span><i className="legend-dot purple"/>BB 20</span>}{studies.includes('gmma')&&<span><i className="legend-dot slate-bg"/><i className="legend-dot copper-bg"/>GMMA</span>}{studies.includes('density')&&<span><b className="glyph ice-t">▲</b>吸筹 <b className="glyph copper-t">▼</b>派发</span>}<span className="interval-label">{chartTf===signalTf?'已完成 K 线':'视图 · 信号仍按 '+tfLabel(signalTf)+' 收盘'}{hist.data?.forming?' · 末根进行中':''}</span></div>{hist.error?<Empty text={hist.error}/>:hist.loading?<Empty text={'读取 '+tfLabel(chartTf)+' K 线…'}/>:<PriceChart data={hist.data} symbol={symbol} studies={shownStudies}/>}<div className="chart-footer"><span>{hist.data?.source||'连接数据源中'} · {hist.data?.count||0} 根 · {hist.error?'读取失败':hist.data?.stale?'缓存过期':'历史 K 线'} · 完成 {date(hist.data?.bar_end_at)} · 获取 {date(hist.data?.fetched_at)} ET</span><a href="https://www.tradingview.com/" target="_blank" rel="noreferrer">Charts by TradingView</a></div></section>
     <section className="panel trade-plan"><div className="panel-title"><h2>交易观察方案</h2><Target size={16}/></div><DecisionCard key={symbol+horizon+strategy} plan={plan} fresh={!!fresh} loading={hist.loading&&!histData} riskReview={!!selected?.review}
      horizon={config.data?.horizons[horizon]?.label} strategy={config.data?.strategies.find((x:Any)=>x.id===strategy)?.name} asof={hist.data?.bar_end_at}/><div className="sizing"><label>研究本金（USD）<input aria-label="研究本金" type="number" min="1" value={account} onChange={e=>setAccount(Math.max(1,Number(e.target.value)))}/></label><label>单笔风险（%）<input aria-label="单笔风险" type="number" step="0.1" min="0.1" max="5" value={risk} onChange={e=>setRisk(Math.min(5,Math.max(.1,Number(e.target.value))))}/></label><div className="size-result"><span>参考仓位上限</span><b>${fmt(fresh&&plan?.score!=null&&!selected?.review?Math.min(account*.25,account*risk/100/(plan.risk_pct/100)):null)}</b></div><small>取单笔风险与 25% 仓位上限较小值；实际成交需另计费用、跳空和已有持仓。</small></div><button className="button primary full" disabled={plan?.score==null||!fresh||!!selected?.review} onClick={saveAlert}><Bell size={15}/>保存价格提醒</button><p className="fineprint">参考价不是持仓或订单。信号不成立时不建议据此开仓。</p></section>
    </div>
    <div className="bottom-grid"><section className="panel insight-panel"><div className="panel-title"><h2><Activity size={16}/>信号解读</h2><Pill tone={plan?.eligible?'lime':'muted'}>收盘确认</Pill></div><ScoreBreakdown plan={plan}/></section><section className="panel insight-panel"><div className="panel-title"><h2><Gauge size={16}/>期权风险透镜</h2><Pill tone="amber">待接数据</Pill></div><p className="options-preview">Gamma、OPEX 与波动率用于判断市场环境，不能单独证明方向或提高胜率。</p><button className="text-button" onClick={()=>setPage('options')}>记录风险观察 <ChevronRight size={15}/></button></section></div></>}
    {page==='screener'&&<Screener memory={radarMemory} horizon={horizon} strategy={strategy} open={select} request={api} useData={useData} openScorecards={()=>setPage('scorecards')}/>}
    {page==='selection'&&<React.Suspense fallback={<Empty text="正在打开基本面选股…"/>}><SelectionLab useData={useData} request={api} open={select}/></React.Suspense>}
    {page==='queue'&&<React.Suspense fallback={<Empty text="正在打开候选队列…"/>}><CandidateQueue feed={workspace} request={api} open={select}/></React.Suspense>}
    {page==='flow'&&<React.Suspense fallback={<Empty text="正在打开市场流向…"/>}><MarketFlow useData={useData} request={api} open={select}/></React.Suspense>}
    {page==='scorecards'&&<Scorecards useData={useData} request={api}/>}
    {page==='factors'&&<React.Suspense fallback={<Empty text="正在打开因子实验室…"/>}><FactorLab useData={useData} request={api} open={select}/></React.Suspense>}
    {page==='portfolio'&&<PortfolioLab useData={useData} request={api} go={setPage} tab={portfolioTab} setTab={setPortfolioTab}/>}
    {page==='paper'&&<React.Suspense fallback={<Empty text="正在打开模拟盘…"/>}><PaperLab useData={useData} request={api}/></React.Suspense>}
    {page==='onchain'&&<ChainContext useData={useData}/>}
    {page==='backtest'&&<Backtest symbol={symbol} setSymbol={setSymbol} horizon={horizon} setHorizon={setHorizon} config={{...config.data,universe}} notify={notify} go={setPage}/>}
    {page==='options'&&<Options notify={notify}/>}
    {page==='library'&&<Library notify={notify} strategies={config.data?.strategies||[]}/>}
    {page==='alerts'&&<section className="panel"><div className="panel-title"><h2>参考价提醒</h2><Pill>非交易订单</Pill></div><div className="notice"><TriangleAlert size={18}/><span>服务端每 {alertData.data?.check_seconds??20} 秒检查一次，页面关着也照常检查：Crypto 只用 90 秒内的报价，美股用 5 分钟内的延迟报价。触发后在运行服务的这台 Mac 上弹系统通知，任何设备打开页面都会看到。电脑休眠、断网或服务停止时暂停检查。止损提醒不能保证成交，也不能限制实际亏损。{alertData.data?.error&&<b className="red"> 上次检查出错：{alertData.data.error}</b>}</span></div>{alertData.error?<Empty text={alertData.error}/>:!alerts.length?<Empty text="在市场总览选中标的后，点「保存价格提醒」"/>:<div className="table-wrap"><table><thead><tr><th>标的</th><th>参考止损</th><th>参考止盈</th><th>状态</th><th>最近报价</th><th>触发价</th><th/></tr></thead><tbody>{alerts.map(a=><tr key={a.id}><td><b>{a.symbol}</b></td><td className="red">{fmt(a.stop)}</td><td className="green">{fmt(a.target)}</td><td><Pill tone={a.status==='stop'?'red':a.status==='target'?'lime':'muted'}>{a.status==='watching'?'等待触发':a.status==='stop'?'触及止损':'触及止盈'}</Pill>{a.hit_time&&<small className="subtle"> {date(a.hit_time)} ET</small>}</td><td>{a.last_price==null?'—':<>{fmt(a.last_price)}<small className="subtle"> {date(a.last_quote_at)}</small></>}</td><td>{fmt(a.hit_price)}</td><td><button className="icon-button" aria-label="删除提醒" onClick={()=>removeAlert(a.id)}><X size={16}/></button></td></tr>)}</tbody></table></div>}</section>}
    {(screen.error||config.error)&&<div className="notice error">{screen.error||config.error}</div>}
    <footer className="app-footer"><span><ShieldCheck size={13}/>本地研究工具 · 不自动交易 · 不承诺收益</span><span>Lightweight Charts™ © 2025 <a href="https://www.tradingview.com/" target="_blank" rel="noreferrer">TradingView, Inc.</a> · 美股公开数据可能延迟</span></footer>
   </main>
  </div>
  {searchOpen&&<React.Suspense fallback={null}><SymbolSearch useData={useData} open={select} close={()=>setSearchOpen(false)}/></React.Suspense>}
  {toast&&<div className="toast" role="status"><Check size={17}/>{toast}</div>}
 </div>;
}

const COSTS=[['low','低成本',5,2,'大盘 ETF / 主流币'],['standard','标准',10,5,'默认研究假设'],['stress','高摩擦',25,15,'小盘股 / 低流动性']] as const;
const QUICK=[['BTC-USD','medium','BTC · 中期'],['SPY','medium','SPY · 中期'],['@etf','medium','ETF 池 · 篮子']] as const;
const REASONS:Record<string,string>={gap_stop:'跳空止损',stop_loss:'止损',take_profit:'止盈',signal_or_time:'信号 / 时间退出',end_of_test:'期末平仓'};
const CHECK_STATE:Record<string,string>={pass:'PASS',warn:'WARN',fail:'FAIL',info:'INFO'};
function Stamp({checks,big=false}:{checks?:Any;big?:boolean}){
 if(!checks)return <span className={'stamp muted'+(big?' big':'')}>无体检数据</span>;
 return <span className={'stamp '+checks.status+(big?' big':'')}>{checks.label}</span>;
}
function Inspection({checks,basket=false}:{checks?:Any;basket?:boolean}){
 return <section className="panel inspection">
  <div className="panel-title"><h2><ClipboardCheck size={16}/>体检单</h2><span className="plate">INSPECTION · {checks?`${checks.passed}/${checks.total} PASS`:'N/A'}</span></div>
  {!checks?<div className="inspection-head"><Stamp/><p>这条历史记录由旧版本生成，没有体检数据。用相同参数重新运行即可生成。若重新运行后仍不显示，请重启本地服务以加载新回测引擎。</p></div>:<>
   <div className="inspection-head"><Stamp checks={checks} big/><p>{checks.note}</p></div>
   <ol className="check-list">{checks.items.map((c:Any)=><li key={c.id} className={c.status}>
    <i className="lamp"/><div className="check-name"><b>{c.label}</b><small>{c.id==='alpha'?'评估比率为年化 α ÷ 年化残差波动；正值仍需检查统计不确定性。':c.rule}</small></div><span className="check-detail">{c.id==='alpha'?c.detail.replaceAll(' IR ',' 比率 '):c.detail}</span><span className="check-state">{CHECK_STATE[c.status]}</span>
   </li>)}</ol>
  </>}
  <div className="panel-foot">体检只做初筛：通过不代表能赚钱，未通过说明这组固定规则在本数据上证据不足。{basket?'篮子汇总了多个标的的交易，但同一市场里的标的走势相关，实际有效样本少于笔数；广度与剔除最佳标的两项用来发现收益是否只靠少数标的。':'单一标的的日线留出期通常只有个位数交易，切换到「标的篮子」可把同一规则放到多个标的上汇总检验。'}</div>
 </section>;
}

function CostSweep({costs}:{costs:Any}){
 const verdict=costs.state==='crossed'?<>留出期平均 R 约在每边 <b>{fmt(costs.break_even_bps,0)} bps</b> 时归零，是当前成本的 {fmt(costs.break_even_bps/Math.max(costs.current_bps,.01),1)} 倍。</>:
  costs.state==='above'?<>测到每边 <b>{fmt(costs.tested_bps,0)} bps</b> 平均 R 仍为正。</>:
  costs.state==='none'?<>不计成本时留出期平均 R 已不为正，问题不在成本。</>:<>留出期没有成交或成本设为 0，无法估计。</>;
 return <section className="panel"><div className="panel-title"><h2>成本承受力</h2><Pill>留出期 · 0–4 倍手续费与滑点</Pill></div>
  <div className="fold-grid cost-grid">{costs.steps.map((x:Any)=><div key={x.multiple} className={x.multiple===1?'current':''}><span>每边 {fmt(x.cost_bps,0)} bps{x.multiple===1?' · 当前':''}</span><b className={tone(x.avg_r)}>{x.avg_r==null?'—':signed(x.avg_r)+' R'}</b><small>{x.trades} 笔 · 收益 {pct(x.return_pct)}</small></div>)}</div>
  <div className="panel-foot">{verdict} 每档都按该成本重跑仓位与成交；归零点在相邻两档之间线性插值，只是估计。</div>
 </section>;
}

function SymbolBreakdown({rows,excluded,name}:{rows:Any[];excluded?:Record<string,string>;name:string}){
 const traded=rows.filter(r=>r.test_trades>0);
 const up=traded.filter(r=>r.test_pnl>0).length;
 const missing=Object.entries(excluded??{});
 const [all,setAll]=useState(false);
 const limit=8;
 const shown=all||rows.length<=limit*2?rows:[...rows.slice(0,limit),null,...rows.slice(-limit)];
 return <section className="panel"><div className="panel-title"><h2>标的明细 · {name}</h2><span className="plate">{up} UP / {traded.length-up} DOWN</span></div>
  <div className="breadth-strip"><div className="breadth-bar">{traded.map(r=><i key={r.symbol} className={r.test_pnl>0?'up':'down'} style={{flexGrow:1}} title={r.symbol}/>)}</div><small>留出期有成交的 {traded.length} 个标的中 {up} 个盈利 · 按留出期净盈亏排序</small></div>
  <div className="table-wrap"><table><thead><tr><th>标的</th><th>留出净盈亏</th><th>留出收益</th><th>留出笔数</th><th>留出平均 R</th><th>全样本收益</th><th>全样本笔数</th></tr></thead>
   <tbody>{shown.map((r,i)=>!r?<tr key="gap" className="row-gap"><td colSpan={7}><button className="text-button" onClick={()=>setAll(true)}>展开中间 {rows.length-limit*2} 个标的 <ChevronRight size={14}/></button></td></tr>:<tr key={r.symbol}><td><b>{r.symbol}</b></td><td className={tone(r.test_pnl)}>{r.test_trades?`${r.test_pnl>=0?'+':''}${fmt(r.test_pnl)}`:'—'}</td><td className={r.test_trades?tone(r.test_return_pct):''}>{pct(r.test_return_pct)}</td><td>{r.test_trades}</td><td className={tone(r.test_avg_r)}>{r.test_avg_r==null?'—':fmt(r.test_avg_r)}</td><td className={tone(r.full_return_pct)}>{pct(r.full_return_pct)}</td><td>{r.full_trades}</td></tr>)}</tbody></table></div>
  {all&&rows.length>limit*2&&<div className="radar-footer"><span>显示全部 {rows.length} 个标的</span><button className="button ghost" onClick={()=>setAll(false)}>收起</button></div>}
  {missing.length>0&&<div className="panel-foot">未纳入：{missing.map(([s,why])=>`${s}（${why}）`).join('；')}</div>}
 </section>;
}

// What the form would run, to tell whether the result on screen still matches it.
const backtestKey=(mode:string,target:string,horizon:string,p:Any)=>JSON.stringify([mode,target,horizon,
 ...['capital','fee_bps','slippage_bps','risk_pct','max_position_pct'].map(k=>Number(p[k])),mode==='single'?p.start||'':'',mode==='single'?p.end||'':'']);
const VERDICTS:Record<string,string>={pass:'通过',warn:'证据不足',fail:'未通过'};
function Backtest({symbol,setSymbol,horizon,setHorizon,config,notify,go}:Any){
 const [busy,setBusy]=useState(false);const [error,setError]=useState('');const [result,setResult]=useState<any>(null);const [chosen,setChosen]=useState('trend');const [overlay,setOverlay]=useState(false);
 const [params,setParams]=useState<Any>({capital:10000,fee_bps:10,slippage_bps:5,risk_pct:1,max_position_pct:25,start:'',end:''});
 const history=useData('/runs');
 const [mode,setMode]=useState<'single'|'basket'>('single');const [basketId,setBasketId]=useState('etf');const [customList,setCustomList]=useState('SPY, QQQ, IWM, DIA, XLK, XLF');
 const [polling,setPolling]=useState(false);const [launched,setLaunched]=useState('');
 const baskets=useData('/basket',polling?1500:0);
 const job=baskets.data?.job;
 const basketRun=result?.kind==='basket';
 const inflight=useRef(false);const [ranKey,setRanKey]=useState('');
 const formKey=backtestKey(mode,mode==='basket'?basketId+(basketId==='custom'?':'+customList.toUpperCase().split(/[\s,，]+/).filter(Boolean).sort().join(','):''):symbol,horizon,params);
 const stale=!!result&&!busy&&ranKey!==formKey;
 const ranged=!!(params.start||params.end);
 const selected=result?.results.find((r:Any)=>r.id===chosen)??result?.results[0];
 const costPreset=COSTS.find(([,,fee,slip])=>fee===params.fee_bps&&slip===params.slippage_bps)?.[0];
 const run=async(target?:{symbol:string;horizon:string})=>{
  if(inflight.current)return;
  const s=target?.symbol??symbol,h=target?.horizon??horizon;
  if(target?.symbol.startsWith('@')){const id=target.symbol.slice(1);setMode('basket');setBasketId(id);setHorizon(h);return runBasket(id,h);}
  if(target){setMode('single');setSymbol(s);setHorizon(h);}
  inflight.current=true;setBusy(true);setError('');
  try{const r=await api('/backtest',{symbol:s,horizon:h,...params});setResult(r);setRanKey(backtestKey('single',s,h,params));history.refresh();notify(r.reused?'同样的设置和数据已有记录，直接打开，没有另存一份':'回测完成，数据快照与结果已保存到本地')}
  catch(e:any){setError(e.message)}finally{inflight.current=false;setBusy(false)}
 };
 const load=async(id:string)=>{setError('');try{const r=await api('/runs/'+id);const p={...params,...r.params,start:'',end:'',...r.requested_dates};setResult(r);setHorizon(r.horizon);setParams(p);
  if(r.kind==='basket'){const b=r.basket||basketId;const list=b==='custom'?(r.symbols??[]).join(', '):customList;setMode('basket');setBasketId(b);if(b==='custom')setCustomList(list);
   setRanKey(backtestKey('basket',b+(b==='custom'?':'+list.toUpperCase().split(/[\s,，]+/).filter(Boolean).sort().join(','):''),r.horizon,p));}
  else{setMode('single');setSymbol(r.symbol);setRanKey(backtestKey('single',r.symbol,r.horizon,p));
   if(p.start||p.end)notify(`已载入记录：区间 ${p.start||'最早'} 至 ${p.end||'最新'} 也一并带入左边的表单`);}}catch(e:any){setError(e.message)}};
 const remove=async(r:Any)=>{if(!window.confirm(`删除 ${date(r.created)} 的「${r.symbol}」回测记录？删除后无法恢复。`))return;
  try{await api('/runs/'+r.id+'/delete',{});if(result?.id===r.id)setResult(null);history.refresh();}catch(e:any){setError(e.message)}};
 const runBasket=async(id=basketId,h=horizon)=>{
  if(inflight.current||polling)return;
  inflight.current=true;setBusy(true);setError('');
  try{const {start,end,...costs}=params;const receipt=await api('/basket',{basket:id,symbols:id==='custom'?customList:undefined,horizon:h,...costs});setLaunched(receipt.id);setPolling(true);}
  catch(e:any){setError(e.message);setBusy(false);}finally{inflight.current=false;}
 };
 useEffect(()=>{
  if(!job)return;
  if(job.state==='running'){if(!polling){setPolling(true);setLaunched(job.id);setBusy(true);}return;}
  if(polling&&job.id===launched){
   setPolling(false);setBusy(false);
   if(job.state==='complete'&&job.result_id){load(job.result_id);history.refresh();notify(job.reused?'同样的篮子和数据已有记录，直接打开，没有另存一份':'篮子回测完成，结果已保存到本地');}
   else if(job.state==='error')setError(job.error||'篮子回测失败');
  }
 },[baskets.data]);
 useEffect(()=>{const id=route().params.get('run');if(id&&/^[0-9a-f]{6,32}$/.test(id))load(id);},[]);
 useEffect(()=>{if(result?.id&&route().params.get('run')!==result.id)window.history.replaceState(null,'','#/backtest?run='+result.id);},[result?.id]);
 const m=selected?.full.metrics??{};
 const metrics:[string,React.ReactNode,string,string?][]=selected?[
  ['净收益',pct(m.return_pct),`买入持有 ${pct(m.benchmark_return_pct)}`,tone(m.return_pct)],
  ['年化收益',m.cagr_pct==null?'—':pct(m.cagr_pct),m.cagr_pct==null?'区间不足半年不年化':`买入持有 ${pct(m.benchmark_cagr_pct)}`,tone(m.cagr_pct)],
  ['最大回撤',`${fmt(m.max_drawdown_pct)}%`,m.benchmark_max_drawdown_pct==null?'峰值到谷底的最大跌幅':`买入持有 ${fmt(m.benchmark_max_drawdown_pct)}%`,'red'],
  ['年化 ÷ 回撤',fmt(m.calmar),m.calmar==null?'区间不足半年不计算':m.benchmark_cagr_pct==null||!m.benchmark_max_drawdown_pct?'越高越好':`买入持有 ${fmt(m.benchmark_cagr_pct/m.benchmark_max_drawdown_pct)}`],
  // Recovery and tail statistics (borrowed from passivbot); saved runs from before 0.7 lack them.
  ['最长水下',m.underwater_days==null?'—':`${m.underwater_days} 天`,m.underwater_days==null?'旧结果未计算，重跑可得':`高点跌下到重新创新高${m.underwater_open?' · 末段尚未收复':''}${m.benchmark_underwater_days==null?'':` · 买入持有 ${m.benchmark_underwater_days} 天`}`],
  ['最差 1% 日',m.worst_day_pct==null?'—':`${fmt(m.worst_day_pct)}%`,m.worst_day_pct==null?'旧结果未计算，重跑可得':`最差 ${m.worst_days} 天的平均日收益 · 共 ${m.return_days} 天`,'red'],
  ['单笔最大亏损',m.max_trade_loss_pct==null?'—':`${fmt(m.max_trade_loss_pct)}%`,m.max_trade_loss_pct==null?'无成交或旧结果':'占入场前一日收盘的账户权益'],
  ['夏普比率',fmt(m.sharpe),m.sharpe==null?'单位波动的收益':`买入持有 ${fmt(m.benchmark_sharpe)} · >1 较好`],
  ['胜率',m.win_rate==null?'—':`${fmt(m.win_rate,1)}%`,m.win_interval?`95% 区间 ${m.win_interval.map((x:number)=>fmt(x,0)).join('–')}%`:'无成交'],
  ['盈亏因子',fmt(m.profit_factor),'总盈利 ÷ 总亏损 · >1.5 较好'],
  ['平均 R',m.avg_r==null?'—':`${m.avg_r>=0?'+':''}${fmt(m.avg_r)} R`,m.avg_r_interval?`95% 区间 ${signed(m.avg_r_interval[0])} ~ ${signed(m.avg_r_interval[1])} R`:'每笔净盈亏 ÷ 初始风险',tone(m.avg_r)],
  ['平仓笔数',m.trades??'—',m.avg_bars==null?'少于 30 笔即样本不足':`均持 ${fmt(m.avg_bars,1)} 根 · 最长连亏 ${m.max_consecutive_losses}`],
  // Relative to buy-and-hold (equal-weight for baskets): how much of the result is just the market.
  ['Beta',fmt(m.beta),m.beta==null?'区间不足半年不计算':'跟随买入持有的部分 · 1 = 满仓同涨同跌'],
  ['年化 Alpha',m.alpha_pct==null?'—':pct(m.alpha_pct),'扣除 beta 后每年超额 · 按全部资金计',tone(m.alpha_pct)],
  ['评估比率',m.information_ratio==null?'—':`${m.information_ratio>=0?'+':''}${fmt(m.information_ratio)}`,'年化 Alpha ÷ 年化残差波动',tone(m.information_ratio)],
  ['与买入持有相关',fmt(m.benchmark_correlation),'日收益相关系数 · 低相关更适合组合'],
 ]:[];
 const field=(key:string,label:string,hint:string,step='any')=><label key={key}>{label}<input type="number" step={step} value={params[key]} onChange={e=>setParams({...params,[key]:Number(e.target.value)})}/><small>{hint}</small></label>;
 return <><div className="backtest-layout">
  <section className="panel test-config">
   <div className="panel-title"><h2><SlidersHorizontal size={16}/>回测设置</h2><span className="plate">PROGRAM</span></div>
   <div className="config-body">
    <div className="segments mode-switch" role="group" aria-label="回测范围"><button className={mode==='single'?'selected':''} aria-pressed={mode==='single'} onClick={()=>setMode('single')}>单一标的</button><button className={mode==='basket'?'selected':''} aria-pressed={mode==='basket'} onClick={()=>setMode('basket')}>标的篮子</button></div>
    <fieldset><legend><span>A</span>{mode==='basket'?'篮子与周期':'标的与周期'}</legend>
     {mode==='single'?<label>研究标的<select value={symbol} onChange={e=>setSymbol(e.target.value)}>{!config?.universe.some((x:Any)=>x.symbol===symbol)&&<option>{symbol}</option>}{config?.universe.map((x:Any)=><option key={x.symbol} value={x.symbol}>{x.symbol} · {x.name}</option>)}</select></label>:<>
      <label>标的篮子<select value={basketId} onChange={e=>setBasketId(e.target.value)}>{(baskets.data?.presets??[{id:'etf',label:'固定 ETF 池',count:15}]).map((x:Any)=><option key={x.id} value={x.id}>{x.label}{x.count?` · ${x.count} 只`:''}</option>)}</select><small>每个标的一份独立等额资金，检验规则本身；所有标的用同一日期切分留出期，交易汇总后体检。想让一笔钱在标的之间轮动，用<button className="link-button" onClick={()=>go('portfolio')}>组合回测<ArrowRight size={11}/></button></small></label>
      {basketId==='custom'&&<label>代码列表<textarea rows={3} value={customList} onChange={e=>setCustomList(e.target.value)} spellCheck={false}/><small>逗号或空格分隔，{baskets.data?.limits?.min??3}–{baskets.data?.limits?.max??40} 个；Crypto 与美股不能混在同一篮子。</small></label>}
     </>}
     <label>持有周期<select value={horizon} onChange={e=>setHorizon(e.target.value)}>{Object.entries(config?.horizons||{}).map(([id,p]:[string,any])=><option key={id} value={id}>{p.label} · {p.interval} · EMA {p.fast}/{p.slow}</option>)}</select><small>{config?.horizons?.[horizon]?.description}</small></label>
    </fieldset>
    <fieldset><legend><span>B</span>资金与风险</legend>
     <div className="form-grid">{field('capital','初始资金 / USD','研究假设，非真实账户')}{field('risk_pct','单笔风险 / %','止损触发时亏损占资金比例','0.1')}{field('max_position_pct','单仓上限 / %','单笔最多投入资金比例','1')}</div>
    </fieldset>
    <fieldset><legend><span>C</span>交易成本</legend>
     <div className="preset-bank" role="group" aria-label="成本预设">{COSTS.map(([id,label,fee,slip,hint])=><button key={id} className={costPreset===id?'selected':''} aria-pressed={costPreset===id} title={hint} onClick={()=>setParams({...params,fee_bps:fee,slippage_bps:slip})}><b>{label}</b><small>{fee}+{slip} bps</small></button>)}</div>
     <div className="form-grid">{field('fee_bps','单边手续费 / bps','100 bps = 1%')}{field('slippage_bps','单边滑点 / bps','成交价偏离')}</div>
    </fieldset>
    {mode==='single'&&<fieldset><legend><span>D</span>区间（可选）</legend>
     <div className="form-grid two"><label>开始日期<input type="date" value={params.start} onChange={e=>setParams({...params,start:e.target.value})}/></label><label>结束日期<input type="date" value={params.end} onChange={e=>setParams({...params,end:e.target.value})}/></label></div>
     <small className="hint">回测使用研究历史：日线约 10 年，美股小时线 730 天，Crypto 小时线 1 年。开始日期之前的行情用于指标预热；前置数据不足时，结果以实际起点为准。</small>
    </fieldset>}
    {mode==='single'&&<div className={'range-line'+(ranged?' amber':'')}>区间：{ranged?`${params.start||'最早'} 至 ${params.end||'最新'}`:'全部历史'}{ranged&&<button className="link-button" onClick={()=>setParams({...params,start:'',end:''})}>清除，用全部历史</button>}</div>}
    <button className="button primary full run-button" disabled={busy} onClick={()=>mode==='basket'?runBasket():run()}>{busy?<LoaderCircle size={17} className="spin"/>:<Play size={16}/>} {busy?(polling?'篮子回测进行中…':'正在运行全部策略…'):mode==='basket'?'运行篮子回测':'运行策略对比'}</button>
    {polling&&job?.state==='running'&&<div className="scan-job job-meter"><span>{job.label} · {job.done}/{job.total} · {job.current??'准备中'}</span><progress max={Math.max(1,job.total)} value={job.done} aria-label="篮子取数进度"/><small>未缓存的标的按公开接口限速逐个读取，最长约 1 分钟；可离开本页，回来后继续显示。</small></div>}
    {error&&<div className="notice error">{error}</div>}
    <div className="method-note"><ShieldCheck size={16}/><div><b>统一验证口径</b><p>70% 前段 / 30% 留出期 · 3 段独立时序<br/>信号确认后下一根开盘成交<br/>成本、止损与跳空逐笔入账 · 双倍成本压力复测<br/>留出期 0–4 倍成本扫描 · 平均 R 95% 区间</p></div></div>
   </div>
  </section>
  <div className="test-results">{!result?<section className="panel empty-lab">
   <span className="plate">STANDBY · 等待运行</span>
   <h2>好策略，要经得起检验。</h2>
   <p>同一历史快照同时比较 <b>双均线</b>（含不设止盈版本）、<b>20 周期突破</b>、<b>MACD 零轴下金叉</b> 与 <b>分型回踩</b>，<br/>输出收益、回撤、风险调整指标和一张体检单。单一标的样本太少时，用 <b>标的篮子</b> 把同一规则放到多个标的上汇总。</p>
   <div className="quick-start"><span>一键示例</span>{QUICK.map(([s,h,label])=><button key={label} className="button ghost" disabled={busy} onClick={()=>run({symbol:s,horizon:h})}><Play size={13}/>{label}</button>)}</div>
   <ol className="pipeline">{['真实历史快照','固定规则 · 不调参','下一根开盘成交','留出期 + 成本压力','体检单'].map((x,i)=><li key={x}><span>{String(i+1).padStart(2,'0')}</span>{x}</li>)}</ol>
  </section>:<>
   {stale&&<div className="notice stale-banner"><TriangleAlert size={16}/><span>左边的设置改过了，下面仍是上次运行的结果（{result.symbol} · {config?.horizons?.[result.horizon]?.label}）。</span></div>}
   <div className="result-bar"><div><Pill tone="lime">已完成</Pill><b>{result.symbol} · {config?.horizons?.[result.horizon]?.label}</b>{basketRun&&<Pill tone="amber">篮子 · {result.coverage?.used}/{result.coverage?.requested} 个标的</Pill>}<span className="subtle">{day(result.start??result.results[0].full.start)} — {day(result.end??result.results[0].full.end)}</span></div><a className="button ghost" href={'/api/runs/'+result.id+'/csv'} download={'vector-'+result.id+'.csv'}><Download size={15}/>成交明细 CSV</a></div>
   <div className="strategy-tabs" role="tablist" aria-label="选择策略">{result.results.map((r:Any,i:number)=><button key={r.id} role="tab" aria-selected={r.id===selected?.id} className={'strategy-tab '+(r.id===selected?.id?'active':'')} onClick={()=>setChosen(r.id)}>
    <span className="plate">STRAT-{String(i+1).padStart(2,'0')}</span><b>{r.name}</b>
    <span className="tab-readouts"><span>留出收益<strong className={tone(r.test.return_pct)}>{pct(r.test.return_pct)}</strong></span><span>留出笔数<strong>{r.test.trades}</strong></span><span>体检<strong>{r.checks?`${r.checks.passed}/${r.checks.total}`:'—'}</strong></span></span>
    <Stamp checks={r.checks}/>
   </button>)}</div>
   <Inspection checks={selected?.checks} basket={basketRun}/>
   {m.trades!=null&&m.trades<30&&<div className={'notice'+(m.trades<10?' small-sample':'')}><TriangleAlert size={16}/><span>{m.trades<10?`全样本只有 ${m.trades} 笔平仓：下面的胜率、夏普、Alpha 等比率在这么少的交易上没有统计意义，只作记录。`:`全样本 ${m.trades} 笔平仓，比率的误差很大，看 95% 区间。`}{basketRun?'':'单一标的样本太少时，换成「标的篮子」汇总多个标的。'}</span></div>}
   <div className={'metrics-row'+(m.trades!=null&&m.trades<10?' faded':'')}>{metrics.map(([name,value,hint,cls])=><div className="panel mini-metric" key={name}><span>{name}</span><b className={cls||''}>{value}</b><small>{hint}</small></div>)}</div>
   <section className="panel"><div className="panel-title"><h2>净值曲线 · {selected?.name}</h2><div className="mini-segments" role="group" aria-label="对照曲线"><button className={overlay?'':'active'} aria-pressed={!overlay} onClick={()=>setOverlay(false)}>仅策略</button><button className={overlay?'active':''} aria-pressed={overlay} onClick={()=>setOverlay(true)}>叠加买入持有</button></div></div><div className="chart-legend"><span><i className="legend-dot gold"/>{basketRun?'等权组合净值':'策略净值'} · 全样本</span>{overlay&&<span><i className="legend-dot steel"/>{basketRun?'各标的满仓买入持有 · 等权':'100% 买入持有（满仓，同一坐标）'}</span>}<span><i className="legend-dot red-bg"/>回撤</span><span><i className="legend-dot ice"/>留出期起点</span></div><EquityChart result={selected?.full} split={result.split_time} benchmark={overlay}/><div className="panel-foot">{selected?.full.status} · {basketRun?`${result.symbols?.length} 个独立等额子账户合计，子账户之间不共享现金；每个子账户单仓最多 ${result.params?.max_position_pct??25}% 资金`:`策略单仓最多 ${result.params?.max_position_pct??25}% 资金`}，买入持有为满仓，收益不能直接比较 · 未计现金分红、税与市场冲击</div></section>
   <section className="panel"><div className="panel-title"><h2>留出期表现</h2><Pill>后 30% · 参数未调优</Pill></div><div className="table-wrap"><table><thead><tr><th>策略</th><th>前段收益</th><th>留出收益</th><th>双倍成本</th><th>留出回撤</th><th>留出胜率</th><th>笔数</th><th>盈亏因子</th><th title="留出期年化 Alpha 除以年化残差波动">留出评估比率</th><th title="留出期平均 R 归零时的单边成本（手续费 + 滑点）">归零成本</th></tr></thead><tbody>{result.results.map((r:Any)=><tr key={r.id} className={r.id===selected?.id?'row-selected':''} onClick={()=>setChosen(r.id)}><td>{r.name}</td><td>{pct(r.train.return_pct)}</td><td className={tone(r.test.return_pct)}>{pct(r.test.return_pct)}</td><td className={tone(r.stress?.return_pct)}>{pct(r.stress?.return_pct)}</td><td>{fmt(r.test.max_drawdown_pct)}%</td><td>{r.test.win_rate==null?'—':fmt(r.test.win_rate,1)+'%'}</td><td>{r.test.trades}{r.test.trades<30&&<small className="amber">样本不足</small>}</td><td>{fmt(r.test.profit_factor)}</td><td className={tone(r.test.information_ratio)}>{r.test.information_ratio==null?'—':fmt(r.test.information_ratio)}</td><td className={r.costs?.state==='none'?'red':''}>{breakEven(r.costs)}</td></tr>)}</tbody></table></div><div className="panel-foot">{result.ranking_note}</div></section>
   <section className="panel"><div className="panel-title"><h2>跨时段稳定性</h2><Pill>固定规则 · 非调参 Walk-forward</Pill></div><div className="fold-grid">{selected?.folds.map((f:Any,i:number)=><div key={i}><span>时段 {i+1}</span><b className={tone(f.return_pct)}>{pct(f.return_pct)}</b><small>{f.trades} 笔 · 回撤 {fmt(f.max_drawdown_pct)}%</small></div>)}</div></section>
   {selected?.costs&&<CostSweep costs={selected.costs}/>}
   {basketRun&&selected?.symbols&&<SymbolBreakdown rows={selected.symbols} excluded={result.excluded} name={selected.name}/>}
   <section className="panel"><div className="panel-title"><h2>最近模拟成交</h2><Pill>{selected?.full.trade_count??selected?.full.trades.length} 笔</Pill></div><div className="table-wrap"><table><thead><tr>{basketRun&&<th>标的</th>}<th>入场 / UTC</th><th>退出 / UTC</th><th>入场价</th><th>退出价</th><th>净盈亏</th><th>R</th><th>持有</th><th>退出原因</th></tr></thead><tbody>{selected?.full.trades.slice(-8).reverse().map((t:Any,i:number)=><tr key={i}>{basketRun&&<td><b>{t.symbol}</b></td>}<td>{day(t.entry_time)}</td><td>{day(t.exit_time)}</td><td>{fmt(t.entry)}</td><td>{fmt(t.exit)}</td><td className={tone(t.pnl)}>{fmt(t.pnl)}</td><td className={tone(t.r)}>{t.r==null?'—':fmt(t.r)}</td><td>{t.bars??'—'} 根</td><td>{REASONS[t.reason as string]||t.reason}</td></tr>)}</tbody></table>{!selected?.full.trades.length&&<Empty text="这一策略在区间内没有成交"/>}</div></section>
   <div className="fineprint">来源：{result.source.source} · 数据快照 {result.snapshot_hash.slice(0,16)} · 规则 {result.version}{result.engine?' · 引擎 '+result.engine:''}{result.source.stale?' · 使用缓存历史，数据更新异常':''}</div>
  </>}</div></div>
  <section className="panel run-history"><div className="panel-title"><h2><Clock size={16}/>本地实验记录</h2><small>点一行打开 · 同样的设置和数据只存一份</small></div>{history.data?.length?<div className="table-wrap"><table className="record-table"><thead><tr><th>时间</th><th>标的</th><th>周期</th><th>区间</th><th>成本</th><th>体检</th><th/></tr></thead><tbody>{history.data.map((r:Any)=>{const counts=(r.strategies??[]).reduce((a:Any,x:Any)=>{a[x.status]=(a[x.status]||0)+1;return a;},{});const asked=r.dates?.start||r.dates?.end;return <tr key={r.id} className={'clickable '+(r.id===result?.id?'selected-row':'')} onClick={()=>load(r.id)}>
   <td>{date(r.created)} ET</td>
   <td><b>{r.symbol}</b>{r.kind==='basket'&&<small>篮子{r.coverage?` · ${r.coverage.used}/${r.coverage.requested} 个标的`:''}</small>}</td>
   <td>{config?.horizons?.[r.horizon]?.label??r.horizon}</td>
   <td className={asked?'amber':''}>{typeof r.start==='number'?day(r.start):r.start??'—'} 至 {typeof r.end==='number'?day(r.end):r.end??'—'}<small>{asked?'手动指定区间':'全部历史'}</small></td>
   <td>{r.params?.fee_bps}+{r.params?.slippage_bps} bps<small>单笔风险 {r.params?.risk_pct}%</small></td>
   <td>{Object.keys(VERDICTS).some(k=>counts[k])?Object.entries(VERDICTS).filter(([k])=>counts[k]).map(([k,label])=><span key={k} className={'verdict-count '+k}>{label} {counts[k]}</span>):<span className="subtle">旧记录，未体检</span>}<small>{r.strategies?.length?`${r.strategies.length} 套规则 · 留出期 ${Math.min(...r.strategies.map((x:Any)=>x.trades??0))}–${Math.max(...r.strategies.map((x:Any)=>x.trades??0))} 笔`:''}</small></td>
   <td><button className="icon-button" aria-label="删除这条记录" onClick={e=>{e.stopPropagation();remove(r);}}><Trash2 size={15}/></button></td>
  </tr>;})}</tbody></table></div>:<Empty text="尚无回测记录，运行后自动保存"/>}</section></>;
}

// datetime-local values are wall-clock text; these read and write them as New York time.
const nyParts=(t:number)=>Object.fromEntries(new Intl.DateTimeFormat('en-CA',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false}).formatToParts(new Date(t)).map(x=>[x.type,x.value]));
const nyNow=()=>{const p=nyParts(Date.now());return `${p.year}-${p.month}-${p.day}T${p.hour==='24'?'00':p.hour}:${p.minute}`;};
const nyToIso=(local:string)=>{const wall=Date.parse(local+':00Z');const offset=(t:number)=>{const p=nyParts(t);return Date.UTC(+p.year,+p.month-1,+p.day,+p.hour%24,+p.minute)-Math.floor(t/60000)*60000;};return new Date(wall-offset(wall-offset(wall))).toISOString();};
function Options({notify}:Any){const data=useData('/options');const [gamma,setGamma]=useState('unknown');const [asof,setAsof]=useState(nyNow);const [source,setSource]=useState('');const [note,setNote]=useState('');const [event,setEvent]=useState(false);const [error,setError]=useState('');const save=async()=>{setError('');try{await api('/options',{gamma,asof:nyToIso(asof),source,note,event_risk:event});data.refresh();notify('已保存观察记录，不会自动改变策略或仓位')}catch(e:any){setError(e.message)}};return <><div className="notice"><TriangleAlert size={18}/><span>参考网页是 2026-11-18/19 基准的情景推演。这里保留风险研究框架；没有可靠实时期权链时，不推算或虚构当前 GEX、Vanna、Charm。</span></div><div className="options-grid">{[['Gamma 环境','负 Gamma 可能放大价格波动，正 Gamma 也不是价格支撑保证。','GAMMA REGIME'],['到期日与事件','OPEX、财报和宏观事件前，检查跳空、波动与流动性风险。','EVENT RISK'],['隐含波动率结构','观察期限结构、偏斜与现货价格；不同来源、模型口径不可直接混用。','VOLATILITY']].map(([name,desc,tag])=><section className="panel option-card" key={name}><span className="eyebrow">{tag}</span><h2>{name}</h2><div className="no-data">— <Pill>实时数据未接入</Pill></div><p>{desc}</p></section>)}</div><div className="two-columns"><section className="panel padded"><h2>手动记录 · 只作为研究背景</h2><div className="form-grid two"><label>观察时间（纽约）<input type="datetime-local" value={asof} onChange={e=>setAsof(e.target.value)}/></label><label>Gamma 状态<select value={gamma} onChange={e=>setGamma(e.target.value)}><option value="unknown">无法确认</option><option value="negative">负 Gamma</option><option value="positive">正 Gamma</option></select></label></div><label>来源 / 链接<input placeholder="填写原始数据提供方与口径" value={source} onChange={e=>setSource(e.target.value)}/></label><label>观察笔记<textarea rows={4} value={note} onChange={e=>setNote(e.target.value)} placeholder="事实、假设、可证伪条件；避免用持仓量直接推断做市商方向"/></label><label className="checkbox"><input type="checkbox" checked={event} onChange={e=>setEvent(e.target.checked)}/>近期有财报 / OPEX / 宏观事件需复核</label><button className="button primary" onClick={save}>保存研究记录</button>{error&&<p className="red">{error}</p>}</section><section className="panel padded"><div className="panel-title no-pad"><h2>当前记录</h2><Pill tone="amber">{data.data?.stale?'未记录 / 已超过 24h':'手动录入'}</Pill></div>{data.data?.snapshot?<><h3>{data.data.snapshot.gamma==='negative'?'负 Gamma':data.data.snapshot.gamma==='positive'?'正 Gamma':'状态未知'}</h3><p>{data.data.snapshot.note||'无补充笔记'}</p><p className="subtle">来源：{data.data.snapshot.source}<br/>时间：{date(data.data.snapshot.asof)} ET<br/>事件提示：{data.data.snapshot.event_risk?'需要复核':'未标记'}</p></>:<Empty text="未录入，不代表低风险"/>}<div className="method-note"><ShieldCheck size={18}/><p>本版不提供期权订单、裸卖或短期合约建议。期权风险记录不参与回测收益计算；需要带时间戳的历史数据才能检验过滤效果。</p></div><a className="button ghost" href="https://sites.google.com/view/fupeng715/full-page-embed" target="_blank" rel="noreferrer"><ExternalLink size={15}/>查看参考网站</a></section></div></>}
function Library({notify,strategies}:Any){const data=useData('/documents');const [busy,setBusy]=useState(false);const [error,setError]=useState('');const input=useRef<HTMLInputElement>(null);const upload=async(files:FileList|null)=>{if(!files)return;setBusy(true);setError('');try{for(const f of Array.from(files)){if(f.size>500000)throw new Error('单个文件最多 500 KB');await api('/documents',{name:f.name,content:await f.text()})}data.refresh();notify('已入库，状态为待规则化；不会直接执行上传代码')}catch(e:any){setError(e.message)}finally{setBusy(false);if(input.current)input.current.value=''}};return <><div className="strategy-cards">{strategies.map((s:Any,i:number)=><section className="panel padded" key={s.id}><span className="plate">STRAT-{String(i+1).padStart(2,'0')} · {s.tag}</span><h2>{s.name}</h2><p>{s.description}</p><div className="card-bottom"><Pill tone="amber">研究基线 · 未判优</Pill><FlaskConical size={16}/></div></section>)}</div><section className="panel"><div className="panel-title"><h2><BookOpen size={16}/>你的策略资料</h2><Pill>本地保存</Pill></div><input ref={input} type="file" multiple accept=".txt,.md,.pine,.json,.csv" hidden onChange={e=>upload(e.target.files)}/><button className="upload-zone" disabled={busy} onClick={()=>input.current?.click()}><Upload size={26}/><h3>{busy?'正在保存…':'导入你的策略文档'}</h3><p>支持 TXT / Markdown / Pine / JSON / CSV · 单文件 500 KB</p><small>仅保存原文，不执行代码。PDF / Word 可之后发到聊天中逐份研究。</small></button>{error&&<div className="notice error">{error}</div>}{data.data?.length>0&&<div className="table-wrap"><table><thead><tr><th>文档</th><th>状态</th><th>导入时间</th><th>字符数</th></tr></thead><tbody>{data.data.map((d:Any)=><tr key={d.id}><td><FileText size={14}/> {d.name}</td><td><Pill tone="amber">{d.status}</Pill></td><td>{date(d.created)}</td><td>{fmt(d.size,0)}</td></tr>)}</tbody></table></div>}<div className="panel-foot">评估流程：规则明确化 → 检查未来函数 / 重绘 → 统一成本回测 → 留出验证 → 前向模拟。文档入库不等于已接入策略。</div></section><div className="notice"><ShieldCheck size={18}/><span>择优标准：足够样本下的样本外收益、最大回撤、盈亏因子、成本敏感性和跨市场稳定性。高胜率不等于低风险，也不等于长期盈利。</span></div></>}

createRoot(document.getElementById('root')!).render(<React.StrictMode><App/></React.StrictMode>);
