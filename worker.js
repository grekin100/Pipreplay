/* PipReplay data engine — local-first tick storage and New York candle aggregation. */
'use strict';
const DB_NAME='PipReplayDB', DB_VERSION=3, CHUNK=32768, CANDLE_CHUNK=4096;
const TF={ '1m':60000,'2m':120000,'3m':180000,'5m':300000,'15m':900000,'30m':1800000,'1h':3600000,'4h':14400000,'1d':86400000,'1w':604800000,'1mo':2592000000 };
let db;
function openDB(){return new Promise((resolve,reject)=>{const q=indexedDB.open(DB_NAME,DB_VERSION);q.onupgradeneeded=()=>{const d=q.result;if(!d.objectStoreNames.contains('datasets'))d.createObjectStore('datasets',{keyPath:'id'});if(!d.objectStoreNames.contains('ticks')){const s=d.createObjectStore('ticks',{keyPath:['datasetId','seq']});s.createIndex('datasetId','datasetId')}if(d.objectStoreNames.contains('candles'))d.deleteObjectStore('candles');const cs=d.createObjectStore('candles',{keyPath:['datasetId','tf','side','seq']});cs.createIndex('datasetTfSide',['datasetId','tf','side']);};q.onsuccess=()=>resolve(q.result);q.onerror=()=>reject(q.error)})}
function tx(store,mode='readonly'){return db.transaction(store,mode).objectStore(store)}
function request(q){return new Promise((r,j)=>{q.onsuccess=()=>r(q.result);q.onerror=()=>j(q.error)})}
const candleMemoryCache=new Map();function rememberCandles(key,data){candleMemoryCache.delete(key);candleMemoryCache.set(key,data);while(candleMemoryCache.size>3)candleMemoryCache.delete(candleMemoryCache.keys().next().value)}
const nyFormatter=new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'});
const nyHourOffsetCache=new Map();
function nyOffsetForHour(ms){
 const hourKey=Math.floor(ms/3600000);
 let offset=nyHourOffsetCache.get(hourKey);
 if(offset===undefined){
  const p={};for(const x of nyFormatter.formatToParts(new Date(hourKey*3600000)))if(x.type!=='literal')p[x.type]=+x.value;
  offset=Date.UTC(p.year,p.month-1,p.day,p.hour,p.minute,p.second)-hourKey*3600000;
  nyHourOffsetCache.set(hourKey,offset);
  if(nyHourOffsetCache.size>4096)nyHourOffsetCache.delete(nyHourOffsetCache.keys().next().value);
 }
 return offset;
}
function nyParts(ms){
 const offset=nyOffsetForHour(ms),d=new Date(ms+offset);
 return {year:d.getUTCFullYear(),month:d.getUTCMonth()+1,day:d.getUTCDate(),hour:d.getUTCHours(),minute:d.getUTCMinutes(),second:d.getUTCSeconds()};
}
function nyOffset(ms){const p=nyParts(ms);return Date.UTC(p.year,p.month-1,p.day,p.hour,p.minute,p.second)-Math.floor(ms/1000)*1000}
function nyWallToUtc(y,m,d,h=0,mi=0,reference=NaN){const wall=Date.UTC(y,m-1,d,h,mi),candidates=[wall+4*3600000,wall+5*3600000].filter(t=>{const p=nyParts(t);return p.year===y&&p.month===m&&p.day===d&&p.hour===h&&p.minute===mi});if(!candidates.length){let guess=wall+5*3600000;for(let i=0;i<4;i++)guess=wall-nyOffset(guess);return guess}if(Number.isFinite(reference)){const prior=candidates.filter(t=>t<=reference);if(prior.length)return Math.max(...prior);return Math.min(...candidates)}return candidates[0]}
function makeBucketizer(tf){
 if(!TF[tf])throw Error('Unsupported timeframe '+tf);
 const intraday=['1m','2m','3m','5m','15m','30m','1h','4h'].includes(tf),fastIntraday=intraday&&TF[tf]<=3600000,w=TF[tf],starts=new Map();
 if(fastIntraday){
  return ms=>{
   const offset=nyOffsetForHour(ms),local=ms+offset;
   return Math.floor(local/w)*w-offset;
  };
 }
 return ms=>{
  const p=nyParts(ms);let y=p.year,m=p.month,d=p.day,h=p.hour,mi=p.minute;
  if(intraday){
   const local=Date.UTC(y,m-1,d,h,mi),startLocal=Math.floor(local/w)*w,dt=new Date(startLocal);
   y=dt.getUTCFullYear();m=dt.getUTCMonth()+1;d=dt.getUTCDate();h=dt.getUTCHours();mi=dt.getUTCMinutes();
   return nyWallToUtc(y,m,d,h,mi,ms);
  }
  let key;
  if(tf==='1d')key='d:'+y+'-'+m+'-'+d;
  else if(tf==='1w'){const day=new Date(Date.UTC(y,m-1,d)).getUTCDay(),back=(day+6)%7,dt=new Date(Date.UTC(y,m-1,d-back));y=dt.getUTCFullYear();m=dt.getUTCMonth()+1;d=dt.getUTCDate();key='w:'+y+'-'+m+'-'+d}
  else{d=1;key='mo:'+y+'-'+m}
  let start=starts.get(key);
  if(start===undefined){start=nyWallToUtc(y,m,d);starts.set(key,start);if(starts.size>8192)starts.delete(starts.keys().next().value)}
  return start;
 };
}
function parseTime(s,defaultOffsetMinutes=0){
 const v=String(s??'').trim();if(!v)return NaN;
 if(/^\d{10}(?:\.\d+)?$/.test(v))return Math.round(Number(v)*1000);
 if(/^\d{13}(?:\.\d+)?$/.test(v))return Math.round(Number(v));
 const normalized=v.replace(/^(\d{4})\.(\d{2})\.(\d{2})/,'$1-$2-$3');
 const explicit=/^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})$/i;
 if(explicit.test(normalized)){const t=Date.parse(normalized);return Number.isFinite(t)?t:NaN}
 const m=v.match(/^(\d{4})[-.](\d{2})[-.](\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?$/);
 if(m){
  const [,ys,mos,ds,hs='0',mis='0',ss='0',frac='0']=m;
  const y=+ys,mo=+mos,d=+ds,h=+hs,mi=+mis,se=+ss,ms=+(frac+'000').slice(0,3);
  const t=Date.UTC(y,mo-1,d,h,mi,se,ms)-defaultOffsetMinutes*60000,check=new Date(t+defaultOffsetMinutes*60000);
  if(check.getUTCFullYear()!==y||check.getUTCMonth()!==mo-1||check.getUTCDate()!==d||check.getUTCHours()!==h||check.getUTCMinutes()!==mi||check.getUTCSeconds()!==se)return NaN;
  return t;
 }
 return NaN;
}
function headerOffsetMinutes(headers){
 const m=headers.join(' ').match(/(?:UTC|GMT)\s*([+-])\s*(\d{1,2})(?::?(\d{2}))?/i);
 if(!m)return null;const minutes=Number(m[2])*60+Number(m[3]||0);return (m[1]==='-'?-1:1)*minutes;
}
function parseCSVLine(line,delim){const out=[];let s='',q=false;for(let i=0;i<line.length;i++){const c=line[i];if(c==='"'){if(q&&line[i+1]==='"'){s+='"';i++}else q=!q}else if(c===delim&&!q){out.push(s);s=''}else s+=c}out.push(s);return out}
function detectDelimiter(line){for(const d of [',',';','\t'])if((line.match(new RegExp(d==='\t'?'\\t':d===';'?'\\;':',','g'))||[]).length>=1)return d;return ','}
function parseHeader(h){const a=h.map(x=>x.trim().toLowerCase());const find=re=>a.findIndex(x=>re.test(x));return {time:find(/time|date|timestamp/),bid:find(/^bid$|bid price|^price$/),ask:find(/^ask$|ask price/),offsetMinutes:headerOffsetMinutes(a)}}
function parsePrice(value){const s=String(value??'').trim().replace(/,/g,'');if(!s||! /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(s))return NaN;const n=Number(s);return Number.isFinite(n)&&n>0?n:NaN}
async function put(store,value){return request(tx(store,'readwrite').put(value))}
async function allDatasets(){return request(tx('datasets').getAll())}
async function list(){postMessage({type:'datasets',datasets:await allDatasets()})}
async function deleteDataset(id){for(const k of [...tickCache.keys()])if(k.startsWith(id+'|'))tickCache.delete(k);for(const k of [...candleMemoryCache.keys()])if(k.startsWith(id+'|'))candleMemoryCache.delete(k);for(const k of [...tickLoadPromises.keys()])if(k.startsWith(id+'|'))tickLoadPromises.delete(k);for(const name of ['ticks','candles'])await new Promise((resolve,reject)=>{const s=tx(name,'readwrite'),idx=name==='ticks'?s.index('datasetId'):s.index('datasetTfSide');const range=name==='ticks'?IDBKeyRange.only(id):IDBKeyRange.bound([id,'',''],[id,'\uffff','\uffff']);const q=idx.openCursor(range);q.onsuccess=()=>{const c=q.result;if(c){c.delete();c.continue()}else resolve()};q.onerror=()=>reject(q.error)});await request(tx('datasets','readwrite').delete(id));postMessage({type:'deleted',id})}
async function importFile(file,id,defaultOffsetMinutes=0){tickCache.clear();tickLoadPromises.clear();const datasetId=id||('ds-'+Date.now().toString(36)+'-'+Math.random().toString(36).slice(2,8));let offset=0,carry='',header=null,delim=',',seq=0,valid=0,validAsk=0,bad=0,outOfOrder=0,last=-Infinity,minTime=Infinity,maxTime=-Infinity,chunk=[];const decoder=new TextDecoder();const meta={id:datasetId,name:file.name,size:file.size,createdAt:Date.now(),ticks:0,valid:0,storageStride:3,askAvailable:false,askTicks:0,timestampOffsetMinutes:null,timestampSourceTimezone:null};postMessage({type:'progress',phase:'import',loaded:0,total:file.size});async function flush(){if(!chunk.length)return;await put('ticks',{datasetId,seq:seq++,data:Float64Array.from(chunk)});chunk=[]}
while(offset<file.size){const buf=await file.slice(offset,Math.min(offset+4*1024*1024,file.size)).arrayBuffer();offset+=buf.byteLength;const text=carry+decoder.decode(buf,{stream:offset<file.size});const lines=text.split(/\r?\n/);carry=lines.pop()||'';for(const line of lines){if(!line.trim())continue;const cells=parseCSVLine(line,delim);if(!header){delim=detectDelimiter(line);header=parseHeader(parseCSVLine(line,delim));if(header.time<0||header.bid<0)throw Error('CSV must contain Timestamp and Bid columns');continue}const t=parseTime(cells[header.time],header.offsetMinutes??defaultOffsetMinutes),b=parsePrice(cells[header.bid]),a=header.ask>=0?parsePrice(cells[header.ask]):NaN;if(!Number.isFinite(t)||!Number.isFinite(b)){bad++;continue}if(t<last)outOfOrder++;last=t;minTime=Math.min(minTime,t);maxTime=Math.max(maxTime,t);chunk.push(t,b,Number.isFinite(a)?a:NaN);if(Number.isFinite(a))validAsk++;valid++;if(chunk.length>=CHUNK*3)await flush()}postMessage({type:'progress',phase:'import',loaded:offset,total:file.size,valid,bad})}
carry+=decoder.decode();if(carry.trim()&&header){const c=parseCSVLine(carry,delim),t=parseTime(c[header.time],header.offsetMinutes??defaultOffsetMinutes),b=parsePrice(c[header.bid]),a=header.ask>=0?parsePrice(c[header.ask]):NaN;if(Number.isFinite(t)&&Number.isFinite(b)){minTime=Math.min(minTime,t);maxTime=Math.max(maxTime,t);chunk.push(t,b,Number.isFinite(a)?a:NaN);if(Number.isFinite(a))validAsk++;valid++}else bad++}await flush();meta.ticks=valid;meta.valid=valid;meta.askTicks=validAsk;meta.askAvailable=header.ask>=0&&validAsk>0;meta.timestampOffsetMinutes=header.offsetMinutes??defaultOffsetMinutes;meta.timestampSourceTimezone=header.offsetMinutes!==null?'CSV header UTC'+(header.offsetMinutes>0?'+':'')+(header.offsetMinutes/60):'import setting UTC'+(defaultOffsetMinutes>0?'+':'')+(defaultOffsetMinutes/60);meta.bad=bad;meta.outOfOrder=outOfOrder;meta.chunks=seq;meta.firstTime=Number.isFinite(minTime)?minTime:null;meta.lastTime=Number.isFinite(maxTime)?maxTime:null;await put('datasets',meta);postMessage({type:'progress',phase:'cacheStart',detail:'Building all timeframe and price-side caches'});try{await buildAllCaches(datasetId,meta)}catch(cacheError){postMessage({type:'cacheWarning',message:'Some candle caches could not be prepared because local storage is limited. Missing timeframes will be prepared when first selected.'})}postMessage({type:'imported',dataset:meta,cachePrepared:true})}
async function edgeTime(id,last,stride=2){let val=last?-Infinity:Infinity;await new Promise((resolve,reject)=>{const q=tx('ticks').index('datasetId').openCursor(IDBKeyRange.only(id),last?'prev':'next');q.onsuccess=()=>{const c=q.result;if(!c)return resolve();const a=c.value.data;for(let i=0;i<a.length;i+=stride)val=last?Math.max(val,a[i]):Math.min(val,a[i]);c.continue()};q.onerror=()=>reject(q.error)});return Number.isFinite(val)?val:null}
const tickCache=new Map(),tickLoadPromises=new Map();
async function yieldWorker(){return new Promise(resolve=>setTimeout(resolve,0))}
async function stableSortTicks(rows,id,side,total){
 const n=rows.length;if(n<2)return rows;
 let src=rows,dst=new Array(n),work=0,pass=0,passes=Math.ceil(Math.log2(n));
 for(let width=1;width<n;width*=2,pass++){
  for(let left=0;left<n;left+=width*2){
   const mid=Math.min(left+width,n),right=Math.min(left+width*2,n);let i=left,j=mid,k=left;
   while(i<mid&&j<right){const a=src[i],b=src[j];if(a.t<b.t||(a.t===b.t&&a.seq<=b.seq))dst[k++]=src[i++];else dst[k++]=src[j++];work++}
   while(i<mid){dst[k++]=src[i++];work++}while(j<right){dst[k++]=src[j++];work++}
   if(work>=262144){postMessage({type:'progress',phase:'sortTicks',side,phaseProgress:Math.round((pass+1)/passes*100),ticksSeen:n,totalTicks:n,detail:'Ordering out-of-sequence ticks'});work=0;await yieldWorker()}
  }
  const swap=src;src=dst;dst=swap;
  postMessage({type:'progress',phase:'sortTicks',side,phaseProgress:Math.round((pass+1)/passes*100),ticksSeen:n,totalTicks:n,detail:'Ordering out-of-sequence ticks'});
  await yieldWorker();
 }
 return src;
}
async function readTicks(id,side='bid'){
 const key=id+'|'+side;if(tickCache.has(key))return tickCache.get(key);if(tickLoadPromises.has(key))return tickLoadPromises.get(key);
 const task=(async()=>{const meta=await request(tx('datasets').get(id)),stride=meta?.storageStride||2,rows=[],total=Math.max(1,meta?.ticks||0);let chunks=0,seen=0;
 await new Promise((resolve,reject)=>{const q=tx('ticks').index('datasetId').openCursor(IDBKeyRange.only(id));q.onsuccess=()=>{const cur=q.result;if(!cur)return resolve();const a=cur.value.data;for(let i=0;i<a.length;i+=stride){const t=a[i],bid=a[i+1],ask=stride===3?a[i+2]:NaN,price=side==='ask'?ask:bid;if(Number.isFinite(t)&&Number.isFinite(price))rows.push({t,b:price,seq:cur.value.seq*CHUNK+i/stride});seen++}chunks++;postMessage({type:'progress',phase:'readTicks',side,ticksSeen:seen,totalTicks:total,detail:'Reading stored tick chunks'});cur.continue()};q.onerror=()=>reject(q.error)});
 let ordered=rows;
 if((meta?.outOfOrder||0)>0){postMessage({type:'progress',phase:'sortTicks',side,ticksSeen:0,totalTicks:Math.max(1,rows.length),detail:'Ordering out-of-sequence ticks'});ordered=await stableSortTicks(rows,id,side,rows.length)}
 tickCache.set(key,ordered);while(tickCache.size>2)tickCache.delete(tickCache.keys().next().value);return ordered})();
 tickLoadPromises.set(key,task);try{return await task}finally{tickLoadPromises.delete(key)}
}
function aggregate(rows,tf,cutoff=Infinity){const bucket=makeBucketizer(tf),out=[];let cur=null;for(const r of rows){if(r.t>cutoff)break;const start=bucket(r.t);if(!cur||cur.time!==start){if(cur)out.push(cur);cur={time:start,open:r.b,high:r.b,low:r.b,close:r.b,count:1,firstTickTime:r.t,lastTickTime:r.t}}else{cur.high=Math.max(cur.high,r.b);cur.low=Math.min(cur.low,r.b);cur.close=r.b;cur.count++;cur.lastTickTime=r.t}}if(cur)out.push(cur);return out}
async function isDescendingStored(id,meta,side){
 const stride=meta?.storageStride||2;let previous=Infinity,descending=true,seen=0;
 await new Promise((resolve,reject)=>{const q=tx('ticks').index('datasetId').openCursor(IDBKeyRange.only(id));q.onsuccess=()=>{const c=q.result;if(!c){resolve();return}const a=c.value.data;for(let i=0;i<a.length;i+=stride){const t=a[i];if(!Number.isFinite(t))continue;if(t>previous){descending=false;break}previous=t;seen++}postMessage({type:'progress',phase:'scanOrder',side,ticksSeen:seen,totalTicks:Math.max(1,meta?.ticks||0),detail:'Checking source tick order'});if(!descending){resolve();return}c.continue()};q.onerror=()=>reject(q.error)});
 return descending&&seen>1;
}
async function aggregateDescendingStored(id,tf,cutoff,side,meta){
 const bucket=makeBucketizer(tf),out=[];let cur=null,seen=0;const stride=meta?.storageStride||2,priceIndex=side==='ask'&&stride===3?2:1,total=Math.max(1,meta?.ticks||0);
 await new Promise((resolve,reject)=>{const q=tx('ticks').index('datasetId').openCursor(IDBKeyRange.only(id),'prev');q.onsuccess=()=>{const c=q.result;if(!c){resolve();return}const a=c.value.data;for(let i=a.length-stride;i>=0;i-=stride){const t=a[i],p=a[i+priceIndex];if(t>cutoff)continue;if(!Number.isFinite(t)||!Number.isFinite(p))continue;const start=bucket(t);if(!cur||cur.time!==start){if(cur)out.push(cur);cur={time:start,open:p,high:p,low:p,close:p,count:1,firstTickTime:t,lastTickTime:t}}else{cur.high=Math.max(cur.high,p);cur.low=Math.min(cur.low,p);cur.close=p;cur.count++;cur.lastTickTime=t}if(++seen%32768===0){postMessage({type:'progress',phase:'aggregateTicks',side,ticksSeen:seen,totalTicks:total,detail:'Building candles in chronological order'});}}postMessage({type:'progress',phase:'aggregateTicks',side,ticksSeen:seen,totalTicks:total,detail:'Building candles in chronological order'});c.continue()};q.onerror=()=>reject(q.error)});
 if(cur)out.push(cur);return out;
}
async function aggregateStored(id,tf,cutoff,side,meta){
 const out=[];let cur=null,seen=0,lastReport=0;
 const stride=meta?.storageStride||2,priceIndex=side==='ask'&&stride===3?2:1,totalTicks=Math.max(1,meta?.ticks||0),bucket=makeBucketizer(tf);
 const add=(t,p)=>{if(!Number.isFinite(t)||!Number.isFinite(p))return;const start=bucket(t);if(!cur||cur.time!==start){if(cur)out.push(cur);cur={time:start,open:p,high:p,low:p,close:p,count:1,firstTickTime:t,lastTickTime:t}}else{cur.high=Math.max(cur.high,p);cur.low=Math.min(cur.low,p);cur.close=p;cur.count++;cur.lastTickTime=t}};
 if((meta?.outOfOrder||0)>0){
  const rows=await readTicks(id,side);
  for(let i=0;i<rows.length;i++){const r=rows[i];if(r.t>cutoff)break;add(r.t,r.b);seen++;if(seen-lastReport>=32768){lastReport=seen;postMessage({type:'progress',phase:'cacheBuild',side,ticksSeen:seen,totalTicks,detail:'Preparing reusable candle cache'});await yieldWorker()}}
 }else{
  // One IndexedDB cursor/transaction replaces one database request per chunk.
  // Each cursor record is processed in memory, in source sequence order.
  await new Promise((resolve,reject)=>{
   const q=tx('ticks').index('datasetId').openCursor(IDBKeyRange.only(id),'next');
   q.onsuccess=()=>{
    const c=q.result;
    if(!c){resolve();return}
    const data=c.value.data;
    for(let i=0;i<data.length;i+=stride){
     const t=data[i];
     if(t>cutoff){resolve();return}
     add(t,data[i+priceIndex]);seen++;
    }
    if(seen-lastReport>=32768||seen>=totalTicks){
     lastReport=seen;
     postMessage({type:'progress',phase:'cacheBuild',side,ticksSeen:Math.min(seen,totalTicks),totalTicks,detail:'Preparing reusable candle cache'});
    }
    c.continue();
   };
   q.onerror=()=>reject(q.error);
  });
 }
 if(cur)out.push(cur);
 postMessage({type:'progress',phase:'cacheBuild',side,ticksSeen:Math.min(seen,totalTicks),totalTicks,detail:'Finalizing reusable candle cache'});
 return out;
}
async function readCachedCandles(id,tf,side){const key=id+'|'+tf+'|'+side;if(candleMemoryCache.has(key))return candleMemoryCache.get(key);const range=IDBKeyRange.bound([id,tf,side,0],[id,tf,side,Number.MAX_SAFE_INTEGER]);const chunks=await request(tx('candles').index('datasetTfSide').getAll(range));if(!chunks.length)return null;chunks.sort((a,b)=>a.seq-b.seq);const data=chunks.flatMap(x=>x.data);rememberCandles(key,data);return data}
async function storeCandles(id,tf,side,data){rememberCandles(id+'|'+tf+'|'+side,data);const store=tx('candles','readwrite');for(let i=0,seq=0;i<data.length;i+=CANDLE_CHUNK,seq++)store.put({datasetId:id,tf,side,seq,data:data.slice(i,i+CANDLE_CHUNK)});await new Promise((resolve,reject)=>{store.transaction.oncomplete=resolve;store.transaction.onerror=()=>reject(store.transaction.error);store.transaction.onabort=()=>reject(store.transaction.error)})}
async function aggregateAllStored(id,tfs,side,meta){
 const states=tfs.map(tf=>({tf,bucket:makeBucketizer(tf),out:[],cur:null}));
 let seen=0,lastReport=0;const stride=meta?.storageStride||2,priceIndex=side==='ask'&&stride===3?2:1,total=Math.max(1,meta?.ticks||0);
 const add=(t,p)=>{if(!Number.isFinite(t)||!Number.isFinite(p))return;for(const s of states){const start=s.bucket(t);if(!s.cur||s.cur.time!==start){if(s.cur)s.out.push(s.cur);s.cur={time:start,open:p,high:p,low:p,close:p,count:1,firstTickTime:t,lastTickTime:t}}else{s.cur.high=Math.max(s.cur.high,p);s.cur.low=Math.min(s.cur.low,p);s.cur.close=p;s.cur.count++;s.cur.lastTickTime=t}}};
 const report=()=>postMessage({type:'progress',phase:'cacheBuild',side,ticksSeen:Math.min(seen,total),totalTicks:total,detail:'One-pass '+side.toUpperCase()+' build · '+states.map(s=>s.tf).join(', ')});
 if((meta?.outOfOrder||0)>0){
  const rows=await readTicks(id,side);
  for(let i=0;i<rows.length;i++){add(rows[i].t,rows[i].b);seen++;if(seen-lastReport>=32768){lastReport=seen;report();await yieldWorker()}}
 }else{
  await new Promise((resolve,reject)=>{
   const q=tx('ticks').index('datasetId').openCursor(IDBKeyRange.only(id),'next');
   q.onsuccess=()=>{const c=q.result;if(!c){resolve();return}const data=c.value.data;for(let i=0;i<data.length;i+=stride){add(data[i],data[i+priceIndex]);seen++}
    if(seen-lastReport>=32768||seen>=total){lastReport=seen;report()}
    c.continue();
   };q.onerror=()=>reject(q.error);
  });
 }
 for(const s of states)if(s.cur)s.out.push(s.cur);
 return new Map(states.map(s=>[s.tf,s.out]));
}
async function buildAllCaches(id,meta){
 const tfs=Object.keys(TF),sides=meta.askAvailable?['bid','ask']:['bid'];let done=0,total=tfs.length*sides.length;
 for(const side of sides){
  const missing=[];
  for(const tf of tfs){const existing=await readCachedCandles(id,tf,side);if(existing===null)missing.push(tf);else{done++;postMessage({type:'progress',phase:'cacheReady',completed:done,total,detail:'Existing '+side.toUpperCase()+' '+tf+' cache'})}}
  if(missing.length){
   postMessage({type:'progress',phase:'cacheBuild',side,ticksSeen:0,totalTicks:Math.max(1,meta.ticks||0),detail:'Starting one-pass '+side.toUpperCase()+' cache build for '+missing.join(', ')});
   const built=await aggregateAllStored(id,missing,side,meta);
   for(const tf of missing){await storeCandles(id,tf,side,built.get(tf));done++;postMessage({type:'progress',phase:'cacheReady',completed:done,total,detail:'Saved '+side.toUpperCase()+' '+tf+' candles'})}
  }
 }
}
async function candles(id,tf,cutoff,requestId,side='bid'){const meta=await request(tx('datasets').get(id));if(side==='ask'&&!meta?.askAvailable)throw Error('This dataset has no valid Ask tick data. Import a CSV containing Timestamp, Bid and Ask columns.');let data=await readCachedCandles(id,tf,side);if(data===null){data=await aggregateStored(id,tf,Infinity,side,meta);await storeCandles(id,tf,side,data)}if(cutoff!=null)data=data.filter(b=>b.lastTickTime<=cutoff);postMessage({type:'candles',datasetId:id,tf,side,candles:data,cutoff:cutoff??null,requestId:requestId??null,cacheHit:true})}
async function handle(m){try{if(m.type==='init'){db=await openDB();postMessage({type:'ready',engineVersion:'tick-stream-v25'})}else if(!db)throw Error('Database is not ready');else if(m.type==='list')await list();else if(m.type==='import')await importFile(m.file,m.datasetId,m.timestampOffsetMinutes??0);else if(m.type==='candles')await candles(m.datasetId,m.tf,m.cutoff,m.requestId,m.side||'bid');else if(m.type==='delete')await deleteDataset(m.datasetId);else if(m.type==='load'){const datasets=await allDatasets();const dataset=datasets.find(x=>x.id===m.datasetId);if(dataset){postMessage({type:'progress',phase:'cacheStart',detail:'Restoring prepared candle cache'});try{await buildAllCaches(dataset.id,dataset)}catch(cacheError){postMessage({type:'cacheWarning',message:'Some candle caches could not be restored. Missing timeframes will be prepared when first selected.'})}}postMessage({type:'loaded',dataset,cachePrepared:!!dataset})}}catch(e){postMessage({type:'error',message:e.message||String(e),request:m.type})}}
onmessage=e=>handle(e.data);
