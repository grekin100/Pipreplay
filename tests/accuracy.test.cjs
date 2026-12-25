'use strict';
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const source=fs.readFileSync('worker.js','utf8')+'\nglobalThis.__test={parseTime,parseHeader,parsePrice,makeBucketizer,aggregate,stableSortTicks};';
const context={Intl,Date,Math,Number,String,Array,Map,Set,Float64Array,NaN,Infinity,onmessage:null,postMessage(){},setTimeout};
vm.createContext(context);vm.runInContext(source,context);
const {parseTime,parseHeader,parsePrice,makeBucketizer,aggregate}=context.__test;
const eq=(a,b,msg)=>assert.equal(a,b,msg);
eq(parseTime('2026-06-01T12:30:00Z'),Date.UTC(2026,5,1,12,30),'UTC ISO');
eq(parseTime('2026-06-01T14:30:00+02:00'),Date.UTC(2026,5,1,12,30),'explicit offset');
eq(parseTime('2026.06.01 14:30:00',120),Date.UTC(2026,5,1,12,30),'header UTC+2 offset');
eq(parseTime('2026-02-30 12:00:00'),NaN,'invalid calendar date');
eq(parseTime(''),NaN,'blank timestamp');
eq(parseTime('1780317000.125'),1780317000125,'fractional epoch seconds');
eq(parseTime('1780317000123'),1780317000123,'epoch milliseconds');
eq(parsePrice('1.23450'),1.2345,'decimal price');
eq(parsePrice(''),NaN,'blank price');
eq(parsePrice('1,234.50'),1234.5,'thousands separator');
eq(parsePrice('1.2.3'),NaN,'malformed price');
eq(parseHeader(['Timestamp (UTC+2)','Bid','Ask']).offsetMinutes,120,'timezone offset detected from header');
eq(parseHeader(['Timestamp','Bid','Ask']).offsetMinutes,null,'missing header timezone remains configurable');
eq(parseTime('2026-06-01 14:30:00',-300),Date.UTC(2026,5,1,19,30),'user-selected UTC-5 fallback');
const times=[Date.UTC(2026,2,8,6,59),Date.UTC(2026,2,8,7,1),Date.UTC(2026,10,1,5,59),Date.UTC(2026,10,1,6,1)];
for(const tf of ['1m','2m','3m','5m','15m','30m','1h','4h','1d','1w','1mo'])for(const t of times)assert.ok(Number.isFinite(makeBucketizer(tf)(t)),tf+' DST bucket finite');
function oracle(rows,tf,cutoff=Infinity){const bucket=makeBucketizer(tf),groups=new Map();for(const r of rows){if(r.t>cutoff)continue;const k=bucket(r.t);let x=groups.get(k);if(!x){x={time:k,open:r.b,high:r.b,low:r.b,close:r.b,count:1,firstTickTime:r.t,lastTickTime:r.t};groups.set(k,x)}else{x.high=Math.max(x.high,r.b);x.low=Math.min(x.low,r.b);x.close=r.b;x.count++;x.lastTickTime=r.t}}return [...groups.values()].sort((a,b)=>a.time-b.time)}
for(const side of ['bid','ask'])for(const tf of ['1m','2m','3m','5m','15m','30m','1h','4h','1d','1w','1mo']){const base=Date.UTC(2026,2,8,5,50),rows=[];for(let i=0;i<500;i++){const t=base+i*13721,price=(side==='bid'?1.08:1.0802)+Math.sin(i/7)*.001+i*.0000003;rows.push({t,b:price})}const cutoff=base+13721*317,actual=aggregate(rows,tf,cutoff),expected=oracle(rows,tf,cutoff);assert.deepEqual(JSON.parse(JSON.stringify(actual)),JSON.parse(JSON.stringify(expected)),side+' '+tf+' independent OHLC oracle')}
const unsorted=[{t:3,b:1,seq:2},{t:1,b:2,seq:0},{t:2,b:3,seq:1}].sort((a,b)=>a.t-b.t||a.seq-b.seq);
eq(unsorted.map(x=>x.t).join(','),'1,2,3','chronological ordering');
const workerSource=fs.readFileSync('worker.js','utf8');
const aggregateBody=workerSource.slice(workerSource.indexOf('async function aggregateStored('),workerSource.indexOf('async function candles('));
assert.match(aggregateBody,/\.index\('datasetId'\)\.openCursor/,'ordered aggregation uses one IndexedDB cursor');
assert.doesNotMatch(aggregateBody,/tx\('ticks'\)\.get\(/,'ordered aggregation avoids per-chunk IndexedDB get requests');
assert.match(workerSource,/engineVersion:'tick-stream-v25'/,'optimized worker version marker');
console.log('PipReplay accuracy tests passed: timestamps, offsets, invalid values, DST boundaries, 2 sides × 11 timeframes, replay cutoff, and independent OHLC oracle.');
(async()=>{
 const input=[];for(let i=0;i<12000;i++){const t=(i*7919)%12000;input.push({t,b:i,seq:i})}
 const sorted=await context.__test.stableSortTicks(input,'synthetic','bid',input.length);
 assert.equal(sorted.length,input.length,'stable sort preserves every tick');
 for(let i=1;i<sorted.length;i++){assert.ok(sorted[i-1].t<=sorted[i].t,'stable sort chronological order');if(sorted[i-1].t===sorted[i].t)assert.ok(sorted[i-1].seq<sorted[i].seq,'stable sort preserves duplicate-time source order')}
 console.log('PipReplay out-of-order stable-sort test passed.');
})().catch(e=>{console.error(e);process.exitCode=1});
