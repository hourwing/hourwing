import {readFileSync,writeFileSync,mkdirSync} from "node:fs";
import {createHash} from "node:crypto";
import {join} from "node:path";

const METRICS=["avalanche_gauge_metric_mmmmm_0_0","avalanche_counter_metric_mmmmm_0_0_total"];
const T0=1795161600000;
const from=560,to=920;
const constants=Object.fromEntries(Array.from({length:10},(_,i)=>["label_key_kkkkk_"+i,"label_val_vvvvv_"+i]));
const isArray=Array.isArray;
const ordered=obj=>Object.fromEntries(Object.keys(obj).sort().map(k=>[k,obj[k]]));
function bits(n){
  const d=new DataView(new ArrayBuffer(8)); d.setFloat64(0,n,false);
  return d.getUint32(0).toString(16).padStart(8,"0")+d.getUint32(4).toString(16).padStart(8,"0");
}
function labels(metric,target,series,revision) {
  return ordered({...constants,__name__:metric,instance:"instance-"+target,series_id:String(series),
    entity_id:"instance-"+target+":"+series,revision,cycle_id:"0",job:"cardinal-workload"});
}
const TEN=10000;
function sampleValue(metric,series,elapsed) {
  const n=Math.floor(elapsed/30);
  // Non-random substitute, chosen in Intn(100)'s output range.
  const draw=i=>((i+1)*31+series*13)%100;
  if(metric===0) return draw(n);
  let value=0; for(let i=0;i<=n;i++) value+=draw(i);
  return value;
}
function seriesKey(row) { return JSON.stringify(Object.entries(ordered(row.labels))); }
function key(row) { return JSON.stringify([row.timestamp_ms,seriesKey(row)]); }
function anchor(row) {
  const l=row.labels;
  return JSON.stringify([row.timestamp_ms,l.__name__,l.instance,l.series_id]);
}
function make(mode) {
  if(!["stable","churn"].includes(mode)) throw Error("bad mode");
  const rows=[];
  for(let t=from;t<to;t+=10) for(let target=0;target<2;target++)
    for(let metric=0;metric<2;metric++) for(let series=0;series<2;series++){
      const l=labels(METRICS[metric],target,series,mode==="churn"&&target===0&&t>=600?"r1":"r0");
      rows.push({timestamp_ms:T0+t*1000,labels:l,value_bits:bits(sampleValue(metric,series,t))});
    }
  return rows;
}
function validateRow(row) {
  if(!row || typeof row!=="object" || Object.keys(row).sort().join(",")!=="labels,timestamp_ms,value_bits"
     || !Number.isSafeInteger(row.timestamp_ms) || row.timestamp_ms%TEN!==0
     || typeof row.value_bits!=="string" || !/^[0-9a-f]{16}$/.test(row.value_bits)
     || (parseInt(row.value_bits.slice(0,3),16)&0x7ff)===0x7ff
     || !row.labels || typeof row.labels!=="object" || isArray(row.labels)
     || Object.entries(row.labels).some(([k,v])=>!k||typeof v!=="string"))
    throw Error("invalid fixture or observation row: "+JSON.stringify(row));
}
function index(rows,requiredUnique) {
  const records=new Map(),duplicates=[];
  for(const row of rows) {
    validateRow(row);
    const k=key(row);
    if(records.has(k)) duplicates.push(row); else records.set(k,row);
  }
  if(requiredUnique&&duplicates.length) throw Error("duplicate oracle row");
  return {records,duplicates};
}
function compare(expected,observed) {
  const exp=index(expected,true).records;
  const {records:obs,duplicates}=index(observed,false);
  const missing=[],extra=[],wrong_values=[];
  for(const [k,e] of exp) {
    const a=obs.get(k);
    if(!a) missing.push(e);
    else if(a.value_bits!==e.value_bits) wrong_values.push({expected:e,observed:a});
  }
  for(const [k,a] of obs) if(!exp.has(k)) extra.push(a);
  const missingByAnchor=new Map(),extraByAnchor=new Map();
  function collect(rows,by) { for(const row of rows) {const k=anchor(row); if(!by.has(k)) by.set(k,[]); by.get(k).push(row);} }
  collect(missing,missingByAnchor); collect(extra,extraByAnchor);
  const wrong_labels=[];
  for(const [k,rows] of missingByAnchor) {
    const actual=extraByAnchor.get(k);
    if(rows.length===1&&actual?.length===1) wrong_labels.push({expected:rows[0],observed:actual[0]});
  }
  // wrong_labels is explanatory and does not subtract the associated missing/extra rows.
  return {ok:!(missing.length||extra.length||wrong_values.length||duplicates.length),
    missing,extra,wrong_values,wrong_labels,duplicates};
}
function summary(result) {
  return Object.fromEntries(Object.entries(result).map(([k,v])=>[k,isArray(v)?v.length:v]));
}
function invariant(ok,message) { if(!ok) throw Error(message); }
function activity(rows,elapsed) {
  const t=T0+elapsed*1000;
  return new Set(rows.filter(r=>r.timestamp_ms>t-300000&&r.timestamp_ms<=t).map(seriesKey)).size;
}
function selftest() {
  const stable=make("stable"), churn=make("churn");
  function nseries(rows){return new Set(rows.map(seriesKey)).size;}
  invariant(stable.length===288&&churn.length===288,"logical count");
  invariant(nseries(stable)===8&&nseries(churn)===12,"history identity count");
  invariant(stable.every(r=>Object.keys(r.labels).length===17),"label width");
  invariant(activity(churn,600)===12&&activity(churn,880)===12&&activity(churn,890)===8,"activity edges");
  const oldAt590=churn.find(r=>r.timestamp_ms===T0+590000&&r.labels.instance==="instance-0");
  const newAt600=churn.find(r=>r.timestamp_ms===T0+600000&&r.labels.instance==="instance-0");
  invariant(oldAt590.labels.revision==="r0"&&newAt600.labels.revision==="r1","replacement boundary");
  invariant(newAt600.value_bits===churn.find(r=>r.timestamp_ms===T0+600000
    &&r.labels.instance==="instance-1"&&r.labels.__name__===newAt600.labels.__name__
    &&r.labels.series_id===newAt600.labels.series_id).value_bits,"target correlation");
  const obs=churn.slice().reverse();
  invariant(compare(churn,obs).ok,"order-independent positive");
  const dropped=compare(churn,obs.slice(1));
  invariant(dropped.missing.length===1 && !dropped.extra.length,"missing detector");
  const ghost={...obs[0],labels:{...obs[0].labels,series_id:"42",entity_id:"instance-1:42"}};
  const added=compare(churn,[...obs,ghost]);
  invariant(!added.missing.length&&added.extra.length===1,"extra detector");
  const changed=compare(churn,[{...obs[0],value_bits:bits(-1)},...obs.slice(1)]);
  invariant(changed.wrong_values.length===1&&!changed.missing.length&&!changed.extra.length,"value detector");
  const mislabeled=compare(churn,[{...obs[0],labels:{...obs[0].labels,revision:"r0-typo"}},...obs.slice(1)]);
  invariant(mislabeled.wrong_labels.length===1&&mislabeled.missing.length===1&&mislabeled.extra.length===1,"label detector");
  const duplicated=compare(churn,[...obs,obs[0]]);
  invariant(duplicated.duplicates.length===1&&!duplicated.ok,"duplicate detector");
  let rejectsNonfinite=false;
  try{compare(churn,[{...obs[0],value_bits:"7ff0000000000000"}]);}catch{rejectsNonfinite=true;}
  invariant(rejectsNonfinite,"nonfinite input rejection");
  return {stable_rows:stable.length,churn_rows:churn.length,stable_labels:nseries(stable),churn_labels:nseries(churn),
    activity_churn:{600:activity(churn,600),880:activity(churn,880),890:activity(churn,890)},
    observed:{clean:summary(compare(churn,obs)),missing:summary(dropped),extra:summary(added),
      wrongValue:summary(changed),wrongLabel:summary(mislabeled),duplicate:summary(duplicated)},nonfinite_rejected:rejectsNonfinite};
}

const ndjson=rows=>rows.map(row=>JSON.stringify(row)).join("\n")+"\n";
const sha=bytes=>createHash("sha256").update(bytes).digest("hex");
const readRows=path=>readFileSync(path,"utf8").split(/\r?\n/).filter(line=>line.length).map(line=>JSON.parse(line));
function usage() {
  throw Error("usage: node fixture.mjs selftest | freeze OUTDIR | compare stable|churn OBSERVED.ndjson");
}
const [command,...args]=process.argv.slice(2);
try{
  if(command==="selftest"&&!args.length) console.log(JSON.stringify(selftest(),null,2));
  else if(command==="freeze"&&args.length===1){
    const out=args[0]; mkdirSync(out);
    const outputs={};
    for(const mode of ["stable","churn"]){
      const rows=make(mode),bytes=ndjson(rows),name=mode+".ndjson";
      writeFileSync(join(out,name),bytes,{flag:"wx"});
      outputs[name]={sha256:sha(bytes),rows:rows.length,bytes:Buffer.byteLength(bytes)};
    }
    // The v1 schema name is part of the reproducible manifest hash.
    const manifest={schema:"cardinaldb.synthetic-paired-oracle/v1",t0_ms:T0,window_elapsed_seconds:[from,to],files:outputs};
    writeFileSync(join(out,"manifest.json"),JSON.stringify(manifest,null,2)+"\n",{flag:"wx"});
    console.log(JSON.stringify(manifest,null,2));
  }else if(command==="compare"&&args.length===2){
    const result=compare(make(args[0]),readRows(args[1]));
    console.log(JSON.stringify({counts:summary(result),details:result},null,2));
    if(!result.ok) process.exitCode=1;
  }else usage();
}catch(e){ console.error(e.message); process.exitCode=2; }
