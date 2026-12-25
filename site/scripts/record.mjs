// Records the run the site replays: four queues, one worker each, SIGKILL in the middle, restart on the same file.
// node scripts/record.mjs path/to/systole   (writes data/run.json, takes half a minute)
import { execFileSync, spawn } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
const bin = resolve(process.argv[2] ?? 'systole'), dir = mkdtempSync(join(tmpdir(), 'systole-run-')), A = '127.0.0.1:7798', B = 'http://' + A;
const sleep=ms=>new Promise(r=>setTimeout(r,ms));let T0=0;const now=()=>Math.round(performance.now()-T0);
const up=()=>spawn(bin,['serve','--addr',A,'--data',dir+'/s.db'],{stdio:'ignore'});
const call=async(m,p,b)=>{const r=await fetch(B+p,{method:m,headers:{'content-type':'application/json'},body:b&&JSON.stringify(b),signal:AbortSignal.timeout(4000)});if(!r.ok)throw Object.assign(new Error(await r.text()),{status:r.status});return r.json()};
const ready=async()=>{for(;;){try{if((await fetch(B+'/readyz')).ok)return}catch{}await sleep(10)}};
const ev=[],confirmed=[];const log=(q,k,id)=>ev.push([now(),q,k,Number(id)]);let END=24000;
const add=async(q,o={})=>{for(;;){try{const{id}=await call('POST','/v1/jobs',{queue:q,...o});confirmed.push(id);log(q,'add',id);return id}catch(e){if(e.status)throw e;await sleep(60)}}};
let srv=up();await ready();T0=performance.now();
const Q={mail:[230,150],thumbnails:[120,130],billing:[420,380],reports:[300,900]};
const producer=async q=>{while(now()<17000){await add(q);await sleep((Q[q][0]+Q[q][1])*1.12)}};
const seen=new Set();
const worker=async q=>{const [w,g]=Q[q];while(now()<END){let j;try{j=(await call('POST','/v1/claim',{queues:[q],limit:1,worker:'w-'+q,lease_ms:30000})).jobs[0]}catch(e){if(e.status)throw e;await sleep(40);continue}
if(!j){await sleep(25);continue}log(q,'claim',j.id);await sleep(w*(.92+Math.random()*.16));
const bad=(q=='mail'&&!seen.has('m')&&now()>4200)||(q=='reports'&&now()>3000&&!seen.has('r'));if(bad)seen.add(q[0]);
for(;;){try{if(bad){await call('POST',`/v1/jobs/${j.id}/fail`,{lease:j.lease,error:'timeout',retry_in_ms:1300});log(q,'fail',j.id)}else{await call('POST',`/v1/jobs/${j.id}/complete`,{lease:j.lease});log(q,'done',j.id)}break}catch(e){if(e.status)throw e;await sleep(40)}}
await sleep(g*(.9+Math.random()*.2))}};
const marks={};
const killer=async()=>{await sleep(7600);await Promise.all(Object.keys(Q).map(async q=>{for(let i=0;i<4;i++)await add(q)}));await sleep(1000);
marks.kill=now();marks.confirmedAtKill=confirmed.length;marks.doneAtKill=ev.filter(e=>e[2]=='done').length;srv.kill('SIGKILL');await new Promise(r=>srv.once('exit',r));
await sleep(1800);marks.start=now();srv=up();await ready();marks.up=now();const l=(await call('GET','/v1/jobs?limit=200')).jobs;marks.foundAfterRestart=l.length};
await Promise.all([killer(),...Object.keys(Q).flatMap(q=>[producer(q),worker(q)])]);
const l=(await call('GET','/v1/jobs?limit=200')).jobs;const ids=new Set(l.map(j=>j.id));
marks.confirmed=confirmed.length;marks.missing=confirmed.filter(i=>!ids.has(i)).length;marks.states=l.reduce((a,j)=>(a[j.state]=(a[j.state]||0)+1,a),{});marks.version = execFileSync(bin, ['version'], { encoding: 'utf8' }).trim().split(' ').pop();
srv.kill('SIGTERM');ev.sort((a,b)=>a[0]-b[0]);writeFileSync(new URL('../data/run.json', import.meta.url), JSON.stringify({ marks, ev }));await new Promise(r => srv.once('exit', r));rmSync(dir, { recursive: true });console.log(marks,ev.length);
