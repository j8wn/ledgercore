import {spawn, execFile} from "node:child_process";
import {createHmac, randomBytes} from "node:crypto";
import {once} from "node:events";
import {mkdirSync, openSync, writeFileSync, closeSync} from "node:fs";
import net from "node:net";
import {availableParallelism, cpus, platform, totalmem} from "node:os";
import {join, resolve} from "node:path";
import {setTimeout as pause} from "node:timers/promises";
import {fileURLToPath} from "node:url";
import {promisify} from "node:util";

const exec=promisify(execFile), env=process.env;
function setting(name) {
  if (!env[name]) throw new Error("Set "+name);
  return resolve(env[name]);
}
const folder=setting("LC_LAB_DIR"), jar=setting("LC_LAB_JAR"), java=setting("LC_LAB_JAVA"),
  pgBin=setting("LC_LAB_POSTGRES_BIN"), kafka=setting("LC_LAB_KAFKA_LIBS")+"/*";
const pg=name=>join(pgBin,name+(platform()==="win32"?".exe":""));
const port=Number(env.LC_LAB_BASE_PORT||55500), count=Number(env.LC_LAB_COUNT||1200);
const trials=(env.LC_LAB_TRIALS||"process,network").split(",");
if (!Number.isInteger(port)||port<1024||port>65520||!Number.isInteger(count)||count<100||count>10000
    ||trials.some(name=>!["process","network","redis"].includes(name))) throw new Error("Invalid lab configuration");
mkdirSync(folder);
const processes=new Set(), workers=new Map(), cleanup=[], results=[];
const jwtSecret=randomBytes(48).toString("base64url"), eventSecret=randomBytes(48).toString("base64url");
const roles={transaction:[6,"lc.created.v1,lc.decision.v1,lc.result.v1"],ledger:[7,"lc.approved.v1,lc.reverse.v1"],
  fraud:[8,"lc.evaluate.v1"],audit:[9,"lc.lifecycle.v1"],gateway:[10,""]};
const target=offset=>"127.0.0.1:"+(port+offset), url=offset=>"http://"+target(offset);
let redis;
const redisFixture=env.LC_LAB_REDIS_FIXTURE==="1";

function processFor(name,command,args) {
  const fd=openSync(join(folder,name+".log"),"a");
  const child=spawn(command,args,{stdio:["ignore",fd,fd],windowsHide:true});
  closeSync(fd);
  processes.add(child);
  child.once("exit",()=>processes.delete(child));
  child.once("error",error=>console.error(name,error));
  return child;
}
async function stop(child) {
  if (child.exitCode!==null||child.signalCode!==null) return;
  const terminated=once(child,"exit");
  child.kill("SIGKILL");
  await terminated;
}
async function query(statement) {
  return (await exec(pg("psql"),["-h","127.0.0.1","-p",String(port),"-U","ledgercore","-d","postgres",
    "-XAt","-v","ON_ERROR_STOP=1","-c",statement],{maxBuffer:32*1024*1024})).stdout.trim();
}
async function until(check,label,timeout=240000) {
  const deadline=Date.now()+timeout;
  let previous;
  while(Date.now()<deadline) {
    try {const result=await check(); if(result) return result;} catch(error){previous=error;}
    await pause(350);
  }
  throw new Error("Timed out waiting for "+label,{cause:previous});
}
async function proxy(listen,upstream) {
  const state={enabled:true,delay:0,dropped:0,delayedChunks:0};
  const sockets=new Set();
  const server=net.createServer(left=>{
    if (!state.enabled) {state.dropped++;left.destroy();return;}
    const right=net.connect(upstream,"127.0.0.1");
    for (const [from,to] of [[left,right],[right,left]]) {
      sockets.add(from);
      from.on("error",()=>{from.destroy();to.destroy();});
      from.on("close",()=>{sockets.delete(from);to.destroy();});
      to.on("drain",()=>from.resume());
      from.on("data",buffer=>{
        if (!state.delay) {if(!to.write(buffer)) from.pause();return;}
        const delay=state.delay;
        state.delayedChunks++;
        from.pause();
        setTimeout(()=>{if(!from.destroyed&&!to.destroyed&&to.write(buffer)) from.resume();},delay);
      });
    }
  });
  server.listen(listen,"127.0.0.1");
  await once(server,"listening");
  state.cut=()=>{state.enabled=false;sockets.forEach(socket=>socket.destroy());};
  cleanup.push(()=>{state.cut();server.close();});
  return state;
}

function mint(subject,role) {
  const first=Buffer.from('{"alg":"HS256","typ":"JWT"}').toString("base64url");
  const claims={sub:subject,roles:[role],iss:"ledgercore-local",aud:"ledgercore",exp:Math.floor(Date.now()/1000)+14400};
  const body=first+"."+Buffer.from(JSON.stringify(claims)).toString("base64url");
  return body+"."+createHmac("sha256",jwtSecret).update(body).digest("base64url");
}
const ops=mint("chaos-operator","OPS");
async function api(path,jwt,body,key) {
  const headers={Authorization:"Bearer "+jwt};
  if(body) Object.assign(headers,{"Content-Type":"application/json","Idempotency-Key":key});
  try {
    const response=await fetch(url(10)+"/api/v1"+path,{method:body?"POST":"GET",headers,
      body:body?JSON.stringify(body):undefined,signal:AbortSignal.timeout(6500)});
    return {status:response.status,data:await response.json().catch(()=>null)};
  } catch {return {status:0,data:null};}
}
async function start(role) {
  const [offset,topics]=roles[role];
  const args=["-Xmx384m","-XX:ActiveProcessorCount=4","-jar",jar,"--lc.role="+role,"--server.address=127.0.0.1",
    "--server.port="+(port+offset),
    "--lc.jwt-secret="+jwtSecret,"--lc.event-secret="+eventSecret,"--spring.kafka.bootstrap-servers="+target(3),
    "--lc.outbox-interval-ms=10","--lc.partitions=6","--spring.kafka.listener.concurrency=2",
    "--spring.datasource.hikari.maximum-pool-size=6","--spring.datasource.hikari.minimum-idle=0",
    "--management.tracing.sampling.probability=0","--logging.level.root=WARN"];
  for (const [name,[servicePort]] of Object.entries(roles)) args.push("--lc."+name+"-url="+url(servicePort));
  if(role==="gateway") args.push("--spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
    "--spring.data.redis.host=127.0.0.1","--spring.data.redis.port="+(port+5),"--lc.rate-limit=60000");
  else {
    const dsn="jdbc:postgresql://"+target(4)+"/postgres?currentSchema="+role;
    args.push("--lc.listen="+topics,"--spring.datasource.url="+dsn,"--spring.datasource.username=ledgercore",
      "--spring.flyway.default-schema="+role);
    if (role==="ledger") args.push("--spring.datasource.hikari.connection-init-sql=SET ROLE ledger_runtime; SET lock_timeout='5s'",
      "--spring.flyway.url="+dsn,"--spring.flyway.user=ledgercore","--spring.flyway.password=");
  }
  const child=processFor(role,java,args);
  workers.set(role,child);
  await until(async()=>child.exitCode===null&&(await fetch(url(offset)+"/actuator/health/readiness",
    {signal:AbortSignal.timeout(1800)})).ok,role+" readiness",90000);
}
const cohort=name=>"request_key LIKE '"+name+"-%'";
async function summary(name) {
  return JSON.parse(await query("SELECT row_to_json(s) FROM (SELECT count(*)::int admitted,"
    +"count(*) FILTER(WHERE state='COMPLETED')::int completed,"
    +"count(*) FILTER(WHERE state IN ('FAILED','REJECTED'))::int failed,"
    +"count(*) FILTER(WHERE state NOT IN ('COMPLETED','FAILED','REJECTED'))::int pending "
    +"FROM transaction.transfers WHERE "+cohort(name)+") s"));
}
async function replay(name) {
  const original=JSON.parse(await query("SELECT row_to_json(e) FROM (SELECT topic,transaction_id,body FROM transaction.outbox "
    +"WHERE topic='lc.approved.v1' AND transaction_id IN (SELECT id FROM transaction.transfers WHERE "+cohort(name)
    +") ORDER BY sequence LIMIT 1) e"));
  const {topic,transaction_id:key,body}=original;
  const sig=createHmac("sha256",eventSecret).update(topic+"\n"+key+"\n"+body).digest("base64url");
  const sender=spawn(java,["-cp",kafka,"kafka.tools.ConsoleProducer","--bootstrap-server",target(3),
    "--topic",topic,"--producer-property","acks=all","--property","parse.headers=true","--property","parse.key=true",
    "--property","key.separator=|"],{stdio:["pipe","ignore","pipe"],windowsHide:true});
  let error="";
  sender.stderr.setEncoding("utf8").on("data",part=>{error+=part;});
  sender.stdin.on("error",()=>{});
  const exited=once(sender,"exit");
  sender.stdin.end(("lc-signature:"+sig+"\t"+key+"|"+body+"\n").repeat(30));
  const [code]=await exited;
  if(code!==0||error.includes("ERROR")) throw new Error("Duplicate publisher failed: "+error);
  return {copies:30,eventId:JSON.parse(body).eventId};
}
async function verify(name,planned,accounts,opening,before) {
  const end=await summary(name);
  const census=JSON.parse(await query("SELECT row_to_json(v) FROM (SELECT count(j.id)::int journals,"
    +"count(*) FILTER(WHERE r.outcome='POSTED')::int receipts,"
    +"count(*) FILTER(WHERE j.id IS NULL OR r.outcome IS DISTINCT FROM 'POSTED')::int missing,"
    +"count(*) FILTER(WHERE e.lines<>2 OR e.net<>0 OR e.matches<>2)::int malformed "
    +"FROM transaction.transfers t LEFT JOIN ledger.journals j ON j.id=t.id "
    +"LEFT JOIN ledger.posting_receipts r ON r.posting_id=t.id CROSS JOIN LATERAL ("
    +"SELECT count(*) lines,sum(CASE WHEN a.side='DEBIT' THEN a.amount ELSE -a.amount END) net,"
    +"count(*) FILTER(WHERE a.amount=(t.request_body::jsonb->>'amountMinor')::bigint AND "
    +"a.account_id::text=t.request_body::jsonb->>(CASE WHEN a.side='DEBIT' THEN 'from' ELSE 'to' END)) matches "
    +"FROM ledger.entries a WHERE a.journal_id=t.id) e WHERE "+cohort(name)+") v"));
  const totalJournals=Number(await query("SELECT count(*) FROM ledger.journals"));
  const reconciliation=(await api("/ledger/reconcile",ops)).data;
  const expected=new Map(accounts.map(id=>[id,opening]));
  for(const t of planned){expected.set(t.from,expected.get(t.from)-t.amountMinor);expected.set(t.to,expected.get(t.to)+t.amountMinor);}
  const balances=JSON.parse(await query("SELECT json_object_agg(id,balance) FROM ledger.accounts WHERE id::text IN ("
    +accounts.map(id=>"'"+id+"'").join(",")+")"));
  const badBalances=Object.entries(balances).filter(([id,value])=>value!==expected.get(id)).length;
  const extraJournals=totalJournals-before.journals-census.journals;
  const ok=end.admitted===planned.length&&end.completed===planned.length&&census.journals===planned.length
    &&census.receipts===planned.length&&!census.missing&&!census.malformed&&!badBalances&&!extraJournals
    &&reconciliation?.discrepancies===0&&reconciliation.customer_minor===before.customer
    &&reconciliation.customer_minor===reconciliation.cash_minor&&Object.keys(balances).length===accounts.length;
  return {ok,...end,...census,extraJournals,badBalances,reconciliation};
}

async function checkpoint() {
  return JSON.parse(await query("SELECT row_to_json(c) FROM (SELECT "
    +"count(*) FILTER(WHERE balance<>reconstructed)::int mismatches,"
    +"count(*) FILTER(WHERE balance<0)::int negative_balance_count,"
    +"sum(balance) FILTER(WHERE id<>'00000000-0000-0000-0000-000000000001')::text customer,"
    +"sum(balance) FILTER(WHERE id='00000000-0000-0000-0000-000000000001')::text cash "
    +"FROM ledger.balance_reconciliation) c"));
}

async function counter(offset,name) {
  const response=await fetch(url(offset)+"/actuator/prometheus",{headers:{Authorization:"Bearer "+ops},
    signal:AbortSignal.timeout(4000)});
  if (!response.ok) throw new Error("Metric scrape failed: "+response.status);
  const lines=(await response.text()).split("\n").filter(line=>line.startsWith(name+" ")||line.startsWith(name+"{"));
  return lines.reduce((sum,line)=>sum+Number(line.trim().split(/\s+/).at(-1)),0);
}

function startRedis() {
  if(redisFixture) return processFor("redis-fixture",process.execPath,
    [fileURLToPath(new URL("./redis-fixture.mjs",import.meta.url)),String(port+5)]);
  return processFor("redis",env.LC_LAB_REDIS_BIN,["--port",String(port+5),"--bind","127.0.0.1",
    "--save","","--appendonly","no","--dir",folder]);
}
async function redisPing() {
  return await new Promise(done=>{
    const socket=net.connect(port+5,"127.0.0.1");
    socket.setTimeout(750);
    socket.once("connect",()=>socket.write("*1\r\n$4\r\nPING\r\n"));
    socket.once("data",chunk=>{socket.destroy();done(chunk.toString()==="+PONG\r\n");});
    socket.once("error",()=>done(false));
    socket.once("timeout",()=>{socket.destroy();done(false);});
  });
}
function report(error) {
  writeFileSync(join(folder,"chaos-results.json"),JSON.stringify({host:{platform:platform(),
    cpu:cpus()[0].model,cores:availableParallelism(),memoryBytes:totalmem()},config:{partitions:6,consumers:2,
    pool:6,outboxMs:10,redis:redisFixture?"loopback RESP rate-limit fixture":redis?"native Redis-compatible server":
      "unavailable throughout"},trials:results,error},null,2)+"\n");
}

async function runTrial(name,links) {
  const owner="chaos-"+name,jwt=mint(owner,"CUSTOMER"),opening=1000000,accounts=[];
  for(let n=0;n<8;n++){
    const opened=await api("/accounts",ops,{owner,currency:"USD",openingMinor:opening},name+"-seed-"+n);
    if(opened.status!==201) throw new Error("Fixture account admission failed "+JSON.stringify(opened));
    accounts.push(opened.data.accountId);
  }
  const before={journals:Number(await query("SELECT count(*) FROM ledger.journals")),
    customer:(await api("/ledger/reconcile",ops)).data.customer_minor};
  const planned=Array.from({length:count},(_,n)=>({from:accounts[0],to:accounts[1+n%7],amountMinor:1+n%97,
    currency:"USD",location:"US",kind:"TRANSFER"}));
  const statuses={},timeline=[],faults=[];
  const started=performance.now(), seconds=()=>Math.round((performance.now()-started))/1000;
  let cursor=0,failedRequests=0,active=true,restored=0;
  let duplicateBaseline=null;
  const sample=async()=>{
    const point={seconds:seconds(),...await summary(name)};
    timeline.push(point);
    return point;
  };
  const sampling=(async()=>{while(active){await sample();await pause(900);}})();
  const submit=async()=>{
    while(cursor<planned.length) {
      const n=cursor++;
      for(let attempt=0;attempt<50;attempt++){
        const reply=await api("/transactions",jwt,planned[n],name+"-"+n);
        statuses[reply.status]=(statuses[reply.status]||0)+1;
        if(reply.status===202&&reply.data?.transactionId) break;
        if(![0,429,500,502,503,504].includes(reply.status)||attempt===49){failedRequests++;break;}
        await pause(250+(n%12)*30);
      }
    }
  };
  const submissions=Promise.all(Array.from({length:36},submit));
  const fault=async(faultName,action)=>{
    const point=await sample();
    if(!point.pending) throw new Error("No durable work in flight at "+faultName);
    const from=seconds(),detail=await action(),restoredSeconds=seconds();
    const accounting=await checkpoint();
    faults.push({name:faultName,atSeconds:from,restoredSeconds,pendingAtStart:point.pending,detail,accounting});
    if(accounting.mismatches||accounting.negative_balance_count||accounting.customer!==accounting.cash
        ||accounting.customer!==before.customer) throw new Error("Fault checkpoint failed for "+faultName);
  };
  try {
    await until(async()=>(await summary(name)).pending>=20,"twenty durable pending transfers",60000);
    if(name==="process") {
      await fault("ledger consumer kill and restart",async()=>{await stop(workers.get("ledger"));await pause(2500);await start("ledger");});
      duplicateBaseline=await counter(7,"ledgercore_event_duplicate_total");
      await fault("thirty signed event duplicates",()=>replay(name));
      await fault("transaction service kill and restart",async()=>{await stop(workers.get("transaction"));await pause(2500);await start("transaction");});
    } else if(name==="network") {
      await fault("PostgreSQL disconnect",async()=>{links.pg.cut();try{await pause(6500);}finally{links.pg.enabled=true;}
        return {refusedConnections:links.pg.dropped};});
      await fault("Kafka transport delay",async()=>{links.kafka.delay=180;try{await pause(4500);}finally{links.kafka.delay=0;}
        return {oneWayMs:180,delayedChunks:links.kafka.delayedChunks};});
      await fault("Kafka disconnect",async()=>{links.kafka.cut();try{await pause(7000);}finally{links.kafka.enabled=true;}
        return {refusedConnections:links.kafka.dropped};});
    } else {
      if(!redis) throw new Error("The redis trial requires LC_LAB_REDIS_BIN or LC_LAB_REDIS_FIXTURE=1");
      await fault("Redis stop and restart",async()=>{
        const before=await counter(10,"ledgercore_rate_limit_degraded_total");
        if(before!==0) throw new Error("The gateway had already bypassed a supposedly healthy rate limiter");
        await stop(redis);await pause(9000);redis=startRedis();await until(redisPing,"restored Redis",10000);
        const skipped=await counter(10,"ledgercore_rate_limit_degraded_total")-before;
        if(skipped<=0) throw new Error("No gateway requests exercised the Redis outage");
        return {rateLimitDegradedRequests:skipped};
      });
    }
    restored=seconds();
    await submissions;
    await until(async()=>(await summary(name)).pending===0,"drain of "+name);
  } finally {active=false;await sampling;}
  const invariant=await verify(name,planned,accounts,opening,before);
  const duplicateDeliveries=duplicateBaseline===null?undefined:
    await until(async()=>{
      const duplicates=await counter(7,"ledgercore_event_duplicate_total")-duplicateBaseline;
      return duplicates>=30?duplicates:false;
    },"all intentionally duplicated deliveries",30000);
  const result={name,planned:count,contention:"one debit account",statuses,failedRequests,
    totalSeconds:seconds(),recoveryAndDrainSeconds:Number((seconds()-restored).toFixed(3)),
    peakPending:Math.max(...timeline.map(row=>row.pending)),duplicateDeliveries,faults,timeline,invariant};
  results.push(result);report();
  console.log(JSON.stringify({...result,timeline:undefined}));
  if(!invariant.ok||failedRequests) throw new Error("Trial failed "+name);
}

try {
  const data=join(folder,"pg");
  await exec(pg("initdb"),["-D",data,"-U","ledgercore","-A","trust","-E","UTF8"]);
  processFor("postgres",pg("postgres"),["-D",data,"-p",String(port),"-h","127.0.0.1","-c","max_connections=80"]);
  await until(()=>query("SELECT 1"),"PostgreSQL");
  await query("CREATE ROLE ledger_runtime NOLOGIN; CREATE SCHEMA ledger; CREATE SCHEMA transaction; CREATE SCHEMA fraud; CREATE SCHEMA audit");
  const links={pg:await proxy(port+4,port),kafka:await proxy(port+3,port+1)};
  const config=join(folder,"kafka.properties");
  writeFileSync(config,["process.roles=broker,controller","node.id=1","controller.quorum.voters=1@"+target(2),
    "listeners=PLAINTEXT://"+target(1)+",CONTROLLER://"+target(2),"advertised.listeners=PLAINTEXT://"+target(3),
    "controller.listener.names=CONTROLLER","listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
    "inter.broker.listener.name=PLAINTEXT","offsets.topic.replication.factor=1",
    "group.initial.rebalance.delay.ms=0","auto.create.topics.enable=false",
    "log.dirs="+join(folder,"kafka").replaceAll("\\","/")].join("\n")+"\n");
  const id=(await exec(java,["-cp",kafka,"kafka.tools.StorageTool","random-uuid"])).stdout.trim();
  await exec(java,["-cp",kafka,"kafka.tools.StorageTool","format","-t",id,"-c",config]);
  processFor("kafka",java,["-Xmx768m","-cp",kafka,"kafka.Kafka",config]);
  if(env.LC_LAB_REDIS_BIN||redisFixture){redis=startRedis();await until(redisPing,"Redis PING",10000);}
  await start("transaction");
  await Promise.all(["ledger","fraud","audit","gateway"].map(start));
  for(const trial of trials) await runTrial(trial,links);
  report();
} catch(error) {
  console.error(error);
  report(String(error.cause||error));
  process.exitCode=1;
} finally {
  cleanup.forEach(close=>close());
  await Promise.allSettled(Array.from(processes,stop));
}
