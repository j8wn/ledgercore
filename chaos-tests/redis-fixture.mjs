// Loopback RESP fixture for the gateway's one rate-limit script. It exercises the client
// and outage path without standing in for testing an actual Redis deployment.
import net from "node:net";
import {createHash} from "node:crypto";

const port=Number(process.argv[2]);
if(!Number.isInteger(port)||port<1024||port>65535) throw new Error("Invalid fixture port");
const scripts=new Map(), counters=new Map();
const bulk=value=>"$"+Buffer.byteLength(value)+"\r\n"+value+"\r\n";
const hello="%7\r\n"+bulk("server")+bulk("redis")+bulk("version")+bulk("7.4.0")+bulk("proto")+":3\r\n"
  +bulk("id")+":1\r\n"+bulk("mode")+bulk("standalone")+bulk("role")+bulk("master")+bulk("modules")+"*0\r\n";

function next(buffer) {
  const end=buffer.indexOf("\r\n");
  if(end<0) return;
  if(buffer[0]!==42) throw new Error("Expected a RESP array of request arguments");
  const count=Number(buffer.subarray(1,end));
  if(!Number.isInteger(count)||count<1||count>20) throw new Error("Invalid request size");
  const parts=[];
  let offset=end+2;
  for(let i=0;i<count;i++) {
    const line=buffer.indexOf("\r\n",offset);
    if(line<0) return;
    if(buffer[offset]!==36) throw new Error("Expected a bulk string");
    const bytes=Number(buffer.subarray(offset+1,line));
    if(!Number.isInteger(bytes)||bytes<0||bytes>8192) throw new Error("Invalid request argument size");
    if(buffer.length<line+2+bytes+2) return;
    parts.push(buffer.toString("utf8",line+2,line+2+bytes));
    offset=line+2+bytes+2;
  }
  return {parts,rest:buffer.subarray(offset)};
}
function reply([operation,...args]) {
  const command=operation.toUpperCase();
  if(command==="PING") return "+PONG\r\n";
  if(command==="HELLO") return hello;
  if(command==="CLIENT"||command==="SELECT") return "+OK\r\n";
  if(command==="SCRIPT"&&args[0]?.toUpperCase()==="LOAD") {
    const digest=createHash("sha1").update(args[1]).digest("hex");
    scripts.set(digest,args[1]);
    return bulk(digest);
  }
  if(command==="EVAL"||command==="EVALSHA") {
    const script=command==="EVAL"?args[0]:scripts.get(args[0]);
    if(!script) return "-NOSCRIPT No matching script. Please use EVAL.\r\n";
    if(args[1]!=="1"||!args[2]?.startsWith("lc:rate:")||!script.includes("redis.call('INCR', KEYS[1])")
        ||!script.includes("redis.call('EXPIRE', KEYS[1], 60)")) return "-ERR unsupported fixture script\r\n";
    scripts.set(createHash("sha1").update(script).digest("hex"),script);
    const previous=counters.get(args[2]), now=Date.now();
    const entry=previous?.expire>now?previous:{count:0,expire:now+60000};
    entry.count++;
    counters.set(args[2],entry);
    return ":"+entry.count+"\r\n";
  }
  return "-ERR unsupported fixture command\r\n";
}
net.createServer(socket=>{
  let buffer=Buffer.alloc(0);
  socket.on("error",()=>socket.destroy());
  socket.on("data",chunk=>{
    buffer=Buffer.concat([buffer,chunk]);
    try {
      for(let command; (command=next(buffer));) {
        socket.write(reply(command.parts));
        buffer=command.rest;
      }
    } catch {socket.destroy();}
  });
}).listen(port,"127.0.0.1");
