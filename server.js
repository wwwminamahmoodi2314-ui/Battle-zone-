// Battle Zone online server: no dependencies. Serves index.html and runs rooms over WebSocket.
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const page=fs.readFileSync(path.join(__dirname,'index.html'));
const rooms=new Map();let nextId=1;
const server=http.createServer((q,r)=>{r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});r.end(page)});
function frame(op,d){const n=d.length;let h;if(n<126)h=Buffer.from([128|op,n]);else{h=Buffer.alloc(4);h[0]=128|op;h[1]=126;h.writeUInt16BE(n,2)}return Buffer.concat([h,d])}
const all=(room,o,skip)=>{for(const p of (rooms.get(room)||new Map()).values())if(p.id!==skip)p.send(o)};
const num=v=>Number.isFinite(+v)?+v:0;
server.on('upgrade',(req,sock)=>{
  const key=req.headers['sec-websocket-key'];if(req.url!=='/ws'||!key)return sock.destroy();
  const acc=crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+acc+'\r\n\r\n');
  let buf=Buffer.alloc(0),me=null;
  const send=o=>{if(sock.writable)sock.write(frame(1,Buffer.from(JSON.stringify(o))))};
  const leave=()=>{if(!me)return;const r=rooms.get(me.room);r.delete(me.id);all(me.room,{t:'leave',id:me.id,name:me.name});if(!r.size)rooms.delete(me.room);me=null};
  function handle(m){
    if(m.t==='join'&&!me){
      const room=String(m.room||'PUBLIC').toUpperCase().slice(0,8),r=rooms.get(room)||new Map();
      if(r.size>=8)return send({t:'full'});
      me={id:nextId++,name:String(m.name||'Player').slice(0,14),room,hp:100,kills:0,send};
      send({t:'welcome',id:me.id,room,players:[...r.values()].map(p=>({id:p.id,name:p.name}))});
      r.set(me.id,me);rooms.set(room,r);all(room,{t:'join',id:me.id,name:me.name},me.id);
    }else if(!me)return;
    else if(m.t==='s')all(me.room,{t:'s',id:me.id,x:num(m.x),y:num(m.y),z:num(m.z),hd:num(m.hd),mv:m.mv?1:0,shot:m.shot?1:0},me.id);
    else if(m.t==='hit'){
      const t=rooms.get(me.room).get(m.to);if(!t||t===me||t.hp<=0||me.hp<=0)return;
      t.hp-=Math.min(Math.max(num(m.dmg),0),220);all(me.room,{t:'hp',id:t.id,hp:Math.max(t.hp,0),by:me.id});
      if(t.hp<=0){me.kills++;all(me.room,{t:'kill',id:t.id,by:me.id,kn:me.name,vn:t.name,kills:me.kills});
        setTimeout(()=>{t.hp=100;all(t.room,{t:'spawn',id:t.id})},3000)}
    }
  }
  sock.on('data',d=>{
    buf=Buffer.concat([buf,d]);if(buf.length>65536)return sock.destroy();
    while(buf.length>=6){
      let len=buf[1]&127,off=2;
      if(len===126){if(buf.length<8)return;len=buf.readUInt16BE(2);off=4}else if(len===127)return sock.destroy();
      if(!(buf[1]&128))return sock.destroy();if(buf.length<off+4+len)return;
      const op=buf[0]&15,mask=buf.subarray(off,off+4),data=Buffer.from(buf.subarray(off+4,off+4+len));
      for(let i=0;i<data.length;i++)data[i]^=mask[i&3];buf=buf.subarray(off+4+len);
      if(op===8){leave();return sock.end()}
      if(op===9){sock.write(frame(10,data));continue}
      if(op===1){try{handle(JSON.parse(data))}catch(e){}}
    }
  });
  sock.on('close',leave);sock.on('end',leave);sock.on('error',leave);
});
server.listen(process.env.PORT||3000,()=>console.log('Battle Zone server running'));
