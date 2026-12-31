const http=require('http'),fs=require('fs'),path=require('path');
const PORT=process.env.PORT||3000, FILE=process.env.DATA_FILE||path.join(__dirname,'data.json');
const ROOMS=['عام','دراسة','تقنية','رياضة'];
let msgs={}; try{msgs=JSON.parse(fs.readFileSync(FILE,'utf8'))}catch{}
ROOMS.forEach(r=>msgs[r]=msgs[r]||[]);
const clients=new Set(), last=new Map(); let timer;
const save=()=>{clearTimeout(timer);timer=setTimeout(()=>fs.writeFile(FILE,JSON.stringify(msgs),e=>e&&console.error(e)),1000)};
const emit=(res,type,data)=>res.write(`event: ${type}\ndata: ${JSON.stringify(data)}\n\n`);
const cast=(room,type,data)=>clients.forEach(c=>c.room===room&&emit(c.res,type,data));
const count=room=>cast(room,'online',[...clients].filter(c=>c.room===room).length);
const ip=req=>(req.headers['x-forwarded-for']||'').split(',').pop().trim()||req.socket.remoteAddress;
const reply=(res,code,text)=>{res.writeHead(code,{'Content-Type':'text/plain; charset=utf-8'});res.end(text)};

http.createServer((req,res)=>{
  const url=new URL(req.url,'http://x');
  if(req.method==='GET'&&url.pathname==='/'){
    res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
    return fs.createReadStream(path.join(__dirname,'index.html')).pipe(res);
  }
  if(req.method==='GET'&&url.pathname==='/events'){
    const room=url.searchParams.get('room'), who=ip(req);
    if(!ROOMS.includes(room))return reply(res,400,'غرفة غير معروفة');
    if([...clients].filter(c=>c.ip===who).length>=20)return reply(res,429,'اتصالات كثيرة');
    res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache','X-Accel-Buffering':'no'});
    const c={res,room,ip:who}; clients.add(c);
    emit(res,'history',msgs[room]); count(room);
    req.on('close',()=>{clients.delete(c);count(room)});
    return;
  }
  if(req.method==='POST'&&url.pathname==='/send'){
    let body='';
    req.on('data',d=>{body+=d;if(body.length>8000)req.destroy()});
    req.on('end',()=>{
      try{
        const j=JSON.parse(body), name=String(j.name||'').trim().slice(0,30), text=String(j.text||'').trim().slice(0,1000);
        if(!ROOMS.includes(j.room)||!name||!text)return reply(res,400,'اكتب اسمك ورسالتك');
        const who=ip(req), now=Date.now();
        if(now-(last.get(who)||0)<1000)return reply(res,429,'تمهّل قليلاً ثم أعد الإرسال');
        last.set(who,now);
        const m={name,text,t:now};
        msgs[j.room].push(m); msgs[j.room]=msgs[j.room].slice(-200);
        cast(j.room,'message',m); save(); reply(res,200,'ok');
      }catch{reply(res,400,'طلب غير صالح')}
    });
    return;
  }
  reply(res,404,'غير موجود');
}).listen(PORT,()=>console.log('http://localhost:'+PORT));
setInterval(()=>clients.forEach(c=>c.res.write(':\n\n')),25000);
setInterval(()=>last.clear(),3600000);
