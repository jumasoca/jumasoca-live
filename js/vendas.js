// Barramento de vendas do jumasoca: painel -> overlay/caixinha
// Usa MQTT público em 2 brokers ao mesmo tempo (se um cair, o outro segura)
// + ntfy.sh como reserva. Mensagem: {t:'set', v:total, d:delta, ts:epoch_ms}
(function(){
  var TOPICO='jumasoca/vendas/8q3kz7wd2m';
  var NTFY='https://ntfy.sh/jumasoca-vendas-8q3kz7wd2m';
  var BROKERS=window.JMS_BROKERS||['wss://broker.hivemq.com:8884/mqtt','wss://broker.emqx.io:8084/mqtt'];
  var clientes=[], ouvintes=[], estado=[], ultimoTs=0, avisoEstado=null;

  function entrega(m,retida){
    if(!m||m.t!=='set'||!m.ts||m.ts<=ultimoTs)return;
    ultimoTs=m.ts;
    ouvintes.forEach(function(f){try{f(m,retida);}catch(e){}});
  }
  function atualizaEstado(){
    var on=estado.some(Boolean);
    if(avisoEstado)avisoEstado(on);
  }
  function conectar(){
    if(typeof mqtt==='undefined')return;
    BROKERS.forEach(function(url,i){
      var c;
      try{
        c=mqtt.connect(url,{clientId:'jms_'+Math.random().toString(16).slice(2,10),
          reconnectPeriod:3000,connectTimeout:8000,clean:true,keepalive:30});
      }catch(e){return;}
      clientes[i]=c;estado[i]=false;
      c.on('connect',function(){estado[i]=true;atualizaEstado();c.subscribe(TOPICO,{qos:1});});
      c.on('close',function(){estado[i]=false;atualizaEstado();});
      c.on('offline',function(){estado[i]=false;atualizaEstado();});
      c.on('error',function(){});
      c.on('message',function(t,payload,packet){
        try{entrega(JSON.parse(payload.toString()),!!(packet&&packet.retain));}catch(e){}
      });
    });
  }
  window.VendasBus={
    // f(msg, retida): retida=true quando é o último total guardado (ao abrir a página)
    ouvir:function(f){ouvintes.push(f);},
    estado:function(f){avisoEstado=f;},
    publicar:function(m){
      var txt=JSON.stringify(m),ok=0;ultimoTs=Math.max(ultimoTs,m.ts||0);
      clientes.forEach(function(c,i){
        if(c&&estado[i]){ok++;c.publish(TOPICO,txt,{qos:1,retain:true});}
      });
      // reserva: ntfy (pode falhar no 4G por limite de IP compartilhado; sem problema)
      try{fetch(NTFY,{method:'POST',body:txt}).catch(function(){});}catch(e){}
      return ok>0;
    },
    conectado:function(){return estado.some(Boolean);}
  };
  conectar();
})();
