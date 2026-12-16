(() => {
  'use strict';
  const base = location.pathname.startsWith('/qse-panel/') ? '/qse-panel' : '';
  const route = path => base && path.startsWith('/audit/') ? base+'/internal-audit/'+path.slice('/audit/'.length) : base + path;
  const $ = (s, root=document) => root.querySelector(s);
  const $$ = (s, root=document) => [...root.querySelectorAll(s)];
  const nf = new Intl.NumberFormat('pt-BR', {maximumFractionDigits: 2});
  const short = new Intl.NumberFormat('pt-BR', {notation:'compact', maximumFractionDigits:1});
  const state = {status:null, audit:null, selectedSymbol:'WINZ26', marketRows:[], marketOffset:0, marketCurrentOffset:0, marketHasMore:false, marketQuery:null, sequence:[], reports:[]};
  const nowDate = () => new Date().toISOString().slice(0,10);
  const num = v => v === null || v === undefined || v === '' || Number.isNaN(Number(v)) ? '—' : nf.format(Number(v));
  const ms = v => {
    if (v === null || v === undefined || v === '') return '—';
    const n=Number(v); if (!Number.isFinite(n)) return '—';
    const d=new Date(n); return Number.isNaN(d.valueOf())?'—':d.toLocaleString('pt-BR',{hour12:false});
  };
  const escText = v => String(v ?? '—');
  const setText = (sel, value) => {const e=$(sel);if(e)e.textContent=escText(value);};
  const api = async (path, opts={}) => {
    const r=await fetch(route(path),{cache:'no-store',...opts});
    const type=r.headers.get('content-type')||'';
    const data=type.includes('json')?await r.json():await r.text();
    if(!r.ok) throw new Error(data?.error||`HTTP ${r.status}`);
    return data;
  };

  function switchView(name) {
    $$('.view').forEach(x=>x.classList.toggle('active',x.id===`view-${name}`));
    $$('.nav-item').forEach(x=>x.classList.toggle('active',x.dataset.view===name));
    history.replaceState(null,'',`#${name}`);
    if(name==='market') {loadEvents(true);loadPreparedReplay($('#book-symbol')?.value||'WINZ26');}
    if(name==='quality') refreshQuality();
    if(name==='b3') {loadAudit();loadHistory();}
    if(name==='heatmap') loadBook();
    if(name==='microstructure') loadMicrostructure();
    if(name==='intelligence') loadIntelligence();
    if(name==='strategy') {loadStrategyCatalog();loadStrategyProfile().then(loadStrategy);}
    if(name==='backtest') {loadBacktestCatalog();syncBacktestReplay();}
    if(name==='paper') loadPaperStatus();
    if(name==='reports') loadReports();
    if(name==='ai') loadAI();
  }
  $$('.nav-item').forEach(b=>b.addEventListener('click',()=>switchView(b.dataset.view)));
  $$('[data-go]').forEach(b=>b.addEventListener('click',()=>switchView(b.dataset.go)));

  function appendCell(row, value, className='') {
    const td=document.createElement('td'); td.textContent=escText(value); if(className)td.className=className; row.append(td); return td;
  }
  function drawMini(target, vals) {
    const el=$(target); if(!el)return; el.replaceChildren();
    const canvas=document.createElement('canvas'); canvas.width=150;canvas.height=34;canvas.style.width='100%';canvas.style.height='34px';
    el.append(canvas); const ctx=canvas.getContext('2d'); if(!ctx||vals.length<2)return;
    const max=Math.max(...vals),min=Math.min(...vals),range=max-min||1;
    ctx.strokeStyle='#56b5f7';ctx.lineWidth=1.5;ctx.beginPath();
    vals.forEach((v,i)=>{const x=i/(vals.length-1)*canvas.width,y=canvas.height-3-(v-min)/range*(canvas.height-8);i?ctx.lineTo(x,y):ctx.moveTo(x,y);});ctx.stroke();
  }

  function renderStatus(s) {
    state.status=s;
    const online=s.status==='receiving';
    setText('#connection-label',online?'Ponte conectada · dados recebidos':s.status==='waiting'?'Ponte aguardando dados':'Ponte indisponível');
    $('#connection-label').previousElementSibling.style.background=online?'#54d99d':'#e7b75b';
    setText('#updated-at',new Date().toLocaleTimeString('pt-BR',{hour12:false}));
    setText('#footer-time',`Atualização ${s.observed_at_utc?ms(Date.parse(s.observed_at_utc)):'—'}`);
    setText('#ticks-rate',s.ticks_per_second??'—');
    setText('#book-rate',s.book_updates_per_second??'—');
    setText('#queue-depth',s.queue_depth??'—');setText('#queue-capacity',s.queue_capacity??'—');
    const q=Number(s.queue_depth||0),cap=Number(s.queue_capacity||0);$('#queue-fill').style.width=`${cap?Math.min(100,q/cap*100):0}%`;
    const statusEl=$('#bridge-status');statusEl.textContent=online?'RECEIVING':String(s.status||'UNKNOWN').toUpperCase();statusEl.classList.toggle('down',!online);
    setText('#infra-bridge',online?'Recebendo':'Indisponível');
    setText('#infra-connections',s.metrics?.connections==null?'—':`${num(s.metrics.connections)} acumuladas`);
    setText('#infra-events',`${num(s.metrics?.events_received)} / ${num(s.metrics?.events_persisted)}`);
    setText('#infra-cpu',s.host_cpu_ram?.cpu_percent_since_last_poll==null?'n/d':`${num(s.host_cpu_ram.cpu_percent_since_last_poll)}%`);
    setText('#infra-ram',s.host_cpu_ram?.ram_available_mb==null?'n/d':`${num(s.host_cpu_ram.ram_available_mb)} MB`);
    setText('#infra-disk',s.host_cpu_ram?.root_disk_free_gb==null?'n/d':`${num(s.host_cpu_ram.root_disk_free_gb)} GB livres`);
    setText('#infra-data',bytes(s.data_bytes));
    const symbols=Object.entries(s.assets||{}).sort(([a],[b])=>{
      const order=['WINZ26','INDZ26','WDOF27','DOLF27'];return (order.indexOf(a)<0?999:order.indexOf(a))-(order.indexOf(b)<0?999:order.indexOf(b))||a.localeCompare(b);
    });
    setText('#active-count',`${symbols.length} ativos ativos`);
    const body=$('#assets-body');body.replaceChildren();
    if(!symbols.length){const tr=document.createElement('tr');appendCell(tr,'Sem evento recente', 'empty-cell');body.append(tr);}
    for(const [symbol,a] of symbols){
      const t=a.last_tick||{}, b=a.last_book||{}, tr=document.createElement('tr');
      const td=appendCell(tr,symbol,'asset-cell');const sub=document.createElement('small');sub.textContent=a.last_event?.source||'—';td.append(sub);
      const marketValue = value => s.public_projection ? 'restrito' : num(value);
      appendCell(tr,marketValue(t.last),'price-cell');appendCell(tr,marketValue(t.bid));appendCell(tr,marketValue(t.ask));appendCell(tr,marketValue(a.spread));appendCell(tr,b.captured_levels??'—');appendCell(tr,a.last_event?.source||'—');body.append(tr);
    }
    const depths=symbols.map(([s,a])=>`${s}: ${(a.last_book||{}).captured_levels??'—'}`).join(' · ');
    setText('#book-depth',`Níveis capturados · ${depths||'n/d'}`);
    if(s.public_projection) $('#market-time-note').lastElementChild.textContent='Métricas técnicas do coletor em tempo real. Preços, book bruto e posições exigem autorização de redistribuição.';
    if(s.metrics?.events_received!==undefined){state.sequence.push(Number(s.ticks_per_second||0));if(state.sequence.length>24)state.sequence.shift();drawMini('#spark-ticks',state.sequence);}
    if(location.hash==='#market'&&symbols.length) state.selectedSymbol=symbols[0][0];
  }
  function bytes(v){if(v==null)return'—';let n=Number(v),u=['B','KB','MB','GB','TB'],i=0;while(n>=1024&&i<u.length-1){n/=1024;i++;}return `${n.toFixed(i?1:0)} ${u[i]}`;}
  function duration(seconds){if(!Number.isFinite(Number(seconds))||Number(seconds)<0)return'—';let n=Math.floor(Number(seconds));const h=Math.floor(n/3600);n%=3600;const m=Math.floor(n/60),s=n%60;return h?`${h}h ${m}m ${s}s`:m?`${m}m ${s}s`:`${s}s`;}
  function renderReplayJobProgress(job, prefix='#market-replay'){
    const wrap=$(`${prefix}-replay-progress-wrap`),bar=$(`${prefix}-replay-progress`),text=$(`${prefix}-replay-progress-text`);
    if(!wrap||!bar||!text)return;
    const active=['queued','in_progress'].includes(job.status),p=job.progress||{};wrap.hidden=!(active||job.status==='ready'||job.status==='failed');
    const phases={queued:'Na fila',starting:'Iniciando',snapshot:'Snapshot dos arquivos',indexing:'Leitura e indexação dos eventos',ordering:'Ordenação cronológica',creating_indexes:'Criação dos índices',rebuilding_state:'Reconstrução dos estados',integrity_check:'Verificação de integridade',complete:'Concluído',failed:'Falhou'};
    const pct=Number(p.phase_percent);if(Number.isFinite(pct)){bar.removeAttribute('value');bar.value=Math.max(0,Math.min(100,pct));bar.setAttribute('value',String(bar.value));}else{bar.removeAttribute('value');}
    const done=p.bytes_done,total=p.bytes_total,events=p.events_done,eventTotal=p.events_total;
    let counter='';
    if(total>0)counter=`${bytes(done)} / ${bytes(total)} lidos`;
    if(Number.isFinite(Number(events))&&Number.isFinite(Number(eventTotal)))counter+=`${counter?' · ':''}${Number(events).toLocaleString('pt-BR')} / ${Number(eventTotal).toLocaleString('pt-BR')} eventos`;
    if(p.files_total)counter+=`${counter?' · ':''}${Number(p.files_done||0)}/${Number(p.files_total)} arquivos`;
    if(p.rows_scanned!=null)counter+=`${counter?' · ':''}${Number(p.rows_scanned).toLocaleString('pt-BR')} linhas lidas`;
    if(p.current_file)counter+=` · ${String(p.current_file).split('/').pop()}`;
    const eta=Number.isFinite(Number(p.phase_eta_seconds))?` · etapa: ~${duration(p.phase_eta_seconds)} restantes`:' · tempo restante ainda não estimável';
    text.textContent=`${phases[p.phase]||p.phase||'Preparando'}${pct>=0?` · ${pct.toFixed(1)}% da etapa`:''}${counter?` · ${counter}`:''} · decorrido ${duration(job.elapsed_seconds??p.elapsed_seconds)}${active?eta:''}`;
  }
  function renderLatency(l){setText('#latency-p95',l.p95_us==null?'n/d':num(l.p95_us));}
  async function refreshStatus(){
    try{renderStatus(await api('/api/status'));}
    catch(e){renderStatus({status:'unavailable',assets:{},metrics:{},host_cpu_ram:{}});}
  }
  let socket, socketRetry;
  function connectWs(){
    clearTimeout(socketRetry);
    try{
      socket=new WebSocket(base ? `${location.protocol==='https:'?'wss':'ws'}://${location.host}${base}/ws/live` : `${location.protocol==='https:'?'wss':'ws'}://${location.hostname}:18770/live`);
      socket.onmessage=e=>{try{renderStatus(JSON.parse(e.data));}catch{}};
      socket.onopen=()=>setText('#connection-label','WebSocket local conectado · atualização em tempo real');
      socket.onclose=()=>{socketRetry=setTimeout(connectWs,2500);};
      socket.onerror=()=>socket.close();
    }catch{socketRetry=setTimeout(connectWs,4000);}
  }
  connectWs();refreshStatus();
  setInterval(()=>{if(!socket||socket.readyState!==WebSocket.OPEN)refreshStatus();},5000);
  api('/api/latency').then(renderLatency).catch(()=>{});setInterval(()=>api('/api/latency').then(renderLatency).catch(()=>{}),60000);

  const qualityClock = new Intl.DateTimeFormat('pt-BR', {
    timeZone: 'America/Sao_Paulo', dateStyle: 'short', timeStyle: 'medium'
  });
  const qualityPreciseClock = new Intl.DateTimeFormat('pt-BR', {
    timeZone: 'America/Sao_Paulo', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3
  });
  const qualityStates = {
    collecting: 'Coletando', waiting_for_data: 'Aguardando dados',
    catching_up: 'Processando dados acumulados', unavailable: 'Indisponível',
    degraded: 'Coleta com sinal interrompido ou indisponível'
  };
  const sessionStates = {
    partial: 'Observação parcial', in_progress: 'Em observação',
    complete_observation: 'Observação concluída', scheduled: 'Programado',
    pending_reconciliation: 'Reconciliação pendente', outside_campaign: 'Fora da campanha'
  };

  function observationTime(value, precise = true) {
    if (value === undefined || value === null || value === '') return '—';
    const date = new Date(value);
    const formatter = precise ? qualityPreciseClock : qualityClock;
    return Number.isFinite(date.valueOf()) ? formatter.format(date) : '—';
  }

  function qualityTable(selector, rows, columns, emptyText) {
    const body = $(selector);
    const fragment = document.createDocumentFragment();
    if (!rows.length) {
      const row = document.createElement('tr');
      appendCell(row, emptyText, 'empty-cell').colSpan = columns;
      fragment.append(row);
    }
    for (const values of rows) {
      const row = document.createElement('tr');
      for (const [index, value] of values.entries()) {
        appendCell(row, value, index === 0 ? 'asset-cell' : '');
      }
      fragment.append(row);
    }
    body.replaceChildren(fragment);
  }

  function qualityDetails(selector, rows) {
    const target = $(selector);
    const fragment = document.createDocumentFragment();
    for (const [label, value] of rows) {
      const row = document.createElement('div');
      const key = document.createElement('span');
      const amount = document.createElement('b');
      key.textContent = label;
      amount.textContent = value;
      row.append(key, amount);
      fragment.append(row);
    }
    target.replaceChildren(fragment);
  }

  function renderQuality(snapshot) {
    const {status, generated_at_utc: generatedAt, window_seconds: windowSeconds,
      by_symbol: bySymbol = {}, bridge = {}, collector = {}, resources = {}, sessions = {}} = snapshot;
    const stale = Boolean(snapshot.snapshot_stale);
    const statusElement = $('#quality-status');
    statusElement.textContent = stale ? 'Amostra desatualizada' : qualityStates[status] ?? 'Estado indisponível';
    statusElement.classList.toggle('down', stale || status !== 'collecting');
    setText('#quality-observed', generatedAt
      ? `${stale ? 'Última amostra disponível' : 'Amostra gerada'} em ${observationTime(generatedAt, false)} (BRT).`
      : 'Aguardando publicação de uma amostra válida.');
    setText('#quality-window', windowSeconds == null ? 'Janela indisponível' : `Janela de ${num(windowSeconds)} s`);

    const symbols = Object.entries(bySymbol);
    const familyOrder = ['WIN', 'IND', 'WDO', 'DOL'];
    symbols.sort(([a], [b]) => familyOrder.indexOf(a.slice(0, 3)) - familyOrder.indexOf(b.slice(0, 3)) || a.localeCompare(b));
    qualityTable('#quality-flow', symbols.map(([symbol, data]) => [
      symbol, num(data.ticks_per_second), num(data.trade_flagged_ticks_per_second), num(data.book_snapshots_per_second),
      num(data.book_changes_per_second), num(data.book_callbacks_per_second), num(data.book_depth_levels),
      num(data.recovery_ticks_per_second)
    ]), 8, 'Sem observações por contrato nesta amostra.');

    const durationFields = [
      ['collector_processing_us', 'Processamento no EA'],
      ['market_book_get_us', 'Leitura MarketBookGet'],
      ['bridge_processing_us', 'Processamento na ponte'],
      ['bridge_queue_delay_us', 'Fila da ponte'],
      ['bridge_persist_duration_us', 'Gravação até flush'],
      ['bridge_receive_to_flush_us', 'Recepção até flush']
    ];
    const durations = symbols.flatMap(([symbol, data]) => durationFields.flatMap(([key, label]) => {
      const sample = data[key];
      if (!sample) return [];
      return [[symbol, label, num(sample.samples), num(sample.p50), num(sample.p95), num(sample.p99), num(sample.jitter_p95_p50)]];
    }));
    qualityTable('#quality-latency', durations, 7, 'Nenhuma duração interna disponível nesta amostra.');
    qualityTable('#quality-timing', symbols.map(([symbol, data]) => [
      symbol, data.source_time_msc == null ? '—' : String(data.source_time_msc), observationTime(data.last_ea_observed_utc_msc, false),
      observationTime(data.last_received_utc), observationTime(data.last_processing_mark_utc),
      observationTime(data.last_persisted_utc)
    ]), 6, 'Sem horários por contrato nesta amostra.');

    qualityDetails('#quality-connections', [
      ['Fila da ponte (atual / capacidade)', `${num(bridge.queue_depth)} / ${num(bridge.queue_capacity)}`],
      ['Pico da fila da ponte', num(bridge.peak_queue_depth)],
      ['Conexões aceitas / encerradas pela ponte', `${num(bridge.connections)} / ${num(bridge.connections_closed)}`],
      ['Erros de conexão na ponte', num(bridge.connection_errors)],
      ['Linhas inválidas / acima do limite', `${num(bridge.invalid_lines)} / ${num(bridge.oversize_lines)}`],
      ['Fila da ponte cheia', num(bridge.queue_full_events)],
      ['Falhas de registro do flush', num(bridge.flush_receipt_errors)],
      ['Fila do EA (atual / capacidade)', `${num(collector.queue_depth)} / ${num(collector.queue_capacity)}`],
      ['Eventos do EA aguardando envio', num(collector.pending_events)],
      ['Desconexões do terminal observadas pelo EA', num(collector.observed_disconnects)],
      ['Eventos descartados pelo EA', num(collector.discarded_events)],
      ['Descartes internos na fila do MQL5', num(collector.mql_event_queue_drops)]
    ]);
    qualityDetails('#quality-resources', [
      ['CPU do host', resources.cpu_percent == null ? '—' : `${num(resources.cpu_percent)}%`],
      ['RAM usada / total', `${bytes(resources.ram_used_bytes)} / ${bytes(resources.ram_total_bytes)}`],
      ['Disco usado / livre', `${bytes(resources.disk_used_bytes)} / ${bytes(resources.disk_free_bytes)}`],
      ['Volume dos registros de coleta', bytes(resources.data_bytes)]
    ]);

    const sessionLabel = sessions.target_full_sessions == null ? 'Campanha em preparação'
      : `${num(sessions.full_sessions)} de ${num(sessions.target_full_sessions)} pregões observados`;
    setText('#quality-progress', sessionLabel);
    qualityTable('#quality-sessions', (sessions.records || []).map(record => [
      record.date_brt, sessionStates[record.status] ?? 'Condição indisponível',
      num(record.observed_minutes), num(record.expected_minutes)
    ]), 4, 'Nenhum pregão registrado.');

    const limits = $('#quality-limitations');
    const baselineLimit = 'O traço indica valor indisponível. O zero indica um valor medido.';
    limits.replaceChildren();
    for (const text of new Set([baselineLimit, ...(snapshot.limitations || [])])) {
      const item = document.createElement('li');
      item.textContent = text;
      limits.append(item);
    }
  }

  let qualityInFlight = false;
  async function refreshQuality() {
    if (qualityInFlight) return;
    qualityInFlight = true;
    try {
      renderQuality(await api('/api/quality/live', {signal: AbortSignal.timeout(8000)}));
    } catch {
      renderQuality({status: 'unavailable'});
    } finally {
      qualityInFlight = false;
    }
  }
  setInterval(() => {
    if (!document.hidden && location.hash === '#quality') refreshQuality();
  }, 5000);

  function fillSelect(select, symbols) {
    const el=$(select);if(!el)return;const keep=el.value||state.selectedSymbol;el.replaceChildren();
    const targets=['WINZ26','INDZ26','WDOF27','DOLF27'];
    const all=[...new Set([...targets,...symbols])];
    for(const s of all){const o=document.createElement('option');o.value=s;o.textContent=s;el.append(o);}
    el.value=all.includes(keep)?keep:all[0];
  }
  function fillActiveLiquiditySelect(symbols){
    const el=$('#book-symbol');if(!el)return;const previous=el.value;el.replaceChildren();
    for(const symbol of symbols){const option=document.createElement('option');option.value=symbol;option.textContent=symbol;el.append(option);}
    if(symbols.includes(previous))el.value=previous;else if(symbols.length)el.value=symbols[0];
    if(!symbols.length){const option=document.createElement('option');option.value='';option.textContent='Aguardando seleção do coletor';el.append(option);}
  }
  api('/api/assets').then(x=>{$['symbols']=x.symbols;fillSelect('#market-symbol',x.symbols);}).catch(()=>{});
  api('/api/liquidity/assets').then(x=>{fillActiveLiquiditySelect(x.symbols||[]);if(x.symbols?.length&&location.hash==='#heatmap')loadBook();}).catch(()=>{});
  api('/api/liquidity/assets').then(x=>{const el=$('#micro-symbol');if(!el)return;el.replaceChildren();for(const s of (x.symbols||[])){const o=document.createElement('option');o.value=s;o.textContent=s;el.append(o);}if(el.options.length)el.value=el.options[0].value;}).catch(()=>{});
  api('/api/liquidity/assets').then(x=>{const el=$('#int-symbol');if(!el)return;const previous=el.value;el.replaceChildren();for(const s of (x.symbols||[])){const o=document.createElement('option');o.value=s;o.textContent=s;el.append(o);}if(el.options.length){const preferred=el.querySelector('option[value="WINZ26"]');el.value=previous&&[...el.options].some(o=>o.value===previous)?previous:(preferred?preferred.value:el.options[0].value);if(location.hash==='#intelligence')loadIntelligence();}}).catch(()=>{});
  api('/api/liquidity/assets').then(x=>{const el=$('#strategy-symbol');if(!el)return;const prev=el.value;el.replaceChildren();for(const s of (x.symbols||[])){const o=document.createElement('option');o.value=s;o.textContent=s;el.append(o);}if(el.options.length){const preferred=el.querySelector('option[value="WINZ26"]');el.value=prev&&[...el.options].some(o=>o.value===prev)?prev:(preferred?preferred.value:el.options[0].value);if(location.hash==='#strategy')loadStrategyProfile().then(loadStrategy);}}).catch(()=>{});
  $('#market-date').value=nowDate();$('#book-date').value=nowDate();
  $('#market-symbol').addEventListener('change',()=>{state.selectedSymbol=$('#market-symbol').value;loadEvents(true);});
  $('#market-kind').addEventListener('change',()=>loadEvents(true));$('#market-date').addEventListener('change',()=>loadEvents(true));$('#market-limit').addEventListener('change',()=>loadEvents(true));
  $('#market-from').addEventListener('change',()=>loadEvents(true));$('#market-to').addEventListener('change',()=>loadEvents(true));
  $('#market-from').addEventListener('change',()=>loadEvents(true));$('#market-to').addEventListener('change',()=>loadEvents(true));
  $('#load-events').addEventListener('click',()=>loadEvents(true));$('#next-page').addEventListener('click',()=>loadEvents(false));

  async function loadEvents(reset){
    const symbol=$('#market-symbol').value||state.selectedSymbol||'WINZ26',kind=$('#market-kind').value||'tick',day=$('#market-date').value||nowDate();
    const fromInput=$('#market-from').value,toInput=$('#market-to').value;
    const from=fromInput?new Date(fromInput).getTime():null,to=toInput?new Date(toInput).getTime():null;
    if(reset){state.marketRows=[];state.marketOffset=0;state.marketQuery={symbol,kind,day,from,to};}
    const same=state.marketQuery&&state.marketQuery.symbol===symbol&&state.marketQuery.kind===kind&&state.marketQuery.day===day&&state.marketQuery.from===from&&state.marketQuery.to===to;
    const offset=reset?0:(same?state.marketOffset:0);if(!same)state.marketQuery={symbol,kind,day,from,to};
    state.marketCurrentOffset=offset;
    setText('#query-note','Lendo JSONL em fluxo; limite de leitura por página protege o armazenamento.');
    try{
      let url=`/api/market/events?event_type=${encodeURIComponent(kind)}&symbol=${encodeURIComponent(symbol)}&date=${encodeURIComponent(day)}&limit=${encodeURIComponent($('#market-limit').value||100)}&offset=${offset}`;
      if(from!==null)url+=`&from_msc=${encodeURIComponent(from)}`;if(to!==null)url+=`&to_msc=${encodeURIComponent(to)}`;
      const data=await api(url);
      state.marketRows=data.rows;state.marketOffset=data.next_offset;state.marketHasMore=!data.complete;
      renderEvents(data);setText('#query-note',`${data.available?'Arquivo local disponível':'Sem arquivo nesta partição'} · ${num(data.scanned)} linhas verificadas · ordem de recebimento · duplicatas preservadas.`);
      if(kind==='tick')drawPrice(data.rows);else{const c=$('#price-chart').getContext('2d');c.clearRect(0,0,$('#price-chart').width,$('#price-chart').height);setText('#chart-meta','Selecione Ticks para exibir preços.');}
    }catch(e){setText('#query-note',`Consulta não concluída: ${e.message}`);}
  }
  function renderEvents(data){
    const body=$('#events-body');body.replaceChildren();setText('#event-title',data.event_type==='book_snapshot'?'Snapshots do book':data.event_type==='recovery_result'?'Resultados de recuperação':data.event_type==='tick'?'Ticks':'Eventos');
    setText('#event-count',`${num(data.rows.length)} nesta página · ${num(data.scanned)} examinados`);
    if(!data.rows.length){const tr=document.createElement('tr');const td=appendCell(tr,data.available?'Nenhum registro nesta página':'Não há arquivo para estes filtros','empty-cell');td.colSpan=8;body.append(tr);}
    for(const x of data.rows){const tr=document.createElement('tr');appendCell(tr,ms(x.collector_received_utc?Date.parse(x.collector_received_utc):null));appendCell(tr,ms(x.source_time_msc));appendCell(tr,x.source||x.event_type||'—');appendCell(tr,num(x.last));appendCell(tr,num(x.volume_real??x.volume));appendCell(tr,num(x.bid));appendCell(tr,num(x.ask));appendCell(tr,Array.isArray(x.flags)?x.flags.join(', '):`${x.captured_levels??x.reported_levels??'—'} níveis`);body.append(tr);}
    $('#next-page').disabled=!data.available||data.complete||!data.rows.length;
    setText('#page-info',data.complete?'Fim do arquivo nesta consulta.':`Cursor de arquivo: ${data.next_offset} bytes · até ${data.scan_limit} linhas por página.`);
    setText('#chart-meta',`${data.rows.length} eventos originais · ${data.event_type}`);
  }
  function drawPrice(rows){
    const canvas=$('#price-chart'),rect=canvas.getBoundingClientRect(),dpr=window.devicePixelRatio||1;
    canvas.width=Math.max(1,Math.round(rect.width*dpr));canvas.height=Math.max(1,Math.round(240*dpr));const c=canvas.getContext('2d');if(!c)return;c.scale(dpr,dpr);c.clearRect(0,0,rect.width,240);
    const points=rows.filter(x=>Number.isFinite(Number(x.last))&&Number(x.last)!==0&&Array.isArray(x.flags)&&x.flags.some(f=>['last','volume','buy','sell'].includes(f)));
    if(points.length<2){c.fillStyle='#8191a0';c.font='11px system-ui';c.fillText(points.length?'Um negócio recebido — série insuficiente para desenhar':'Nenhum tick de negócio nesta página',18,40);return;}
    const vals=points.map(x=>Number(x.last)),min=Math.min(...vals),max=Math.max(...vals),pad=(max-min)*.1||1,w=rect.width,h=240,left=52,right=12,top=20,bottom=27;
    c.strokeStyle='#22313f';c.fillStyle='#718393';c.font='9px system-ui';c.lineWidth=1;
    for(let i=0;i<4;i++){const y=top+i*(h-top-bottom)/3;c.beginPath();c.moveTo(left,y);c.lineTo(w-right,y);c.stroke();const v=max+pad-i*(max-min+2*pad)/3;c.fillText(num(v),3,y+3);}
    c.strokeStyle='#60bdf8';c.fillStyle='#a8dcfa';c.lineWidth=1.2;c.beginPath();
    points.forEach((p,i)=>{const x=left+i/(points.length-1)*(w-left-right),y=top+(max+pad-Number(p.last))/(max-min+2*pad)*(h-top-bottom);i?c.lineTo(x,y):c.moveTo(x,y);});c.stroke();
    points.forEach((p,i)=>{const x=left+i/(points.length-1)*(w-left-right),y=top+(max+pad-Number(p.last))/(max-min+2*pad)*(h-top-bottom);c.beginPath();c.arc(x,y,1.5,0,Math.PI*2);c.fill();});
    c.fillStyle='#7b8d9c';c.fillText(`${points.length} ticks com flags de negócio · sem remoção de timestamps repetidos`,left,h-7);
  }
  $('#export-csv').addEventListener('click',()=>{const q=state.marketQuery;if(!q)return;let url=`/api/market/events?event_type=${encodeURIComponent(q.kind)}&symbol=${encodeURIComponent(q.symbol)}&date=${encodeURIComponent(q.day)}&limit=${encodeURIComponent($('#market-limit').value||100)}&offset=${state.marketCurrentOffset}&format=csv`;if(q.from!==null)url+=`&from_msc=${q.from}`;if(q.to!==null)url+=`&to_msc=${q.to}`;location.href=route(url);});

  async function loadAudit(){
    try{const a=await api('/api/b3-audit');state.audit=a;setText('#b3-heading',`Pregão ${a.target_date||'—'} · ${a.official_source?.selected_bulletin||'boletim não identificado'}`);
      const body=$('#b3-body');body.replaceChildren();
      for(const [symbol,x] of Object.entries(a.comparison||{})){const tr=document.createElement('tr');appendCell(tr,symbol,'asset-cell');appendCell(tr,num(x.official_trades));appendCell(tr,num(x.recovered_trade_ticks));appendCell(tr,x.apparent_trade_coverage_percent==null?'—':`${num(x.apparent_trade_coverage_percent)}%`);appendCell(tr,num(x.official_contracts));appendCell(tr,num(x.recovered_volume));appendCell(tr,num(x.trade_count_divergence));appendCell(tr,num(x.volume_divergence));body.append(tr);}
      const lim=$('#b3-limits');lim.replaceChildren();for(const item of (a.limitations||[])){const d=document.createElement('div');d.textContent=item;lim.append(d);}const overlap=a.comparison?.WINZ26?.mt5_breakdown;if(overlap?.recovered_trade_ticks===796){const d=document.createElement('div');d.className='limitation-alert';d.textContent='Sobreposição comprovada no WINZ26: as duas respostas de 499 ticks eram idênticas. O total bruto 796 inclui a mesma resposta duas vezes; uma resposta teve 398 negócios, volume 30.286, cobertura aparente 0,006266% e cobertura de volume 0,149887%. As linhas originais foram preservadas; a tabela não apresenta essa soma como cobertura independente.';lim.prepend(d);}
    }catch(e){setText('#b3-heading',`Auditoria indisponível: ${e.message}`);}
  }
  async function loadHistory(){
    try{const x=await api('/audit/history.json');const root=$('#audit-history');root.replaceChildren();for(const r of x.reports||[]){const href=(r.versioned_import||r.versioned_snapshot)?`/audit/history/${encodeURIComponent(r.name)}`:r.name==='b3-market-data-audit-2026-12-08.json'?`/audit/reports/${encodeURIComponent(r.name)}`:r.name==='B3_Market_Data_Audit_2026-12-08.pdf'?`/audit/reports/${encodeURIComponent(r.name)}`:`/audit/reports/deep-copyticksrange.md`;root.append(reportRow(r.name,`${bytes(r.bytes)} · ${ms(Date.parse(r.modified_utc))}`,href));}}
    catch(e){setText('#audit-history',e.message);}
  }
  $('#b3-upload').addEventListener('click',async()=>{
    const f=$('#b3-file').files[0],day=$('#b3-date').value;
    if(!f){setText('#upload-status','Selecione o ZIP oficial da B3.');return;}
    if(f.size>128*1024*1024){setText('#upload-status','Arquivo excede o limite de 128 MiB.');return;}
    const b=$('#b3-upload');b.disabled=true;setText('#upload-status','Enviando arquivo e iniciando leitura incremental…');
    try{const r=await fetch(route('/api/b3/import'),{method:'POST',headers:{'Content-Type':'application/zip','X-B3-Date':day},body:f});const x=await r.json();if(!r.ok)throw new Error(x.error||`HTTP ${r.status}`);await pollJob(x.job_id);}
    catch(e){setText('#upload-status',`Importação não concluída: ${e.message}`);}
    finally{b.disabled=false;}
  });
  async function pollJob(id){
    for(let i=0;i<900;i++){
      const j=await api(`/api/b3/jobs/${encodeURIComponent(id)}`);
      setText('#upload-status',`Auditoria ${j.status} · ${j.selected_bulletin||'aguardando boletim'} · ID ${j.id}`);
      if(j.status==='complete'){renderJobComparison(j.comparison);loadHistory();return;}
      if(j.status==='failed')return;
      await new Promise(r=>setTimeout(r,1500));
    }
    setText('#upload-status','A tarefa continua sendo processada; consulte novamente mais tarde.');
  }
  function renderJobComparison(cmp){
    if(!cmp||!Object.keys(cmp).length)return;const body=$('#b3-body');body.replaceChildren();
    for(const [symbol,x] of Object.entries(cmp)){const tr=document.createElement('tr');appendCell(tr,symbol,'asset-cell');appendCell(tr,num(x.official_trades));appendCell(tr,num(x.recovered_trade_ticks));appendCell(tr,x.apparent_trade_coverage_percent==null?'—':`${num(x.apparent_trade_coverage_percent)}%`);appendCell(tr,num(x.official_contracts));appendCell(tr,num(x.recovered_volume));appendCell(tr,num(x.trade_count_divergence));appendCell(tr,num(x.volume_divergence));body.append(tr);}
    setText('#b3-heading','Resultado da última importação manual');
  }

  let liquidityData=null,liquidityAutoTimer=null,liquidityPlaying=false,liquidityPlayTimer=null,fpsProbeActive=false,lastRenderMs=null,lastFps=null;
  let marketReplayRun=null,marketReplaySymbol=null,marketReplayCursor=0,marketReplayEventCount=0,marketReplayMode=false,marketReplayPlaying=false,marketReplayTimer=null,marketReplayAdvancing=false;
  $('#micro-refresh').addEventListener('click',loadMicrostructure);
  $('#micro-symbol').addEventListener('change',()=>{if(location.hash==='#microstructure')loadMicrostructure();});
  $('#micro-mode').addEventListener('change',()=>setText('#micro-status',$('#micro-mode').value==='REPLAY'?'Usará o replay aberto e o cursor atual.':'Usará apenas a amostra recente do JSONL.'));
  async function loadMicrostructure(){
    const symbol=$('#micro-symbol').value||'WINZ26',mode=$('#micro-mode').value||'LIVE';
    setText('#micro-status',mode==='REPLAY'?'Calculando prefixo causal do replay…':'Lendo janela recente do JSONL local…');
    try{
      let response;
      if(mode==='REPLAY'){
        if(!marketReplayRun)throw new Error('Abra um Market Replay antes de selecionar este modo.');
        response=await api(`/api/microstructure/replay?run_id=${encodeURIComponent(marketReplayRun)}&cursor_order=${marketReplayCursor}`);
        response=response.feature_vector;
      }else response=await api(`/api/microstructure/live?symbol=${encodeURIComponent(symbol)}&limit=1200`);
      renderMicrostructure(response,mode);
    }catch(e){setText('#micro-status',`Consulta indisponível: ${e.message}`);}
  }
  $('#int-refresh').addEventListener('click',loadIntelligence);
  $('#int-symbol').addEventListener('change',()=>{if(location.hash==='#intelligence')loadIntelligence();});
  $('#int-mode').addEventListener('change',()=>setText('#int-status',$('#int-mode').value==='REPLAY'?'Usará o replay aberto e o cursor atual.':'Usará uma janela limitada do JSONL local.'));
  $('#strategy-refresh').addEventListener('click',loadStrategy);
  $('#strategy-apply-profile').addEventListener('click',applyStrategyProfile);
  $('#strategy-symbol').addEventListener('change',()=>{if(location.hash==='#strategy')loadStrategyProfile().then(()=>{if($('#strategy-mode').value==='LIVE')loadStrategy();});});
  $('#strategy-mode').addEventListener('change',()=>setText('#strategy-status',$('#strategy-mode').value==='REPLAY'?'Usará o replay aberto e somente o prefixo do cursor.':'Usará uma janela limitada do JSONL local.'));
  async function loadStrategyCatalog(){
    try{const catalog=await api('/api/strategy/catalog');const root=$('#strategy-catalog');root.replaceChildren();
      for(const item of catalog.strategies||[]){const card=document.createElement('article');card.className='module-card';
        const h=document.createElement('h3');h.textContent=item.name;const p=document.createElement('p');p.textContent=`${item.status} · requer: ${item.required_features.join(', ')}`;
        card.append(h,p);root.append(card);}}
    catch(e){setText('#strategy-status',`Catálogo indisponível: ${e.message}`);}
  }
  async function loadStrategyProfile(){
    const symbol=$('#strategy-symbol').value||'WINZ26';
    try{const data=await api(`/api/strategy/profile?symbol=${encodeURIComponent(symbol)}`),p=data.strategy_parameters||{};
      $('#strategy-max-vol').value=p.max_realized_volatility??'';
      $('#strategy-max-spread').value=p.max_spread_relative??0.0005;
      $('#strategy-flow-threshold').value=p.flow_threshold??0.25;
      setText('#strategy-profile-status',`Perfil do motor: ${symbol} · compartilhado com Paper/MT5 · ordens desabilitadas`);
      return true;
    }catch(e){setText('#strategy-profile-status',`Perfil não carregado: ${e.message}`);return false;}
  }
  async function applyStrategyProfile(){
    const symbol=$('#strategy-symbol').value||'WINZ26',params={
      max_spread_relative:Number($('#strategy-max-spread').value),
      flow_threshold:Number($('#strategy-flow-threshold').value)};
    const maxVol=$('#strategy-max-vol').value;if(maxVol!=='')params.max_realized_volatility=Number(maxVol);
    if(Object.values(params).some(v=>!Number.isFinite(v))){setText('#strategy-profile-status','Configuração inválida; revise os campos numéricos.');return;}
    setText('#strategy-profile-status','Aplicando perfil compartilhado…');
    try{const result=await api('/api/strategy/profile',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({symbol,strategy_parameters:params})});
      const p=result.strategy_parameters||{};
      setText('#strategy-profile-status',`Aplicado em ${symbol}: vol máx ${p.max_realized_volatility??'sem limite explícito'} · spread ${p.max_spread_relative} · fluxo ${p.flow_threshold}. Paper/MT5 atualizam no próximo evento.`);
      await loadStrategy();
    }catch(e){setText('#strategy-profile-status',`Não aplicado: ${e.message}`);}
  }
  async function loadStrategy(){
    const symbol=$('#strategy-symbol').value||'WINZ26',mode=$('#strategy-mode').value||'LIVE';
    const params=new URLSearchParams();
    for(const [key,selector] of [['max_realized_volatility','#strategy-max-vol'],['max_spread_relative','#strategy-max-spread'],['flow_threshold','#strategy-flow-threshold']]){
      const v=$(selector).value;if(v!=='')params.set(key,v);
    }
    setText('#strategy-status',mode==='REPLAY'?'Avaliando prefixo causal…':'Avaliando janela local limitada…');
    try{let path;if(mode==='REPLAY'){if(!marketReplayRun)throw new Error('Abra um Market Replay antes de selecionar este modo.');params.set('run_id',marketReplayRun);params.set('cursor_order',marketReplayCursor);path=`/api/strategy/replay?${params.toString()}`;}
      else {params.set('symbol',symbol);params.set('limit','500');path=`/api/strategy/live?${params.toString()}`;}
      renderStrategy(await api(path));
      if(mode==='LIVE')await loadStrategyChartState(symbol);}
    catch(e){setText('#strategy-status',`Avaliação indisponível: ${e.message}`);}
  }
  async function loadStrategyChartState(symbol){
    try{const data=await api('/api/paper/status'),item=data.latest_chart_states?.[symbol];
      if(!item){setText('#strategy-chart-status',`MT5 · ${symbol} · aguardando primeiro evento do Paper runtime.`);return;}
      setText('#strategy-chart-status',`MT5 · ${symbol} · ${item.state} · ${item.strategy_id||'sem estratégia acionável'} · ${item.reason||'sem motivo informado'} · sem ordens`);
    }catch(e){setText('#strategy-chart-status',`Estado do gráfico indisponível: ${e.message}`);}
  }
  function renderStrategy(data){
    const summary=$('#strategy-summary');summary.replaceChildren();
    const facts=[['Estado agregado',data.status||'INVALID'],['Modo / ativo',`${data.mode||'—'} · ${data.symbol||'—'}`],
      ['Qualidade',data.quality_blockers?.length?'bloqueado':'não validada'],['Probabilidades','indisponíveis'],['Ordens','desabilitadas'],['Eventos futuros usados',data.future_events_used??0]];
    for(const [label,val] of facts){const card=document.createElement('article');card.className='metric-card';const a=document.createElement('div');a.className='metric-title';a.textContent=label;const b=document.createElement('div');b.className='metric-value';b.textContent=String(val);card.append(a,b);summary.append(card);}
    const body=$('#strategy-signals');body.replaceChildren();
    for(const signal of data.signals||[]){const tr=document.createElement('tr');
      for(const val of [signal.state,signal.strategy_id,signal.horizon_seconds==null?'—':`${signal.horizon_seconds}s`,
        signal.heuristic_score==null?'—':`${num(signal.heuristic_score)} · regra`,signal.calibrated_probability==null?'indisponível':num(signal.calibrated_probability),
        `${signal.reason}${signal.entry_conditions?.length?` · ${signal.entry_conditions.join('; ')}`:''}`])appendCell(tr,val);
      body.append(tr);}
    if(!body.children.length){const tr=document.createElement('tr'),td=document.createElement('td');td.colSpan=6;td.className='empty-cell';td.textContent='Nenhuma decisão produzida; não há eventos válidos.';tr.append(td);body.append(tr);}
    setText('#strategy-status',`${data.status||'INVALID'} · ${data.mode||'—'} · ${data.symbol||'—'} · sem execução`);
    setText('#strategy-meta',`${data.signals?.length||0} hipóteses · probabilidades indisponíveis · sinais experimentais`);
    setText('#strategy-confluence',data.confluence?.reason||`Bloqueios: ${(data.quality_blockers||[]).join(', ')||'confluência não validada'}`);
    setText('#strategy-economics',data.economic_expectancy?.formula?`${data.economic_expectancy.status}: ${data.economic_expectancy.formula}`:'Indisponível sem probabilidades calibradas e custos observados.');
  }
  async function loadReplayCatalog(symbol){
    const data=await api(`/api/replay/catalog?symbol=${encodeURIComponent(symbol)}`);
    const dateSelect=$('#backtest-date');dateSelect.replaceChildren();
    for(const day of data.days||[]){const option=document.createElement('option');option.value=day.date;option.disabled=day.testable===false;option.textContent=`${day.date} · ${day.testable===false?'sem ticks · não testável':(day.source_kinds||[]).join(', ')} · ${bytes(day.source_bytes)}`;dateSelect.append(option);}
    const testable=(data.days||[]).filter(day=>day.testable!==false);
    if(testable.length)dateSelect.value=testable[testable.length-1].date;
    setText('#backtest-data-diagnostic',data.days?.length?
      `Base local: ${data.first_available_day} a ${data.last_available_day} · ${testable.length} pregão(ões) testável(eis) de ${data.days.length} dia(s) observado(s). Dias sem ticks aparecem identificados e não podem ser simulados.`:
      'Nenhum pregão disponível para este ativo na base local.');
  }
  async function loadPreparedReplay(symbol){
    try{
      const data=await api(`/api/replay/prepared?symbol=${encodeURIComponent(symbol)}`),items=data.indexes||[];
      if(!items.length){
        if(marketReplaySymbol===symbol){marketReplayRun=null;marketReplaySymbol=null;marketReplayMode=false;}
        setText('#market-replay-status','LIVE · nenhum índice persistido íntegro para este ativo.');
        return;
      }
      const targetDate=$('#backtest-date')?.value||$('#market-replay-date')?.value||null;
      const item=items.find(candidate=>!targetDate||candidate.date===targetDate)||items[items.length-1];
      marketReplayRun=item.run_id;marketReplaySymbol=item.symbol;marketReplayEventCount=item.event_count;marketReplayCursor=0;marketReplayMode=true;
      const date=item.date||'—';
      setText('#market-replay-status',`REPLAY preparado · ${item.symbol} · ${date} · ${num(item.event_count)} eventos · índice persistido, sem reindexação`);
      setText('#backtest-replay-id',`${item.run_id} · ${item.symbol} · ${num(item.event_count)} eventos`);
      setText('#backtest-data-diagnostic',`Replay persistido reconhecido: ${item.symbol} · ${date} · ${num(item.event_count)} eventos · ticks ${num(item.event_counts_by_type?.tick||0)} · snapshots ${num(item.event_counts_by_type?.book_snapshot||0)} · índice existente reutilizado.`);
      await syncBacktestReplay();
    }catch(e){setText('#market-replay-status',`Não foi possível catalogar o replay persistido: ${e.message}`);}
  }
  const EXISTING_REPLAY_JOBS=[{job_id:'4e4d99760f3015d7d7d25bd9',symbol:'WDOF27',date:'2026-12-15'}];
  async function resumeBacktestReplay(){
    let saved;try{saved=JSON.parse(localStorage.getItem('qse.replay.job')||'null');}catch{saved=null;}
    if(!saved?.poll){
      for(const known of EXISTING_REPLAY_JOBS){
        if(known.symbol!==$('#backtest-symbol').value)continue;
        try{const current=await api(`/api/replay/jobs/status?job_id=${known.job_id}`);if(['queued','in_progress','ready'].includes(current.status)){saved={poll:`/api/replay/jobs/status?job_id=${known.job_id}`,symbol:known.symbol,date:known.date};localStorage.setItem('qse.replay.job',JSON.stringify(saved));break;}}catch{}
      }
    }
    if(!saved?.poll||saved.symbol!==$('#backtest-symbol').value)return;
    setText('#backtest-status',`Retomando preparação existente · ${saved.symbol} · ${saved.date} · job preservado após atualização da página`);
    for(let i=0;i<900;i++){
      try{
        const status=await api(saved.poll);renderReplayJobProgress(status,'#backtest');
        if(status.status==='failed'){localStorage.removeItem('qse.replay.job');setText('#backtest-status',`Replay indisponível: ${status.error||'preparação falhou'}`);return;}
        if(status.status==='ready'){
          marketReplayRun=status.run_id;marketReplaySymbol=status.manifest?.symbol||saved.symbol;marketReplayEventCount=status.event_count;marketReplayCursor=0;marketReplayMode=true;
          await syncBacktestReplay();localStorage.removeItem('qse.replay.job');
          const m=status.manifest||{};setText('#backtest-replay-id',`${marketReplayRun} · ${marketReplaySymbol} · ${num(m.event_count)} eventos`);
          setText('#backtest-data-diagnostic',`Recorte pronto: ${num(m.event_count)} eventos · ticks ${num(m.event_counts_by_type?.tick||0)} · snapshots ${num(m.event_counts_by_type?.book_snapshot||0)} · ${ms(m.first_event_receive_utc_ns)} a ${ms(m.last_event_receive_utc_ns)} · qualidade ${m.feed_completeness||'não validada'}.`);
          return;
        }
      }catch(e){setText('#backtest-status',`Não foi possível acompanhar o job preservado: ${e.message}`);return;}
      await new Promise(resolve=>setTimeout(resolve,1000));
    }
    setText('#backtest-status','Job preservado ainda em processamento; atualize novamente para consultar o mesmo identificador.');
  }
  async function loadBacktestCatalog(){
    try{const data=await api('/api/backtest/catalog'),select=$('#backtest-strategy'),symbols=$('#backtest-symbol');
      if(!select.options.length){for(const item of data.strategies||[]){const option=document.createElement('option');option.value=item.strategy_id;option.textContent=`${item.name} · ${item.status}`;select.append(option);}}
      renderBacktestIndicators(data.strategies||[]);
      symbols.replaceChildren();
      for(const symbol of data.symbols||[]){const option=document.createElement('option');option.value=symbol;option.textContent=symbol;symbols.append(option);}
      if(state.selectedSymbol && [...symbols.options].some(x=>x.value===state.selectedSymbol))symbols.value=state.selectedSymbol;
      await loadReplayCatalog(symbols.value||'WINZ26');
      await loadPreparedReplay(symbols.value||'WINZ26');
      setText('#backtest-status',`${data.symbols?.length||0} ativos selecionáveis · LIVE desabilitado · ${data.strategies?.length||0} estratégias catalogadas`);
      await syncBacktestReplay();
      resumeBacktestReplay();
    }catch(e){setText('#backtest-status',`Catálogo indisponível: ${e.message}`);}
  }
  function renderBacktestIndicators(strategies){
    const root=$('#backtest-indicators');if(!root)return;
    const selected=$('#backtest-strategy').value, item=(strategies||[]).find(x=>x.strategy_id===selected)||strategies[0];
    const parameterMap={signed_trade_imbalance_1000ms:'flow_threshold',price_return_1000ms:'return_threshold',absorption_proxy:'fixo: abs(signed flow)/(1+abs(return))'};
    root.replaceChildren();
    for(const feature of (item?.required_features||[])){
      const label=document.createElement('label');label.className='check-control';
      const input=document.createElement('input');input.type='checkbox';input.className='backtest-indicator';input.value=feature;input.checked=true;
      const text=document.createElement('span');text.textContent=`${feature} · janela 1000 ms · ${parameterMap[feature]||'sem regulagem exposta'}`;
      label.append(input,text);root.append(label);
    }
    setText('#backtest-indicator-version',`Configuração ${selected||'—'} · ${item?.required_features?.length||0} indicador(es) requeridos · parâmetros de janela/limite/sensibilidade são os campos efetivos abaixo e serão versionados no resultado.`);
  }
  $('#backtest-strategy').addEventListener('change',async()=>{try{const data=await api('/api/backtest/catalog');renderBacktestIndicators(data.strategies||[]);}catch{}});
  async function syncBacktestReplay(){
    setText('#backtest-replay-id',marketReplayRun?`${marketReplayRun} · ${marketReplaySymbol||'contrato não informado'}`:'Abra um replay no Liquidity Engine.');
    const symbol=marketReplayRun?marketReplaySymbol:$('#backtest-symbol')?.value||$('#book-symbol')?.value||'WINZ26';
    try{const spec=await api(`/api/instrument/spec?symbol=${encodeURIComponent(symbol)}`);
      $('#backtest-tick-size').value=String(spec.tick_size);$('#backtest-point-value').value=String(spec.point_value_brl);
      setText('#backtest-spec-origin',`${symbol} · especificação efetiva ${spec.spec_version||'B3'} · tick size ${num(spec.tick_size)} · valor por ponto R$ ${num(spec.point_value_brl)} · tick R$ ${num(spec.tick_value_brl)}. Campos financeiros são carregados por contrato e validados no backend; comissão/emolumentos em zero continuam não configurados.`);
      setText('#backtest-status',`${spec.family} · tick ${num(spec.tick_size)} ponto(s) · valor por ponto R$ ${num(spec.point_value_brl)} · R$ ${num(spec.tick_value_brl)}/tick (B3; custos não incluídos)`);
    }catch(e){setText('#backtest-status',`Especificação de contrato indisponível: ${e.message}`);}
  }
  $('#backtest-symbol').addEventListener('change',async()=>{
    state.selectedSymbol=$('#backtest-symbol').value;
    try{await loadReplayCatalog(state.selectedSymbol);await loadPreparedReplay(state.selectedSymbol);await syncBacktestReplay();resumeBacktestReplay();}catch(e){setText('#backtest-status',`Catálogo do ativo indisponível: ${e.message}`);}
  });
  $('#backtest-prepare').addEventListener('click',async()=>{
    const symbol=$('#backtest-symbol').value||'WINZ26',date=$('#backtest-date').value;
    if(!date){setText('#backtest-status','Não há pregão disponível para este ativo.');return;}
    try{await prepareReplay(symbol,date,$('#backtest-start').value,$('#backtest-end').value,'#backtest');setText('#backtest-status','Pregão preparado; parâmetros financeiros conferidos por contrato.');}
    catch(e){/* status and diagnostic already contain the concrete error */}
  });
  async function loadPaperStatus(){
    try{
      const data=await api('/api/paper/status'), summary=$('#paper-summary');summary.replaceChildren();
      const facts=[['Runtime',data.runtime_status||data.status||'aguardando'],['Modo',data.mode||'PAPER_OBSERVE_ONLY'],
        ['Eventos lidos',data.events_read??0],['Eventos processados',data.events_processed??0],
        ['Bloqueados por qualidade',data.blocked_quality_events??0],['Ordens reais','DESABILITADAS']];
      for(const [label,value] of facts){const card=document.createElement('article');card.className='metric-card';const a=document.createElement('div'),b=document.createElement('div');a.className='metric-title';a.textContent=label;b.className='metric-value';b.textContent=String(value);card.append(a,b);summary.append(card);}
      setText('#paper-blockers',`${data.last_blocker||'Qualidade do feed e completude independentes permanecem não validadas.'} · Dados processados ${data.quality_eligible?'com quality gate aprovado':'em observação somente'}. Limites são defaults de engenharia, não perfil de risco autorizado.`);
      const body=$('#paper-symbols');body.replaceChildren();
      const entries=Object.entries(data.symbols||{});
      if(!entries.length){const tr=document.createElement('tr'),td=document.createElement('td');td.colSpan=6;td.className='empty-cell';td.textContent='Sem estado persistido para os contratos; runtime pode estar aguardando os próximos eventos.';tr.append(td);body.append(tr);}
      for(const [symbol,item] of entries){const tr=document.createElement('tr');const reasons=Object.entries(item.rejection_reasons||{}).sort((a,b)=>b[1]-a[1]).slice(0,3).map(([k,v])=>`${k} (${v})`).join('; ')||'—';
        for(const value of [symbol,item.status||'OBSERVATION_ONLY',item.private_positions_and_trades?'restrito':item.positions?.length||0,item.private_positions_and_trades?'restrito':item.trades?.length||0,item.rejected_signals||0,reasons])appendCell(tr,value);
        body.append(tr);}
      setText('#paper-meta',`Atualizado ${data.last_cycle_utc||'—'} · LIVE trading disabled · persistência local`);
    }catch(e){setText('#paper-blockers',`Estado do Paper Trading indisponível: ${e.message}`);}
  }
  setInterval(()=>{if(location.hash==='#paper')loadPaperStatus();},5000);
  function renderBacktest(data){
    const summary=$('#backtest-summary');summary.replaceChildren();const m=data.metrics||{};
    const counts=data.signal_state_counts||{},reasons=Object.entries(data.signal_reason_counts||{}).sort((a,b)=>b[1]-a[1]).slice(0,3).map(([k,v])=>`${k} (${v})`).join('; ')||'sem bloqueio quantificado';
    const facts=[['Amostra',data.sample_status||'—'],['Eventos',data.event_count_processed??'—'],['Candidatas BUY',counts.BUY??0],['Candidatas SELL',counts.SELL??0],['Operações fechadas',m.trade_count??0],['Taxa de acerto',m.win_rate==null?'—':`${(m.win_rate*100).toFixed(1)}%`],['Expectativa líquida',m.expectancy_net_points_per_trade==null?'—':num(m.expectancy_net_points_per_trade)+' pts'],['Lucro líquido',m.net_profit_brl==null?'indisponível':'R$ '+num(m.net_profit_brl)],['Drawdown máximo',num(m.max_drawdown_points)+' pts'],['Eventos futuros usados',data.future_events_used??'—']];
    for(const [label,value] of facts){const card=document.createElement('article');card.className='metric-card';const title=document.createElement('div'),number=document.createElement('div');title.className='metric-title';title.textContent=label;number.className='metric-value';number.textContent=String(value);card.append(title,number);summary.append(card);}
    const body=$('#backtest-trades');body.replaceChildren();for(const t of data.trades||[]){const row=document.createElement('tr');for(const value of [t.side,t.entry_price,t.exit_price,t.quantity,`${num(t.net_points)} pts`,`${num(t.mae_points)} pts`,`${num(t.mfe_points)} pts`,t.exit_reason,t.scenario])appendCell(row,value);body.append(row);}
    if(!body.children.length){const row=document.createElement('tr'),cell=document.createElement('td');cell.colSpan=9;cell.className='empty-cell';cell.textContent='Nenhuma operação fechada. Verifique os bloqueios, a qualidade da amostra e as hipóteses de execução.';row.append(cell);body.append(row);}
    setText('#backtest-meta',`Run ${data.run_id||'—'} · SHA ${data.result_hash||data.dataset_hash||'—'} · ${data.scenario||'—'} · sem ordens`);
    const ibody=$('#backtest-indicator-decisions');ibody.replaceChildren();
    const indicatorCounts=data.indicator_decision_counts||{};
    for(const [name,values] of Object.entries(indicatorCounts)){const row=document.createElement('tr');appendCell(row,name);appendCell(row,(data.enabled_indicators||[]).includes(name)?'sim':'não');appendCell(row,values.enabled?'sim':'não');appendCell(row,Object.values(values).reduce((a,b)=>a+Number(b||0),0));ibody.append(row);}
    if(!ibody.children.length){const row=document.createElement('tr'),cell=document.createElement('td');cell.colSpan=4;cell.className='empty-cell';cell.textContent='Nenhuma decisão de indicador registrada.';row.append(cell);ibody.append(row);}
    setText('#backtest-indicator-result-meta',`Versão ${data.indicator_version||'—'} · ${num(Object.values(indicatorCounts).reduce((total,item)=>total+Object.values(item).reduce((a,b)=>a+Number(b||0),0),0))} avaliações`);
    setText('#backtest-limitations',`${data.sample_status==='complete'?'Amostra marcada completa pelo manifesto.':'Amostra parcial ou feed não validado; não representa um pregão completo.'} Motivos mais frequentes: ${reasons}. MBP não revela fila real. IC e otimização desabilitados. LIVE permanece desabilitado.`);
  }
  $('#backtest-run').addEventListener('click',async()=>{
    if(!marketReplayRun||marketReplaySymbol!==$('#backtest-symbol').value){
      const symbol=$('#backtest-symbol').value||'WINZ26',date=$('#backtest-date').value;
      if(!date){setText('#backtest-status','Selecione um pregão disponível antes de executar.');return;}
      try{await prepareReplay(symbol,date,$('#backtest-start').value,$('#backtest-end').value,'#backtest');}
      catch(e){return;}
    }
    const tick=Number($('#backtest-tick-size').value);if(!Number.isFinite(tick)||tick<=0){setText('#backtest-status','Informe o tick size do contrato em unidade de preço.');return;}
    const optionalNumber=id=>{const value=$(id).value;return value===''?undefined:Number(value);};
    const config={symbol:marketReplaySymbol||$('#book-symbol').value||'WINZ26',strategy_id:$('#backtest-strategy').value,
      order_type:$('#backtest-order-type').value,scenario:$('#backtest-scenario').value,tick_size:tick,
      quantity:Number($('#backtest-quantity').value),position_limit:Number($('#backtest-quantity').value),
      latency_ms:Number($('#backtest-latency').value),max_slippage_ticks:Number($('#backtest-slippage').value),
      commission_per_contract_side:Number($('#backtest-commission').value),
      exchange_fee_per_contract_side:Number($('#backtest-exchange-fee').value),
      initial_capital:Number($('#backtest-capital').value)};
    const pointValue=optionalNumber('#backtest-point-value');if(pointValue>0)config.point_value=pointValue;
    const stop=optionalNumber('#backtest-stop'),target=optionalNumber('#backtest-target');if(stop>0)config.stop_ticks=stop;if(target>0)config.target_ticks=target;
    const strategy_parameters={};const maxVol=optionalNumber('#backtest-max-vol');if(maxVol>0)strategy_parameters.max_realized_volatility=maxVol;
    const enabled_indicators=$$('.backtest-indicator:checked').map(x=>x.value);
    setText('#backtest-status','Simulação em fila; processando somente o replay selecionado…');
    try{const queued=await api('/api/backtest/run',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({replay_run_id:marketReplayRun,config,strategy_parameters,enabled_indicators})});
      let job;for(let i=0;i<240;i++){await new Promise(resolve=>setTimeout(resolve,500));job=await api(`/api/backtest/jobs/status?job_id=${encodeURIComponent(queued.job_id)}`);if(job.status==='ready'||job.status==='failed')break;}
      if(job.status==='failed')throw new Error(job.error||'backtest_failed');if(job.status!=='ready')throw new Error('backtest_timeout');
      const result=await api(`/api/backtest/result?run_id=${encodeURIComponent(job.backtest_run_id)}`);result.run_id=job.backtest_run_id;result.result_hash=job.result_hash;renderBacktest(result);
      const overlay=job.chart_overlay||{};const chartNote=overlay.status==='exported'?` · ${overlay.marker_count} marcações enviadas ao gráfico MT5`:` · overlay MT5 indisponível: ${overlay.reason||'não exportado'}`;
      setText('#backtest-status',`Concluído · ${result.sample_status} · ${result.orders_enabled?'ordens habilitadas':'nenhuma ordem financeira'}${chartNote}`);
    }catch(e){setText('#backtest-status',`Simulação indisponível: ${e.message}`);}
  });
  async function loadIntelligence(){
    const symbol=$('#int-symbol').value||'WINZ26',mode=$('#int-mode').value||'LIVE';
    setText('#int-status',mode==='REPLAY'?'Calculando inteligência no prefixo atual…':'Calculando sobre a janela local limitada…');
    try{
      let data;
      if(mode==='REPLAY'){
        if(!marketReplayRun)throw new Error('Abra um Market Replay antes de selecionar este modo.');
        data=await api(`/api/intelligence/replay?run_id=${encodeURIComponent(marketReplayRun)}&cursor_order=${marketReplayCursor}`);
      }else data=await api(`/api/intelligence/live?symbol=${encodeURIComponent(symbol)}&limit=500`);
      renderIntelligence(data);
    }catch(e){setText('#int-status',`Análise indisponível: ${e.message}`);}
  }
  function renderIntelligence(data){
    const summary=$('#int-summary');summary.replaceChildren();
    if(data.status==='waiting_for_data'){setText('#int-status','Sem eventos disponíveis no recorte selecionado.');return;}
    const q=data.data_quality||{},scores=data.heuristic_scores||{},facts=[
      ['Estado',data.status||q.status||'—'],['Modo / contrato',`${data.mode||'—'} · ${data.symbol||'—'}`],
      ['Regime experimental',data.regime?.label||'insufficient_data'],['Qualidade observada',`${num(q.score)} / 100 · ${q.status||'—'}`],
      ['Atividade institucional (proxy)',scores.institutional_activity?.valid?`${num(scores.institutional_activity.value)} / 100`:'indisponível'],
      ['Modelo de decisão','desativado'],['Feed completo','não validado'],['Eventos futuros usados',data.future_events_used??'—']];
    for(const [label,value] of facts){const card=document.createElement('article');card.className='metric-card';const t=document.createElement('div');t.className='metric-title';t.textContent=label;const n=document.createElement('div');n.className='metric-value';n.textContent=String(value);card.append(t,n);summary.append(card);}
    const scoreRows=$('#int-scores');scoreRows.replaceChildren();
    const renderScore=(label,item,meaning)=>{const tr=document.createElement('tr');appendCell(tr,label);appendCell(tr,item?.value==null?'—':num(item.value));appendCell(tr,meaning);appendCell(tr,item?.valid?'observado/derivado':'indisponível ou insuficiente');scoreRows.append(tr);};
    for(const [label,key,meaning] of [
      ['Pressão compradora','buy_pressure','Flags explícitas de agressão; score heurístico, não probabilidade.'],
      ['Pressão vendedora','sell_pressure','Complemento matemático da pressão explícita.'],
      ['Atividade institucional estimada','institutional_activity','Percentis adaptativos de volume/tamanho; não identifica instituição.'],
      ['Qualidade de liquidez','liquidity_quality','Frações de features requeridas válidas no recorte.'],
      ['Tendência observada','trend','Retorno observado escalado por volatilidade; descritivo.'],
      ['Reversão observada','reversal','Proxy da QSE-011, quando válido.'],
      ['Risco de volatilidade','volatility_risk','Percentil causal da volatilidade observada.'],
      ['Qualidade dos dados','data_quality','Cobertura válida das features incluídas.'],
      ['Confiança do modelo','model_confidence','Indisponível sem modelo treinado, calibrado e OOS.']])renderScore(label,scores[key],meaning);
    const flow=data.institutional_flow||{},flowRows=[
      ['Trade extremo adaptativo',flow.large_trade?.empirical_percentile_vs_past==null?'warm-up insuficiente':`${num(flow.large_trade.empirical_percentile_vs_past*100)}º percentil passado`],
      ['Volume anômalo',flow.abnormal_volume?.status||'indisponível'],['Persistência de liquidez',flow.liquidity_persistence_score?.status||'indisponível'],
      ['Reposição / retirada',`${flow.liquidity_replenishment_score?.status||'indisponível'} / ${flow.liquidity_withdrawal_score?.status||'indisponível'}`],
      ['Sweep / exaustão / divergência','indisponíveis sem ligação causal suficiente'],
      ['Agrupamento de negócios',flow.large_order_clustering_proxy?.status||'indisponível; participantes não inferidos']];
    const quality=$('#int-quality');quality.replaceChildren();
    for(const [label,value] of [['Regime',data.regime?.label],['Estado do feed',q.status],['Recorte completo',q.input_complete?'sim':'não comprovado'],['Idade observada (ns)',q.age_ns==null?'indisponível':num(q.age_ns)],['Relógio de origem','preservado sem conversão'],...flowRows]){const row=document.createElement('div');const a=document.createElement('span');a.textContent=label;const b=document.createElement('b');b.textContent=String(value??'—');row.append(a,b);quality.append(row);}
    const models=$('#int-models');models.replaceChildren();
    for(const [name,model] of Object.entries(data.models?.models||{})){const card=document.createElement('article');card.className='module-card';const h=document.createElement('h3');h.textContent=name.replaceAll('_',' ');const p=document.createElement('p');p.textContent=model.status||'não disponível';card.append(h,p);models.append(card);}
    const stats=$('#int-statistics');stats.replaceChildren();const shift=data.statistics?.distribution_shift||{},items=data.statistics?.features||{};
    for(const [name,item] of Object.entries(items)){const tr=document.createElement('tr'),drift=shift[name]||{};appendCell(tr,name);appendCell(tr,item.robust_z==null?'—':num(item.robust_z));appendCell(tr,item.empirical_percentile==null?'—':`${num(item.empirical_percentile*100)}%`);appendCell(tr,drift.effect_size==null?'—':num(drift.effect_size));appendCell(tr,item.status||'—');stats.append(tr);}
    if(!stats.children.length){const tr=document.createElement('tr'),td=document.createElement('td');td.colSpan=5;td.className='empty-cell';td.textContent='Warm-up estatístico insuficiente neste recorte.';tr.append(td);stats.append(tr);}
    const corr=data.statistics?.flow_price_correlation?.value,lag=data.statistics?.lagged_flow_price_correlation?.value;
    setText('#int-correlation',`Correlação fluxo-preço simultânea: ${corr==null?'indisponível':num(corr)} · defasada causal: ${lag==null?'indisponível':num(lag)} · apenas associação descritiva, sem evidência preditiva.`);
    setText('#int-status',`${data.status||q.status||'—'} · ${data.mode||'—'} · ${data.symbol||'—'} · probabilidades indisponíveis · ${data.request_diagnostics?.events_processed??'—'} eventos processados · futuro usado: ${data.future_events_used??'—'}`);
  }
  function renderMicrostructure(v,mode){
    const summary=$('#micro-summary');summary.replaceChildren();
    if(v.status==='waiting_for_data'){setText('#micro-status','Sem eventos persistidos disponíveis para esta amostra.');return;}
    const f=v.features||{},valid=Object.values(f).filter(x=>x.valid).length,invalid=Object.keys(f).length-valid;
    const facts=[['Modo',mode],['Contrato',v.symbol],['Qualidade',v.quality?.status||'—'],['Features válidas',`${valid} / ${Object.keys(f).length}`],['Eventos no prefixo',v.diagnostics?.session_event_count??v.request_diagnostics?.source_event_count??'—'],['Lacunas observadas',v.diagnostics?.observed_gaps_over_threshold??'—'],['Features inválidas',invalid],['Relógio','recepção local']];
    for(const [label,value] of facts){const card=document.createElement('article');card.className='metric-card';const t=document.createElement('div');t.className='metric-title';t.textContent=label;const n=document.createElement('div');n.className='metric-value';n.textContent=String(value);card.append(t,n);summary.append(card);}
    const body=$('#micro-features');body.replaceChildren();
    for(const [name,x] of Object.entries(f)){const tr=document.createElement('tr');const value=x.value===null||x.value===undefined?'—':typeof x.value==='object'?JSON.stringify(x.value):String(x.value);for(const val of [name,value,x.unit,x.data_class,x.validity|| (x.valid?'valid':'invalid'),x.quality,x.coverage_count??'—',x.provenance])appendCell(tr,val);body.append(tr);}
    const windows=$('#micro-windows');windows.replaceChildren();
    for(const [group,rows] of Object.entries(v.windows||{})){const panel=document.createElement('article');panel.className='module-card';const title=document.createElement('h3');title.textContent=`Janelas · ${group}`;panel.append(title);for(const [name,item] of Object.entries(rows)){const line=document.createElement('p');line.textContent=`${name} · ${item.valid?'válida':'insuficiente'} · ${item.observed_events??item.coverage_count??'—'} observações`;panel.append(line);}windows.append(panel);}
    const diag=v.request_diagnostics||{};setText('#micro-meta',`Engine ${v.engine_version||'—'} · config ${String(v.config_hash||'').slice(0,12)} · ${v.event_type||'prefixo'}`);
    setText('#micro-status',`${mode} · ${v.symbol} · ${v.quality?.status||'—'} · ${diag.source_truncated?'amostra truncada':'limite/amostra parcial'} · feed completo não validado · sem sinais`);
  }
  $('#load-book').addEventListener('click',()=>loadBook(true));$('#book-symbol').addEventListener('change',()=>loadBook(true));$('#book-date').addEventListener('change',()=>loadBook(true));$('#book-limit').addEventListener('change',()=>loadBook(true));
  $('#heatmap-intensity').addEventListener('input',()=>{if(liquidityData)drawLiquidity(liquidityData);});
  $('#liq-replay-position').addEventListener('input',()=>{if(liquidityData)drawLiquidity(liquidityData);});
  $('#liq-time-zoom').addEventListener('input',()=>{setText('#liq-time-zoom-value',`${$('#liq-time-zoom').value}×`);if(liquidityData)drawLiquidity(liquidityData);});
  $('#liq-price-zoom').addEventListener('input',()=>{setText('#liq-price-zoom-value',`${$('#liq-price-zoom').value}×`);if(liquidityData)drawLiquidity(liquidityData);});
  $('#liq-auto').addEventListener('change',setLiquidityAuto);
  $('#liq-play').addEventListener('click',toggleLiquidityReplay);
  $('#market-replay-date').value=$('#book-date').value||nowDate();
  $('#market-replay-date').addEventListener('change',()=>{$('#book-date').value=$('#market-replay-date').value;});
  $('#market-replay-open').addEventListener('click',openMarketReplay);
  $('#market-replay-live').addEventListener('click',returnToLive);
  $('#market-replay-event-step').addEventListener('click',()=>advanceMarketReplay('event',1));
  $('#market-replay-back').addEventListener('click',rewindMarketReplay);
  $('#market-replay-time-step').addEventListener('click',()=>advanceMarketReplay('time',1000));
  $('#market-replay-play').addEventListener('click',toggleMarketReplay);
  $('#market-replay-cursor').addEventListener('input',async()=>{
    if(!marketReplayRun)return;
    const max=Math.max(0,marketReplayEventCount-1),target=Math.round(Number($('#market-replay-cursor').value)/1000*max);
    try{renderMarketReplay(await api(`/api/replay/state?run_id=${encodeURIComponent(marketReplayRun)}&cursor_order=${target}`));}catch(e){setText('#market-replay-status',`Seek falhou: ${e.message}`);}
  });
  $('#liq-fullscreen').addEventListener('click',async()=>{
    const panel=$('#view-heatmap');
    try{if(document.fullscreenElement)await document.exitFullscreen();else await panel.requestFullscreen();}
    catch(e){setText('#heatmap-note','Tela cheia indisponível neste navegador: '+e.message);}
  });
  document.addEventListener('fullscreenchange',()=>{
    const active=document.fullscreenElement===$('#view-heatmap');
    $('#view-heatmap').classList.toggle('heatmap-fullscreen',active);
    setText('#liq-fullscreen',active?'Sair da tela cheia':'Tela cheia');
    if(liquidityData)requestAnimationFrame(()=>drawLiquidity(liquidityData));
  });
  function setLiquidityAuto(){
    if(liquidityAutoTimer){clearInterval(liquidityAutoTimer);liquidityAutoTimer=null;}
    if($('#liq-auto').checked)liquidityAutoTimer=setInterval(()=>{
      if(!document.hidden&&location.hash==='#heatmap')loadBook();
    },5000);
  }
  setLiquidityAuto();
  async function loadBook(force=false){
    if(marketReplayMode)return;
    const symbol=$('#book-symbol').value||'WINZ26',day=$('#book-date').value||nowDate(),limit=$('#book-limit').value||500;
    try{
      const d=await api(`/api/liquidity/view?symbol=${encodeURIComponent(symbol)}&date=${encodeURIComponent(day)}&snapshots=${encodeURIComponent(limit)}&trades=2500${force?'&refresh=1':''}`);
      liquidityData=d;$('#liq-replay-position').value='1000';drawLiquidity(d);renderLiquidityDocumentation(d);
      setText('#heatmap-meta',`${symbol} · ${day} UTC · ${num(d.input?.snapshots_returned)} snapshots · ${num(d.input?.trade_rows_returned)} negócios observados`);
      const incomplete=d.input?.history_truncated||d.input?.truncated_book_records||d.gaps?.length;
      const note=incomplete?'Amostra incompleta/truncada ou com intervalos sem eventos persistidos. As áreas vazias não foram interpoladas; isso não prova perda na bolsa.':'Sem truncamento detectado nesta janela limitada; completude frente à bolsa não foi validada.';
      const clock=d.source_clock||{},offset=clock.raw_source_minus_host_receive_median_ms;
      setText('#liquidity-quality',`${d.status} · ${clock.sample_count||0} ticks comparados · diferença mediana source−recepção ${offset==null?'n/d':`${num(offset)} ms`} (não convertida) · ${note}`);
      $('#liquidity-quality').className=`query-note ${incomplete?'liq-gap-banner':'liq-ok-banner'}`;
      setText('#heatmap-note',`${d.input?.events_processed??0} linhas processadas · ${bytes(d.performance?.bytes_read)} lidos nesta consulta · eventos originais sem alteração · duplicatas removidas: 0 · relógio de origem sem conversão.`);
    }catch(e){setText('#heatmap-note',`Não foi possível ler o recorte privado: ${e.message}`);setText('#liquidity-quality','Estado do motor indisponível.');}
  }
  async function prepareReplay(symbol,date,start,end,prefix='#market'){
    pauseMarketReplay();
    if($('#book-symbol'))$('#book-symbol').value=symbol;if($('#market-replay-date'))$('#market-replay-date').value=date;if($('#book-date'))$('#book-date').value=date;
    const statusSelector=prefix==='#backtest'?'#backtest-status':`${prefix}-replay-status`;
    setText(statusSelector,`Preparando índice local somente leitura para ${symbol} · ${date} · BRT…`);
    renderReplayJobProgress({status:'queued',elapsed_seconds:0,progress:{phase:'queued',elapsed_seconds:0}},prefix);
    const button=$(`${prefix}-replay-open`);if(button)button.disabled=true;
    try{
      const job=await api('/api/replay/open',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({symbol,date,start_brt:start,end_brt:end})});
      localStorage.setItem('qse.replay.job',JSON.stringify({poll:job.poll,symbol,date}));
      let status=job;renderReplayJobProgress(status,prefix);
      for(let i=0;i<900&&status.status!=='ready'&&status.status!=='failed';i++){await new Promise(resolve=>setTimeout(resolve,1000));status=await api(job.poll);renderReplayJobProgress(status,prefix);}
      if(status.status!=='ready')throw new Error(status.error||'preparação sem conclusão');
      marketReplayRun=status.run_id;marketReplaySymbol=status.manifest?.symbol||symbol;marketReplayEventCount=status.event_count;marketReplayCursor=0;marketReplayMode=true;
      await syncBacktestReplay();renderReplayJobProgress(status,prefix);
      if(prefix==='#market'){const slider=$('#market-replay-cursor');slider.disabled=false;slider.value='0';slider.max='1000';['#market-replay-play','#market-replay-back','#market-replay-event-step','#market-replay-time-step'].forEach(x=>$(x).disabled=false);$('#liq-auto').checked=false;setLiquidityAuto();renderMarketReplay(await api(`/api/replay/state?run_id=${encodeURIComponent(marketReplayRun)}&cursor_order=0`));}
      else {setText('#backtest-replay-id',`${marketReplayRun} · ${marketReplaySymbol} · ${num(marketReplayEventCount)} eventos`);const manifest=status.manifest||{};setText('#backtest-data-diagnostic',`Recorte pronto: ${num(manifest.event_count)} eventos · ticks ${num(manifest.event_counts_by_type?.tick||0)} · snapshots ${num(manifest.event_counts_by_type?.book_snapshot||0)} · ${ms(manifest.first_event_receive_utc_ns)} a ${ms(manifest.last_event_receive_utc_ns)} · qualidade ${manifest.feed_completeness||'não validada'}.`);}
      return status;
    }catch(e){renderReplayJobProgress({status:'failed',error:e.message,progress:{phase:'failed'}},prefix);setText(statusSelector,`Replay indisponível: ${e.message}`);throw e;}
    finally{if(button)button.disabled=false;}
  }
  async function openMarketReplay(){
    const symbol=$('#book-symbol').value||'WINZ26',date=$('#market-replay-date').value||$('#book-date').value||nowDate();
    return prepareReplay(symbol,date,$('#market-replay-start').value,$('#market-replay-end').value,'#market');
  }
  function renderMarketReplay(data){
    liquidityData=data;marketReplayCursor=data.cursor_order;marketReplayEventCount=data.event_count;marketReplayMode=true;
    $('#market-mode-label').textContent='REPLAY';
    const max=Math.max(1,marketReplayEventCount-1);$('#market-replay-cursor').value=String(Math.round(marketReplayCursor/max*1000));
    drawLiquidity(data);renderLiquidityDocumentation(data);
    const q=data.quality||{},stamp=data.cursor_receive_utc_ns?new Date(data.cursor_receive_utc_ns/1e6).toLocaleString('pt-BR',{timeZone:'America/Sao_Paulo',hour12:false}):'sem timestamp de recepção';
    setText('#heatmap-meta',`${data.symbol||$('#book-symbol').value} · REPLAY · ${marketReplayCursor+1}/${marketReplayEventCount}`);
    setText('#market-replay-status',`REPLAY · ${marketReplayCursor+1}/${marketReplayEventCount} eventos · cursor ${stamp} BRT · base ${data.timeline_basis} · lacunas ${data.gaps?.length||0} · truncado ${q.ingestion_truncated?'sim':'não detectado no scan'} · completude do feed não validada.`);
    setText('#liquidity-quality',`REPLAY somente prefixo até evento ${marketReplayCursor}; sem acesso futuro. source_time_msc bruto, sem conversão. ${data.gaps?.length||0} lacunas locais observadas.`);
    if(location.hash==='#strategy'&&$('#strategy-mode').value==='REPLAY')loadStrategy();
    setText('#heatmap-note',`Índice ${data.run_id} · ${data.event_count} eventos selecionados · original sem alteração · duplicatas removidas: 0 · replay sobre recepção local, não hora de bolsa.`);
    if(location.hash==='#microstructure'&&$('#micro-mode').value==='REPLAY')loadMicrostructure();
  if(location.hash==='#intelligence'&&$('#int-mode').value==='REPLAY')loadIntelligence();
  if(location.hash==='#strategy'&&$('#strategy-mode').value==='REPLAY')loadStrategy();
  }
  async function advanceMarketReplay(mode,value){
    if(!marketReplayRun||marketReplayAdvancing)return;marketReplayAdvancing=true;
    try{
      const next=await api(`/api/replay/advance?run_id=${encodeURIComponent(marketReplayRun)}&cursor_order=${marketReplayCursor}&mode=${mode}&value=${value}`);
      renderMarketReplay(next);
      if(marketReplayCursor>=marketReplayEventCount-1)pauseMarketReplay();
    }catch(e){pauseMarketReplay();setText('#market-replay-status',`Avanço falhou: ${e.message}`);}
    finally{marketReplayAdvancing=false;}
  }
  async function rewindMarketReplay(){
    if(!marketReplayRun||marketReplayCursor<=0)return;
    pauseMarketReplay();
    try{renderMarketReplay(await api(`/api/replay/state?run_id=${encodeURIComponent(marketReplayRun)}&cursor_order=${marketReplayCursor-1}`));}
    catch(e){setText('#market-replay-status',`Reconstrução reversa falhou: ${e.message}`);}
  }
  function pauseMarketReplay(){marketReplayPlaying=false;if(marketReplayTimer)clearInterval(marketReplayTimer);marketReplayTimer=null;setText('#market-replay-play','▶ Reproduzir');}
  function toggleMarketReplay(){
    if(!marketReplayRun)return;
    if(marketReplayPlaying){pauseMarketReplay();return;}
    marketReplayPlaying=true;setText('#market-replay-play','❚❚ Pausar');
    marketReplayTimer=setInterval(()=>{
      const speed=Number($('#market-replay-speed').value)||1;
      advanceMarketReplay('time',Math.max(1,Math.round(250*speed)));
    },250);
  }
  function returnToLive(){
    pauseMarketReplay();marketReplayMode=false;marketReplayRun=null;marketReplaySymbol=null;$('#market-mode-label').textContent='LIVE';
    $('#market-replay-cursor').disabled=true;['#market-replay-play','#market-replay-back','#market-replay-event-step','#market-replay-time-step'].forEach(x=>$(x).disabled=true);
    $('#liq-auto').checked=true;setLiquidityAuto();setText('#market-replay-status','LIVE · fluxo separado do estado de replay.');loadBook(true);
  }
  function receivedNs(row){const n=Number(row?.received_utc_ns);return Number.isFinite(n)&&n>0?n:null;}
  function utcClock(ns){return ns?new Date(ns/1e6).toISOString().slice(11,23)+'Z':'—';}
  function renderBookSide(selector,levels,kind){
    const root=$(selector);root.replaceChildren();
    for(const row of (levels||[]).slice(0,10)){const line=document.createElement('div');line.className=`book-level ${kind}`;const price=document.createElement('span'),volume=document.createElement('span');price.textContent=num(row.price);volume.textContent=num(row.volume);line.append(price,volume);root.append(line);}
    if(!root.childElementCount){const line=document.createElement('small');line.textContent='Sem nível observado';root.append(line);}
  }
  function updateLiquidityMetrics(data,snapshots,trades){
    const book=snapshots.at(-1),trade=trades.at(-1);
    setText('#liq-spread',book?num(book.spread):'—');setText('#liq-imbalance',book?.book_imbalance==null?'—':num(book.book_imbalance));
    setText('#liq-ofi',book?.ofi_snapshot_proxy==null?'—':num(book.ofi_snapshot_proxy));setText('#liq-microprice',book?num(book.microprice):'—');
    setText('#liq-spread-delta',book?.spread_delta==null?'—':num(book.spread_delta));
    const proxies=book?.liquidity_size_change_proxies||{},sumProxy=key=>['bid','ask'].reduce((sum,side)=>sum+(Number(proxies[side]?.[key])||0),0);
    setText('#liq-replenishment',book?num(sumProxy('replenishment_proxy')):'—');setText('#liq-withdrawal',book?num(sumProxy('withdrawal_proxy')):'—');
    const signed=trades.map(row=>Number(row.signed_delta)||0),delta=data.mode==='REPLAY'?(Number(data.metrics?.volume_delta)||0):signed.slice(-100).reduce((sum,value)=>sum+value,0),cvd=data.mode==='REPLAY'?(Number(data.metrics?.cumulative_volume_delta)||0):signed.reduce((sum,value)=>sum+value,0);
    setText('#liq-delta',trades.length?num(delta):'—');setText('#liq-cvd',trades.length?num(cvd):'—');
    setText('#liq-side-spread',book?num(book.spread):'—');setText('#liq-book-time',book?utcClock(receivedNs(book)):'—');
    renderBookSide('#liq-asks',book?.asks,'ask');renderBookSide('#liq-bids',book?.bids,'bid');
    const byPrice=new Map();for(const row of trades){const key=String(row.price);byPrice.set(key,(byPrice.get(key)||0)+(Number(row.volume)||0));}
    drawVolumeProfile(data.metrics?.volume_profile||[]);
    const volumeBody=$('#liq-volume-price');volumeBody.replaceChildren();
    [...byPrice.entries()].sort((a,b)=>b[1]-a[1]).slice(0,12).forEach(([price,volume])=>{const tr=document.createElement('tr');appendCell(tr,num(price));appendCell(tr,num(volume));volumeBody.append(tr);});
    if(!volumeBody.childElementCount){const tr=document.createElement('tr');appendCell(tr,'Nenhum tick de negócio classificado nesta posição','empty-cell').colSpan=2;volumeBody.append(tr);}
    updateLiquidityPerformance(data);
  }
  function drawVolumeProfile(profile){
    const canvas=$('#liq-volume-profile'),rect=canvas.getBoundingClientRect(),dpr=window.devicePixelRatio||1,w=Math.max(1,rect.width),h=220;
    canvas.width=Math.round(w*dpr);canvas.height=Math.round(h*dpr);const c=canvas.getContext('2d');if(!c)return;
    c.setTransform(dpr,0,0,dpr,0,0);c.clearRect(0,0,w,h);c.fillStyle='#0b131b';c.fillRect(0,0,w,h);
    const rows=(profile||[]).slice().sort((a,b)=>Number(a.price)-Number(b.price));
    if(!rows.length){c.fillStyle='#8293a2';c.font='10px system-ui';c.fillText('Sem ticks de negócio observados nesta amostra.',10,24);return;}
    const max=Math.max(1,...rows.map(x=>Number(x.volume)||0)),rowH=Math.max(2,Math.min(15,(h-24)/rows.length));
    c.font='9px system-ui';c.textBaseline='middle';
    rows.forEach((row,index)=>{const y=12+index*rowH,volume=Number(row.volume)||0,barW=(w-70)*volume/max;c.fillStyle='#347da9';c.fillRect(54,y,barW,Math.max(1,rowH-1));c.fillStyle='#a9b9c7';c.fillText(num(row.price),4,y+rowH/2);});
  }
  function updateLiquidityPerformance(data){
    const impact=data.collector_impact_snapshot||{},resources=impact.host_resources||{},gpu=impact.gpu||{};
    const rows=[['Duração da análise',`${num(data.performance?.analysis_duration_ms)} ms`],['CPU do processo web',`${num(data.performance?.process_cpu_ms)} ms`],['Bytes lidos nesta chamada',bytes(data.performance?.bytes_read)],['Armazenamento das partições',bytes(data.performance?.source_partition_bytes)],['RSS máximo do processo',data.performance?.peak_rss_kib==null?'—':bytes(data.performance.peak_rss_kib*1024)],['FPS estimado do Canvas',lastFps==null?'medindo…':num(lastFps)],['Render Canvas',lastRenderMs==null?'—':`${num(lastRenderMs)} ms`],['Heap JS',performance.memory?.usedJSHeapSize?bytes(performance.memory.usedJSHeapSize):'não exposto pelo navegador'],['CPU / RAM host',resources.cpu_percent==null?'—':`${num(resources.cpu_percent)}% · ${bytes(resources.ram_used_bytes)}`],['Disco usado / livre',resources.disk_free_bytes==null?'—':`${bytes(resources.disk_used_bytes)} / ${bytes(resources.disk_free_bytes)}`],['Fila ponte / descartes EA',`${num(impact.bridge_queue_depth)} · ${num(impact.ea_discarded_events)}`],['GPU Canvas','não mensurável pela API web padrão'],['Impacto no coletor',impact.causality||'sem medição controlada']];
    const gpuText=gpu.available?gpu.name+' · '+num(gpu.utilization_percent)+'% sistema · '+bytes(gpu.memory_used_bytes)+' / '+bytes(gpu.memory_total_bytes):'n/d · nvidia-smi indisponível';
    rows.push(['GPU sistema · sem atribuição',gpuText]);
    const perf=$('#liq-performance');perf.replaceChildren();for(const [label,value] of rows){const line=document.createElement('div'),name=document.createElement('span'),val=document.createElement('b');name.textContent=label;val.textContent=value;line.append(name,val);perf.append(line);}
  }
  function renderLiquidityDocumentation(data){
    const root=$('#liq-formulas');root.replaceChildren();for(const [name,formula] of Object.entries(data.formulas||{})){const card=document.createElement('div'),title=document.createElement('b'),body=document.createElement('span');card.className='formula-item';title.textContent=name.replaceAll('_',' ');body.textContent=formula;card.append(title,body);root.append(card);}
    const list=$('#liq-limitations');list.replaceChildren();for(const item of (data.limitations||[])){const line=document.createElement('li');line.textContent=item;list.append(line);}
  }
  function drawLiquidity(data){
    const started=performance.now(),progress=data.mode==='REPLAY'?1:Number($('#liq-replay-position').value||1000)/1000;
    const all=[...(data.snapshots||[]),...(data.trades||[])].map(row=>({row,ns:receivedNs(row)})).filter(item=>item.ns!==null).sort((a,b)=>a.ns-b.ns||((a.row.collector_seq||0)-(b.row.collector_seq||0)));
    if(data.mode==='REPLAY'&&data.cursor_receive_utc_ns)all.push({row:{},ns:Number(data.cursor_receive_utc_ns)});
    if(!all.length){setText('#heatmap-note','Sem eventos com timestamp de recepção neste recorte; o timestamp original não será usado como substituto.');return;}
    const minNs=all[0].ns,maxNs=all.at(-1).ns,cursorNs=data.mode==='REPLAY'?Number(data.cursor_receive_utc_ns||maxNs):minNs+(maxNs-minNs)*progress;
    const timeZoom=Math.max(1,Number($('#liq-time-zoom').value)||1),priceZoom=Math.max(1,Number($('#liq-price-zoom').value)||1);
    const visibleDuration=(maxNs-minNs)/timeZoom,viewStart=Math.max(minNs,cursorNs-visibleDuration);
    const snapshots=(data.snapshots||[]).filter(row=>receivedNs(row)!==null&&receivedNs(row)<=cursorNs);
    const trades=(data.trades||[]).filter(row=>receivedNs(row)!==null&&receivedNs(row)<=cursorNs);
    const visibleSnapshots=snapshots.filter(row=>receivedNs(row)>=viewStart),visibleTrades=trades.filter(row=>receivedNs(row)>=viewStart);
    updateLiquidityMetrics(data,snapshots,trades);setText('#liq-replay-time',`${utcClock(viewStart)} → ${utcClock(cursorNs)} · UTC recepção`);
    const canvas=$('#heatmap'),rect=canvas.getBoundingClientRect(),dpr=window.devicePixelRatio||1,width=Math.max(700,rect.width),height=500;
    canvas.width=Math.round(width*dpr);canvas.height=Math.round(height*dpr);canvas.style.width=`${width}px`;canvas.style.height=`${height}px`;
    const c=canvas.getContext('2d');if(!c)return;c.setTransform(dpr,0,0,dpr,0,0);c.fillStyle='#0b131b';c.fillRect(0,0,width,height);
    const allPrices=[...visibleSnapshots.flatMap(s=>[...(s.bids||[]),...(s.asks||[])].map(x=>Number(x.price))),...visibleTrades.map(x=>Number(x.price))].filter(Number.isFinite);
    if(!allPrices.length){c.fillStyle='#91a1af';c.font='12px system-ui';c.fillText('Sem preços válidos no recorte selecionado.',20,35);return;}
    let pMin=Math.min(...allPrices),pMax=Math.max(...allPrices);if(pMin===pMax){pMin-=0.5;pMax+=0.5;}
    const latestTrade=visibleTrades.at(-1),latestSnapshot=visibleSnapshots.at(-1),bookMid=latestSnapshot?.bids?.length&&latestSnapshot?.asks?.length?(Number(latestSnapshot.bids[0].price)+Number(latestSnapshot.asks[0].price))/2:null;
    const center=latestTrade?Number(latestTrade.price):bookMid??(pMin+pMax)/2,visibleRange=(pMax-pMin)/priceZoom;
    pMin=center-visibleRange/2;pMax=center+visibleRange/2;const range=pMax-pMin;
    const left=72,top=18,right=16,bottom=42,plotW=width-left-right,plotH=height-top-bottom;
    const xOf=ns=>left+((ns-viewStart)/(cursorNs-viewStart||1))*plotW,yOf=price=>top+((pMax-price)/range)*plotH;
    c.strokeStyle='#23313d';c.fillStyle='#8798a8';c.font='10px system-ui';c.lineWidth=1;
    for(let i=0;i<=5;i++){const y=top+i*plotH/5,price=pMax-i*range/5;c.beginPath();c.moveTo(left,y);c.lineTo(width-right,y);c.stroke();c.fillText(num(price),6,y+3);}
    const visibleLevels=visibleSnapshots.flatMap(s=>[...(s.bids||[]),...(s.asks||[])]);
    const maxLevel=Math.max(1,...visibleLevels.map(x=>Number(x.volume)||0)),maxTrade=Math.max(1,...visibleTrades.map(x=>Number(x.volume)||0));
    const intensity=Number($('#heatmap-intensity').value||72)/100,cellW=Math.max(1.5,Math.min(7,plotW/Math.max(1,visibleSnapshots.length)*.65)),cellH=Math.max(2,Math.min(14,plotH/Math.max(18,allPrices.length)*.7));
    for(const snapshot of visibleSnapshots){const x=xOf(receivedNs(snapshot));for(const level of [...(snapshot.bids||[]).map(l=>({...l,side:'bid'})),...(snapshot.asks||[]).map(l=>({...l,side:'ask'}))]){
      if(Number(level.price)<pMin||Number(level.price)>pMax)continue;
      const volume=Number(level.volume)||0,alpha=.09+Math.min(.82,(volume/maxLevel)*intensity);c.globalAlpha=alpha;c.fillStyle=level.side==='bid'?'#42a8df':'#df8957';c.fillRect(x-cellW/2,yOf(Number(level.price))-cellH/2,cellW,cellH);c.globalAlpha=1;
    }}
    if(visibleTrades.length>1){c.strokeStyle='#eef5fb';c.globalAlpha=.8;c.lineWidth=1.3;c.beginPath();visibleTrades.forEach((row,index)=>{const x=xOf(receivedNs(row)),y=yOf(Number(row.price));index?c.lineTo(x,y):c.moveTo(x,y);});c.stroke();c.globalAlpha=1;}
    for(const row of visibleTrades){const price=Number(row.price);if(price<pMin||price>pMax)continue;const volume=Number(row.volume)||0,radius=2+Math.min(8,Math.sqrt(volume/maxTrade)*8);c.beginPath();c.arc(xOf(receivedNs(row)),yOf(price),radius,0,Math.PI*2);c.fillStyle=row.direction==='buy'?'#55d6a2':row.direction==='sell'?'#ef777d':'#e7b75b';c.globalAlpha=.72;c.fill();c.globalAlpha=1;}
    for(const gap of (data.gaps||[])){const a=Number(gap.from_received_utc_ns),b=Number(gap.to_received_utc_ns);if(b<=cursorNs&&b>=minNs&&a<=maxNs){const x1=xOf(Math.max(a,minNs)),x2=xOf(Math.min(b,cursorNs));c.fillStyle='rgba(231,183,91,.12)';c.fillRect(x1,top,Math.max(1,x2-x1),plotH);}}
    c.fillStyle='#a9b9c7';c.font='9px system-ui';c.fillText(`${utcClock(viewStart)} UTC recepção`,left,height-13);c.fillText(`${utcClock(cursorNs)} UTC recepção`,Math.max(left,width-right-115),height-13);
    c.fillStyle='#718393';c.fillText(`${visibleSnapshots.length} snapshots · ${visibleTrades.length} negócios · zoom ${timeZoom}× / ${priceZoom}× · sem carry-forward`,left,top+12);
    lastRenderMs=performance.now()-started;setText('#heatmap-title',`${data.symbol} · ${snapshots.length} estados MBP observados até o cursor`);probeCanvasFps();
  }
  function probeCanvasFps(){
    if(fpsProbeActive||document.hidden||location.hash!=='#heatmap')return;fpsProbeActive=true;let count=0;const start=performance.now();
    function frame(now){count++;if(now-start>=300){lastFps=count*1000/(now-start);if(liquidityData)updateLiquidityPerformance(liquidityData);fpsProbeActive=false;return;}requestAnimationFrame(frame);}
    requestAnimationFrame(frame);
  }
  function toggleLiquidityReplay(){
    liquidityPlaying=!liquidityPlaying;setText('#liq-play',liquidityPlaying?'❚❚ Pausar':'▶ Replay');
    if(liquidityPlayTimer)clearInterval(liquidityPlayTimer);
    if(liquidityPlaying)liquidityPlayTimer=setInterval(()=>{const slider=$('#liq-replay-position');let next=Number(slider.value)+8;if(next>1000)next=0;slider.value=String(next);if(liquidityData)drawLiquidity(liquidityData);},120);
  }

  const docs=[['Relatório consolidado Markdown','Relatório dinâmico com métricas e pendências','/audit/latest.md'],['Relatório consolidado JSON','Versão de máquina do contexto técnico','/audit/latest.json'],['Auditoria de market data','Histórico B3/MT5 e limitações','/audit/market-data'],['Auditoria detalhada CopyTicksRange','Evidências disponíveis para WINZ26 e o retorno 499','/audit/reports/deep-copyticksrange.md'],['Arquitetura atual','Componentes existentes e limites do transporte','/audit/architecture'],['Relatório de latência','Métricas internas sem atribuição à corretora','/audit/latency'],['Limitações dos dados','Campos indisponíveis e hipóteses abertas','/audit/limitations'],['Próximos passos','Sequência técnica registrada','/audit/next-steps']];
  function reportRow(name,desc,url){const row=document.createElement('div');row.className='report-row';const info=document.createElement('div'),b=document.createElement('b'),s=document.createElement('small'),a=document.createElement('a');b.textContent=name;s.textContent=desc;a.href=base && url.startsWith('/audit/') ? base+'/internal-audit/'+url.slice('/audit/'.length) : route(url);a.target='_blank';a.rel='noopener';a.textContent='Abrir ↗';info.append(b,s);row.append(info,a);return row;}
  async function loadReports(){
    const root=$('#reports-list');root.replaceChildren();for(const [name,desc,url] of docs)root.append(reportRow(name,desc,url));
    try{const j=await api('/audit/latest.json');$('#latest-json').textContent=JSON.stringify(j,null,2);}catch(e){setText('#latest-json',e.message);}
  }
  async function loadAI(){
    try{const x=await api('/audit/latest.json');const p=x.project||{},o=x.operational_status||{};setText('#ai-context',`Quant Scalping Engine ${p.version||'—'}\nAtualizado ${p.updated_at_utc||'—'}\nStatus da ponte: ${o.collector||'—'}\nTicks/s ${o.ticks_per_second??'—'} · book/s ${o.book_updates_per_second??'—'}\nPendências: ${(x.pending||[]).join('; ')}`);}catch(e){setText('#ai-context',e.message);}
    loadPrompts();
  }
  $('#prompt-form').addEventListener('submit',async e=>{
    e.preventDefault();const f=new FormData(e.currentTarget),body={objective:f.get('objective'),prompt:f.get('prompt'),status:f.get('status'),result:f.get('result')};
    try{const r=await api('/api/development/prompts',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});setText('#prompt-result',`Registro ${r.id} salvo localmente em ${r.recorded_at_utc}; conteúdo não executável.`);e.currentTarget.reset();loadPrompts();}
    catch(err){setText('#prompt-result',`Falha ao registrar: ${err.message}`);}
  });
  async function loadPrompts(){
    try{const x=await api('/api/development/prompts'),root=$('#prompt-list');root.replaceChildren();
      if(!x.entries.length){root.textContent='Nenhum prompt registrado.';return;}
      for(const e of x.entries.slice().reverse()){const row=document.createElement('details');row.className='report-row';const summary=document.createElement('summary'),b=document.createElement('b'),s=document.createElement('small'),prompt=document.createElement('pre'),result=document.createElement('pre');b.textContent=e.objective||'Tarefa';s.textContent=`${e.status} · ${e.recorded_at_utc} · ID ${e.id}`;summary.append(b,s);prompt.textContent=e.prompt||'';result.textContent=e.result||'';row.append(summary,prompt,result);root.append(row);}
    }catch(e){setText('#prompt-list',e.message);}
  }

  const modules=[
    ['Order Flow / OFI','Indicadores MBP experimentais existentes; qualidade do feed ainda não validada.','EXPERIMENTAL'],['Absorption Detector','Proxy experimental; não identifica intenção ou ordens individuais.','PROXY EXPERIMENTAL'],['Iceberg Probability','Não comprovado; feed observado sem MBO.','INDISPONÍVEL · SEM MBO'],['Market Regime','Classificação descritiva experimental, sem validação preditiva.','EXPERIMENTAL'],['Statistical / ML Engine','Pesquisa limitada existente; nenhum modelo treinado/calibrado.','SEM MODELO VALIDADO'],['Backtest / Replay','Implementados para simulação; dados disponíveis continuam parciais/não validados.','IMPLEMENTADO · DADOS NÃO ELEGÍVEIS'],['Slippage Analyzer','Hipóteses explícitas no simulador; execução real não medida.','CENÁRIOS SIMULADOS'],['Paper / Risk','Simulação local fail-closed; negociação financeira real desabilitada.','OBSERVAÇÃO · FEED BLOQUEADO']
  ];
  const fm=$('#future-modules');for(const [name,desc,status] of modules){const card=document.createElement('article');card.className='module-card';const b=document.createElement('b'),p=document.createElement('p'),s=document.createElement('span');b.textContent=name;p.textContent=desc;s.className='module-state';s.textContent=status;card.append(b,p,s);fm.append(card);}

  const pathView={'dashboard':'dashboard','quality':'quality','market':'market','b3':'b3','heatmap':'heatmap','microstructure':'microstructure','intelligence':'intelligence','strategy':'strategy','backtest':'backtest','paper':'paper','reports':'reports','ai':'ai','future':'future','indicators':'microstructure','chart':'market','bookmap':'heatmap','settings':'strategy','signals':'strategy','replay':'heatmap','paper-trading':'paper','diagnostics':'quality','algorithms':'intelligence','architecture':'reports','audit':'b3','tests':'reports','tasks':'ai'};
  const slug=base ? location.pathname.slice(base.length).split('/')[1] : '';
  const initial=(location.hash||`#${pathView[slug]||'dashboard'}`).slice(1);if($(`#view-${initial}`))switchView(initial);else switchView('dashboard');
  window.addEventListener('resize',()=>{if(state.marketRows.length)drawPrice(state.marketRows);});
})();
