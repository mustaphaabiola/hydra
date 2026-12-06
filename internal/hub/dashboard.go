package hub

import (
	"net/http"
)

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(dashboardHTML))
}

const dashboardHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Hydra Fleet Dashboard &amp; Intervention Inbox</title>
<style>
  :root { color-scheme: dark; --bg:#0d1117; --card:#161b22; --border:#30363d; --text:#e6edf3; --muted:#8b949e; --ok:#3fb950; --warn:#d29922; --err:#f85149; --accent:#58a6ff; }
  body { margin:0; font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace; background:var(--bg); color:var(--text); }
  header { display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; padding:12px 20px; border-bottom:1px solid var(--border); background:var(--card); }
  main { display:grid; grid-template-columns:repeat(auto-fit,minmax(400px,1fr)); gap:16px; padding:16px 20px; }
  section { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:14px; overflow:auto; max-height:520px; }
  section.wide { grid-column: 1 / -1; }
  section.inbox-active { border-color: var(--err); }
  h2 { margin:0 0 10px; font-size:13px; color:var(--accent); text-transform:uppercase; letter-spacing:.05em; display:flex; justify-content:space-between; align-items:center; }
  .badge { background:#21262d; border:1px solid var(--border); border-radius:99px; padding:1px 8px; font-size:11px; color:var(--text); }
  .badge.crit { background:rgba(248,81,73,.18); border-color:var(--err); color:var(--err); }
  table { width:100%; border-collapse:collapse; font-size:12px; }
  th, td { text-align:left; padding:6px 8px; border-bottom:1px solid var(--border); vertical-align:top; }
  .pill { display:inline-block; padding:1px 6px; border-radius:99px; font-size:11px; border:1px solid var(--border); }
  .ONLINE,.MERGED,.APPROVED,.ACCEPTED,.success,.medium { color:var(--ok); border-color:var(--ok); }
  .BUSY,.RUNNING,.CI_PENDING,.NEEDS_INPUT,.pending,.high,.PROPOSED { color:var(--warn); border-color:var(--warn); }
  .COOLDOWN,.FAILED,.PAUSED,.failure,.error,.critical { color:var(--err); border-color:var(--err); }
  button { background:#21262d; color:var(--text); border:1px solid var(--border); border-radius:4px; padding:3px 8px; cursor:pointer; font:inherit; font-size:11px; margin:0 4px 4px 0; }
  button:hover { border-color:var(--accent); }
  input { background:var(--bg); color:var(--text); border:1px solid var(--border); border-radius:4px; padding:4px 8px; font:inherit; font-size:12px; }
  pre { margin:0; white-space:pre-wrap; font-size:11px; color:var(--muted); }
  dialog { background:var(--card); color:var(--text); border:1px solid var(--border); border-radius:8px; max-width:760px; width:90%; max-height:80vh; overflow:auto; }
  dialog::backdrop { background:rgba(0,0,0,.65); }
</style>
</head>
<body>
<header>
  <div>
    <strong>HYDRA CONTROL PLANE</strong>
    <span id="live" class="pill" style="margin-left:8px">POLL</span>
    <span id="meta" style="color:var(--muted);margin-left:12px"></span>
  </div>
  <div>
    <input id="tok" type="password" placeholder="HYDRA_TOKEN" style="width:200px">
    <button onclick="saveTok()">Connect</button>
    <button onclick="refresh()">Refresh</button>
  </div>
</header>
<main>
  <section id="inbox-sec" class="wide">
    <h2>Intervention Inbox <span id="inbox-badge" class="badge">0</span></h2>
    <table id="inbox"><thead><tr><th>Severity</th><th>Task</th><th>Category</th><th>Reason</th><th>Actions</th></tr></thead><tbody></tbody></table>
  </section>
  <section>
    <h2>Fleet Workers &amp; Capacity</h2>
    <table id="workers"><thead><tr><th>Worker</th><th>Status</th><th>Model / Tier</th><th>Tokens / Spend</th><th>Actions</th></tr></thead><tbody></tbody></table>
  </section>
  <section>
    <h2>Tasks, Review &amp; Deployments</h2>
    <table id="tasks"><thead><tr><th>Task</th><th>State</th><th>Worker / SHA / Rev</th><th>Deploy</th><th>Actions</th></tr></thead><tbody></tbody></table>
  </section>
  <section>
    <h2>File Reservations &amp; Collisions</h2>
    <table id="collisions"><thead><tr><th>Collision</th><th>Path</th><th>Tasks</th></tr></thead><tbody></tbody></table>
    <table id="locks" style="margin-top:10px"><thead><tr><th>Reserved Path</th><th>Task</th><th>Worker</th></tr></thead><tbody></tbody></table>
  </section>
  <section>
    <h2>Peer Messages &amp; ADRs</h2>
    <table id="msgs"><thead><tr><th>ID</th><th>Route</th><th>Body</th><th>ACK</th></tr></thead><tbody></tbody></table>
    <h2 style="margin-top:14px">Architectural Decisions</h2>
    <table id="adrs"><thead><tr><th>Key</th><th>Status</th><th>Decision</th></tr></thead><tbody></tbody></table>
  </section>
  <section class="wide">
    <h2>.vibe/AGENTS.md (Minified Context)</h2>
    <pre id="agentsmd">Loading...</pre>
  </section>
</main>
<dialog id="modal">
  <h2 id="modal-title">Transcript</h2>
  <pre id="modal-body"></pre>
  <div style="margin-top:12px;text-align:right"><button onclick="document.getElementById('modal').close()">Close</button></div>
</dialog>
<script>
const tokEl = document.getElementById('tok');
tokEl.value = localStorage.getItem('hydra_token') || '';
let sse = null;
function saveTok(){ localStorage.setItem('hydra_token', tokEl.value.trim()); connectSSE(); refresh(); }
async function api(path, opts={}){
  const h = Object.assign({'Content-Type':'application/json'}, opts.headers||{});
  if(tokEl.value.trim()) h['Authorization'] = 'Bearer ' + tokEl.value.trim();
  const r = await fetch(path, Object.assign({}, opts, {headers:h}));
  if(!r.ok) throw new Error(await r.text());
  const ct = r.headers.get('content-type')||'';
  return ct.includes('json') ? r.json() : r.text();
}
async function act(path, body){ try { await api(path, {method:'POST', body: body ? JSON.stringify(body) : undefined}); refresh(); } catch(e){ alert(e.message); } }
async function switchModel(id){ const m = prompt('New model slug for '+id+':'); if(m!==null) act('/api/v1/workers/'+id+'/config', {model:m}); }
async function intervene(id, action){ const msg = prompt((action==='answer'?'Answer NEEDS_INPUT':'Steer message')+' for '+id+':'); if(msg) act('/api/v1/tasks/'+id+'/intervene', {action:action||'steer', message:msg}); }
async function handoff(id){ const tags = prompt('Target provider/tags (comma-separated, e.g. codex or claude):'); if(!tags) return; const note = prompt('Optional handoff note:')||''; act('/api/v1/tasks/'+id+'/handoff-provider', {target_tags:tags.split(',').map(s=>s.trim()).filter(Boolean), note:note}); }
async function viewTranscript(id){
  try {
    const data = await api('/api/v1/tasks/'+id+'/transcript');
    document.getElementById('modal-title').textContent = 'Transcript: ' + id;
    document.getElementById('modal-body').textContent = (data.transcript||[]).map(e => '['+e.provider+'/'+e.role+'] '+e.content).join('\n\n') || '(empty)';
    document.getElementById('modal').showModal();
  } catch(e){ alert(e.message); }
}
function fmtTok(n){ if(!n) return '0'; if(n>=1e6) return (n/1e6).toFixed(1)+'M'; if(n>=1e3) return (n/1e3).toFixed(1)+'k'; return String(n); }
function esc(s){ return String(s||'').replace(/[&<>]/g, c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }
function connectSSE(){
  if(sse){ sse.close(); sse = null; }
  const tok = tokEl.value.trim();
  const url = '/api/v1/events/stream' + (tok ? '?token='+encodeURIComponent(tok) : '');
  try {
    sse = new EventSource(url);
    sse.addEventListener('connected', () => { const el = document.getElementById('live'); el.textContent='LIVE SSE'; el.className='pill ONLINE'; });
    sse.addEventListener('update', () => refresh());
    sse.onerror = () => { const el = document.getElementById('live'); el.textContent='POLL'; el.className='pill'; };
  } catch(_){}
}
async function refresh(){
  try {
    const snap = await api('/api/v1/vibe/snapshot');
    const c = snap.config || {};
    const totTok = (c.input_tokens||0) + (c.output_tokens||0);
    document.getElementById('meta').textContent = (c.repo||'no-repo') +
      ' | spend $' + (c.spent_usd||0).toFixed(2) + (c.max_spend_usd ? '/$'+c.max_spend_usd.toFixed(2) : '') +
      ' | tokens ' + fmtTok(totTok) + (c.max_tokens ? '/'+fmtTok(c.max_tokens) : '') +
      (c.fallback_order && c.fallback_order.length ? ' | fallback: '+c.fallback_order.join('>') : '');

    const inbox = snap.inbox || [];
    const badge = document.getElementById('inbox-badge');
    badge.textContent = String(inbox.length);
    badge.className = inbox.length > 0 ? 'badge crit' : 'badge';
    document.getElementById('inbox-sec').className = inbox.length > 0 ? 'wide inbox-active' : 'wide';
    document.querySelector('#inbox tbody').innerHTML = inbox.map(it =>
      '<tr><td><span class="pill '+esc(it.severity)+'">'+esc(it.severity)+'</span></td>'+
      '<td><strong>'+esc(it.task_id)+'</strong><br><span style="color:var(--muted)">'+esc(it.title)+'</span></td>'+
      '<td><span class="pill '+esc(it.state)+'">'+esc(it.category)+'</span></td>'+
      '<td>'+esc(it.reason)+'</td>'+
      '<td>'+
      (it.category==='needs_input'||it.category==='review_limit'||it.category==='ci_limit' ? '<button onclick="intervene(\''+esc(it.task_id)+'\',\'answer\')">Answer</button>' : '')+
      (it.category==='awaiting_merge' ? '<button onclick="act(\'/api/v1/tasks/'+esc(it.task_id)+'/intervene\',{action:\'approve\'})">Approve &amp; Merge</button>' : '')+
      '<button onclick="handoff(\''+esc(it.task_id)+'\')">Handoff</button>'+
      '<button onclick="act(\'/api/v1/tasks/'+esc(it.task_id)+'/intervene\',{action:\'retry\'})">Retry</button>'+
      '<button onclick="viewTranscript(\''+esc(it.task_id)+'\')">Transcript</button>'+
      '</td></tr>'
    ).join('') || '<tr><td colspan="5" style="color:var(--muted)">Inbox clear — no tasks need intervention</td></tr>';

    document.querySelector('#workers tbody').innerHTML = (snap.workers||[]).map(w =>
      '<tr><td><strong>'+esc(w.worker_id)+'</strong><br><span style="color:var(--muted)">'+esc((w.tags||[]).join(','))+'</span></td>'+
      '<td><span class="pill '+esc(w.status)+'">'+esc(w.status)+'</span>'+(w.cooldown_count?'<br><span style="color:var(--muted)">cd:'+w.cooldown_count+'</span>':'')+'</td>'+
      '<td>'+esc(w.model||'default')+'<br><span style="color:var(--muted)">'+esc(w.subscription_tier||w.profile||'')+'</span></td>'+
      '<td>'+fmtTok((w.input_tokens||0)+(w.output_tokens||0))+(w.max_tokens?'/'+fmtTok(w.max_tokens):'')+'<br>$'+(w.spent_usd||0).toFixed(2)+'</td>'+
      '<td><button onclick="act(\'/api/v1/workers/'+esc(w.worker_id)+'/'+(w.status==='PAUSED'?'resume':'pause')+'\')">'+(w.status==='PAUSED'?'Resume':'Pause')+'</button>'+
      '<button onclick="switchModel(\''+esc(w.worker_id)+'\')">Model</button>'+
      '<button onclick="act(\'/api/v1/workers/'+esc(w.worker_id)+'/wake\')">Wake</button></td></tr>'
    ).join('');

    document.querySelector('#tasks tbody').innerHTML = (snap.tasks||[]).slice(0,25).map(t =>
      '<tr><td><strong>'+esc(t.task_id)+'</strong>'+(t.priority?' [P'+t.priority+']':'')+'<br><span style="color:var(--muted)">'+esc(t.title)+'</span></td>'+
      '<td><span class="pill '+esc(t.state)+'">'+esc(t.state)+'</span></td>'+
      '<td>'+esc(t.assigned_worker_id||'-')+'<br><span style="color:var(--muted)">'+esc((t.last_commit_sha||'').slice(0,8))+(t.review_status?' rev:'+esc(t.review_status):'')+'</span></td>'+
      '<td><span class="pill '+esc(t.deployment_status||'')+'">'+esc(t.deployment_status||'-')+'</span></td>'+
      '<td><button onclick="intervene(\''+esc(t.task_id)+'\',\'steer\')">Steer</button><button onclick="handoff(\''+esc(t.task_id)+'\')">Handoff</button><button onclick="viewTranscript(\''+esc(t.task_id)+'\')">Transcript</button></td></tr>'
    ).join('');

    document.querySelector('#collisions tbody').innerHTML = (snap.collisions||[]).map(col =>
      '<tr><td><span class="pill critical">'+esc(col.kind)+'</span></td><td>'+esc(col.path)+'</td><td>'+esc(col.task_a)+' &harr; '+esc(col.task_b)+'</td></tr>'
    ).join('') || '<tr><td colspan="3" style="color:var(--muted)">No active file collisions</td></tr>';

    document.querySelector('#locks tbody').innerHTML = (snap.reservations||[]).map(r =>
      '<tr><td>'+esc(r.path)+'</td><td>'+esc(r.task_id)+'</td><td>'+esc(r.worker_id)+'</td></tr>'
    ).join('') || '<tr><td colspan="3" style="color:var(--muted)">No active file reservations</td></tr>';

    document.querySelector('#msgs tbody').innerHTML = (snap.messages||[]).slice(0,10).map(m =>
      '<tr><td>#'+m.id+'</td><td>'+esc(m.from)+' &rarr; '+esc(m.to)+'</td><td>'+esc(m.body)+'</td><td>'+(m.consumed_at?'✓ '+esc(m.consumed_by):'<button onclick="act(\'/api/v1/vibe/messages/'+m.id+'/ack\',{consumer:\'human\'})">ACK</button>')+'</td></tr>'
    ).join('') || '<tr><td colspan="4" style="color:var(--muted)">No peer messages</td></tr>';

    const adrs = (snap.knowledge||[]).filter(k => k.category==='decision'||k.category==='architecture');
    document.querySelector('#adrs tbody').innerHTML = adrs.map(k =>
      '<tr><td><strong>'+esc(k.key)+'</strong></td><td><span class="pill '+esc(k.status||'ACCEPTED')+'">'+esc(k.status||'ACCEPTED')+'</span></td><td>'+esc(k.value)+'</td></tr>'
    ).join('') || '<tr><td colspan="3" style="color:var(--muted)">No architectural decisions recorded</td></tr>';

    document.getElementById('agentsmd').textContent = await api('/api/v1/vibe/agents.md');
  } catch(e) {
    document.getElementById('meta').textContent = 'Auth required or Hub unreachable';
  }
}
connectSSE();
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>`
