(() => {
  const $ = (id) => document.getElementById(id);
  const NS = 'http://www.w3.org/2000/svg';
  const COR_PAPEL = { 'líder': '#e9b44c', candidato: '#7fa6d9', seguidor: '#5b606c' };
  const COR_MSG = { voto: '#7fa6d9', votou: '#79c07f', negado: '#c07979', anexar: '#e9b44c', batimento: '#6d727e', ok: '#6d727e' };
  const corTermo = (t) => `hsl(${(t * 67) % 360} 55% 62%)`;
  let estado = null;
  const pos = {};

  // ---------- Carregar o Go compilado para WebAssembly ----------
  const go = new Go();
  addEventListener('raft-pronto', () => { $('carregando').hidden = true; $('cena').hidden = false; iniciar(); });
  WebAssembly.instantiateStreaming(fetch('raft.wasm'), go.importObject)
    .then((r) => go.run(r.instance))
    .catch(() => { $('carregando').textContent = 'Não foi possível carregar o WebAssembly neste navegador.'; });

  function el(tag, attrs, pai) {
    const e = document.createElementNS(NS, tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (pai) pai.appendChild(e);
    return e;
  }

  function iniciar() {
    atualizar();
    setInterval(atualizar, 90);
    requestAnimationFrame(animar);
  }

  function atualizar() {
    estado = JSON.parse(raft.estado());
    // Listas vazias chegam do Go como null.
    estado.mensagens = estado.mensagens || [];
    estado.eventos = estado.eventos || [];
    estado.nos.forEach((n) => { n.log = n.log || []; n.dados = n.dados || {}; });
    desenharLogs();
    desenharLateral();
  }

  // ---------- Cena: nós em círculo e mensagens em trânsito ----------
  function animar() {
    const svg = $('cena');
    if (!estado) return requestAnimationFrame(animar);
    svg.innerHTML = '';
    const n = estado.nos.length, cx = 320, cy = 225, R = 170;
    estado.nos.forEach((no, i) => {
      const a = -Math.PI / 2 + (i * 2 * Math.PI) / n;
      pos[no.id] = [cx + R * Math.cos(a), cy + R * Math.sin(a)];
    });

    // Fundo da partição: os nós isolados ganham uma área tracejada.
    estado.nos.filter((no) => no.grupo === 1).forEach((no) => {
      const [x, y] = pos[no.id];
      el('circle', { cx: x, cy: y, r: 56, fill: 'none', stroke: '#e0614f', 'stroke-dasharray': '5 5', opacity: 0.7 }, svg);
    });

    // Mensagens.
    const agora = Date.now();
    estado.mensagens.forEach((m) => {
      const p = (agora - m.inicio) / Math.max(1, m.dur);
      if (p < 0 || p > 1 || !pos[m.de] || !pos[m.para]) return;
      const [x0, y0] = pos[m.de], [x1, y1] = pos[m.para];
      const e = 1 - Math.pow(1 - p, 2);
      el('line', { x1: x0, y1: y0, x2: x1, y2: y1, stroke: COR_MSG[m.tipo] || '#888', 'stroke-opacity': 0.08 }, svg);
      el('circle', { cx: x0 + (x1 - x0) * e, cy: y0 + (y1 - y0) * e, r: m.tipo === 'batimento' || m.tipo === 'ok' ? 4 : 6, fill: COR_MSG[m.tipo] || '#888' }, svg);
    });

    // Nós.
    estado.nos.forEach((no) => {
      const [x, y] = pos[no.id];
      const g = el('g', { style: 'cursor:pointer' }, svg);
      g.addEventListener('click', () => (no.vivo ? raft.derrubar(no.id) : raft.religar(no.id)));
      const cor = no.vivo ? COR_PAPEL[no.papel] : '#e0614f';
      if (no.vivo && no.papel === 'líder') el('circle', { cx: x, cy: y, r: 46, fill: cor, opacity: 0.12 }, g);
      el('circle', { cx: x, cy: y, r: 36, fill: '#15171c', stroke: cor, 'stroke-width': 3, opacity: no.vivo ? 1 : 0.55 }, g);
      const t1 = el('text', { x, y: y - 3, 'text-anchor': 'middle', fill: '#e8e6e1', 'font-size': 18, 'font-weight': 600, 'font-family': 'Inter, sans-serif' }, g);
      t1.textContent = 'Nó ' + no.id;
      const t2 = el('text', { x, y: y + 15, 'text-anchor': 'middle', fill: '#8b8f99', 'font-size': 11, 'font-family': 'JetBrains Mono, monospace' }, g);
      t2.textContent = no.vivo ? `termo ${no.termo}` : 'caiu';
      const t3 = el('text', { x, y: y + (y > cy ? 58 : -48), 'text-anchor': 'middle', fill: cor, 'font-size': 12, 'font-family': 'Inter, sans-serif' }, g);
      t3.textContent = no.vivo ? no.papel : '';
    });
    requestAnimationFrame(animar);
  }

  // ---------- Logs ----------
  function desenharLogs() {
    const max = 30;
    $('linhas').innerHTML = estado.nos.map((no) => {
      const ini = Math.max(0, no.log.length - max);
      const ent = no.log.slice(ini).map((e, j) => {
        const idx = ini + j + 1;
        const conf = idx <= no.commit;
        return `<i class="${conf ? '' : 'pend'}" style="background:${corTermo(e.termo)};border-color:${corTermo(e.termo)}" title="índice ${idx}, termo ${e.termo}">${e.termo}</i>`;
      }).join('');
      return `<div class="linha"><span style="color:${no.vivo ? COR_PAPEL[no.papel] : '#e0614f'}">Nó ${no.id}</span><div class="ent">${ent}</div><small>commit ${no.commit}</small></div>`;
    }).join('');
  }

  function desenharLateral() {
    const lider = estado.nos.find((n) => n.id === estado.lider);
    const dados = lider ? Object.entries(lider.dados).sort() : [];
    $('dados').innerHTML = dados.length ? dados.map(([k, v]) => `<tr><td>${esc(k)}</td><td>${esc(v)}</td></tr>`).join('') : '<tr><td colspan="2" style="width:auto">Nenhum dado ainda.</td></tr>';
    const ev = estado.eventos.slice().reverse().map((e) => `<li>${esc(e)}</li>`).join('');
    if ($('eventos').innerHTML !== ev) $('eventos').innerHTML = ev;
  }
  const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

  // ---------- Controles ----------
  const lider = () => estado && estado.lider;
  $('bDerrubar').onclick = () => lider() && raft.derrubar(lider());
  $('bIsolar').onclick = () => lider() && raft.particionar(lider());
  $('bDividir').onclick = () => raft.particionar(1, 2);
  $('bCurar').onclick = () => raft.curar();
  $('bReligar').onclick = () => estado.nos.forEach((n) => !n.vivo && raft.religar(n.id));

  function cliente(promessa, inicio, ok) {
    const t0 = performance.now();
    $('saida').textContent = inicio;
    promessa.then((v) => { $('saida').textContent = ok(v) + ` (${Math.round(performance.now() - t0)} ms)`; })
      .catch((e) => { $('saida').textContent = 'Falhou: ' + e; });
  }
  $('form').addEventListener('submit', (e) => {
    e.preventDefault();
    const k = $('chave').value.trim(), v = $('valor').value;
    if (!k) return;
    cliente(raft.escrever(k, v), 'Enviando ao líder e esperando a maioria confirmar…', () => `Confirmado: ${k} = ${v}`);
  });
  $('bLer').onclick = () => {
    const k = $('chave').value.trim();
    if (!k) return;
    cliente(raft.ler(k), 'Lendo pelo log (leitura linearizável)…', (v) => (v === '' ? `${k} não existe` : `${k} = ${v}`));
  };
})();
