(() => {
  const $ = (id) => document.getElementById(id);
  const NS = 'http://www.w3.org/2000/svg';
  // Cores das mensagens no tom do site.
  const CORES = {
    claro: { voto: '#8f86d9', votou: '#5aa06a', negado: '#d4604e', anexar: '#1d1d22', batimento: '#b9b3e6', ok: '#cfcbe6' },
    escuro: { voto: '#a79ff0', votou: '#7cc48d', negado: '#f08672', anexar: '#ffffff', batimento: '#8d85d6', ok: '#5f5a94' },
  };
  const raiz = document.documentElement;
  let COR_MSG = CORES[raiz.dataset.modo === 'escuro' ? 'escuro' : 'claro'];
  $('modo').onclick = () => {
    const escuro = raiz.dataset.modo !== 'escuro';
    if (escuro) raiz.dataset.modo = 'escuro'; else delete raiz.dataset.modo;
    COR_MSG = CORES[escuro ? 'escuro' : 'claro'];
    try { localStorage.setItem('modo', escuro ? 'escuro' : 'claro'); } catch { /* sem armazenamento */ }
  };
  const corTermo = (t) => `hsl(${248 + ((t * 37) % 70)} ${42 + (t % 3) * 8}% ${48 + (t % 4) * 6}%)`;
  let estado = null;

  // ---------- Carregar o Go compilado para WebAssembly ----------
  const go = new Go();
  addEventListener('raft-pronto', () => { $('carregando').hidden = true; $('app').hidden = false; iniciar(); });
  WebAssembly.instantiateStreaming(fetch('raft.wasm'), go.importObject)
    .then((r) => go.run(r.instance))
    .catch(() => { $('carregando').textContent = 'Não foi possível carregar o WebAssembly neste navegador.'; });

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
    desenharNos();
    desenharLogs();
    desenharLateral();
  }

  // ---------- Cartões dos nós ----------
  function desenharNos() {
    const box = $('nos');
    if (box.children.length !== estado.nos.length) {
      box.innerHTML = estado.nos.map((n) => `<div class="no" data-id="${n.id}"><small></small><b>Nó ${n.id}</b><div class="t"></div></div>`).join('');
      box.querySelectorAll('.no').forEach((el) => el.addEventListener('click', () => {
        const n = estado.nos.find((x) => x.id === +el.dataset.id);
        n.vivo ? raft.derrubar(n.id) : raft.religar(n.id);
      }));
    }
    estado.nos.forEach((n, i) => {
      const el = box.children[i];
      const classe = !n.vivo ? 'caiu' : n.papel === 'líder' ? 'lider' : n.papel === 'candidato' ? 'candidato' : '';
      el.className = 'no ' + classe + (n.vivo && n.grupo === 1 ? ' isolado' : '');
      el.querySelector('small').textContent = !n.vivo ? 'Fora do ar' : n.grupo === 1 ? `${n.papel} · isolado` : n.papel;
      el.querySelector('.t').textContent = n.vivo ? `termo ${n.termo} · commit ${n.commit}` : 'clique para religar';
    });
  }

  // ---------- Mensagens viajando entre os cartões ----------
  function centro(id) {
    const el = $('nos').querySelector(`[data-id="${id}"]`), base = $('fios').getBoundingClientRect();
    if (!el) return null;
    const r = el.getBoundingClientRect();
    return [r.left + r.width / 2 - base.left, r.top - base.top];
  }
  function animar() {
    const svg = $('fios');
    svg.innerHTML = '';
    const agora = Date.now();
    estado.mensagens.forEach((m) => {
      const p = (agora - m.inicio) / Math.max(1, m.dur);
      if (p < 0 || p > 1) return;
      const a = centro(m.de), b = centro(m.para);
      if (!a || !b) return;
      // Arco acima dos cartões: quanto mais longe, mais alto.
      const altura = 26 + Math.abs(b[0] - a[0]) * 0.18;
      const cx = (a[0] + b[0]) / 2, cy = Math.min(a[1], b[1]) - altura;
      const e = 1 - Math.pow(1 - p, 2), t = 1 - e;
      const x = t * t * a[0] + 2 * t * e * cx + e * e * b[0];
      const y = t * t * a[1] + 2 * t * e * cy + e * e * b[1];
      const arco = document.createElementNS(NS, 'path');
      arco.setAttribute('d', `M${a[0]},${a[1]} Q${cx},${cy} ${b[0]},${b[1]}`);
      arco.setAttribute('fill', 'none');
      arco.setAttribute('stroke', COR_MSG[m.tipo] || '#aaa');
      arco.setAttribute('stroke-opacity', '0.18');
      svg.appendChild(arco);
      const c = document.createElementNS(NS, 'circle');
      c.setAttribute('cx', x); c.setAttribute('cy', y);
      c.setAttribute('r', m.tipo === 'batimento' || m.tipo === 'ok' ? 4 : 6);
      c.setAttribute('fill', COR_MSG[m.tipo] || '#aaa');
      svg.appendChild(c);
    });
    requestAnimationFrame(animar);
  }

  // ---------- Logs ----------
  function desenharLogs() {
    const max = 28;
    $('linhas').innerHTML = estado.nos.map((no) => {
      const ini = Math.max(0, no.log.length - max);
      const ent = no.log.slice(ini).map((e, j) => {
        const idx = ini + j + 1, cor = corTermo(e.termo);
        return `<i class="${idx <= no.commit ? '' : 'pend'}" style="background:${cor};border-color:${cor}" title="índice ${idx}, termo ${e.termo}">${e.termo}</i>`;
      }).join('');
      return `<div class="linha"><span>Nó ${no.id}</span><div class="ent">${ent}</div><small>commit ${no.commit}</small></div>`;
    }).join('');
  }

  function desenharLateral() {
    const lider = estado.nos.find((n) => n.id === estado.lider);
    const dados = lider ? Object.entries(lider.dados).sort() : [];
    $('dados').innerHTML = dados.length ? dados.map(([k, v]) => `<tr><td>${esc(k)}</td><td>${esc(v)}</td></tr>`).join('') : '<tr><td colspan="2" style="width:auto">Nenhum dado ainda.</td></tr>';
    const ev = estado.eventos.slice().reverse().map((e) => {
      const [hora, ...resto] = e.split(' · ');
      return `<li><time>${esc(hora)}</time>${esc(resto.join(' · '))}</li>`;
    }).join('');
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
