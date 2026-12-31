# Mudanças

Todas as versões do projeto, da mais nova para a mais antiga.

## A seguir

- `PUT /kv/chave?vence=30s` grava uma chave que some sozinha ([decisão 17](docs/decisoes/0017-chaves-que-vencem.md)). **Atualize todos os nós antes de usar:** um nó da 1.5.0 ignoraria o prazo.
- `GET /kv?prefixo=` e `GET /kv?de=&ate=` listam chaves em ordem, por páginas, também pelo roteador.
- Teste semanal com o [Jepsen](https://jepsen.io) contra os programas de verdade ([decisão 18](docs/decisoes/0018-jepsen.md)).

## 1.5.0 — 30/12/2026

- Transações entre grupos, com `POST /transacao` no roteador ([decisão 14](docs/decisoes/0014-transacoes.md)).
- `GET /metrics` no formato do Prometheus e `GET /painel` com a saúde do cluster ([decisão 15](docs/decisoes/0015-metricas.md)).
- Modelos em TLA+ do Raft e das transações, conferidos a cada mudança ([decisão 16](docs/decisoes/0016-tla.md)).
- Chaves divididas entre vários clusters, com `cmd/roteador` e faixas que mudam de grupo com o banco no ar ([decisão 12](docs/decisoes/0012-divisao-em-grupos.md)).
- `GET /mudancas`, `GET /retrato` e `cmd/espelho`, para outros sistemas acompanharem cada escrita ([decisão 13](docs/decisoes/0013-publicar-mudancas.md)).
- **Correção:** `-pares` com o mesmo nó duas vezes, com o próprio nó ou com identificador menor que 1 era aceito, e a conta da maioria saía errada. Agora o nó não liga e diz o motivo.
- **Segurança:** TLS 1.3 com os dois lados identificados (`-certs`). O certificado diz qual nó está falando, e um nó não consegue se passar por outro. `kvnode certs` cria e cancela certificados ([decisão 11](docs/decisoes/0011-certificados.md)).
- **Correção de segurança do Raft:** com o disco falhando, um nó confirmava entradas, votos e fotografias que não tinha gravado. Agora recusa e o processo para.
- **Correção:** valores acima de 1 MB eram cortados e a resposta era 200; agora é 413. Um envio interrompido gravava a metade que chegou; agora não grava nada.
- **Correção:** valores binários voltavam trocados. Agora são guardados byte a byte.
- **Correção:** um nó atrasado nunca alcançava os outros quando os valores eram grandes, porque o lote passava do limite de quem recebia.
- Pré-votação, e líder que se afasta sem a maioria ([decisão 10](docs/decisoes/0010-pre-votacao.md)).
- Log em disco só com acréscimos e soma de verificação ([decisão 9](docs/decisoes/0009-log-anexado.md)). Dados da versão anterior são convertidos ao ligar.
- O líder limita quanto está em trânsito para cada nó. No cluster simulado com 64 clientes, a vazão de escrita subiu 41% com 3 nós e 54% com 5; com 1 a 4 clientes, cada escrita ficou até 1 ms mais lenta.
- `GET /saude`, prazos no servidor HTTP e desligamento que termina os pedidos em andamento.
- Acessibilidade: a página passa no axe (WCAG 2.1 AA) no celular e no computador, no claro e no escuro, e o CI barra qualquer problema novo.
- Os campos do cliente têm nome, e a lista de eventos pode ser percorrida pelo teclado.

## 1.4.0 — 23/12/2026

- Entrada e saída de nós pelo servidor HTTP, com o cluster rodando: `POST /membros`, `DELETE /membros/{id}` e `GET /membros`. Exige o segredo do cluster.
- Os endereços dos nós vão no log e na fotografia. Um nó novo começa com `-entrar`, sem lista de pares.
- Testes com servidores HTTP de verdade: um nó entra, o líder sai, e os que ficam reiniciam sem perder dados nem endereços.

## 1.3.1 — 23/12/2026

- Corrige uma condição de corrida no simulador: consultar a situação dos nós enquanto um deles era religado lia o nó sem a trava. O teste novo, `TestConsultaDuranteQuedas`, repete essa situação.
- GIF do README refeito, com versões para o modo claro e o escuro.

## 1.3.0 — 23/12/2026

- Modo escuro na demonstração, com um botão para alternar. A escolha vale também para o portfólio.
- Mudança de membros com o cluster rodando (um nó por vez): `MudarMembros`, `Config.Entrar` para nós novos e `AdicionarNo`/`RemoverNo` no simulador.
- Testes que trocam o cluster inteiro sem parar de escrever e conferem a linearizabilidade durante as mudanças.

## 1.2.0 — 22/12/2026

- Verificador de linearizabilidade (`lin/`) e teste com clientes concorrentes, partições e quedas.
- Pedidos com cliente e número de sequência: tentativas repetidas não são aplicadas duas vezes.
- Medição de vazão e latência (`cmd/bench`) com gráfico no README.

## 1.1.0 — 22/12/2026

- Leituras por ReadIndex, sem gravar no log.
- Compactação do log com fotografias e envio da fotografia a seguidores atrasados.
- Três testes novos: compactação com um nó fora do ar, leitura que não grava no log e líder isolado que recusa leituras.

## 1.0.0 — 22/12/2026

Primeira versão estável.

- Raft implementado do zero em Go: eleição de líder, replicação do log, confirmação por maioria do termo atual.
- Leituras linearizáveis, passando pelo log.
- Gravação em disco atômica com fsync.
- Rede simulada para testar quedas e partições; testes rodam com o detector de corrida.
- Demonstração no navegador com o código real compilado para WebAssembly.
- Cobertura de 90%.
