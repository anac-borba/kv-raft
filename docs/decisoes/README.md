# Decisões técnicas

Registro das principais escolhas do projeto, no formato de ADR (Architecture Decision Record): o contexto, o que foi decidido, as alternativas e as consequências.

1. [Raft em vez de Paxos](0001-raft.md)
2. [Leituras passam pelo log](0002-leituras-pelo-log.md) (substituída pela 6)
3. [Rede simulada para testar falhas](0003-rede-simulada.md)
4. [Demonstração com o código real em WebAssembly](0004-webassembly.md)
5. [Gravação em disco atômica com fsync](0005-gravacao-atomica.md)
6. [Leituras por ReadIndex](0006-readindex.md)
7. [Compactação do log com fotografias](0007-fotografias.md)
8. [Endereços dos nós dentro do log](0008-enderecos-no-log.md)
9. [Log em disco só com acréscimos](0009-log-anexado.md)
10. [Pré-votação e líder que se afasta](0010-pre-votacao.md)
11. [Certificados para provar quem está falando](0011-certificados.md)
12. [Dividir as chaves entre grupos](0012-divisao-em-grupos.md)
13. [Publicar cada mudança](0013-publicar-mudancas.md)
14. [Transações entre grupos](0014-transacoes.md)
15. [Métricas e painel sem biblioteca de fora](0015-metricas.md)
16. [Conferir os protocolos com TLA+](0016-tla.md)
17. [Chaves que vencem](0017-chaves-que-vencem.md)
18. [Testar com o Jepsen](0018-jepsen.md)
