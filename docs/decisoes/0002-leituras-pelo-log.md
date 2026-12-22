# 2. Leituras passam pelo log

**Situação:** substituída pela [decisão 6](0006-readindex.md)

## Contexto
Um líder antigo que ficou isolado pode achar que ainda é líder. Se ele responder leituras direto da memória, pode devolver um valor que a maioria já substituiu.

## Decisão
Toda leitura vira uma entrada no log e só é respondida depois de confirmada pela maioria, como uma escrita.

## Alternativas consideradas
- **Ler direto do líder:** rápido, mas permite leituras desatualizadas no cenário acima.
- **ReadIndex ou leases (seção 8 do artigo):** evitam gravar no log, mas exigem confirmação de batimentos ou relógios bem sincronizados. Ficam como melhoria futura.

## Consequências
- As leituras são linearizáveis: nunca voltam no tempo.
- Cada leitura custa uma rodada de replicação, o que é aceitável para um projeto didático, mas não para um banco com muitas leituras.
