# 5. Gravação em disco atômica com fsync

**Situação:** aceita; a gravação do dia a dia mudou na [decisão 9](0009-log-anexado.md)

## Contexto
O Raft exige que o termo atual, o voto e o log estejam salvos antes de o nó responder. Se a energia cair no meio de uma gravação, o arquivo não pode ficar pela metade.

## Decisão
O armazém em arquivo grava em um arquivo temporário, chama `fsync`, renomeia por cima do arquivo antigo e chama `fsync` na pasta. Os testes usam um armazém em memória com a mesma interface.

## Alternativas consideradas
- **Escrever direto no arquivo final:** uma queda no meio deixaria o estado corrompido.
- **Um banco embutido (BoltDB, SQLite):** resolveria a atomicidade, mas esconderia a parte que o projeto quer mostrar.

## Consequências
- Reiniciar um nó recupera exatamente o que ele tinha prometido.
- Regravar o estado inteiro a cada mudança é simples, mas fica lento com logs grandes. A compactação da [decisão 7](0007-fotografias.md) mantém o log curto.
