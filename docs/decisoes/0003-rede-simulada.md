# 3. Rede simulada para testar falhas

**Situação:** aceita

## Contexto
Os erros de um algoritmo distribuído aparecem com quedas, partições e mensagens fora de ordem. Testar isso com máquinas de verdade é lento e difícil de repetir.

## Decisão
O pacote `sim` cria uma rede em memória que entrega mensagens entre os nós e permite derrubar nós, isolar o líder e dividir a rede ao meio. Os nós usam a mesma interface de transporte nos testes e na versão HTTP.

## Alternativas consideradas
- **Subir processos e cortar a rede com firewall:** mais realista, mas lento e instável no CI.
- **Testar só funções isoladas:** não pegaria os erros de interação entre os nós.

## Consequências
- Os testes verificam as garantias do Raft: no máximo um líder por termo, logs iguais nos nós, e nenhuma escrita confirmada é perdida depois de uma queda ou partição.
- O CI roda os testes com o detector de condições de corrida (`go test -race -count=3`).
- A mesma rede simulada alimenta a demonstração no navegador, com os pontos que viajam entre os nós.
