# 4. Demonstração com o código real em WebAssembly

**Situação:** aceita

## Contexto
Quem avalia o projeto precisa ver o algoritmo funcionando sem instalar nada.

## Decisão
Compilar o próprio código Go do Raft para WebAssembly e rodar um cluster de cinco nós no navegador, com a rede simulada. A interface só desenha o estado e envia comandos.

## Alternativas consideradas
- **Reescrever o algoritmo em JavaScript para a demonstração:** seria outro código, e a demonstração poderia funcionar mesmo com o Go quebrado.
- **Um servidor público com o cluster:** custo, manutenção e todos os visitantes mexendo no mesmo cluster.

## Consequências
- O que aparece na tela é exatamente o que os testes verificam.
- O arquivo `.wasm` tem alguns megabytes, carregados uma vez.
- O Go vira listas vazias em `null` no JSON, então a interface trata esse caso.
