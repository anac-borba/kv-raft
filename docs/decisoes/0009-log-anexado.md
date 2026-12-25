# 9. Log em disco só com acréscimos

**Situação:** aceita (substitui a forma de gravar da [decisão 5](0005-gravacao-atomica.md))

## Contexto
A cada comando, o nó regravava o arquivo inteiro, com a fotografia e o log. O custo crescia com o tamanho do log, e o líder faz isso com a trava do Raft na mão.

## Decisão
Cada mudança vira um registro no fim do arquivo, com tamanho e soma de verificação (CRC-32C), seguido de um `fsync`. O registro diz a partir de que posição o log muda, então apagar entradas em conflito também é só um acréscimo. O arquivo é regravado, com a gravação atômica da decisão 5, apenas quando o log é compactado.

Ao ligar, um último registro incompleto é descartado, porque uma queda no meio da gravação deixa exatamente isso e ninguém recebeu confirmação dele. Um registro errado no meio do arquivo impede o nó de subir: descartar dali em diante apagaria dados confirmados.

## Alternativas consideradas
- **Continuar regravando:** simples, mas 1.000 entradas de 100 bytes custavam 0,86 ms por gravação, contra 0,13 ms com o acréscimo (`go test ./raft -bench Gravar`, em 25/12/2026).
- **Descartar tudo depois do primeiro erro:** o nó sempre subiria, mas poderia negar algo que já tinha prometido.

## Consequências
- O custo de gravar não depende mais do tamanho do log.
- O teste corta o arquivo em cada byte possível e confere que o nó volta ao último estado inteiro. Há também um teste de *fuzzing* e outro que compara sequências aleatórias com um modelo em memória.
- Quem tem dados da versão anterior (`noN.json`) é convertido ao ligar.
