# 14. Transações entre grupos

**Situação:** aceita

## Contexto
Com as chaves divididas, tirar de uma conta num grupo e pôr em outra no outro grupo eram duas escritas soltas. Se quem escreve caísse no meio, o dinheiro sumia.

## Decisão
Confirmação em duas fases, em que cada participante é um cluster Raft inteiro. Assim, a queda de uma máquina não some com a resposta de ninguém.

1. **Preparar.** Cada grupo confere se as chaves lidas continuam com o mesmo valor, prende todas e guarda o que vai ser gravado.
2. **Decidir.** Uma linha no cluster do mapa diz se valeu. A primeira a ser gravada vence, e só depois dela alguma coisa é gravada nos grupos.
3. **Encerrar.** Cada grupo grava ou descarta, e solta as chaves.

Quem coordena não é especial. Se ele cair, o próximo cliente que esbarrar numa chave presa por mais de um segundo segue a decisão que houver ou, se não houver, desfaz.

Cada coordenador tem um nome sorteado e numera as suas transações. Os grupos lembram o último número encerrado de cada um. Sem isso, um pedido de preparo que chegasse atrasado prenderia as chaves de novo, e a transação valeria duas vezes.

Uma leitura solta espera se a chave estiver presa para escrita. Sem essa espera, daria para ver o valor novo num grupo e, logo depois, o velho no outro.

## Alternativas consideradas
- **Coordenador que guarda a decisão no próprio disco:** é o jeito clássico, mas as chaves ficam presas enquanto ele não volta.
- **Ordem por relógio, como no Spanner:** leituras não esperam, mas depende de relógios com erro conhecido.
- **Esperar na fila pela chave, em vez de recusar:** exigiria achar dois clientes que esperam um pelo outro.

## Consequências
- Cada transação custa três idas a clusters, mesmo quando todas as chaves estão num grupo só.
- Muita disputa pela mesma chave vira repetição. Uma transação que lê muitas chaves disputadas pode esgotar o prazo sem gravar nada.
- Se a resposta da decisão se perder, o cliente recebe "não deu para saber". Ela pode ter valido.
- Uma faixa com chave presa espera para mudar de grupo.
- Todos os nós precisam estar nesta versão antes da primeira transação.

O protocolo foi conferido com TLA+ ([decisão 16](0016-tla.md)), e o código, com quedas de coordenadores, partições e mudanças de faixa enquanto o dinheiro circula.
