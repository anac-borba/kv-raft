# 10. Pré-votação e líder que se afasta

**Situação:** aceita

## Contexto
Um nó isolado da rede não ouve o líder, então pede votos sem parar e aumenta o próprio termo a cada tentativa. Quando volta, o termo maior derruba um líder que estava funcionando. No teste, três isolamentos curtos levaram o cluster do termo 1 ao 17. Do outro lado, um líder isolado continuava se achando líder e deixava os clientes esperando até o prazo.

## Decisão
Antes de se candidatar, o nó pergunta se ganharia, sem mudar o termo (seção 9.6 da tese do Raft). Os outros só dizem que sim se não ouviram um líder há pouco e se o log de quem pergunta está atualizado. E o líder que passa dois prazos de eleição sem resposta da maioria volta a ser seguidor.

## Alternativas consideradas
- **Só ignorar pedidos de voto enquanto há líder:** resolve quase o mesmo, mas o nó isolado ainda voltaria com um termo maior e precisaria ser tratado à parte.
- **Prazos de eleição maiores:** diminui o problema e atrasa a troca quando o líder cai de verdade.

## Consequências
- Um nó que vai e volta não atrapalha o cluster.
- A eleição de verdade leva uma rodada de mensagens a mais.
- Um nó removido que ainda não sabe disso também deixa de provocar eleições.
