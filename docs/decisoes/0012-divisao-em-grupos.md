# 12. Dividir as chaves entre grupos

**Situação:** aceita

## Contexto
Num cluster Raft, toda escrita passa pelo mesmo líder. Pôr mais nós não aumenta a vazão de escrita, e até diminui, porque a maioria fica maior. Para crescer é preciso ter vários clusters e dividir as chaves entre eles.

## Decisão
As chaves caem em 64 faixas fixas, pelo resto da divisão de um hash. Cada faixa pertence a um grupo, e cada grupo é um cluster Raft inteiro. O mapa de quem cuida de quê fica num cluster separado e só muda com comparar e trocar.

Uma faixa muda de grupo em cinco passos, e cada um é uma entrada no log de algum grupo:

1. O mapa anuncia a mudança, com um número de época maior que o anterior.
2. A origem solta a faixa. Daí em diante recusa essas chaves, mas guarda uma cópia.
3. O destino recebe a faixa junto com a tabela de pedidos já atendidos.
4. O mapa passa a apontar para o destino.
5. A origem apaga a cópia.

Quem está movendo pode cair em qualquer ponto, e outro processo termina. Repetir um passo não faz diferença, porque a época diz se ele já aconteceu.

A tabela de pedidos precisa ir junto. Sem ela, um cliente que repetisse um pedido antigo depois da mudança apagaria uma escrita mais nova.

## Alternativas consideradas
- **Faixas por ordem alfabética:** permite consultar chaves em sequência, mas junta as chaves novas no mesmo grupo quando elas seguem uma ordem, como datas.
- **Hash consistente com anel:** move poucas chaves quando entra um grupo, mas é mais difícil dizer onde cada uma está. Com faixas fixas, o mapa responde.
- **Copiar a faixa com ela no ar e só travar no fim:** a pausa seria menor, e o código, bem maior.

## Consequências
- As chaves de uma faixa ficam indisponíveis enquanto ela viaja. No cluster simulado, são algumas dezenas de milissegundos.
- Uma faixa viaja inteira numa entrada do log, então há um limite de 8 MB por faixa para mover.
- Mexer em chaves de grupos diferentes de uma vez pede uma transação ([decisão 14](0014-transacoes.md)).
- O roteador não repete sozinho uma escrita que ficou sem resposta, porque ela pode ter entrado.
