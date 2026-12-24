# 8. Endereços dos nós dentro do log

**Situação:** aceita

## Contexto
O servidor HTTP recebia a lista de endereços na linha de comando. Com a mudança de membros, um nó pode entrar depois que os outros já estão rodando, e todos precisam saber como chegar até ele, inclusive quem reiniciar mais tarde.

## Decisão
A entrada do log que muda a configuração leva também os endereços de todos os membros, e a fotografia guarda os endereços da última configuração compactada. Eles valem junto com a configuração: assim que a entrada chega ao log do nó, antes mesmo de ser confirmada.

## Alternativas consideradas
- **Guardar os endereços como chaves do próprio banco:** só valeriam depois de confirmados e aplicados. Num cluster que passou de um para dois nós, quem reinicia precisa do voto do outro para confirmar qualquer coisa, mas ainda não saberia o endereço dele. O cluster travaria.
- **Um arquivo de endereços em cada nó:** teria de ser atualizado à mão em todas as máquinas, e ficaria errado na primeira vez que alguém esquecesse.

## Consequências
- Um nó novo começa vazio, com `-entrar`, e recebe tudo do líder.
- Mudar o endereço de um nó exige remover e adicionar de novo.
- As rotas que mudam membros exigem o segredo do cluster, porque apontar o cluster para um endereço falso seria um ataque simples.
