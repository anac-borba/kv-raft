# 17. Chaves que vencem

**Situação:** aceita

## Contexto
Sessão, código de acesso e trava de tarefa só valem por um tempo. Sem prazo no banco, quem usa precisa apagar depois, e esquece.

O difícil é que cada nó tem o seu relógio. Se cada um apagasse a chave quando achasse que venceu, dois nós com o mesmo log teriam estados diferentes.

## Decisão
O tempo também passa pelo log. Quando uma chave é gravada com `?vence=30s`, a hora de quem recebeu o pedido vai junto. Quatro vezes por segundo, o líder olha se alguma venceu e, se sim, propõe uma entrada `vencer` com a hora dele. A chave some para todos os nós no mesmo ponto do log.

- Até essa entrada ser confirmada, a chave continua valendo. Ela pode durar uma fração de segundo a mais, e bem mais se o cluster estiver sem líder.
- A hora guardada só anda para a frente, mesmo que o líder novo esteja atrasado.
- Sem nenhuma chave vencida, nada vai para o log.
- Uma escrita sem `vence` tira o prazo que a chave tinha.
- O vencimento aparece em `/mudancas` como uma remoção, então quem acompanha o banco também fica sabendo.

## Alternativas consideradas
- **Cada nó com o próprio relógio:** simples, e deixa os nós diferentes.
- **Aluguel, como no etcd:** o cliente renova de tempos em tempos e várias chaves caem juntas. Resolve mais casos e pede uma peça a mais.

## Consequências
- Se um líder com a hora adiantada assumir, as chaves vencem antes da hora.
- Todos os nós precisam estar na versão nova antes do primeiro `vence`. Um nó antigo ignoraria o prazo.
