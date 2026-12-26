# 13. Publicar cada mudança

**Situação:** aceita

## Contexto
Outros sistemas querem saber o que mudou no banco: uma busca, um cache, um armazém de dados. Se a aplicação grava no banco e depois avisa o outro lado, uma queda no meio deixa os dois diferentes para sempre.

## Decisão
O próprio banco publica as mudanças, a partir do log que já foi confirmado (captura de mudanças, ou CDC). `GET /mudancas?desde=120` devolve o que veio depois da entrada 120, e com `esperar=25` a resposta fica aberta até surgir algo novo.

Todos os nós aplicam o mesmo log, então todos têm a mesma lista com os mesmos números. Quem acompanha pode trocar de nó, ou passar por uma troca de líder, e continuar do mesmo ponto. A lista vai junto na fotografia, então um nó restaurado também a tem.

Só as últimas mudanças ficam guardadas. Quem ficou muito para trás recebe 410, pega um retrato do banco inteiro e segue dele.

## Alternativas consideradas
- **O banco chamar cada interessado:** o banco teria que guardar quem recebeu o quê e lidar com quem está fora do ar.
- **Guardar todas as mudanças para sempre:** o disco cresce sem parar, e o retrato resolve o mesmo caso.
- **Prometer entrega única:** não dá para garantir quando quem recebe também pode cair. A entrega é de pelo menos uma vez, e o número da mudança permite descartar a repetida.

## Consequências
- Com as chaves divididas, cada grupo tem a sua lista. Para a mesma chave, vale a mudança de época maior e, na mesma época, a de número maior.
- Quem lê as mudanças vê todas as chaves, então a rota pede o mesmo certificado que ler uma chave.
- Todos os nós precisam usar o mesmo `-mudancas`.
