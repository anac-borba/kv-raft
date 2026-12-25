# 11. Certificados para provar quem está falando

**Situação:** aceita

## Contexto
O segredo do cluster impede que uma máquina qualquer finja ser um nó, mas viaja em texto puro: quem escuta a rede uma vez passa a ter tudo. Ele também é igual para todos, então um nó invadido pode falar em nome de qualquer outro e, numa eleição, votar várias vezes. O Raft supõe que os nós podem cair, não que mentem sobre quem são.

## Decisão
Com `-certs`, as conexões usam TLS 1.3 e os dois lados mostram um certificado emitido pela autoridade do cluster. A identidade vai dentro dele (`kvraft://no/3`), e o servidor recusa uma mensagem cujo remetente não seja o dono do certificado. Quem liga também confere que respondeu o nó esperado, e não outro. Mudar membros exige um certificado de administração. `kvnode certs` cria tudo só com a biblioteca padrão do Go.

Para cancelar um certificado, `kvnode certs -revogar no3` anota o número de série num arquivo que os nós releem quando muda, sem reiniciar.

## Alternativas consideradas
- **Assinar cada mensagem com o segredo:** esconde o segredo, mas não o conteúdo, e continua igual para todos os nós.
- **Um proxy com TLS na frente de cada nó:** funciona, mas a identidade não chegaria ao Raft, então um nó ainda poderia se passar por outro.
- **Recusar quem não está na lista de membros:** parece natural e quebra o cluster. Um nó atrasado ainda não sabe que o líder novo entrou e recusaria justamente quem vai atualizá-lo.

## Consequências
- Um nó invadido ainda pode mentir em nome próprio. Proteger disso exige outro algoritmo (tolerância a falhas bizantinas).
- A lista de revogados precisa ser copiada para cada máquina.
- Quem tem o `ca.key` cria nós novos. Ele não precisa ficar em nenhum nó.
- Os certificados dos nós valem um ano e precisam ser trocados antes disso.
