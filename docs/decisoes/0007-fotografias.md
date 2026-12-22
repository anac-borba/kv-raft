# 7. Compactação do log com fotografias

**Situação:** aceita

## Contexto
Sem compactação, o log cresce para sempre: ocupa memória e disco, e um nó que volta depois de muito tempo precisa receber todas as entradas desde o começo.

## Decisão
Seguir a seção 7 do artigo. A cada tantas entradas aplicadas (`LimiteLog`), a máquina de estados gera uma fotografia (snapshot) do mapa, e o nó troca as entradas até ali por ela. O log passa a começar num índice de base, com uma entrada sentinela que guarda o termo da última entrada compactada. Quando um seguidor precisa de uma entrada que o líder já compactou, o líder envia a fotografia inteira (`InstalarFoto`), e o seguidor troca o estado por ela, guardando as entradas que já tinha depois daquele ponto.

## Alternativas consideradas
- **Compactar só quando todos os nós já aplicaram:** dispensa o envio de fotografias, mas um nó fora do ar impediria a compactação de todos.
- **Fotografias incrementais ou em pedaços:** necessárias com estados grandes, mas complicam o código. Aqui a fotografia vai numa mensagem só.

## Consequências
- O log fica curto, e um nó que volta recebe o estado de uma vez.
- A fotografia é gravada no mesmo arquivo atômico do log, então os dois nunca ficam fora de sincronia depois de uma queda.
- O estado inteiro é serializado a cada compactação, o que serve para este projeto, mas não para bancos grandes.
- Um teste derruba um seguidor, faz 40 escritas com o log compactado a cada 5 e confere que ele volta com todos os dados.
