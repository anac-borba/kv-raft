# 15. Métricas e painel sem biblioteca de fora

**Situação:** aceita

## Contexto
Para saber se o cluster estava bem, era preciso abrir `/estado` em cada nó e comparar os números de cabeça.

## Decisão
`GET /metrics` responde no formato do Prometheus. `GET /painel`, em qualquer nó, mostra o cluster inteiro: quem lidera, quem ficou para trás e quantos nós ainda podem cair.

O formato é texto simples, então o pacote `metricas` tem menos de 200 linhas e o projeto continua sem dependências. O nó que serve o painel pergunta aos outros, e o navegador só fala com ele.

## Alternativas consideradas
- **Biblioteca oficial do Prometheus:** completa, mas traria as primeiras dependências do projeto.
- **Só o painel do Grafana:** bom para histórico, mas exige instalar dois programas para uma primeira olhada.

## Consequências
- As faixas de tempo dobram de tamanho, então um percentil pode aparecer até duas vezes maior do que é.
- O painel não guarda histórico. Para isso há um exemplo de configuração e sete alertas em [`docs/operacao`](../operacao).
