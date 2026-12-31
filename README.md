# KV Raft

[![Testes](https://github.com/anac-borba/kv-raft/actions/workflows/testes.yml/badge.svg)](https://github.com/anac-borba/kv-raft/actions/workflows/testes.yml)
![Cobertura 90%](https://img.shields.io/badge/cobertura-90%25-2ea44f)
![Go](https://img.shields.io/badge/Go-00ADD8)

Como o projeto foi feito, passo a passo: [artigo no portfólio](https://anac-borba.github.io/artigos/kv-raft/).

*Read in English: [README.en.md](README.en.md)*

Banco de dados chave-valor distribuído, com o algoritmo de consenso **Raft** implementado do zero em Go. Os nós elegem um líder, replicam um log e continuam funcionando quando uma minoria cai ou fica isolada na rede, sem perder nenhuma escrita confirmada.

**[Abrir a demonstração](https://anac-borba.github.io/kv-raft/)**: o mesmo código Go, compilado para WebAssembly, roda um cluster de 5 nós no navegador. Dá para derrubar nós, dividir a rede e ver cada mensagem trafegando.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/demo-escuro.gif">
  <img alt="Demonstração do KV Raft" src="docs/demo.gif">
</picture>


## Arquitetura

```mermaid
flowchart LR
  cliente["Cliente<br/>HTTP ou demonstração"] -->|"put, del, get"| lider
  subgraph cluster["Cluster de 5 nós"]
    lider["Líder"] -->|"anexar entradas, batimentos,<br/>fotografia"| s1["Seguidor"]
    lider --> s2["Seguidor"]
    lider --> s3["Seguidor"]
    lider --> s4["Seguidor"]
  end
  lider --> loja["kv.Loja<br/>aplica o log confirmado"]
  lider --> disco["Armazém<br/>termo, voto, log e fotografia<br/>em gravação atômica"]
```

Cada nó tem a própria loja e o próprio armazém. Os nós conversam pela mesma interface de transporte: HTTP em `cmd/kvnode` ou a rede simulada de `sim`, usada nos testes e na demonstração.
## O que está implementado

- **Eleição de líder** com tempo de eleição aleatório e a regra de voto que só aceita candidatos com log atualizado (seção 5.4.1 do artigo).
- **Replicação de log** com recuo rápido em caso de conflito e confirmação por maioria, só para entradas do termo atual (seção 5.4.2), com a entrada no-op que todo líder grava ao assumir.
- **Pré-votação**: um nó que ficou isolado pergunta se ganharia antes de aumentar o termo, então voltar para a rede não derruba o líder. Um líder que perde contato com a maioria se afasta sozinho.
- **Persistência** do termo, do voto e do log num arquivo só com acréscimos, com soma de verificação e `fsync` a cada mudança. Uma queda no meio da gravação volta ao último estado inteiro; um arquivo corrompido no meio impede o nó de subir. Se o disco falhar, o nó para sem confirmar nada.
- **Leituras linearizáveis por ReadIndex**: o líder confirma com uma rodada de batimentos que ainda é líder e responde com o estado já aplicado, sem gravar a leitura no log.
- **Compactação do log com fotografias**: a cada tantas entradas, o estado vira uma fotografia e o log encolhe. Um nó que ficou para trás recebe a fotografia inteira.
- **Mudança de membros com o cluster rodando**: nós entram e saem um por vez (a mudança de um servidor só, da seção 4.1 da tese do Raft). A configuração é uma entrada do log e vale assim que chega ao log de cada nó; um nó novo começa vazio, recebe tudo do líder e só passa a votar quando entra na configuração; um líder removido continua até confirmar a própria saída e depois se afasta. Os testes trocam o cluster inteiro (1, 2, 3 → 3, 4, 5) sem parar de escrever, inclusive removendo o líder, e o verificador de linearizabilidade confere cerca de 900 operações feitas durante as mudanças. No servidor HTTP, o endereço de cada nó vai junto na entrada do log, então um nó novo entra sem lista nenhuma e quem reinicia não esquece ninguém.
- **Pedidos sem duplicação**: cada pedido leva o cliente e um número de sequência. Se o cliente tenta de novo depois de um tempo esgotado e o pedido já tinha entrado no log, a cópia é ignorada. A tabela de pedidos vai junto na fotografia.
- **Identidade de cada nó** com TLS 1.3 mútuo, opcional: um nó não consegue votar nem mandar entradas em nome de outro, e um certificado pode ser cancelado com o cluster rodando.
- **Chaves divididas entre grupos** (sharding): cada grupo é um cluster Raft, e uma faixa de chaves passa de um para outro com o banco no ar, sem perder escrita, mesmo que quem move caia no meio ([decisão 12](docs/decisoes/0012-divisao-em-grupos.md)).
- **Transações entre grupos**: grava em clusters diferentes de uma vez, ou não grava nada. Se quem coordena cair, o próximo cliente termina por ele ([decisão 14](docs/decisoes/0014-transacoes.md)).
- **Publicação de mudanças** (CDC): outros sistemas acompanham cada escrita confirmada, na ordem, e continuam do mesmo ponto quando o líder troca ([decisão 13](docs/decisoes/0013-publicar-mudancas.md)).
- **Chaves que vencem** e **busca por faixa**: `?vence=30s` faz a chave sumir em todos os nós no mesmo ponto do log ([decisão 17](docs/decisoes/0017-chaves-que-vencem.md)), e `?prefixo=` lista as chaves em ordem, por páginas, mesmo divididas entre grupos.
- **Métricas e painel de saúde**: `/metrics` no formato do Prometheus e `/painel` com o cluster inteiro, sem dependências ([decisão 15](docs/decisoes/0015-metricas.md)).
- **Servidor HTTP** (`cmd/kvnode`): cada nó é um processo; escritas enviadas a um seguidor são redirecionadas ao líder.

## Testes

Os testes de [`sim/`](sim) montam clusters com rede simulada, atraso aleatório, quedas e partições, e verificam as garantias do Raft:

| Teste | Garantia |
| --- | --- |
| `TestUmLiderPorTermo` | Nunca existem dois líderes no mesmo termo |
| `TestReplicaEmTodos` | Toda escrita confirmada chega a todos os nós |
| `TestQuedaDoLider` | Um novo líder assume e nada confirmado se perde; o nó que volta recebe o que perdeu |
| `TestParticaoMinoria` | Uma minoria isolada não confirma nada e descarta o que não foi confirmado ao voltar |
| `TestNoIsoladoVoltaSemDerrubarOLider` | Um nó que vai e volta da rede não troca o líder nem o termo |
| `TestDiscoComDefeito…` | Com o disco falhando, o nó não confirma entrada, voto nem fotografia |
| `TestWALQuedaEmQualquerByte…` | Cortar o arquivo em qualquer byte leva ao último estado inteiro |
| `TestLogsIguais` | Todos os logs são idênticos até o índice confirmado, mesmo com quedas no meio |

Uma vez por semana, um [fluxo de ataque](.github/workflows/ataque.yml) liga uma cópia com dados inventados e a ataca com pedidos aleatórios (Schemathesis) e com o OWASP ZAP.

O CI roda tudo três vezes com o detector de condições de corrida do Go (`-race`).

### Verificação de consistência

Os testes acima conferem casos específicos. Para conferir a garantia inteira, [`lin/`](lin) traz um verificador de **linearizabilidade**, com o algoritmo de Wing e Gong e a memória de estados de Lowe, o mesmo usado pelo Porcupine e pelo Knossos.

`TestLinearizavelComFalhas` roda 5 clientes ao mesmo tempo durante 6 segundos enquanto um "nêmesis" isola o líder numa partição, derruba nós e conserta a rede. Cada cliente anota quando pediu, quando recebeu e o que recebeu. No fim, o verificador procura uma ordem única das cerca de 3 mil operações que explique todas as respostas. Se não existir, o teste falha e diz em qual chave.

Para saber se o teste pega erro de verdade, quebrei o código de propósito: com leituras que não confirmam a liderança, o teste falhou em todas as rodadas. Com o código certo, passa.

`TestLinearizavelMudandoFaixasComFalhas` faz o mesmo com três grupos, enquanto as faixas mudam de lugar e quem as move cai de propósito em qualquer passo. Ao lado, uma cópia do banco é montada só com as mudanças publicadas, e no fim as duas precisam ser iguais. Também quebrei essa parte de cinco jeitos, e cada um é pego por algum teste.

Para as transações, `TestDinheiroNaoApareceNemSomeComFalhas` faz transferências entre contas de três grupos enquanto coordenadores caem, a rede se divide e as faixas mudam de lugar. Uma leitura à parte soma as contas o tempo todo, e a soma nunca pode mudar. Quebrei esse protocolo de sete jeitos, e algum teste pegou cada um.

### Jepsen

O verificador acima é meu, e um engano meu poderia estar nele e no banco. Por isso, toda semana o [Jepsen](https://jepsen.io), que já achou defeitos em bancos conhecidos, testa os programas de verdade em cinco máquinas, enquanto mata nós, congela processos e corta a rede. Depois ele recebe uma versão com um defeito colocado de propósito, e precisa reprovar ([decisão 18](docs/decisoes/0018-jepsen.md)). Para repetir, com Docker e Go: `./jepsen/rodar.sh`.

### Modelo em TLA+

[`tla/`](tla) descreve o Raft e as transações, e o TLC percorre todos os caminhos possíveis num tamanho pequeno: cerca de 950 mil estados. Depois tira quatro regras, uma por vez, e confere que cada falta causa um erro. Não é uma prova geral, e a [decisão 16](docs/decisoes/0016-tla.md) diz até onde vale. Para repetir, com Java: `./tla/conferir.sh`.

## Desempenho

![Vazão e latência](docs/bench.png)

No cluster simulado, com 1 a 5 ms de atraso por mensagem, 3 nós chegam a cerca de **5.300 escritas e 10.400 leituras por segundo** com 64 clientes. As leituras escalam melhor porque o ReadIndex não grava nada no log. As escritas ficam mais lentas com 5 nós, porque cada uma espera a resposta de 3 nós em vez de 2. Para repetir: `go run ./cmd/bench`.

Dividir as chaves aumenta a vazão de escrita:

| Grupos de 3 nós | Escritas por segundo |
| --- | --- |
| 1 | 976 |
| 2 | 1.848 |
| 4 | 3.298 |

A medição usa 256 clientes, 5 a 15 ms de atraso por mensagem e no máximo 16 entradas por envio, para que o limite seja a rede, e não o processador da máquina de teste. Para repetir: `go run ./cmd/bench grupos`.

## Rodar

Os programas prontos para Linux, Mac e Windows estão em [Releases](https://github.com/anac-borba/kv-raft/releases). Cada arquivo tem um selo que prova que saiu deste repositório: `gh attestation verify ARQUIVO --repo anac-borba/kv-raft`. Com o Go instalado:

```bash
go test -race ./...

# cluster de 3 processos (o segredo impede que outra máquina da rede finja ser um nó)
export KVRAFT_SEGREDO=troque-isto
go run ./cmd/kvnode -id 1 -addr :8001 -pares 2=http://localhost:8002,3=http://localhost:8003
go run ./cmd/kvnode -id 2 -addr :8002 -pares 1=http://localhost:8001,3=http://localhost:8003
go run ./cmd/kvnode -id 3 -addr :8003 -pares 1=http://localhost:8001,2=http://localhost:8002

curl -L -X PUT -d "Kubrick" localhost:8001/kv/diretor
curl -L localhost:8002/kv/diretor
curl -L -X PUT -d "aberta" "localhost:8001/kv/sessao:ana?vence=30m"
curl -L "localhost:8001/kv?prefixo=sessao:"
```

Para trocar os nós sem parar o cluster, ligue o novo com `-entrar` e peça a mudança a qualquer nó:

```bash
go run ./cmd/kvnode -id 4 -addr :8004 -entrar

curl -L -X POST -H "X-Cluster-Segredo: $KVRAFT_SEGREDO" -d '{"id":4,"url":"http://localhost:8004"}' localhost:8001/membros
curl -L -X DELETE -H "X-Cluster-Segredo: $KVRAFT_SEGREDO" localhost:8001/membros/1
curl localhost:8002/membros
```

Se os nós estão em máquinas diferentes, use `-url` para dizer o endereço que os outros enxergam. Depois de remover um nó, desligue o processo dele.

### Com as chaves divididas

Ligue um cluster pequeno para guardar o mapa e um para cada grupo, todos com o mesmo segredo. O roteador fica na frente:

```bash
go run ./cmd/roteador -addr :8000 -registro http://localhost:9001 -grupos "1=http://localhost:8001,http://localhost:8002;2=http://localhost:8011,http://localhost:8012"

curl -X POST -H "X-Cluster-Segredo: $KVRAFT_SEGREDO" localhost:8000/iniciar/1
curl -X POST -H "X-Cluster-Segredo: $KVRAFT_SEGREDO" localhost:8000/equilibrar
curl -X PUT -d "Kubrick" localhost:8000/kv/diretor
curl localhost:8000/mapa
```

O grupo de `/iniciar` fica com tudo o que já guardava, então dá para dividir um banco que já existe.

Para mexer em várias chaves de uma vez, mesmo em grupos diferentes:

```bash
curl -X POST localhost:8000/transacao -d '{"se": {"ana": "100", "bia": "0"}, "escreve": {"ana": "70", "bia": "30"}}'
```

Se `ana` ou `bia` tiver outro valor na hora, nada é gravado e a resposta é 409. `null` quer dizer que a chave não existe.

### Ver a saúde do cluster

Abra `localhost:8001/painel` em qualquer nó:

![Painel com três nós de pé, o líder em destaque e o ritmo de escritas](docs/painel.png)

Para guardar histórico, há uma configuração do Prometheus e sete alertas em [`docs/operacao`](docs/operacao).

### Acompanhar as mudanças

```bash
curl "localhost:8001/mudancas?desde=0&esperar=25"
go run ./cmd/espelho -grupos "1=http://localhost:8001,http://localhost:8002" -pasta mudancas
```

O espelho grava uma linha JSON por mudança e lembra onde parou. É o mesmo tipo de arquivo que o meu [armazém de dados](https://github.com/anac-borba/armazem-de-dados) recebe.

### Com certificados

O segredo viaja em texto puro. Fora da sua máquina, use TLS com os dois lados identificados ([decisão 11](docs/decisoes/0011-certificados.md)):

```bash
go build ./cmd/kvnode
./kvnode certs -nos 1,2,3 -admin -enderecos localhost,192.168.0.11
./kvnode -id 1 -addr :8001 -certs certs -pares 2=https://localhost:8002,3=https://localhost:8003

curl -L --cacert certs/ca.crt -X PUT -d "Kubrick" https://localhost:8001/kv/diretor
curl -L --cacert certs/ca.crt --cert certs/admin.crt --key certs/admin.key -X DELETE https://localhost:8001/membros/3
./kvnode certs -revogar no3
```

Cada máquina precisa só do `ca.crt`, do par do próprio nó e do `revogados.txt`, se houver. Guarde o `ca.key` fora dos nós. Com `-so-identificados`, ler e gravar chaves também exige certificado, criado com `certs -cliente nome`.

Chaves são texto e valores são bytes, de até 1 MB. `GET /saude` responde 200 quando o nó conhece um líder e 503 quando não, para usar com Docker ou um balanceador.

## Estrutura

- `raft/`: o algoritmo (eleição, replicação, persistência)
- `kv/`: a máquina de estados chave-valor
- `grupos/`: a divisão das chaves entre clusters
- `metricas/`: contadores e histogramas no formato do Prometheus
- `tla/`: os modelos dos protocolos
- `jepsen/`: o teste com o Jepsen
- `lin/`: o verificador de linearizabilidade
- `cmd/bench/`: a medição de vazão e latência
- `sim/`: cluster em memória com rede simulada, usado nos testes e na demonstração
- `cmd/kvnode/`: servidor HTTP de um nó
- `cmd/roteador/`: manda cada chave ao grupo certo
- `cmd/espelho/`: acompanha as mudanças e grava em arquivo
- `cmd/wasm/` e `web/`: demonstração no navegador

## Decisões técnicas

As principais escolhas do projeto, com as alternativas e as consequências, estão em [docs/decisoes](docs/decisoes/README.md).

## Licença

MIT
