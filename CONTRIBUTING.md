# Como contribuir

Correções, testes novos e melhorias no algoritmo são bem-vindos.

## Preparar o ambiente

```
go vet ./...
go test -race -count=3 ./...
```

## Antes de abrir um pull request

- Toda mudança no consenso, no log ou nos snapshots vem com teste, e os testes precisam passar com `-race`.
- Mudanças que afetam a consistência precisam continuar passando na verificação de linearizabilidade em [`lin/`](lin).
- Descreva no pull request o cenário de falha que a mudança trata.

## Relatar problemas

Use as issues. Para falhas de segurança, siga o [SECURITY.md](SECURITY.md). Este projeto segue o [código de conduta](CODE_OF_CONDUCT.md).
