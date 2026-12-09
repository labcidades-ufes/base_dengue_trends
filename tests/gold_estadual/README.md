# Regressao da Gold estadual

`test_metodologia.R` valida o comportamento do metodo estadual: periodos
desconectados, zeros, leituras repetidas, IDs de origem, razoes descartadas,
leituras com menos de seis observacoes, entradas invalidas e a contagem de
componentes com sinal positivo usada pelo portao de comparabilidade da Gold.
`series_auditadas.csv` e uma copia das 69 janelas Silver lidas na auditoria de
17/11/2026; nao realiza consultas ao MinIO.

A comparacao numerica com o bloco de referencia foi executada em 17/11/2026
(67 janelas, 203 datas, erro maximo zero) e retirada deste repositorio junto com
a copia do codigo de referencia, que nao tinha licenca explicita. Para repetir a
conferencia, usar o codigo de referencia fora deste repositorio.

Criar uma pasta vazia de evidencias. Executar na imagem
`base_dengue_trends-processamento:metodologia-20261117` com `--network none`,
montando esta pasta de testes em `/tests:ro` e as evidencias em `/evidence:rw`:

```text
Rscript /tests/test_metodologia.R
```

O resumo das homologacoes e das limitacoes esta em `docs/PENDENCIAS.md`.
Os logs operacionais completos ficam no arquivo de homologacao fora do Git.
Os recursos MinIO dessa homologacao sao descartaveis; nao usar o bucket de
producao para fixtures. A execucao do teste puro acima nao requer MinIO.
