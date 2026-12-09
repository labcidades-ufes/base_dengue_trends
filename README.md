# base_dengue_trends

**Estado:** homologação · **Criticidade:** exploratória · **Curador:** Maycon Ricardo Carneiro Brendler (maycon.brendler@edu.ufes.br; designado em 23/09/2026, confirmação formal do gestor do datalake pendente)

Base LabCidades com o **interesse de busca por "Dengue" no Google Trends no Espírito Santo**,
no estado e por município, desde 2011-01-01. Os índices são relativos: não representam contagem
de buscas, casos ou incidência. Os casos reais ficam na base irmã
[`base_dengue_casos`](../base_dengue_casos); esta base não os lê. A comparação entre buscas e
casos é feita na base [`painel_dengue`](../painel_dengue), que consome a Gold desta base.

```text
base_dengue_trends/
├── base_dengue_trends.py
├── coleta/               # Dockerfile (Firefox embutido) + coleta_trends.R
├── pre_processamento/    # Dockerfile + pre_processamento_trends.R + referência municipal
├── processamento/        # Dockerfile + processamento_trends.R, métodos estadual e municipal, pesos
├── controle/             # lote, estados, retomada, acesso MinIO, municipios_ibge.csv (78 municípios)
├── docs/                 # dicionário, metodologia, cobertura e pendências
├── tests/                # regressões e fixtures; fora da descoberta de DAGs
└── metadados.yml
```

Três `DockerOperator` em sequência: **coleta_trends → pre_processamento_trends →
processamento_trends**. As imagens derivam de `utils-r_duckdb:4.6.1-1`
(`base_dengue_trends-coleta`, `-pre_processamento`, `-processamento`). O `utils.R`
compartilhado não é modificado. A base não declara serviço, volume ou variável própria; o MinIO
usa as variáveis `MINIO_*` padronizadas.

## Organização no MinIO (bucket `airflow`)

```text
bronze/base_dengue_trends/google_trends/BR-ES/janela=<ini>_<fim>/execucao=<id>/{multiTimeline.csv, geoMap.csv, metadados.json}
silver/base_dengue_trends/google_trends/BR-ES/janela=<ini>_<fim>/execucao=<id>/{serie_temporal, interesse_geografico, qualidade_dados}.parquet
gold/base_dengue_trends/google_trends/BR-ES/execucao=<id>/{serie_historica, janelas_processadas, qualidade_historico, serie_municipal, qualidade_municipal}.parquet + _SUCCESS.json
```

Silver e Gold também têm cópia plana (G-6.3), `<camada>/base_dengue_trends/<conteudo>_<AAAAMMDD>.parquet`,
com a versão mais recente em `ultima_versao.json`. O `metadados.json` é gravado por último e marca
a coleta como completa.

## Execução

`schedule="23 5 * * *"` (05:23, `America/Sao_Paulo`), sem `catchup`, uma execução por vez. Sem
`dag_run.conf`, coleta janelas de sete dias terminando em D−4 (as já completas são reutilizadas
sem consultar o Google).

| Chave do `dag_run.conf` | Efeito |
|---|---|
| `data_inicio`, `data_fim` | Período; vêm juntas ou nenhuma |
| `largura_dias` | Largura da janela, de 7 a 269 dias (padrão 7) |
| `passo_dias` | Avanço entre janelas (padrão 3 no lote manual; faixa 1 a 7 para janelas de 7 dias) |
| `limite_janelas` | Máximo de janelas por execução, até 32 |
| `semanas` | Lista de datas iniciais (domingos) de janelas de 7 dias, não contíguas; recupera só as semanas em que o Google lista municípios. Não se combina com `data_inicio`, `data_fim`, `largura_dias` nem `passo_dias`; data ≥ 2011-01-01, fim ≤ hoje−4 |
| `pausa_entre_coletas_segundos` | Pausa entre consultas novas ao Google (padrão 60) |
| `gold_inicio`, `gold_fim` | Recorte publicado pela Gold, declarado no `_SUCCESS.json` |

Exemplo, histórico estadual em janelas longas:

```json
{"data_inicio":"2011-01-01","data_fim":"2014-03-08","largura_dias":240,"passo_dias":120,"limite_janelas":32}
```

### Atualização mensal da série estadual

A rotina diária só alimenta o recorte municipal. Para manter a série estadual em dia, a DAG
`base_dengue_trends_estadual` (mesmo arquivo, mesmas imagens, `17 11 2 * *`, **pausada na criação**)
coleta duas janelas de 240 dias terminando em D−4 e reprocessa Silver, Gold e exportação. O portão
de comparabilidade continua ligado: se uma janela nova não se ligar ao acervo (em baixa temporada a
sobreposição pode não ter sinal), a Gold bloqueia o snapshot e a anterior continua valendo. Rodar
uma vez à mão antes de despausar.

### Travas de qualidade da Gold municipal

A Gold registra `GATE_SINAL_MUNICIPAL` (semanas sem sinal em nenhum município e sequência zerada no
final da série). Acima de `GOOGLE_TRENDS_GOLD_LIMITE_SEMANAS_SEM_SINAL` (padrão 4) imprime
`ALERTA_SINAL_MUNICIPAL`; com `GOOGLE_TRENDS_GOLD_EXIGIR_SINAL_MUNICIPAL=true` a execução falha. Em
baixa temporada o Google devolve zero abaixo de um volume mínimo, então o padrão é só avisar. Para
localizar a causa de uma sequência zerada, `tests/diagnosticos/diagnostico_municipios_por_janela.R`
conta municípios por janela na Silver e na Gold, sem escrever nada.

## O que cada etapa faz

- **Coleta** (`coleta_trends`): consulta o Google Trends e grava na Bronze os arquivos de origem, sem alterá-los.
- **Pré-processamento** (`pre_processamento_trends`): valida a Bronze, limpa e padroniza em Parquet na Silver (série diária, interesse por município, qualidade).
- **Processamento** (`processamento_trends`): gera os indicadores de busca da Gold, só a partir das buscas, pelo método do projeto original.
- **Exportação** (`exportacao_trends`): lê a Gold e grava CSV e XLSX em `dataviz/base_dengue_trends/`. Não calcula nada.

## Método

O Trends só entrega série diária para consultas de até cerca de nove meses, e o `geoMap` traz um
valor por município para o período inteiro consultado. A base usa dois tipos de janela:

- **Janelas longas** (até 269 dias) alimentam a série **estadual**, ligadas por sobreposição.
  Método `media_razoes_protegida_v1`. A Gold interrompe a publicação se houver mais de um
  componente de escala com sinal (`GOOGLE_TRENDS_GOLD_PERMITIR_COMPONENTES=true` libera só para inspeção).
- **Janelas de sete dias** alimentam a série **municipal**. Método `participacao_ponderada_v1`:
  participação do município nas buscas do estado, ponderada por População × PIB, multiplicada
  pelo total estadual acumulado em sete dias. Município que o Google não lista na semana é
  "não listado", nunca zero. A semana é domingo a sábado, para bater com os casos.

**Largura da janela municipal.** Em 09/12/2026 comparamos janelas de 7, 14 e 28 dias (52, 26 e 13
janelas contíguas, 2024-01-07 a 2025-01-04, com repetição de parte das consultas) contra os casos
por município, agregados em blocos de 28 dias. A correlação com os casos praticamente não muda com
a largura (mediana de Spearman no mesmo bloco 0,769, 0,751 e 0,767; no bloco seguinte 0,664, 0,654
e 0,641), a cobertura por bloco é igual (cerca de 41% dos municípios com sinal) e a concordância
espacial cai levemente com a largura (0,417, 0,401 e 0,384). A mesma consulta repetida devolve
dados idênticos. Decisão: manter janelas de sete dias, a única largura que dá série semanal.
Limite: o nível municipal usa o nível estadual, igual nas três larguras, então parte da correlação
vem da série estadual; o teste não isola a contribuição da janela municipal.
Scripts: `tests/diagnosticos/experimento_largura_janela.R` e `analise_largura_janela.R`.

### Mudanças de medição do Google

O gráfico do ES traz três notas: 1º/01/2011 (atribuição geográfica, retroativa; início da base),
1º/01/2016 e 1º/01/2022 (sistema de coleta, sem documentação técnica pública). A série não é
corrigida; a coluna `regime_google` marca `2011_2015`, `2016_2021` e `2022_atual`. Detalhes e o
teste de quebra em `docs/cobertura_dados.md`.

## Instalação no datalake

Raiz do repositório com `base_dengue_trends.py`, `metadados.yml` e as pastas das etapas; no
datalake, `dags/base_dengue_trends`, registrado como submódulo (um repositório por base). Não
executar `git init` nem commit no datalake pai para criar a base. Contexto de build é a raiz do
datalake:

```sh
make build-base-r
docker build --build-arg BASE_IMAGE=utils-r_duckdb:4.6.1-1 -t base_dengue_trends-coleta:latest -f dags/base_dengue_trends/coleta/Dockerfile .
docker build --build-arg BASE_IMAGE=utils-r_duckdb:4.6.1-1 -t base_dengue_trends-pre_processamento:latest -f dags/base_dengue_trends/pre_processamento/Dockerfile .
docker build --build-arg BASE_IMAGE=utils-r_duckdb:4.6.1-1 -t base_dengue_trends-processamento:latest -f dags/base_dengue_trends/processamento/Dockerfile .
```

`controle/` é copiado para as três imagens: reconstruir as três depois de qualquer mudança nele.
O navegador vive na imagem de coleta (Firefox pelo repositório da Mozilla e geckodriver do GitHub;
o build precisa de rede para `packages.mozilla.org` e `github.com`). Variáveis opcionais, todas com
padrão seguro: `GOOGLE_TRENDS_XVFB`, `GOOGLE_TRENDS_GOLD_PERMITIR_COMPONENTES`,
`GOOGLE_TRENDS_GOLD_MUNICIPAL`, `GOOGLE_TRENDS_ALERTA_EMAIL`. A falha de
qualquer tarefa registra `ALERTA_FALHA_BASE_DENGUE_TRENDS` no log. Não apagar Bronze/Silver para
forçar coleta e usar ID novo para a Gold.

## Documentação

- [Dicionário](docs/dicionario.md)
- [Cobertura dos dados e varredura municipal](docs/cobertura_dados.md)
- [Método estadual e diferenças explícitas](docs/metodologia_estadual.md)
- [Pendências e decisões](docs/PENDENCIAS.md)
- [Retomada da Silver (testes)](tests/retomada_automatica/README.md)
- [Ficha da base](metadados.yml)

## Referência e atribuição

A metodologia estadual em `processamento/metodologia_estadual.R` segue o método de média das
razões do projeto **dengue_trends** (LabCidades/UFES); nenhum arquivo de código desse projeto é
redistribuído aqui. Não foi identificada licença explícita no projeto de referência; este aviso
atribui a origem e não concede licença. Os termos do Google Trends precisam ser conferidos; esta
entrega não publica o acervo do MinIO.
