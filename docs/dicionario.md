# Dicionario de Dados - base_dengue_trends (Google Trends, Espirito Santo)

## 1. Identificacao

| Campo | Informacao |
|---|---|
| Identificador | `base_dengue_trends` |
| Instituicao | LabCidades - UFES |
| Fonte | Google Trends |
| Termo | Dengue |
| Regiao | Espirito Santo (`BR-ES`) |
| Orquestrador | Apache Airflow (DAG `base_dengue_trends`) |
| Coleta | Firefox e geckodriver embutidos na imagem |
| Processamento | R e DuckDB |
| Armazenamento | MinIO |
| Camadas | Bronze, Silver e Gold (estadual e municipal) |
| Base irma | `base_dengue_casos` (InfoDengue e SINAN); esta base nao le casos |
| Situacao | Homologacao |
| Historico | A partir de 2011-01-01 (decisao de 01/12/2026) |

## 2. Objetivo

Disponibilizar indices relativos de interesse de pesquisa pelo termo Dengue no Google Trends
para o Espirito Santo, no estado e por municipio. Os indices nao representam numero de pesquisas, casos notificados
de dengue ou incidencia epidemiologica.

## 3. Coleta e arquitetura

A coleta usa Firefox dirigido por geckodriver dentro da imagem, em container Docker. Uma
consulta tem termo (Dengue), regiao (BR-ES), data inicial, data final e identificador de
execucao. Ha janelas de sete dias (serie municipal) e janelas longas de ate 269 dias (serie
estadual). A DAG tem tres tarefas DockerOperator: `coleta_trends`, `pre_processamento_trends`
e `processamento_trends`. A terceira publica a Gold estadual e a municipal, calculadas so a partir das buscas.

## 4. Bronze

### Finalidade

Preservar os arquivos de origem sem tratamento estatistico.

### Arquivos

| Arquivo | Descricao |
|---|---|
| `multiTimeline.csv` | Interesse relativo ao longo do tempo |
| `geoMap.csv` | Interesse relativo por localidade |
| `metadados.json` | Parametros e indicadores da coleta |

O `metadados.json` registra `baixo_volume_aplicado`: indica se o filtro
"incluir regioes com baixo volume" foi marcado antes de exportar o
`geoMap.csv`. `false` significa que apenas as localidades acima do limiar
foram devolvidas; `null` identifica coletas anteriores a esse registro.
Objetos com valores diferentes nao sao comparaveis no recorte municipal.

### Organizacao

`bronze/base_dengue_trends/google_trends/BR-ES/janela=INICIO_FIM/execucao=ID/`

As janelas utilizam datas no formato `YYYY-MM-DD`.

O identificador de execucao e normalizado para uso
seguro nos caminhos do MinIO.

### Cuidados

A Bronze preserva os arquivos originais e possui
mecanismos para reutilizar objetos identicos e bloquear
sobrescritas de conteudo divergente.

A conclusao de um download nao garante, isoladamente,
que a consulta esteja correta. Os dados precisam passar
pelas validacoes posteriores.

## 5. Silver

A Silver contem tres tabelas Parquet.

### 5.1. serie_temporal.parquet

**Granularidade:** uma observacao por data, termo,
regiao, janela e execucao.

| Coluna | Tipo logico | Descricao |
|---|---|---|
| `data` | Date | Data da observacao |
| `termo` | String | Termo pesquisado |
| `geo` | String | Regiao da consulta |
| `indice_original` | String | Valor exportado pelo Google |
| `indice` | Double | Indice numerico interpretado |
| `status_indice` | String | Classificacao do valor |
| `janela_inicio` | Date | Primeiro dia da consulta |
| `janela_fim` | Date | Ultimo dia da consulta |
| `id_execucao` | String | Identificador da execucao |
| `origem_bronze` | String | Chave do CSV original |

Regras:

- Rejeitar datas invalidas.
- Rejeitar duplicatas temporais.
- Conferir os sete dias esperados.
- Validar indices entre 0 e 100.
- Preservar valores ausentes ou censurados.
- Nao interpolar observacoes.

### 5.2. interesse_geografico.parquet

**Granularidade:** uma localidade retornada pelo Google
Trends, por termo, regiao, janela e execucao.

| Coluna | Tipo logico | Descricao |
|---|---|---|
| `municipio_original` | String | Localidade da origem |
| `municipio_padronizado` | String | Nome reconhecido na referencia |
| `codigo_ibge` | String | Codigo oficial, quando disponivel |
| `termo` | String | Termo pesquisado |
| `geo` | String | Regiao consultada |
| `indice_original` | String | Valor original |
| `indice` | Double | Valor numerico interpretado |
| `status_indice` | String | Classificacao do indice |
| `status_municipio` | String | Resultado da correspondencia |
| `janela_inicio` | Date | Primeiro dia da consulta |
| `janela_fim` | Date | Ultimo dia da consulta |
| `id_execucao` | String | Identificador da execucao |
| `origem_bronze` | String | Chave do CSV original |

A referencia municipal atual possui 78 municipios,
mas ainda nao inclui os codigos IBGE.

O reconhecimento municipal utiliza correspondencia
exata apos normalizacao do nome.

Valores de `status_municipio`:

- `municipio_es_reconhecido`
- `nao_identificado_na_referencia`

Uma localidade nao reconhecida nao deve ser
automaticamente tratada como municipio do ES.

### 5.3. qualidade_dados.parquet

**Granularidade:** uma linha por execucao Silver.

| Coluna | Descricao |
|---|---|
| `termo` | Termo pesquisado |
| `geo` | Regiao consultada |
| `janela_inicio` | Inicio da consulta |
| `janela_fim` | Fim da consulta |
| `id_execucao` | Identificador da execucao |
| `quantidade_dias` | Registros temporais |
| `datas_completas` | Cobertura integral da janela |
| `quantidade_localidades` | Registros geograficos |
| `municipios_reconhecidos` | Correspondencias municipais |
| `localidades_nao_identificadas` | Correspondencias pendentes |
| `indices_geograficos_ausentes` | Valores ausentes |
| `indices_geograficos_censurados` | Valores censurados |
| `indices_geograficos_zero` | Zeros informados |
| `indices_temporais_ausentes` | Ausencias temporais |
| `municipios_na_referencia` | Quantidade na tabela de referencia |
| `origem_bronze` | Prefixo da coleta original |
| `processamento_utc` | Momento de processamento |

### 5.4. Classificacao dos indices

| Status | Significado |
|---|---|
| `observado` | Indice numerico positivo |
| `zero_observado` | Zero informado explicitamente |
| `ausente` | Campo sem valor |
| `censurado_menor_1` | Valor da origem informado como menor que 1 |
| `invalido` | Valor nao reconhecido ou fora do intervalo |

Valores ausentes nao devem ser convertidos em zero.
Valores censurados nao devem ser tratados como 0,5
na Silver.

## 6. Gold estadual — schema 2

Metodo: `media_razoes_protegida_v1`. Referencia e diferencas explicitas
em [metodologia_estadual.md](metodologia_estadual.md).
Agrupa todas as leituras validas com pelo menos seis observacoes por ultimo dia
observado e contagem; usa medias, razoes atual/referencia e normalizacao final.
Nao aplica corte de tres pares positivos ou de dispersao. Perdas de escala
geram componentes independentes; cada componente e normalizado pelo proprio maximo.

Prefixo: `gold/base_dengue_trends/google_trends/BR-ES/execucao=ID/`.
Cópia plana (G-6.3): `gold/base_dengue_trends/trends_<tabela>_<AAAAMMDD>.parquet`, com a versão vigente em
`gold/base_dengue_trends/ultima_versao.json`. O mesmo vale para a Silver consolidada
(`trends_serie_temporal`, `trends_interesse_geografico`, `trends_qualidade_dados`), com as colunas
`janela_origem` e `execucao_origem`.
Cada novo snapshot usa ID novo e nunca substitui objetos existentes.
Os tres Parquet incluem `metodologia` e `versao_schema`.
Snapshots anteriores preservam sua metodologia; nao misturar escalas e versoes.

### 6.1. serie_historica.parquet

Uma linha por data e componente. Indice relativo derivado de observacoes estaduais.

| Coluna | Descricao |
|---|---|
| data, termo, geo | Identidade da serie |
| componente_escala | Componente conectado, sem comparacao entre componentes |
| indice_medio_calibrado | Media diaria apos divisao pelos fatores, antes de normalizar |
| normalizador_componente | Maximo da media diaria no componente |
| indice_reconstruido | Media diaria/maximo x 100; componente todo zero permanece zero |
| status_indice | observado_calibrado_normalizado, zero_observado ou ausente_ou_censurado |
| natureza_valor | derivado_de_observacoes; nao constitui observacao municipal |
| quantidade_observacoes | Grupos de leituras na data, inclusive grupos sem valor nessa data |
| quantidade_indices_positivos | Grupos com indice calibrado positivo |
| quantidade_leituras_validas | Leituras numericas participantes antes da media de grupo |
| quantidade_zeros_origem | Zeros observados nas leituras de origem |
| quantidade_ausencias_origem | Ausencias/censuras nas leituras de origem |
| janelas_origem | Intervalos participantes, separados por ponto e virgula |
| regime_google | Regime de medicao do Google: `2011_2015`, `2016_2021` ou `2022_atual` (ver secao 8) |

### 6.2. janelas_processadas.parquet

Uma linha por grupo de leituras (nao necessariamente uma por janela nominal).

| Coluna | Descricao |
|---|---|
| grupo_leituras | Ultima data numerica e quantidade de observacoes do grupo |
| janela, id_execucao, origem_silver | Representante lexical mais recente, para compatibilidade de proveniencia |
| janelas_origem_grupo | Todas as janelas nominais participantes |
| ids_execucoes_origem, origens_silver | Arrays JSON com todos os IDs e objetos participantes |
| versoes_disponiveis, versoes_utilizadas | Quantidade de leituras validas participantes no grupo |
| fator_divisor_original | Divisor acumulado da média das razões |
| fator_escala | Inverso do divisor, antes da normalizacao final |
| componente_escala | Componente de escala |
| janela_referencia | Janela representativa usada como referencia |
| dias_sobrepostos_validos | Pares numericos sobrepostos, inclusive zeros |
| pares_positivos | Pares estritamente positivos; diagnostico |
| pares_finitos, razoes_descartadas | Razoes finitas e razoes nao utilizaveis |
| semi_fator | Media de atual/referencia, inclusive razoes zero |
| dispersao_relativa | Mediana do desvio relativo a media; diagnostico sem corte |
| status_calibracao, motivo_calibracao | Ligacao aceita ou motivo para iniciar componente |
| alerta_poucos_pares_positivos | Ligacao aceita com menos de tres pares positivos |

### 6.3. qualidade_historico.parquet

Uma linha por componente. Campos: `componente_escala`, `data_inicio`,
`data_fim`, `quantidade_janelas` (grupos), `dias_unicos`, `dias_esperados`,
`dias_sem_observacao`, `dias_sem_indice`, `dias_com_multiplas_janelas`,
`comparavel_com_outros_componentes` (false quando ha componentes separados),
`maximo_antes_normalizacao` e `normalizacao` (maximo_100 ou sem_escala_positiva).
Nao ha pontuacao sintetica de qualidade.

### 6.4. _SUCCESS.json

Publicado e conferido apos os tres Parquet. Contem `run_id`, `ambiente`,
`metodologia`, `versao_schema`,
`normalizacao`, `protecoes_adicionais`, `janelas` (grupos),
`janelas_entrada` (janelas nominais), contagens de leituras recebidas/utilizadas/
descartadas, `componentes`, `linhas_historico` e `arquivos`.
O marcador indica publicacao concluida; nao comprova validade epidemiologica.

## 6B. Gold municipal

Publicada junto da Gold estadual, no mesmo `execucao=<id>`. Metodologia
`participacao_ponderada_v1`: a participacao de cada municipio nas buscas do estado e
ponderada pelo proxy Populacao x PIB (`processamento/pesos_municipais.csv`) e multiplicada
pelo total estadual acumulado em sete dias. Cada valor acumula sete dias e e indexado pelo
dia final da janela; nao e diario. Municipio sem valor positivo em nenhuma data nao e
publicado (51 dos 78 municipios com peso na execucao de 24/11/2026: os demais nao aparecem entre as localidades que o Google devolve, e Pinheiros aparece sem valor positivo).

### 6B.1. serie_municipal.parquet

Uma linha por municipio e dia final de janela (47.940 linhas na execucao de 24/11/2026).

| Coluna | Tipo | Aceita nulo | Descricao |
|---|---|---|---|
| `municipio_padronizado` | texto | nao | Nome normalizado do municipio |
| `data` | data | nao | Dia final da janela de sete dias |
| `valor` | decimal | nao | Indice municipal acumulado em sete dias, na escala da Gold estadual |
| `dias_acumulados` | inteiro | nao | Sempre 7 |
| `status_valor` | texto | nao | `estimado` ou `zero_estimado` |
| `metodologia` | texto | nao | `participacao_ponderada_v1` |
| `regime_google` | texto | nao | `2011_2015`, `2016_2021` ou `2022_atual` (ver secao 8) |

### 6B.2. qualidade_municipal.parquet

Uma linha por municipio publicado.

| Coluna | Tipo | Aceita nulo | Descricao |
|---|---|---|---|
| `municipio_padronizado` | texto | nao | Nome normalizado do municipio |
| `dias` | inteiro | nao | Datas da serie do municipio |
| `dias_positivos` | inteiro | nao | Datas com valor maior que zero |
| `participacao_media` | decimal | nao | Participacao media do municipio nas buscas do estado |
| `valor_maximo` | decimal | nao | Maior valor da serie |
| `metodologia` | texto | nao | `participacao_ponderada_v1` |

## 7. Homologacoes realizadas

### Bronze e Silver

Execucao:

`manual__2026-11-03T10_59_48_00_00`

Periodo: 24/10/2026 a 30/10/2026.

Resultados:

| Indicador | Quantidade |
|---|---:|
| Dias | 7 |
| Registros geograficos | 49 |
| Municipios reconhecidos | 47 |
| Localidades nao identificadas | 2 |
| Indices geograficos ausentes | 23 |

### Gold

Snapshot:

`homologacao_gold_publicacao_001`

Periodo: 23/10/2026 a 30/10/2026.

Resultados:

| Indicador | Quantidade |
|---|---:|
| Janelas consolidadas | 2 |
| Dias unicos | 8 |
| Componentes de escala | 1 |
| Dias sem observacao | 0 |
| Dias sem indice | 0 |
| Parquet publicados | 3 |

O marcador `_SUCCESS.json` foi consultado e validado
diretamente no MinIO.

## 8. Limitacoes

1. Os indices sao relativos e normalizados.
2. Consultas diferentes podem ter escalas diferentes.
3. Nao ha correspondencia direta com casos epidemiologicos.
4. A serie estadual nao equivale a serie municipal diaria.
5. Valores ausentes nao equivalem a zero.
6. Algumas localidades exigem verificacao territorial.
7. A coleta depende do funcionamento da interface web do Trends.
8. A calibracao Gold ainda nao foi validada em escala multianual.
9. A estabilidade de coletas historicas antigas nao foi demonstrada.
10. Uma execucao bem-sucedida nao garante comparabilidade estatistica.
11. O Google anotou no grafico do ES tres mudancas de medicao: 2011-01-01 (atribuicao
    geografica, retroativa; e o inicio da base), 2016-01-01 e 2022-01-01 (sistema de coleta,
    sem documentacao tecnica publica; a de 2016 foi aplicada retroativamente em 2017). A serie
    nao e corrigida: a coluna `regime_google` marca o regime de cada linha, e o teste de quebra
    esta descrito em `cobertura_dados.md`.

12. Na serie municipal, o Google so lista municipios em parte das semanas (ver
    `cobertura_dados.md`); a semana sem listagem e "nao listado", nunca zero.
