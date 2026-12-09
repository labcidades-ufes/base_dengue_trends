# Cobertura de buscas por municipio: de onde vem a serie, desde quando e quem nao tem.
# Roda no container (imagem base_dengue-processamento) com MINIO_*. Saida: /diag/municipios_buscas.csv
suppressPackageStartupMessages({ library(DBI); library(duckdb) })
source("/app/minio_compartilhado.R"); source("/app/metodologia_casos.R")
s3 <- gt_configurar_minio()
uvs <- gt_ler_ultima_versao("silver", s3)$conteudos
uvg <- gt_ler_ultima_versao("gold", s3)$conteudos
baixar <- function(uv, c) { tmp <- tempfile(fileext = ".parquet"); writeBin(gt_baixar_objeto(uv[[c]]$arquivo, s3), tmp); tmp }
con <- DBI::dbConnect(duckdb::duckdb())
ig <- baixar(uvs, "trends_interesse_geografico"); sm <- baixar(uvg, "trends_serie_municipal")
q <- function(sql, ...) DBI::dbGetQuery(con, sprintf(sql, ...))

cat("== Janelas com interesse geografico: largura em dias e ano de inicio ==\n")
print(q("SELECT date_diff('day', CAST(janela_inicio AS DATE), CAST(janela_fim AS DATE)) + 1 AS largura_dias,
         year(CAST(janela_inicio AS DATE)) AS ano_inicio,
         count(DISTINCT CAST(janela_inicio AS VARCHAR) || '_' || CAST(janela_fim AS VARCHAR)) AS janelas
         FROM read_parquet('%s') GROUP BY 1, 2 ORDER BY 2, 1", ig), row.names = FALSE)

cat("== Gold municipal: periodo coberto ==\n")
print(q("SELECT min(data) AS primeira_data, max(data) AS ultima_data, count(DISTINCT municipio_padronizado) AS municipios,
         count(DISTINCT data) AS dias FROM read_parquet('%s')", sm), row.names = FALSE)

g7 <- q("SELECT municipio_padronizado AS nome,
          count(DISTINCT CAST(janela_inicio AS VARCHAR)) AS janelas_7d_com_registro,
          count(DISTINCT CASE WHEN indice > 0 THEN CAST(janela_inicio AS VARCHAR) END) AS janelas_7d_indice_positivo,
          min(CAST(janela_inicio AS DATE)) AS primeira_janela, max(CAST(janela_inicio AS DATE)) AS ultima_janela
        FROM read_parquet('%s')
        WHERE date_diff('day', CAST(janela_inicio AS DATE), CAST(janela_fim AS DATE)) + 1 = 7
          AND status_municipio = 'municipio_es_reconhecido'
        GROUP BY 1", ig)
gall <- q("SELECT municipio_padronizado AS nome, count(DISTINCT CAST(janela_inicio AS VARCHAR)) AS janelas_todas_larguras
         FROM read_parquet('%s') WHERE status_municipio = 'municipio_es_reconhecido' GROUP BY 1", ig)
gg <- q("SELECT municipio_padronizado AS nome, count(*) AS dias_gold, sum(CASE WHEN valor > 0 THEN 1 ELSE 0 END) AS dias_gold_positivos,
          min(data) AS gold_primeira, max(data) AS gold_ultima FROM read_parquet('%s') GROUP BY 1", sm)

ref <- utils::read.csv("/controle/municipios_ibge.csv", stringsAsFactors = FALSE, fileEncoding = "UTF-8")
ref$chave <- gc_normalizar_nome(ref$nome)
juntar <- function(d, x) { x$chave <- gc_normalizar_nome(x$nome); x$nome <- NULL; merge(d, x, by = "chave", all.x = TRUE) }
r <- juntar(juntar(juntar(ref, g7), gall), gg)
for (c in c("janelas_7d_com_registro", "janelas_7d_indice_positivo", "janelas_todas_larguras", "dias_gold", "dias_gold_positivos"))
  r[[c]][is.na(r[[c]])] <- 0
r$situacao <- ifelse(r$dias_gold_positivos > 0, "com_serie_na_gold",
              ifelse(r$janelas_todas_larguras > 0 | r$janelas_7d_com_registro > 0, "aparece_no_google_sem_serie_na_gold",
                     "nunca_aparece_no_google"))
r <- r[order(r$situacao, r$nome), c("codigo_ibge", "nome", "situacao", "janelas_7d_com_registro", "janelas_7d_indice_positivo",
       "janelas_todas_larguras", "primeira_janela", "ultima_janela", "dias_gold", "dias_gold_positivos", "gold_primeira", "gold_ultima")]
cat("== Situacao dos 78 municipios ==\n"); print(table(r$situacao))
cat("== Municipios sem serie na Gold ==\n")
print(r[r$situacao != "com_serie_na_gold", c("codigo_ibge", "nome", "situacao", "janelas_7d_com_registro", "janelas_todas_larguras")], row.names = FALSE)
utils::write.csv(r, "/diag/municipios_buscas.csv", row.names = FALSE, fileEncoding = "UTF-8")
cat("DIAG_BUSCAS_OK: /diag/municipios_buscas.csv\n")
DBI::dbDisconnect(con, shutdown = TRUE)
