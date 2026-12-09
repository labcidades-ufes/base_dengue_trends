# Diagnostico: quantos municipios cada janela de sete dias trouxe no mapa do Google.
#
# Pergunta que responde: a ausencia de sinal municipal a partir de 10/05/2026 vem do
# Google (o geoMap chegou vazio) ou da nossa coleta/Silver (o geoMap chegou, mas os
# municipios se perderam no caminho)?
#
# Le a Silver plana mais recente (silver/base_dengue_trends/trends_interesse_geografico_*)
# e, por janela de sete dias, conta: localidades devolvidas, municipios do ES
# reconhecidos, e reconhecidos com indice > 0. Le tambem a Gold municipal
# (gold/base_dengue_trends/trends_serie_municipal_*) e conta municipios com sinal por mes.
#
# Leitura apenas: nao escreve no MinIO. Relatorios em /saida/:
#   diagnostico_municipios_por_janela.csv   (uma linha por janela de sete dias)
#   diagnostico_municipios_por_mes.csv      (Silver x Gold, por mes)
#
# Uso (imagem utils-r_duckdb, variaveis MINIO_*, pasta de saida montada em /saida):
#   Rscript diagnostico_municipios_por_janela.R
source("utils.R")

PREFIXO_SILVER <- "silver/base_dengue_trends/"
PREFIXO_GOLD <- "gold/base_dengue_trends/"
PASTA_SAIDA <- Sys.getenv("PASTA_SAIDA", "/saida")
dir.create(PASTA_SAIDA, showWarnings = FALSE, recursive = TRUE)

# Arquivo mais recente de um conteudo na pasta plana (nome termina em _AAAAMMDD.parquet).
ultimo_arquivo <- function(prefixo, conteudo) {
  todos <- list_parquet_files_in_minio(prefixo)
  alvo <- todos[grepl(sprintf("/%s_[0-9]{8}[.]parquet$", conteudo), todos)]
  if (!length(alvo)) stop("Nenhum arquivo ", conteudo, " em ", prefixo)
  sort(alvo, decreasing = TRUE)[1]
}

bucket <- Sys.getenv("MINIO_BUCKET", "airflow")
silver <- ultimo_arquivo(PREFIXO_SILVER, "trends_interesse_geografico")
gold <- tryCatch(ultimo_arquivo(PREFIXO_GOLD, "trends_serie_municipal"), error = function(e) NA_character_)
cat("SILVER_LIDA: ", silver, "\n", sep = "")
if (!is.na(gold)) cat("GOLD_LIDA: ", gold, "\n", sep = "")

s3 <- function(chave) sprintf("s3://%s/%s", bucket, sub(sprintf("^%s/", bucket), "", chave))

por_janela <- query_parquet_from_minio(sprintf("
  SELECT janela_inicio, janela_fim,
         COUNT(*)                                                        AS localidades_devolvidas,
         COUNT(*) FILTER (WHERE status_municipio = 'municipio_es_reconhecido') AS municipios_reconhecidos,
         COUNT(*) FILTER (WHERE status_municipio = 'municipio_es_reconhecido'
                            AND indice > 0)                              AS municipios_com_indice,
         COUNT(DISTINCT id_execucao)                                     AS execucoes
  FROM read_parquet('%s')
  WHERE CAST(janela_fim AS DATE) - CAST(janela_inicio AS DATE) = 6
  GROUP BY janela_inicio, janela_fim
  ORDER BY janela_inicio", s3(silver)))

# Janelas de sete dias que existem na coleta mas nao trouxeram nenhuma localidade:
# nao aparecem acima (GROUP BY so ve linhas), entao sao apontadas pela lacuna de datas.
datas <- as.Date(por_janela$janela_inicio)
esperadas <- seq(min(datas), max(datas), by = "7 days")
sem_linhas <- setdiff(as.character(esperadas), as.character(datas))
cat("JANELAS_7D_NA_SILVER: ", nrow(por_janela), " | sem nenhuma linha: ", length(sem_linhas), "\n", sep = "")

por_janela$mes <- substr(as.character(por_janela$janela_inicio), 1, 7)
utils::write.csv(por_janela, file.path(PASTA_SAIDA, "diagnostico_municipios_por_janela.csv"), row.names = FALSE)

resumo_silver <- do.call(rbind, lapply(split(por_janela, por_janela$mes), function(x) data.frame(
  mes = x$mes[1], janelas = nrow(x),
  mediana_localidades = stats::median(x$localidades_devolvidas),
  mediana_reconhecidos = stats::median(x$municipios_reconhecidos),
  mediana_com_indice = stats::median(x$municipios_com_indice),
  janelas_sem_municipio_com_indice = sum(x$municipios_com_indice == 0))))

if (!is.na(gold)) {
  gold_mes <- query_parquet_from_minio(sprintf("
    SELECT strftime(CAST(data AS DATE), '%%Y-%%m') AS mes,
           COUNT(DISTINCT municipio_padronizado) FILTER (WHERE valor > 0) AS municipios_gold_com_sinal
    FROM read_parquet('%s') GROUP BY 1 ORDER BY 1", s3(gold)))
  resumo_silver <- merge(resumo_silver, gold_mes, by = "mes", all = TRUE)
}
utils::write.csv(resumo_silver, file.path(PASTA_SAIDA, "diagnostico_municipios_por_mes.csv"), row.names = FALSE)

recentes <- utils::tail(resumo_silver, 10)
cat("\nDIAGNOSTICO_RESUMO_ULTIMOS_MESES\n"); print(recentes, row.names = FALSE)

# Leitura do resultado:
#  - localidades_devolvidas = 0 ou janela ausente  -> o Google (ou a coleta) nao trouxe o mapa;
#    conferir o Bronze (geoMap.csv da janela) e os logs da coleta.
#  - localidades_devolvidas > 0 mas reconhecidos = 0 -> problema de reconhecimento de nomes na Silver.
#  - reconhecidos > 0 mas com_indice = 0            -> indice zero/censurado; o Google devolveu so a lista.
#  - Silver com municipios e Gold sem sinal         -> a perda esta no Processamento (Gold).
cat("\nDIAGNOSTICO_OK\n")
