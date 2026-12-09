#!/usr/bin/env Rscript

# Dominio: base_dengue_trends
# Descricao: exporta a Gold de buscas (Google Trends) em CSV e XLSX.
# Le as copias planas da Gold (gold/base_dengue_trends/trends_<tabela>_<AAAAMMDD>.parquet) e grava,
# em dataviz/base_dengue_trends/, um CSV por tabela (separador ";", Latin1) e uma planilha
# unica com uma aba por tabela. Nao calcula nada: so reformata a Gold.

library(openxlsx)
source("utils.R")

DOMINIO <- "base_dengue_trends"
PREFIXO_GOLD <- sprintf("gold/%s/", DOMINIO)
PREFIXO_SAIDA <- sprintf("dataviz/%s", DOMINIO)
ARQUIVO_XLSX <- "LabCidades - Dados base_dengue_trends.xlsx"
LIMITE_LINHAS_XLSX <- 1048575L

# tabela = TRUE se obrigatoria; FALSE se pode nao existir ainda
TABELAS <- list(serie_historica = TRUE, janelas_processadas = TRUE, qualidade_historico = TRUE, serie_municipal = FALSE, qualidade_municipal = FALSE)

ler_gold <- function(tabela, obrigatoria) {
  padrao <- sprintf("%s%s_[0-9]{8}[.]parquet$", "trends_", tabela)
  dados <- tryCatch(
    read_latest_parquet_from_minio(PREFIXO_GOLD, pattern = padrao),
    error = function(e) NULL
  )
  if (is.null(dados) || nrow(dados) == 0) {
    if (obrigatoria) stop(sprintf("Gold vazia ou ausente: %s%s%s_AAAAMMDD.parquet", PREFIXO_GOLD, "trends_", tabela))
    cat("[EXPORTACAO] Tabela opcional ausente, ignorada:", tabela, "\n")
    return(NULL)
  }
  cat("[EXPORTACAO] Lida:", tabela, "| linhas:", nrow(dados), "\n")
  dados
}

enviar <- function(arquivo_local, destino) {
  if (!isTRUE(upload_file_to_minio(local_file = arquivo_local, path = destino))) {
    stop(sprintf("Falha ao enviar %s para o MinIO.", destino))
  }
  cat("[EXPORTACAO] Salvo:", destino, "\n")
}

exportar_csv <- function(dados, tabela) {
  nome <- sprintf("labcidades_%s_%s.csv", DOMINIO, tabela)
  local <- file.path(tempdir(), nome)
  on.exit(unlink(local), add = TRUE)
  write.csv2(dados, file = local, fileEncoding = "Latin1", row.names = FALSE, na = "")
  enviar(local, file.path(PREFIXO_SAIDA, "csv", nome))
}

exportacao <- function() {
  wb <- createWorkbook()
  for (tabela in names(TABELAS)) {
    dados <- ler_gold(tabela, TABELAS[[tabela]])
    if (is.null(dados)) next
    exportar_csv(dados, tabela)
    if (nrow(dados) > LIMITE_LINHAS_XLSX) {
      cat("[EXPORTACAO] Tabela acima do limite do Excel, fica so no CSV:", tabela, "\n")
      next
    }
    addWorksheet(wb, substr(tabela, 1, 31))
    writeData(wb, substr(tabela, 1, 31), dados)
  }
  if (length(names(wb)) == 0) stop("Nenhuma tabela exportada.")
  local <- file.path(tempdir(), ARQUIVO_XLSX)
  on.exit(unlink(local), add = TRUE)
  saveWorkbook(wb, local, overwrite = TRUE)
  enviar(local, file.path(PREFIXO_SAIDA, "xlsx", ARQUIVO_XLSX))
}

tryCatch({
  cat("============================================================\n")
  cat("[EXPORTACAO] Iniciando", DOMINIO, "\n")
  cat("============================================================\n")
  exportacao()
  cat("[EXPORTACAO] Finalizada com sucesso\n")
}, error = function(e) {
  cat("[EXPORTACAO] Erro fatal:", conditionMessage(e), "\n")
  quit(status = 1)
})
