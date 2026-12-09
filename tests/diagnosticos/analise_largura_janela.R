# Analise do experimento de largura de janela (coleta em experimento_largura_janela.R).
#
# Compara janelas de 7, 14 e 28 dias do geoMap municipal do Google Trends contra os casos
# reais por municipio (Gold de base_dengue_casos), todos agregados em blocos de 28 dias,
# que e a unica resolucao comum as tres larguras. Mede:
#   1. cobertura: municipios com indice > 0, por janela e por bloco de 28 dias;
#   2. correlacao temporal por municipio (Spearman, 13 blocos) entre o nivel de busca e os
#      casos do mesmo bloco (defasagem 0) e do bloco seguinte (busca antecede casos);
#   3. concordancia espacial dentro de cada janela (indice x casos entre municipios);
#   4. repetibilidade: a mesma consulta coletada duas vezes (rep1 x rep2).
#
# Nivel de busca do municipio na janela = indice do geoMap / 100 x nivel estadual medio da
# janela (indice_reconstruido da Gold estadual, comparavel entre janelas). Municipio ausente
# do geoMap vale zero (abaixo do limiar de volume do Google). So blocos completos entram.
#
# Leitura apenas. Uso (imagem utils-r_duckdb, variaveis MINIO_*, --network da rede do MinIO):
#   -v <datalake>/saida_janelas:/dados  -v <dags>/base_dengue_trends/controle:/ref
#   -v <dags>/base_dengue_trends/tests/diagnosticos:/s    Rscript /s/analise_largura_janela.R
# Relatorios em /dados/analise/.

`%||%` <- function(a, b) if (is.null(a) || !length(a)) b else a

normalizar_nome <- function(x) {
  x <- toupper(trimws(as.character(x)))
  x <- iconv(x, from = "UTF-8", to = "ASCII//TRANSLIT", sub = "")
  x <- gsub("[^A-Z0-9 ]", " ", x)
  trimws(gsub("[[:space:]]+", " ", x))
}

ler_geomap <- function(arq) {
  vazio <- data.frame(chave = character(), indice = numeric(), stringsAsFactors = FALSE)
  linhas <- sub("^﻿", "", readLines(arq, warn = FALSE, encoding = "UTF-8"))
  i <- grep("^\"?(Cidade|City|Munic)", linhas, ignore.case = TRUE)[1]
  if (is.na(i) || length(linhas) < i + 1L) return(vazio)
  d <- utils::read.csv(text = paste(linhas[i:length(linhas)], collapse = "\n"),
                       header = TRUE, stringsAsFactors = FALSE, check.names = FALSE)
  if (!nrow(d) || ncol(d) < 2L) return(vazio)
  v <- trimws(as.character(d[[2]]))
  v[v == "<1"] <- "0.5"
  data.frame(chave = normalizar_nome(d[[1]]),
             indice = suppressWarnings(as.numeric(gsub(",", ".", v, fixed = TRUE))),
             stringsAsFactors = FALSE)
}

# geoMap de todas as janelas coletadas -> uma linha por (janela, municipio da referencia).
carregar_janelas <- function(pasta, ref) {
  arqs <- list.files(pasta, pattern = "^geoMap\\.csv$", recursive = TRUE, full.names = TRUE)
  m <- regmatches(arqs, regexec("L([0-9]+)/([0-9-]{10})_([0-9-]{10})/rep([0-9]+)/geoMap\\.csv$", arqs))
  ok <- lengths(m) == 5L
  arqs <- arqs[ok]; m <- m[ok]
  janelas <- do.call(rbind, lapply(seq_along(arqs), function(k) {
    g <- ler_geomap(arqs[k])
    casado <- match(g$chave, ref$chave)
    data.frame(largura = as.integer(m[[k]][2]), ini = as.Date(m[[k]][3]), fim = as.Date(m[[k]][4]),
               rep = as.integer(m[[k]][5]), n_localidades = nrow(g), n_nao_reconhecidas = sum(is.na(casado)),
               nomes_nao_reconhecidos = paste(g$chave[is.na(casado)], collapse = ";"),
               stringsAsFactors = FALSE)
  }))
  longo <- do.call(rbind, lapply(seq_along(arqs), function(k) {
    g <- ler_geomap(arqs[k])
    idx <- g$indice[match(ref$chave, g$chave)]
    data.frame(largura = as.integer(m[[k]][2]), ini = as.Date(m[[k]][3]), fim = as.Date(m[[k]][4]),
               rep = as.integer(m[[k]][5]), cod6 = ref$cod6, indice = idx, stringsAsFactors = FALSE)
  }))
  list(janelas = janelas, longo = longo)
}

rho <- function(x, y, minimo = 8L) {
  ok <- is.finite(x) & is.finite(y)
  if (sum(ok) < minimo || stats::sd(x[ok]) == 0 || stats::sd(y[ok]) == 0) return(NA_real_)
  suppressWarnings(stats::cor(x[ok], y[ok], method = "spearman"))
}

# longo: largura, ini, fim, rep, cod6, indice | casos: cod6, data_inicio_se, casos
# estado: data, nivel | inicio: primeiro dia do periodo | bloco: dias do bloco comum
analisar <- function(longo, casos, estado, inicio, bloco = 28L) {
  rep1 <- longo[longo$rep == 1L, ]
  cods <- sort(unique(longo$cod6))
  nivel_estado <- function(a, b) mean(estado$nivel[estado$data >= a & estado$data <= b], na.rm = TRUE)
  casos_janela <- function(a, b) {
    s <- casos[casos$data_inicio_se >= a & casos$data_inicio_se <= b - 6L, ]
    if (!nrow(s)) return(stats::setNames(rep(NA_real_, length(cods)), cods))
    v <- tapply(s$casos, s$cod6, sum, na.rm = TRUE)
    stats::setNames(as.numeric(v[as.character(cods)]), cods)
  }

  chaves <- unique(rep1[, c("largura", "ini", "fim")])
  chaves <- chaves[order(chaves$largura, chaves$ini), ]
  lin <- list(); espacial <- list()
  for (k in seq_len(nrow(chaves))) {
    w <- chaves[k, ]
    d <- rep1[rep1$largura == w$largura & rep1$ini == w$ini, ]
    idx <- stats::setNames(d$indice, d$cod6)[as.character(cods)]
    idx0 <- ifelse(is.na(idx), 0, idx)
    ne <- nivel_estado(w$ini, w$fim)
    cs <- casos_janela(w$ini, w$fim)
    nivel <- idx0 / 100 * ne
    espacial[[k]] <- data.frame(largura = w$largura, ini = w$ini,
      municipios_com_indice = sum(idx0 > 0), nivel_estado = ne,
      rho_espacial = if (sum(cs > 0, na.rm = TRUE) >= 5L) rho(idx0, cs, 5L) else NA_real_)
    lin[[k]] <- data.frame(largura = w$largura, ini = w$ini, cod6 = cods, nivel = nivel, casos = cs,
                           bloco = as.integer(floor(as.numeric(w$ini - inicio) / bloco)) + 1L)
  }
  lin <- do.call(rbind, lin); espacial <- do.call(rbind, espacial)

  # Blocos completos: todas as janelas (bloco / largura) presentes.
  n_esperado <- bloco %/% unique(lin$largura)
  names(n_esperado) <- unique(lin$largura)
  cont <- stats::aggregate(ini ~ largura + bloco, lin[!duplicated(lin[c("largura", "ini")]), ], length)
  cont <- cont[cont$ini == n_esperado[as.character(cont$largura)], ]
  completos <- paste(cont$largura, cont$bloco)
  lin <- lin[paste(lin$largura, lin$bloco) %in% completos, ]

  # Agrega no bloco: nivel = media das janelas; casos = soma das semanas do bloco.
  por_bloco <- stats::aggregate(nivel ~ largura + bloco + cod6, lin, mean)
  casos_bloco <- stats::aggregate(casos ~ largura + bloco + cod6, lin, sum)
  b <- merge(por_bloco, casos_bloco, by = c("largura", "bloco", "cod6"))
  b <- b[order(b$largura, b$cod6, b$bloco), ]

  temporal <- do.call(rbind, lapply(split(b, list(b$largura, b$cod6), drop = TRUE), function(s) {
    s <- s[order(s$bloco), ]
    nxt <- c(s$casos[-1], NA)
    data.frame(largura = s$largura[1], cod6 = s$cod6[1], blocos = nrow(s),
               blocos_com_sinal = sum(s$nivel > 0), rho_lag0 = rho(s$nivel, s$casos),
               rho_lag1 = rho(s$nivel, nxt), stringsAsFactors = FALSE)
  }))

  resumo <- do.call(rbind, lapply(split(temporal, temporal$largura), function(s) {
    e <- espacial[espacial$largura == s$largura[1], ]
    data.frame(largura = s$largura[1],
      janelas = nrow(e), blocos_completos = length(unique(b$bloco[b$largura == s$largura[1]])),
      municipios_com_indice_por_janela = round(mean(e$municipios_com_indice), 1),
      municipio_blocos_com_sinal_pct = round(100 * sum(s$blocos_com_sinal) / sum(s$blocos), 1),
      municipios_correlacionaveis = sum(!is.na(s$rho_lag0)),
      rho_lag0_mediana = round(stats::median(s$rho_lag0, na.rm = TRUE), 3),
      rho_lag1_mediana = round(stats::median(s$rho_lag1, na.rm = TRUE), 3),
      rho_espacial_mediana = round(stats::median(e$rho_espacial, na.rm = TRUE), 3))
  }))
  list(resumo = resumo, janelas = espacial, temporal = temporal)
}

repetibilidade <- function(longo) {
  r2 <- unique(longo[longo$rep == 2L, c("largura", "ini")])
  if (!nrow(r2)) return(data.frame())
  do.call(rbind, lapply(seq_len(nrow(r2)), function(k) {
    a <- longo[longo$largura == r2$largura[k] & longo$ini == r2$ini[k] & longo$rep == 1L, ]
    b <- longo[longo$largura == r2$largura[k] & longo$ini == r2$ini[k] & longo$rep == 2L, ]
    x <- ifelse(is.na(a$indice), 0, a$indice); y <- ifelse(is.na(b$indice), 0, b$indice)
    uniao <- sum(x > 0 | y > 0)
    data.frame(largura = r2$largura[k], ini = r2$ini[k], municipios_rep1 = sum(x > 0), municipios_rep2 = sum(y > 0),
               jaccard = if (uniao) round(sum(x > 0 & y > 0) / uniao, 3) else NA_real_,
               rho_rep1_rep2 = if (uniao >= 3L) rho(x, y, 3L) else NA_real_)
  }))
}

principal <- function() {
  source("utils.R")
  pasta <- Sys.getenv("PASTA_DADOS", "/dados")
  pasta_ref <- Sys.getenv("PASTA_REF", "/ref")
  saida <- file.path(pasta, "analise"); dir.create(saida, showWarnings = FALSE, recursive = TRUE)
  bucket <- Sys.getenv("MINIO_BUCKET", "airflow")
  # list_parquet_files_in_minio ja devolve a URL s3:// completa.
  s3 <- function(chave) if (grepl("^s3://", chave)) chave else
    sprintf("s3://%s/%s", bucket, sub(sprintf("^%s/", bucket), "", chave))
  ultimo <- function(prefixo, conteudo) {
    todos <- list_parquet_files_in_minio(prefixo)
    alvo <- todos[grepl(sprintf("/%s_[0-9]{8}[.]parquet$", conteudo), todos)]
    if (!length(alvo)) stop("Nenhum arquivo ", conteudo, " em ", prefixo)
    sort(alvo, decreasing = TRUE)[1]
  }
  inicio <- as.Date(Sys.getenv("TRENDS_PERIODO_INICIO", "2024-01-07"))
  fim <- as.Date(Sys.getenv("TRENDS_PERIODO_FIM", "2025-01-04"))

  ref <- utils::read.csv(file.path(pasta_ref, "municipios_ibge.csv"), encoding = "UTF-8", stringsAsFactors = FALSE)
  ref$chave <- normalizar_nome(ref$nome); ref$cod6 <- as.integer(ref$codigo_ibge %/% 10L)

  f_casos <- ultimo("gold/base_dengue_casos/", "casos_semanal")
  f_est <- ultimo("gold/base_dengue_trends/", "trends_serie_historica")
  cat("CASOS_LIDA: ", f_casos, "\nESTADO_LIDA: ", f_est, "\n", sep = "")
  casos <- query_parquet_from_minio(sprintf(
    "SELECT geocodigo, CAST(data_inicio_se AS DATE) AS data_inicio_se, casos FROM read_parquet('%s')
     WHERE nivel = 'municipio' AND data_inicio_se >= DATE '%s' AND data_inicio_se <= DATE '%s'",
    s3(f_casos), inicio, fim))
  casos$data_inicio_se <- as.Date(casos$data_inicio_se)
  casos$cod6 <- as.integer(ifelse(casos$geocodigo >= 1e6, casos$geocodigo %/% 10, casos$geocodigo))
  est <- query_parquet_from_minio(sprintf(
    "SELECT CAST(data AS DATE) AS data, componente_escala, indice_reconstruido AS nivel
     FROM read_parquet('%s') WHERE data >= DATE '%s' AND data <= DATE '%s'", s3(f_est), inicio, fim))
  est$data <- as.Date(est$data)
  comp <- sort(table(est$componente_escala), decreasing = TRUE)
  if (length(comp) > 1L) cat("AVISO_COMPONENTES_ESTADUAIS: ", paste(names(comp), comp, sep = "=", collapse = " "),
                             " - usando o maior\n", sep = "")
  est <- est[est$componente_escala == names(comp)[1], c("data", "nivel")]
  cat("DIAS_ESTADO_NO_PERIODO: ", nrow(est), " de ", as.integer(fim - inicio) + 1L, "\n", sep = "")

  d <- carregar_janelas(pasta, ref)
  cat("JANELAS_LIDAS: ", paste(names(table(d$janelas$largura)), table(d$janelas$largura), sep = "=", collapse = " "),
      " (inclui repeticoes)\n", sep = "")
  nr <- d$janelas[d$janelas$n_nao_reconhecidas > 0, ]
  if (nrow(nr)) cat("LOCALIDADES_NAO_RECONHECIDAS (mais frequentes): ",
                    paste(utils::head(names(sort(table(unlist(strsplit(nr$nomes_nao_reconhecidos, ";"))), decreasing = TRUE)), 8), collapse = " | "), "\n", sep = "")
  res <- analisar(d$longo, casos, est, inicio)
  rep <- repetibilidade(d$longo)
  utils::write.csv(res$resumo, file.path(saida, "resumo_largura.csv"), row.names = FALSE)
  utils::write.csv(res$janelas, file.path(saida, "janelas.csv"), row.names = FALSE)
  utils::write.csv(res$temporal, file.path(saida, "correlacao_por_municipio.csv"), row.names = FALSE)
  utils::write.csv(rep, file.path(saida, "repetibilidade.csv"), row.names = FALSE)
  utils::write.csv(d$janelas, file.path(saida, "inventario_janelas.csv"), row.names = FALSE)
  cat("\nRESUMO_POR_LARGURA\n"); print(res$resumo, row.names = FALSE)
  if (nrow(rep)) {
    cat("\nREPETIBILIDADE (mediana por largura)\n")
    print(stats::aggregate(cbind(jaccard, rho_rep1_rep2) ~ largura, rep, stats::median), row.names = FALSE)
  }
  cat("\nANALISE_RELATORIOS: ", saida, "\n", sep = "")
}

if (Sys.getenv("ANALISE_SEM_MAIN") != "1") principal()
