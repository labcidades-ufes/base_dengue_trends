# Funcoes compartilhadas de acesso ao MinIO - base_dengue_trends.
# GT_DOMINIO e o prefixo desta base em cada camada; outra base so e lida pelo
# argumento explicito "dominio" (ver gt_ler_ultima_versao).
GT_DOMINIO <- "base_dengue_trends"

# Nao publica, remove ou altera objetos por conta propria.
# As credenciais vem das variaveis MINIO_* que o datalake ja padroniza.
# A base nao monta arquivo de segredo: nao ha fallback em disco.

gt_configurar_minio <- function() {
  obrigatorias <- c("MINIO_ENDPOINT", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "MINIO_BUCKET")
  ausentes <- obrigatorias[!nzchar(Sys.getenv(obrigatorias))]
  if (length(ausentes)) stop("Configuracoes MinIO ausentes: ", paste(ausentes, collapse = ", "))
  origem <- Sys.getenv("MINIO_ENDPOINT")
  endpoint <- sub("/+$", "", sub("^https?://", "", origem))
  https <- tolower(Sys.getenv("MINIO_USE_SSL", "false")) %in% c("true", "1", "yes")
  if (grepl("^https://", origem)) https <- TRUE
  if (grepl("^http://", origem)) https <- FALSE
  Sys.setenv(AWS_ACCESS_KEY_ID = Sys.getenv("MINIO_ACCESS_KEY"),
             AWS_SECRET_ACCESS_KEY = Sys.getenv("MINIO_SECRET_KEY"),
             AWS_REGION = "", AWS_DEFAULT_REGION = "")
  list(bucket = Sys.getenv("MINIO_BUCKET"), base_url = endpoint,
       region = "", use_https = https, url_style = "path", check_region = FALSE)
}

gt_listar_objetos <- function(prefixo, s3_args) {
  objetos <- do.call(aws.s3::get_bucket, c(s3_args, list(prefix = prefixo, max = Inf)))
  if (is.null(objetos) || identical(objetos, FALSE))
    stop("Falha ao listar objetos no MinIO: ", prefixo)
  if (!length(objetos)) return(character())
  chaves <- vapply(objetos, function(obj) {
    if (is.null(obj$Key)) "" else as.character(obj$Key)
  }, character(1))
  unique(chaves[nzchar(chaves)])
}

gt_baixar_objeto <- function(chave, s3_args) {
  conteudo <- do.call(aws.s3::get_object, c(list(object = chave), s3_args))
  if (!is.raw(conteudo) || !length(conteudo))
    stop("Objeto MinIO ausente, vazio ou inacessivel: ", chave)
  conteudo
}

gt_objeto_existe <- function(chave, s3_args) {
  chave %in% gt_listar_objetos(chave, s3_args)
}

# ---- Publicacao plana (datalake G-6.3) --------------------------------------
# Caminho: <camada>/<GT_DOMINIO>/<conteudo>_<AAAAMMDD>.parquet
# A versao mais recente e declarada em <camada>/<GT_DOMINIO>/ultima_versao.json
# (referencia explicita; nao depende da ordem dos nomes). As pastas execucao=
# e janela= continuam existindo como area de trabalho e auditoria.

gt_data_plana <- function() format(Sys.time(), "%Y%m%d", tz = "America/Sao_Paulo")

gt_chave_plana <- function(camada, conteudo, data = gt_data_plana())
  sprintf("%s/%s/%s_%s.parquet", camada, GT_DOMINIO, conteudo, data)

gt_publicar_plano <- function(arquivo, camada, conteudo, s3_args, data = gt_data_plana()) {
  chave <- gt_chave_plana(camada, conteudo, data)
  bytes <- readBin(arquivo, "raw", n = file.info(arquivo)$size)
  if (!length(bytes)) stop("Arquivo vazio: ", arquivo)
  ok <- do.call(aws.s3::put_object, c(list(file = arquivo, object = chave), s3_args))
  if (!isTRUE(ok)) stop("Falha ao publicar no MinIO: ", chave)
  if (!identical(gt_baixar_objeto(chave, s3_args), bytes))
    stop("Conteudo publicado difere do local: ", chave)
  chave
}

gt_ler_ultima_versao <- function(camada, s3_args, dominio = GT_DOMINIO) {
  chave <- sprintf("%s/%s/ultima_versao.json", camada, dominio)
  if (!gt_objeto_existe(chave, s3_args)) return(list(conteudos = list()))
  x <- tryCatch(jsonlite::fromJSON(rawToChar(gt_baixar_objeto(chave, s3_args)), simplifyVector = FALSE),
                error = function(e) list())
  if (!is.list(x$conteudos)) x$conteudos <- list()
  x
}

# itens: lista nomeada conteudo -> list(arquivo = <chave>, linhas = <n>, ...)
gt_registrar_ultima_versao <- function(camada, itens, execucao, s3_args) {
  x <- gt_ler_ultima_versao(camada, s3_args)
  agora <- format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")
  for (n in names(itens)) x$conteudos[[n]] <- c(itens[[n]], list(execucao = execucao, atualizado_em = agora))
  x$dominio <- GT_DOMINIO; x$camada <- camada; x$atualizado_em <- agora
  chave <- sprintf("%s/%s/ultima_versao.json", camada, GT_DOMINIO)
  tmp <- tempfile(fileext = ".json"); on.exit(unlink(tmp), add = TRUE)
  writeLines(jsonlite::toJSON(x, auto_unbox = TRUE, pretty = TRUE, null = "null"), tmp, useBytes = TRUE)
  bytes <- readBin(tmp, "raw", n = file.info(tmp)$size)
  ok <- do.call(aws.s3::put_object, c(list(file = tmp, object = chave), s3_args))
  if (!isTRUE(ok)) stop("Falha ao publicar ", chave)
  if (!identical(gt_baixar_objeto(chave, s3_args), bytes)) stop("Conteudo difere do local: ", chave)
  cat("ULTIMA_VERSAO_REGISTRADA: ", chave, " | ", paste(names(itens), collapse = ", "), "\n", sep = "")
  invisible(chave)
}

# ---- Regimes de medicao do Google Trends --------------------------------------
# O Google anotou no grafico do ES tres mudancas sem documentacao tecnica publica:
#   2011-01-01 melhoria na atribuicao geografica (retroativa; inicio da base);
#   2016-01-01 melhoria no sistema de coleta (aplicada retroativamente em 2017);
#   2022-01-01 melhoria no sistema de coleta.
# A serie nao e corrigida; cada linha so recebe o regime em que foi medida.
gt_regime_google <- function(datas) {
  d <- as.Date(datas)
  out <- ifelse(d >= as.Date("2022-01-01"), "2022_atual",
         ifelse(d >= as.Date("2016-01-01"), "2016_2021",
         ifelse(d >= as.Date("2011-01-01"), "2011_2015", NA_character_)))
  as.character(out)
}
