# ============================================================
# BASE DENGUE TRENDS - ETAPA DE PRE-PROCESSAMENTO (SILVER)
#
# Fonte unica: Google Trends. Sem DENGUE_MODO, roda o lote de janelas e depois a
# consolidacao plana da Silver (G-6.3). Com DENGUE_MODO=janela, processa UMA janela.
# Os casos (InfoDengue e SINAN) pertencem a base_dengue_casos.
# ============================================================

`%||%` <- function(a, b) if (is.null(a) || !length(a) || is.na(a[1])) b else a

# Consolidacao plana da Silver (datalake G-6.3): um arquivo por conteudo,
# silver/base_dengue_trends/<fonte>_<conteudo>_<AAAAMMDD>.parquet, com a referencia
# explicita em silver/base_dengue_trends/ultima_versao.json. As pastas janela=, ano= e
# execucao= seguem como area de trabalho; a consolidacao so reune, por grupo, a
# execucao mais recente e nao altera nenhum valor. Se nada mudou desde a ultima
# consolidacao (mesma assinatura), nao republica.
silver_plana <- function(fonte, s3) {
  cfg <- switch(fonte,
    trends = list(prefixo = "silver/base_dengue_trends/google_trends/BR-ES/", grupo = "janela",
                  arquivos = c("serie_temporal", "interesse_geografico", "qualidade_dados"), origem = TRUE),
    stop("Fonte desconhecida: ", fonte))
  o <- do.call(aws.s3::get_bucket, c(s3, list(prefix = cfg$prefixo, max = Inf)))
  if (is.null(o) || identical(o, FALSE) || !length(o)) {
    cat("SILVER_PLANA_SEM_ENTRADA: ", fonte, "\n", sep = ""); return(invisible(NULL))
  }
  lista <- data.frame(chave = vapply(o, function(x) as.character(x$Key), character(1)),
                      modificado = vapply(o, function(x) as.character(x$LastModified), character(1)),
                      stringsAsFactors = FALSE)
  anterior <- gt_ler_ultima_versao("silver", s3)$conteudos
  itens <- list()
  for (arq in cfg$arquivos) {
    conteudo <- paste0(fonte, "_", arq)
    d <- lista[endsWith(lista$chave, paste0("/", arq, ".parquet")), , drop = FALSE]
    d$exec <- sub(".*/execucao=([^/]+)/.*", "\\1", d$chave)
    d$grupo <- if (is.na(cfg$grupo)) "unico" else sub(paste0(".*/", cfg$grupo, "=([^/]+)/.*"), "\\1", d$chave)
    d <- d[grepl("/execucao=", d$chave), , drop = FALSE]
    if (!nrow(d)) { cat("SILVER_PLANA_SEM_ENTRADA: ", conteudo, "\n", sep = ""); next }
    d <- d[order(d$modificado, decreasing = TRUE), , drop = FALSE]
    d <- d[!duplicated(d$grupo), , drop = FALSE]
    d <- d[order(d$grupo), , drop = FALSE]
    assinatura <- unname(tools::md5sum({
      f <- tempfile(); writeLines(paste(d$chave, d$modificado), f); f }))
    if (identical(anterior[[conteudo]]$assinatura, assinatura)) {
      cat("SILVER_PLANA_SEM_MUDANCA: ", conteudo, "\n", sep = ""); next
    }
    tmpd <- tempfile("silver_plana_"); dir.create(tmpd)
    arqs <- character(nrow(d))
    for (i in seq_len(nrow(d))) {
      arqs[i] <- file.path(tmpd, sprintf("%06d@%s@%s.parquet", i, d$grupo[i], d$exec[i]))
      writeBin(gt_baixar_objeto(d$chave[i], s3), arqs[i])
    }
    lista_sql <- paste(sprintf("'%s'", gsub("'", "''", arqs)), collapse = ", ")
    saida <- file.path(tmpd, "consolidado.parquet")
    con <- DBI::dbConnect(duckdb::duckdb())
    sql <- if (cfg$origem) sprintf(paste0(
      "SELECT * EXCLUDE (filename), ",
      "regexp_extract(filename, '[0-9]+@([^@]*)@([^@]*)[.]parquet$', 1) AS %s_origem, ",
      "regexp_extract(filename, '[0-9]+@([^@]*)@([^@]*)[.]parquet$', 2) AS execucao_origem ",
      "FROM read_parquet([%s], union_by_name = true, filename = true)"), cfg$grupo, lista_sql) else
      sprintf("SELECT * FROM read_parquet([%s], union_by_name = true)", lista_sql)
    linhas <- tryCatch({
      DBI::dbExecute(con, sprintf("COPY (%s) TO '%s' (FORMAT PARQUET, COMPRESSION ZSTD)", sql, saida))
      DBI::dbGetQuery(con, sprintf("SELECT count(*) AS n FROM read_parquet('%s')", saida))$n
    }, finally = DBI::dbDisconnect(con, shutdown = TRUE))
    chave_plana <- gt_publicar_plano(saida, "silver", conteudo, s3)
    itens[[conteudo]] <- list(arquivo = chave_plana, linhas = as.numeric(linhas),
                              grupos = nrow(d), assinatura = assinatura)
    cat("SILVER_PLANA_PUBLICADA: ", chave_plana, " | linhas: ", linhas, " | grupos: ", nrow(d), "\n", sep = "")
    unlink(tmpd, recursive = TRUE)
  }
  if (length(itens)) gt_registrar_ultima_versao("silver", itens, fonte, s3)
  invisible(NULL)
}

orquestrar_silver <- function() {
  source("/app/minio_compartilhado.R")
  s3 <- gt_configurar_minio()
  source("/controle/lote_trends.R")
  gt_executar_lote("silver")
  silver_plana("trends", s3)
  cat("\nPRE_PROCESSAMENTO_TRENDS_OK\n")
}

if (Sys.getenv("DENGUE_MODO", "orquestrar") != "janela") {
  orquestrar_silver()
  quit(status = 0)
}


# ============================================================
# LABCIDADES - DATALAKE
# GOOGLE TRENDS - PRE-PROCESSAMENTO SILVER
#
# Entrada: Bronze do MinIO
# Saidas:
#   serie_temporal.parquet
#   interesse_geografico.parquet
#   qualidade_dados.parquet
#
# Preserva dados ausentes, valores censurados,
# localidades originais e identificacao da coleta.
# Nao produz estimativas ou interpolacoes.
# ============================================================

options(warn = 1)

cat("\n========================================\n")
cat("LABCIDADES - GOOGLE TRENDS\n")
cat("PRE-PROCESSAMENTO SILVER\n")
cat("========================================\n\n")

# ============================================================
# 1. DEPENDENCIAS
# ============================================================

pacotes <- c("aws.s3", "jsonlite", "DBI", "duckdb")

faltantes <- pacotes[
  !vapply(
    pacotes,
    requireNamespace,
    logical(1),
    quietly = TRUE
  )
]

if (length(faltantes) > 0) {
  stop("Pacotes ausentes: ", paste(faltantes, collapse = ", "))
}

# ============================================================
# 2. CONFIGURACAO DO MINIO
# ============================================================

source("/app/minio_compartilhado.R", local = TRUE)
s3_args <- gt_configurar_minio()
endpoint <- s3_args$base_url
bucket <- s3_args$bucket
cat("Endpoint: ", endpoint, "\n", sep = "")
cat("Bucket: ", bucket, "\n", sep = "")


# ============================================================
# 3. IDENTIFICACAO DA EXECUCAO
# ============================================================

run_id <- Sys.getenv("TRENDS_RUN_ID")

if (!nzchar(run_id)) {
  stop("TRENDS_RUN_ID nao informado.")
}

# IDs descobertos no MinIO sao usados literalmente, sem sanitizar novamente.
run_id_limpo <- if (Sys.getenv("TRENDS_EXECUCAO_ORIGINAL") == "true") {
  if (grepl("[/\\\\]", run_id)) stop("ID original invalido.")
  run_id
} else {
  substr(gsub("[^A-Za-z0-9._-]", "_", run_id), 1L, 120L)
}

termo <- Sys.getenv("TRENDS_TERMO", "Dengue")
geo <- Sys.getenv("TRENDS_GEO", "BR-ES")

prefixo_base <- paste0(
  "bronze/base_dengue_trends/google_trends/",
  geo,
  "/"
)

cat("Execucao: ", run_id_limpo, "\n", sep = "")
cat("Bronze: ", prefixo_base, "\n", sep = "")

# ============================================================
# 4. FUNCOES DE ACESSO S3
# ============================================================

listar_objetos <- function(prefixo) gt_listar_objetos(prefixo, s3_args)

baixar_objeto <- function(chave, destino) {
  conteudo <- gt_baixar_objeto(chave, s3_args)
  writeBin(conteudo, destino)
  if (!file.exists(destino) || file.info(destino)$size != length(conteudo))
    stop("Falha na leitura da Bronze: ", chave)
  cat("BRONZE_LIDA: ", basename(chave), "
", sep = "")
  invisible(destino)
}

# A listagem falha explicitamente quando nao e possivel consultar
# o MinIO; falhas de conexao nunca equivalem a 'objeto ausente'.
objeto_existente_silver <- function(chave) gt_objeto_existe(chave, s3_args)

ler_parquet_silver_local <- function(caminho) {
  con <- DBI::dbConnect(duckdb::duckdb(), dbdir = ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
  
  caminho_sql <- gsub(
    "'", "''", normalizePath(caminho, winslash = "/", mustWork = TRUE),
    fixed = TRUE
  )
  
  DBI::dbGetQuery(con, paste0(
    "SELECT * FROM read_parquet('", caminho_sql, "')"
  ))
}

# Confere equivalencia de dados quando o Parquet foi recriado.
# O campo de auditoria processamento_utc e variavel entre reexecucoes.
parquet_equivalente_silver <- function(local, remoto, chave) {
  
  arquivo_remoto <- tempfile(fileext = ".parquet")
  on.exit(unlink(arquivo_remoto), add = TRUE)
  writeBin(remoto, arquivo_remoto)
  
  tabela_local <- ler_parquet_silver_local(local)
  tabela_remota <- ler_parquet_silver_local(arquivo_remoto)
  
  if (!identical(names(tabela_local), names(tabela_remota))) {
    return(FALSE)
  }
  
  if (endsWith(chave, "/qualidade_dados.parquet")) {
    ignorar <- intersect("processamento_utc", names(tabela_local))
    tabela_local <- tabela_local[setdiff(names(tabela_local), ignorar)]
    tabela_remota <- tabela_remota[setdiff(names(tabela_remota), ignorar)]
  }
  
  # Sem tolerancia numerica: diferencas pequenas tambem sao divergencias.
  identical(tabela_local, tabela_remota)
}

validar_objeto_silver_existente <- function(arquivo, chave) {
  local <- readBin(arquivo, what = "raw", n = as.integer(file.info(arquivo)$size))
  remoto <- gt_baixar_objeto(chave, s3_args)
  equivalente <- identical(local, remoto) || tryCatch(
    parquet_equivalente_silver(arquivo, remoto, chave),
    error = function(e) FALSE
  )
  if (!isTRUE(equivalente)) stop("SOBRESCRITA_BLOQUEADA_SILVER: ", chave)
  invisible(TRUE)
}

publicar_objeto <- function(arquivo, chave) {
  
  if (!file.exists(arquivo) ||
      is.na(file.info(arquivo)$size) ||
      file.info(arquivo)$size == 0) {
    stop("Arquivo Silver inexistente ou vazio: ", arquivo)
  }
  
  local <- readBin(
    arquivo,
    what = "raw",
    n = as.integer(file.info(arquivo)$size)
  )
  
  if (objeto_existente_silver(chave)) {
    # Confere novamente no momento da publicacao, alem do preflight do lote.
    validar_objeto_silver_existente(arquivo, chave)
    cat("SILVER_REUTILIZADA: ", basename(chave), "\n", sep = "")
    return(invisible(TRUE))
  }
  
  resultado <- do.call(
    aws.s3::put_object,
    c(list(file = arquivo, object = chave), s3_args)
  )
  
  if (!isTRUE(resultado)) {
    stop("Falha ao publicar: ", chave)
  }
  
  remoto <- do.call(
    aws.s3::get_object,
    c(list(object = chave), s3_args)
  )
  
  if (!is.raw(remoto) || !identical(local, remoto)) {
    stop("Falha na verificacao de integridade: ", chave)
  }
  
  cat("SILVER_VALIDADA: ", basename(chave), "\n", sep = "")
  invisible(TRUE)
}

# ============================================================
# 5. LOCALIZAR A COLETA NA BRONZE
# ============================================================

# Selecionar uma unica janela, mesmo quando a execucao possui
# diversas coletas historicas com o mesmo TRENDS_RUN_ID.
inicio_texto <- Sys.getenv("TRENDS_INICIO", "")
fim_texto <- Sys.getenv("TRENDS_FIM", "")

if (!grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", inicio_texto) ||
    !grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", fim_texto) ||
    is.na(as.Date(inicio_texto)) ||
    is.na(as.Date(fim_texto)) ||
    as.Date(fim_texto) - as.Date(inicio_texto) < 6 ||
    as.Date(fim_texto) - as.Date(inicio_texto) > 268) {
  stop("TRENDS_INICIO e TRENDS_FIM devem definir uma janela de 7 a 269 dias.")
}

prefixo_janela <- paste0(
  prefixo_base,
  "janela=", inicio_texto, "_", fim_texto,
  "/execucao=", run_id_limpo, "/"
)

chaves <- listar_objetos(prefixo_janela)
chaves <- chaves[startsWith(chaves, prefixo_janela)]

if (length(chaves) == 0) {
  stop(
    "Execucao nao encontrada na Bronze: ",
    run_id_limpo
  )
}

localizar <- function(nome) {
  
  resultado <- chaves[
    endsWith(chaves, paste0("/", nome))
  ]
  
  if (length(resultado) != 1) {
    stop(
      "Esperado um arquivo ",
      nome,
      "; encontrados: ",
      length(resultado)
    )
  }
  
  resultado
}

nomes_arquivos <- c(
  "multiTimeline.csv",
  "geoMap.csv",
  "metadados.json"
)

chaves_entrada <- setNames(
  vapply(
    nomes_arquivos,
    localizar,
    character(1)
  ),
  nomes_arquivos
)

prefixos_encontrados <- unique(
  dirname(unname(chaves_entrada))
)

if (length(prefixos_encontrados) != 1) {
  stop("Arquivos da Bronze pertencem a pastas diferentes.")
}

prefixo_bronze <- paste0(prefixos_encontrados, "/")

janela <- sub(
  ".*janela=([^/]+)/.*",
  "\\1",
  prefixo_bronze
)

if (!grepl(
  "^[0-9]{4}-[0-9]{2}-[0-9]{2}_[0-9]{4}-[0-9]{2}-[0-9]{2}$",
  janela
)) {
  stop("Janela invalida: ", janela)
}

partes <- strsplit(janela, "_", fixed = TRUE)[[1]]

janela_inicio <- as.Date(partes[1])
janela_fim <- as.Date(partes[2])

if (is.na(janela_inicio) ||
    is.na(janela_fim) ||
    janela_inicio > janela_fim) {
  stop("Datas da janela invalidas.")
}

cat("Janela: ", janela, "\n", sep = "")

# ============================================================
# 6. DOWNLOAD DOS ARQUIVOS
# ============================================================

pasta <- tempfile("silver_google_trends_")
dir.create(pasta, recursive = TRUE)

arquivos_locais <- setNames(
  file.path(pasta, nomes_arquivos),
  nomes_arquivos
)

for (nome in nomes_arquivos) {
  baixar_objeto(
    unname(chaves_entrada[nome]),
    unname(arquivos_locais[nome])
  )
}

metadados <- jsonlite::fromJSON(
  unname(arquivos_locais["metadados.json"]),
  simplifyVector = FALSE
)

if (!is.list(metadados) || length(metadados) == 0) {
  stop("metadados.json invalido.")
}

# ============================================================
# 7. LEITURA DOS CSVs
# ============================================================

ler_csv_trends <- function(caminho, cabecalhos, permitir_vazia = FALSE) {
  
  linhas <- readLines(
    caminho,
    warn = FALSE,
    encoding = "UTF-8"
  )
  
  linhas <- sub("^\ufeff", "", linhas)
  
  if (length(linhas) < 2) {
    stop("CSV incompleto: ", basename(caminho))
  }
  
  primeira_coluna <- function(linha) {
    
    campo <- strsplit(
      linha,
      ",",
      fixed = TRUE
    )[[1]][1]
    
    campo <- trimws(gsub('^"|"$', "", campo))
    
    tolower(campo) %in% cabecalhos
  }
  
  posicoes <- which(
    vapply(
      linhas,
      primeira_coluna,
      logical(1)
    )
  )
  
  if (length(posicoes) == 0) {
    stop(
      "Cabecalho nao identificado: ",
      basename(caminho)
    )
  }
  
  texto <- paste(
    linhas[seq.int(posicoes[1], length(linhas))],
    collapse = "\n"
  )
  
  dados <- read.csv(
    text = texto,
    header = TRUE,
    check.names = FALSE,
    stringsAsFactors = FALSE,
    na.strings = character(),
    fill = TRUE
  )
  
  if (ncol(dados) != 2 || (nrow(dados) == 0 && !permitir_vazia)) {
    stop(
      "Estrutura CSV inesperada: ",
      basename(caminho)
    )
  }
  
  dados
}

# ============================================================
# 8. CLASSIFICACAO DE INDICES
# ============================================================

interpretar_indice <- function(x) {
  
  original <- trimws(as.character(x))
  original[is.na(original)] <- ""
  
  status <- rep("invalido", length(original))
  
  status[original == ""] <- "ausente"
  status[original == "<1"] <- "censurado_menor_1"
  
  valor <- suppressWarnings(
    as.numeric(
      gsub(",", ".", original, fixed = TRUE)
    )
  )
  
  valido <- is.finite(valor) &
    valor >= 0 &
    valor <= 100
  
  status[valido] <- "observado"
  status[valido & valor == 0] <- "zero_observado"
  
  valor[!valido] <- NA_real_
  
  data.frame(
    indice_original = original,
    indice = valor,
    status_indice = status,
    stringsAsFactors = FALSE
  )
}

# ============================================================
# 9. SERIE TEMPORAL
# ============================================================

temporal <- ler_csv_trends(
  unname(arquivos_locais["multiTimeline.csv"]),
  c("dia", "data", "day", "date", "semana", "week"),
  permitir_vazia = TRUE
)

# Janela de sete dias em que o Google nao devolveu a serie diaria (so o mapa):
# os sete dias entram com indice ausente, o mesmo status de uma celula vazia.
# Nada e inventado. Em janela longa a serie vazia continua sendo erro.
if (nrow(temporal) == 0L) {
  if (as.integer(janela_fim - janela_inicio) + 1L != 7L) {
    stop("Serie temporal vazia so e aceita em janela de sete dias.")
  }
  temporal <- data.frame(
    dia = as.character(seq(janela_inicio, janela_fim, by = "day")),
    indice = "",
    stringsAsFactors = FALSE
  )
  cat("SERIE_TEMPORAL_VAZIA: sete dias com indice ausente\n")
}

datas_originais <- trimws(as.character(temporal[[1]]))
datas <- as.Date(substr(datas_originais, 1, 10))

serie_temporal <- data.frame(
  data = datas,
  termo = termo,
  geo = geo,
  interpretar_indice(temporal[[2]]),
  janela_inicio = janela_inicio,
  janela_fim = janela_fim,
  id_execucao = run_id_limpo,
  origem_bronze = unname(chaves_entrada["multiTimeline.csv"]),
  stringsAsFactors = FALSE
)

if (anyNA(serie_temporal$data)) {
  stop("Datas invalidas na serie temporal.")
}

if (anyDuplicated(serie_temporal$data)) {
  stop("Datas duplicadas na serie temporal.")
}

if (any(serie_temporal$status_indice == "invalido")) {
  stop("Indice temporal invalido.")
}

serie_temporal <- serie_temporal[
  order(serie_temporal$data),
  ,
  drop = FALSE
]

datas_esperadas <- seq(
  janela_inicio,
  janela_fim,
  by = "day"
)

datas_completas <- identical(
  as.character(serie_temporal$data),
  as.character(datas_esperadas)
)

if (!datas_completas) {
  stop("Serie temporal nao cobre a janela completa.")
}

cat(
  "SERIE_TEMPORAL_OK: ",
  nrow(serie_temporal),
  " dias\n",
  sep = ""
)

# ============================================================
# 10. DADOS GEOGRAFICOS
# ============================================================

geografico <- ler_csv_trends(
  unname(arquivos_locais["geoMap.csv"]),
  c("cidade", "municipio", "city", "region", "regiao")
)

localidades_originais <- trimws(
  as.character(geografico[[1]])
)

if (any(!nzchar(localidades_originais))) {
  stop("Localidades sem identificacao.")
}

normalizar_nome <- function(x) {
  
  x <- toupper(trimws(as.character(x)))
  
  x <- iconv(
    x,
    from = "UTF-8",
    to = "ASCII//TRANSLIT",
    sub = ""
  )
  
  x <- gsub("[^A-Z0-9 ]", " ", x)
  x <- gsub("[[:space:]]+", " ", x)
  
  trimws(x)
}

if (anyDuplicated(normalizar_nome(localidades_originais))) {
  stop("Localidades duplicadas no arquivo geografico.")
}

# ============================================================
# 11. REFERENCIA MUNICIPAL
# ============================================================

arquivo_municipios <- "/app/municipios.csv"

if (!file.exists(arquivo_municipios)) {
  stop("municipios.csv nao encontrado.")
}

referencia <- read.csv(
  arquivo_municipios,
  check.names = FALSE,
  stringsAsFactors = FALSE,
  fileEncoding = "UTF-8-BOM"
)

if (nrow(referencia) == 0) {
  stop("Referencia municipal vazia.")
}

colunas <- normalizar_nome(names(referencia))

# O arquivo original utiliza a coluna "nome".
colunas_nome <- which(
  colunas %in% c(
    "NOME",
    "MUNICIPIO",
    "MUNICIPIOS",
    "CIDADE",
    "CIDADES",
    "NOME MUNICIPIO"
  )
)

if (length(colunas_nome) == 0) {
  stop(
    "Coluna de municipios nao identificada. ",
    "Colunas: ",
    paste(names(referencia), collapse = ", ")
  )
}

nomes_referencia <- trimws(
  as.character(referencia[[colunas_nome[1]]])
)

chaves_referencia <- normalizar_nome(nomes_referencia)

if (any(!nzchar(chaves_referencia)) ||
    anyDuplicated(chaves_referencia)) {
  stop("Referencia municipal inconsistente.")
}

posicoes <- match(
  normalizar_nome(localidades_originais),
  chaves_referencia
)

municipio_padronizado <- nomes_referencia[posicoes]

status_municipio <- ifelse(
  is.na(posicoes),
  "nao_identificado_na_referencia",
  "municipio_es_reconhecido"
)

# O arquivo de referencia nao possui codigos IBGE.
# A coluna fica vazia ate uma referencia oficial
# com codigos ser incorporada.
codigo_ibge <- rep(
  NA_character_,
  length(localidades_originais)
)

colunas_ibge <- which(
  colunas %in% c(
    "CODIGO IBGE",
    "COD IBGE",
    "CD MUNICIPIO",
    "CD MUN"
  )
)

if (length(colunas_ibge) > 0) {
  
  codigos <- trimws(
    as.character(referencia[[colunas_ibge[1]]])
  )
  
  codigos[!grepl("^[0-9]{7}$", codigos)] <- NA_character_
  
  codigo_ibge <- codigos[posicoes]
}

interesse_geografico <- data.frame(
  municipio_original = localidades_originais,
  municipio_padronizado = municipio_padronizado,
  codigo_ibge = codigo_ibge,
  termo = termo,
  geo = geo,
  interpretar_indice(geografico[[2]]),
  status_municipio = status_municipio,
  janela_inicio = janela_inicio,
  janela_fim = janela_fim,
  id_execucao = run_id_limpo,
  origem_bronze = unname(chaves_entrada["geoMap.csv"]),
  stringsAsFactors = FALSE
)

if (any(interesse_geografico$status_indice == "invalido")) {
  stop("Indices geograficos invalidos.")
}

cat(
  "INTERESSE_GEOGRAFICO_OK: ",
  nrow(interesse_geografico),
  " registros\n",
  sep = ""
)

# ============================================================
# 12. QUALIDADE DOS DADOS
# ============================================================

qualidade <- data.frame(
  termo = termo,
  geo = geo,
  janela_inicio = janela_inicio,
  janela_fim = janela_fim,
  id_execucao = run_id_limpo,
  
  quantidade_dias = nrow(serie_temporal),
  datas_completas = datas_completas,
  
  quantidade_localidades = nrow(interesse_geografico),
  
  municipios_reconhecidos = sum(
    status_municipio == "municipio_es_reconhecido"
  ),
  
  localidades_nao_identificadas = sum(
    status_municipio == "nao_identificado_na_referencia"
  ),
  
  indices_geograficos_ausentes = sum(
    interesse_geografico$status_indice == "ausente"
  ),
  
  indices_geograficos_censurados = sum(
    interesse_geografico$status_indice == "censurado_menor_1"
  ),
  
  indices_geograficos_zero = sum(
    interesse_geografico$status_indice == "zero_observado"
  ),
  
  indices_temporais_ausentes = sum(
    serie_temporal$status_indice == "ausente"
  ),
  
  municipios_na_referencia = length(chaves_referencia),
  
  origem_bronze = prefixo_bronze,
  
  processamento_utc = format(
    Sys.time(),
    tz = "UTC",
    usetz = TRUE
  ),
  
  stringsAsFactors = FALSE
)

cat("\nRESUMO DE QUALIDADE\n")

print(
  qualidade[, c(
    "quantidade_dias",
    "quantidade_localidades",
    "municipios_reconhecidos",
    "localidades_nao_identificadas",
    "indices_geograficos_ausentes",
    "indices_geograficos_censurados"
  )]
)

# ============================================================
# 13. GERACAO DOS PARQUET
# ============================================================

salvar_parquet <- function(dados, destino) {
  
  conexao <- DBI::dbConnect(
    duckdb::duckdb(),
    dbdir = ":memory:"
  )
  
  on.exit(
    DBI::dbDisconnect(conexao, shutdown = TRUE),
    add = TRUE
  )
  
  DBI::dbWriteTable(
    conexao,
    "dados_exportacao",
    dados,
    overwrite = TRUE
  )
  
  destino_sql <- gsub(
    "'",
    "''",
    normalizePath(
      destino,
      winslash = "/",
      mustWork = FALSE
    ),
    fixed = TRUE
  )
  
  DBI::dbExecute(
    conexao,
    paste0(
      "COPY dados_exportacao TO '",
      destino_sql,
      "' (FORMAT PARQUET)"
    )
  )
  
  if (!file.exists(destino) ||
      file.info(destino)$size == 0) {
    stop("Erro ao criar Parquet: ", destino)
  }
  
  cat(
    "PARQUET_GERADO: ",
    basename(destino),
    "\n",
    sep = ""
  )
  
  invisible(destino)
}

arquivo_temporal <- file.path(
  pasta,
  "serie_temporal.parquet"
)

arquivo_geografico <- file.path(
  pasta,
  "interesse_geografico.parquet"
)

arquivo_qualidade <- file.path(
  pasta,
  "qualidade_dados.parquet"
)

salvar_parquet(serie_temporal, arquivo_temporal)
salvar_parquet(interesse_geografico, arquivo_geografico)
salvar_parquet(qualidade, arquivo_qualidade)

# ============================================================
# 14. PUBLICACAO SILVER
# ============================================================

prefixo_silver <- paste0(
  "silver/base_dengue_trends/google_trends/",
  geo,
  "/janela=",
  janela,
  "/execucao=",
  run_id_limpo,
  "/"
)

cat("\nPUBLICACAO SILVER\n")
cat("Destino: ", prefixo_silver, "\n", sep = "")

# Valida o conjunto inteiro ANTES de preencher lacunas. Isso impede publicar
# o primeiro arquivo ausente e so depois descobrir divergencia no segundo.
arquivos_publicacao <- c(
  "serie_temporal.parquet" = arquivo_temporal,
  "interesse_geografico.parquet" = arquivo_geografico,
  "qualidade_dados.parquet" = arquivo_qualidade
)
destinos_publicacao <- paste0(prefixo_silver, names(arquivos_publicacao))
existentes_publicacao <- listar_objetos(prefixo_silver)
inesperados_publicacao <- setdiff(existentes_publicacao, destinos_publicacao)
if (length(inesperados_publicacao)) {
  stop("ARQUIVOS_SILVER_INESPERADOS: ", paste(inesperados_publicacao, collapse = ", "))
}
for (i in seq_along(arquivos_publicacao)) {
  if (destinos_publicacao[i] %in% existentes_publicacao) {
    validar_objeto_silver_existente(unname(arquivos_publicacao[i]), destinos_publicacao[i])
  }
}
cat("SILVER_PREFLIGHT_OK: todos os objetos existentes conferidos\n")

publicar_objeto(
  arquivo_temporal,
  paste0(prefixo_silver, "serie_temporal.parquet")
)

publicar_objeto(
  arquivo_geografico,
  paste0(prefixo_silver, "interesse_geografico.parquet")
)

publicar_objeto(
  arquivo_qualidade,
  paste0(prefixo_silver, "qualidade_dados.parquet")
)

cat("\n========================================\n")
cat("SILVER_GOOGLE_TRENDS_OK\n")
cat("PRE-PROCESSAMENTO CONCLUIDO\n")
cat("========================================\n")
