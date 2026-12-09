
# ============================================================
# LABCIDADES - DATALAKE
# GOOGLE TRENDS - DENGUE ES
#
# CONTROLE INCREMENTAL DE JANELAS
#
# VERSAO CORRIGIDA
#
# Objetivos:
#   1. Consultar as particoes Bronze e Silver no MinIO
#   2. Identificar as execucoes existentes
#   3. Validar os objetos necessarios
#   4. Detectar janelas concluidas, ausentes e parciais
#   5. Preservar o identificador original da execucao
#   6. Retornar a decisao incremental
#
# Decisoes:
#   COLETAR
#   PROCESSAR_SILVER
#   JANELA_CONCLUIDA
#   BLOQUEAR
#
# Este script:
#   - Nao executa Selenium
#   - Nao coleta dados
#   - Nao publica objetos
#   - Nao modifica Bronze, Silver ou Gold
#   - Nao utiliza dados de projetos antigos
# ============================================================

options(warn = 1)

cat("\n========================================\n")
cat("LABCIDADES - GOOGLE TRENDS\n")
cat("CONTROLE INCREMENTAL DE JANELAS\n")
cat("========================================\n\n")


# ============================================================
# 1. DEPENDENCIAS
# ============================================================

pacotes <- c(
  "aws.s3",
  "jsonlite",
  "DBI",
  "duckdb"
)

faltantes <- pacotes[
  !vapply(
    pacotes,
    requireNamespace,
    logical(1),
    quietly = TRUE
  )
]

if (length(faltantes) > 0L) {
  stop(
    "Pacotes ausentes: ",
    paste(faltantes, collapse = ", ")
  )
}


# ============================================================
# 2. CONFIGURACAO MINIO
# ============================================================

source("/controle/minio_compartilhado.R", local = TRUE)
s3_args <- gt_configurar_minio()
endpoint <- s3_args$base_url
cat("MINIO_ENDPOINT: ", endpoint, "\n", sep = "")
cat("MINIO_BUCKET: ", s3_args$bucket, "\n", sep = "")


# ============================================================
# 3. PARAMETROS GOOGLE TRENDS
# ============================================================

termo <- Sys.getenv(
  "TRENDS_TERMO",
  "Dengue"
)

geo <- Sys.getenv(
  "TRENDS_GEO",
  "BR-ES"
)

if (
  !identical(termo, "Dengue") ||
  !identical(geo, "BR-ES")
) {
  stop(
    "Este controlador aceita somente Dengue / BR-ES."
  )
}

inicio_texto <- Sys.getenv(
  "TRENDS_INICIO",
  ""
)

fim_texto <- Sys.getenv(
  "TRENDS_FIM",
  ""
)

padrao_data <- "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"

if (
  !grepl(padrao_data, inicio_texto) ||
  !grepl(padrao_data, fim_texto)
) {
  stop(
    "Informe TRENDS_INICIO e TRENDS_FIM ",
    "no formato YYYY-MM-DD."
  )
}

inicio <- as.Date(inicio_texto)
fim <- as.Date(fim_texto)

largura_janela <- as.integer(fim - inicio) + 1L

# Largura da Bronze: a quantidade de dias da serie diaria coincide com a largura da janela, ou a
# janela e de sete dias e o Google nao devolveu a serie diaria (serie_diaria_vazia, zero registros).
gt_bronze_largura_correta <- function(metadados, largura_janela) {
  dias <- suppressWarnings(as.integer(metadados$registros_temporais))
  if (isTRUE(dias == largura_janela)) return(TRUE)
  isTRUE(metadados$serie_diaria_vazia) && isTRUE(dias == 0L) && largura_janela == 7L
}

if (
  is.na(inicio) ||
  is.na(fim) ||
  largura_janela < 7L
) {
  stop(
    "A janela precisa conter pelo menos sete dias."
  )
}

janela <- paste0(
  inicio_texto,
  "_",
  fim_texto
)

cat("TERMO: ", termo, "\n", sep = "")
cat("GEO: ", geo, "\n", sep = "")
cat("JANELA: ", janela, "\n", sep = "")


# ============================================================
# 4. FUNCAO: LISTAR OBJETOS MINIO
# ============================================================

listar_objetos <- function(prefixo) gt_listar_objetos(prefixo, s3_args)


# ============================================================
# 5. FUNCAO: BAIXAR OBJETO
# ============================================================

baixar_objeto <- function(chave) gt_baixar_objeto(chave, s3_args)


# ============================================================
# 6. FUNCAO: LER QUALIDADE SILVER
# ============================================================

ler_qualidade <- function(chave) {
  
  arquivo <- tempfile(
    fileext = ".parquet"
  )
  
  on.exit(
    unlink(arquivo),
    add = TRUE
  )
  
  writeBin(
    baixar_objeto(chave),
    arquivo
  )
  
  con <- DBI::dbConnect(
    duckdb::duckdb(),
    dbdir = ":memory:"
  )
  
  on.exit(
    DBI::dbDisconnect(
      con,
      shutdown = TRUE
    ),
    add = TRUE
  )
  
  caminho <- normalizePath(
    arquivo,
    winslash = "/",
    mustWork = TRUE
  )
  
  caminho <- gsub(
    "'",
    "''",
    caminho,
    fixed = TRUE
  )
  
  DBI::dbGetQuery(
    con,
    paste0(
      "SELECT * FROM read_parquet('",
      caminho,
      "')"
    )
  )
}


# ============================================================
# 7. DEFINIR PREFIXOS
# ============================================================

base <- paste0(
  "base_dengue_trends/google_trends/",
  geo
)

prefixo_bronze <- paste0(
  "bronze/",
  base,
  "/janela=",
  janela,
  "/"
)

prefixo_silver <- paste0(
  "silver/",
  base,
  "/janela=",
  janela,
  "/"
)

cat("\nCONSULTANDO MINIO...\n")

chaves_bronze <- listar_objetos(
  prefixo_bronze
)

chaves_silver <- listar_objetos(
  prefixo_silver
)

cat(
  "Objetos Bronze encontrados: ",
  length(chaves_bronze),
  "\n",
  sep = ""
)

cat(
  "Objetos Silver encontrados: ",
  length(chaves_silver),
  "\n",
  sep = ""
)


# ============================================================
# 8. IDENTIFICAR EXECUCOES
#
# CORRECAO PRINCIPAL:
#
# O prefixo "execucao=" possui 9 caracteres.
# O ID comeca no caractere 10.
#
# Antes:
#   substring(x[1], 9L)
#
# Errado:
#   =manual__2026-11-03...
#
# Agora:
#   substring(x[1], nchar("execucao=") + 1L)
#
# Correto:
#   manual__2026-11-03...
# ============================================================

identificar_execucoes <- function(chaves, prefixo) {
  
  if (length(chaves) == 0L) {
    return(character())
  }
  
  resto <- substring(
    chaves,
    nchar(prefixo) + 1L
  )
  
  partes <- strsplit(
    resto,
    "/",
    fixed = TRUE
  )
  
  execucoes <- vapply(
    partes,
    function(x) {
      
      if (
        length(x) >= 2L &&
        startsWith(x[1], "execucao=")
      ) {
        
        substring(
          x[1],
          nchar("execucao=") + 1L
        )
        
      } else {
        
        ""
        
      }
    },
    character(1)
  )
  
  execucoes <- execucoes[
    nzchar(execucoes)
  ]
  
  sort(
    unique(execucoes)
  )
}


execucoes_bronze <- identificar_execucoes(
  chaves_bronze,
  prefixo_bronze
)

execucoes_silver <- identificar_execucoes(
  chaves_silver,
  prefixo_silver
)

cat("\nEXECUCOES BRONZE IDENTIFICADAS:\n")
print(execucoes_bronze)

cat("\nEXECUCOES SILVER IDENTIFICADAS:\n")
print(execucoes_silver)


# ============================================================
# 9. VALIDAR BRONZE
# ============================================================

arquivos_bronze <- c(
  "multiTimeline.csv",
  "geoMap.csv",
  "metadados.json"
)

bronze_valida <- character()
bronze_parcial <- character()

for (execucao in execucoes_bronze) {
  
  cat(
    "\nVALIDANDO BRONZE: ",
    execucao,
    "\n",
    sep = ""
  )
  
  pasta <- paste0(
    prefixo_bronze,
    "execucao=",
    execucao,
    "/"
  )
  
  esperados <- paste0(
    pasta,
    arquivos_bronze
  )
  
  faltantes <- setdiff(
    esperados,
    chaves_bronze
  )
  
  if (length(faltantes) > 0L) {
    
    cat(
      "BRONZE_INCOMPLETA: ",
      length(faltantes),
      " arquivo(s) ausente(s)\n",
      sep = ""
    )
    
    bronze_parcial <- c(
      bronze_parcial,
      execucao
    )
    
    next
  }
  
  metadados <- tryCatch(
    jsonlite::fromJSON(
      rawToChar(
        baixar_objeto(
          paste0(
            pasta,
            "metadados.json"
          )
        )
      )
    ),
    error = function(e) {
      
      cat(
        "ERRO_METADADOS_BRONZE: ",
        conditionMessage(e),
        "\n",
        sep = ""
      )
      
      NULL
    }
  )
  
  if (is.null(metadados)) {
    
    bronze_parcial <- c(
      bronze_parcial,
      execucao
    )
    
    next
  }
  
  # Exibir apenas nomes de campos para diagnostico.
  # Nao mostra credenciais nem o JSON completo.
  
  cat("CAMPOS_METADADOS_BRONZE:\n")
  print(names(metadados))
  
  verificacoes <- c(
    termo_correto = identical(
      metadados$termo,
      termo
    ),
    
    geo_correto = identical(
      metadados$geo,
      geo
    ),
    
    inicio_correto = identical(
      metadados$data_inicio,
      inicio_texto
    ),
    
    fim_correto = identical(
      metadados$data_fim,
      fim_texto
    ),
    
    # Confere contra a largura que as datas da janela declaram, nao contra 7.
    # Janela de sete dias em que o Google devolveu so o mapa (serie diaria vazia,
    # tipico de baixa temporada) tambem e valida: a coleta a aceita e a Silver
    # preenche os sete dias com indice ausente.
    largura_correta = gt_bronze_largura_correta(metadados, largura_janela)
  )
  
  cat("VERIFICACOES_BRONZE:\n")
  print(verificacoes)
  
  if (all(verificacoes)) {
    
    bronze_valida <- c(
      bronze_valida,
      execucao
    )
    
    cat(
      "BRONZE_VALIDADA: ",
      execucao,
      "\n",
      sep = ""
    )
    
  } else {
    
    bronze_parcial <- c(
      bronze_parcial,
      execucao
    )
    
    cat(
      "BRONZE_NAO_VALIDADA: ",
      paste(
        names(verificacoes)[!verificacoes],
        collapse = ", "
      ),
      "\n",
      sep = ""
    )
  }
}


# ============================================================
# 10. VALIDAR SILVER
# ============================================================

arquivos_silver <- c(
  "serie_temporal.parquet",
  "interesse_geografico.parquet",
  "qualidade_dados.parquet"
)

silver_valida <- character()
silver_parcial <- character()
silver_incompleta <- character()

for (execucao in execucoes_silver) {
  
  cat(
    "\nVALIDANDO SILVER: ",
    execucao,
    "\n",
    sep = ""
  )
  
  pasta <- paste0(
    prefixo_silver,
    "execucao=",
    execucao,
    "/"
  )
  
  esperados <- paste0(
    pasta,
    arquivos_silver
  )
  
  faltantes <- setdiff(
    esperados,
    chaves_silver
  )
  
  if (length(faltantes) > 0L) {
    
    silver_parcial <- c(
      silver_parcial,
      execucao
    )

    silver_incompleta <- c(silver_incompleta, execucao)
    
    cat(
      "SILVER_INCOMPLETA: ",
      length(faltantes),
      " arquivo(s) ausente(s)\n",
      sep = ""
    )
    
    next
  }
  
  qualidade <- tryCatch(
    ler_qualidade(
      paste0(
        pasta,
        "qualidade_dados.parquet"
      )
    ),
    error = function(e) {
      
      cat(
        "ERRO_QUALIDADE_SILVER: ",
        conditionMessage(e),
        "\n",
        sep = ""
      )
      
      NULL
    }
  )
  
  if (
    is.null(qualidade) ||
    nrow(qualidade) != 1L
  ) {
    
    silver_parcial <- c(
      silver_parcial,
      execucao
    )
    
    next
  }
  
  colunas_necessarias <- c(
    "datas_completas",
    "quantidade_dias",
    "id_execucao",
    "janela_inicio",
    "janela_fim"
  )
  
  cat("COLUNAS_QUALIDADE_SILVER:\n")
  print(names(qualidade))
  
  if (
    !all(
      colunas_necessarias %in% names(qualidade)
    )
  ) {
    
    cat(
      "SILVER_NAO_VALIDADA: ",
      "colunas de qualidade ausentes\n"
    )
    
    silver_parcial <- c(
      silver_parcial,
      execucao
    )
    
    next
  }
  
  verificacoes <- c(
    datas_completas = isTRUE(
      as.logical(
        qualidade$datas_completas[1]
      )
    ),
    
    quantidade_dias = (
      !is.na(qualidade$quantidade_dias[1]) &&
        qualidade$quantidade_dias[1] == largura_janela
    ),
    
    execucao_correta = identical(
      as.character(
        qualidade$id_execucao[1]
      ),
      execucao
    ),
    
    inicio_correto = identical(
      as.character(
        as.Date(
          qualidade$janela_inicio[1]
        )
      ),
      inicio_texto
    ),
    
    fim_correto = identical(
      as.character(
        as.Date(
          qualidade$janela_fim[1]
        )
      ),
      fim_texto
    ),
    
    bronze_correspondente = (
      execucao %in% bronze_valida
    )
  )
  
  cat("VERIFICACOES_SILVER:\n")
  print(verificacoes)
  
  if (all(verificacoes)) {
    
    silver_valida <- c(
      silver_valida,
      execucao
    )
    
    cat(
      "SILVER_VALIDADA: ",
      execucao,
      "\n",
      sep = ""
    )
    
  } else {
    
    silver_parcial <- c(
      silver_parcial,
      execucao
    )
    
    cat(
      "SILVER_NAO_VALIDADA: ",
      paste(
        names(verificacoes)[!verificacoes],
        collapse = ", "
      ),
      "\n",
      sep = ""
    )
  }
}


# ============================================================
# 11. DECISAO INCREMENTAL
# ============================================================

decisao <- NULL
execucao_reutilizada <- NULL
motivo <- NULL

if (length(silver_valida) > 0L) {
  
  # Existe ao menos uma versao Bronze/Silver aprovada.
  # Nao e necessario realizar nova coleta.
  
  decisao <- "JANELA_CONCLUIDA"
  
  execucao_reutilizada <- sort(
    silver_valida,
    decreasing = TRUE
  )[1]
  
  motivo <- (
    "Janela possui Bronze e Silver validadas."
  )
  
} else if (length(bronze_valida) > 0L) {
  
  # Bronze pronta, mas Silver ainda nao aprovada.
  # Reutilizar a execucao original ao processar
  # novamente a Silver.
  
  # Prioriza a execucao que ja publicou parte da Silver. O pre-processamento
  # verifica TODOS os objetos existentes antes de publicar qualquer faltante.
  candidatas_retomada <- intersect(bronze_valida, silver_incompleta)
  execucao_reutilizada <- sort(
    if (length(candidatas_retomada)) candidatas_retomada else bronze_valida,
    decreasing = TRUE
  )[1]
  
  if (
    execucao_reutilizada %in% silver_parcial
  ) {
    
    if (execucao_reutilizada %in% silver_incompleta) {
      decisao <- "PROCESSAR_SILVER"
      motivo <- paste0(
        "Retomada de Silver incompleta com o ID original; ",
        "equivalencia dos objetos existentes obrigatoria antes de publicar."
      )
    } else {
      decisao <- "BLOQUEAR"
      motivo <- "Silver completa com validacao inconsistente; requer inspecao."
    }
    
  } else {
    
    decisao <- "PROCESSAR_SILVER"
    
    motivo <- paste0(
      "Bronze valida encontrada, ",
      "mas Silver ausente."
    )
  }
  
} else if (
  length(chaves_bronze) > 0L ||
  length(chaves_silver) > 0L
) {
  
  decisao <- "BLOQUEAR"
  
  motivo <- paste0(
    "Existem objetos na janela, ",
    "mas nenhuma Bronze foi validada."
  )
  
} else {
  
  decisao <- "COLETAR"
  
  motivo <- paste0(
    "Nenhum objeto Bronze ou Silver ",
    "encontrado para esta janela."
  )
}


# ============================================================
# 12. RESULTADO ESTRUTURADO
# ============================================================

resultado <- list(
  base = "base_dengue_trends",
  termo = termo,
  geo = geo,
  data_inicio = inicio_texto,
  data_fim = fim_texto,
  janela = janela,
  decisao = decisao,
  execucao_reutilizada = execucao_reutilizada,
  motivo = motivo,
  execucoes_bronze_validas = bronze_valida,
  execucoes_silver_validas = silver_valida,
  execucoes_bronze_parciais = bronze_parcial,
  execucoes_silver_parciais = silver_parcial,
  execucoes_silver_incompletas = silver_incompleta
)

cat("\n========================================\n")
cat("RESULTADO DO CONTROLE INCREMENTAL\n")
cat("========================================\n")

cat(
  jsonlite::toJSON(
    resultado,
    pretty = TRUE,
    auto_unbox = TRUE,
    null = "null"
  ),
  "\n"
)

cat(
  "\nDECISAO_INCREMENTAL: ",
  decisao,
  "\n",
  sep = ""
)

if (!is.null(execucao_reutilizada)) {
  
  cat(
    "EXECUCAO_REUTILIZADA: ",
    execucao_reutilizada,
    "\n",
    sep = ""
  )
}

# ============================================================
# 13. FINALIZACAO
# ============================================================

if (identical(decisao, "BLOQUEAR")) {
  
  cat("\nCONTROLE_INCREMENTAL_BLOQUEADO\n")
  
  stop(
    "Intervencao necessaria: ",
    motivo
  )
}

cat("\nCONTROLE_INCREMENTAL_OK\n")
