
# ============================================================
# LABCIDADES - DATALAKE
# BASE: GOOGLE TRENDS - DENGUE ES
#
# ETAPA: PROCESSAMENTO GOLD
#
# Entrada:
#   Silver acumulada no MinIO
#
# Saidas:
#   serie_historica.parquet
#   janelas_processadas.parquet
#   qualidade_historico.parquet
#   serie_municipal.parquet
#   qualidade_municipal.parquet
#
# Regras:
#   - Agregar leituras validas equivalentes pela media original
#   - Preservar a rastreabilidade das execucoes
#   - Calibrar pela media de razoes do metodo original
#   - Nao inventar observacoes ausentes
#   - Nao misturar componentes sem escala comparavel
#   - Publicacao desativada por padrao
#
# Nao importa dados de projetos antigos.
# ============================================================

options(warn = 1)

# A largura de cada janela e declarada pelas proprias datas no nome da particao:
# janela=<inicio>_<fim>. Sete dias e o protocolo original; janelas mais largas
# existem para a serie estadual, onde a sobreposicao precisa conter dias de alta
# temporada para que a calibracao seja identificada.
largura_declarada <- function(janela) {
  as.integer(as.Date(substr(janela, 12L, 21L)) - as.Date(substr(janela, 1L, 10L))) + 1L
}

# Valida o mesmo periodo e limites antes de produzir qualquer snapshot.
source("/controle/lote_trends.R")
plano_lote <- gt_planejar_lote()

cat("\n========================================\n")
cat("LABCIDADES - GOOGLE TRENDS\n")
cat("PROCESSAMENTO GOLD\n")
cat("========================================\n\n")


# ============================================================
# 1. DEPENDENCIAS
# ============================================================

pacotes <- c(
  "aws.s3",
  "DBI",
  "duckdb",
  "jsonlite"
)

faltantes <- pacotes[
  !vapply(
    pacotes,
    requireNamespace,
    logical(1),
    quietly = TRUE
  )
]

if (length(faltantes) > 0) {
  stop(
    "Pacotes ausentes: ",
    paste(faltantes, collapse = ", ")
  )
}


# ============================================================
# 2. CONFIGURACAO DO MINIO
# ============================================================

source("/app/minio_compartilhado.R", local = TRUE)
s3_args <- gt_configurar_minio()
endpoint <- s3_args$base_url
cat("Endpoint: ", endpoint, "\n", sep = "")
cat("Bucket: ", s3_args$bucket, "\n", sep = "")


# ============================================================
# 3. PARAMETROS
# ============================================================

termo <- Sys.getenv("TRENDS_TERMO", "Dengue")
geo <- Sys.getenv("TRENDS_GEO", "BR-ES")

if (
  !identical(termo, "Dengue") ||
  !identical(geo, "BR-ES")
) {
  stop("Esta Gold aceita somente Dengue / BR-ES.")
}

run_id <- Sys.getenv("TRENDS_RUN_ID", "")

if (!nzchar(run_id)) {
  stop("TRENDS_RUN_ID nao informado.")
}

run_id_limpo <- substr(
  gsub("[^A-Za-z0-9._-]", "_", run_id),
  1L,
  120L
)

if (!nzchar(run_id_limpo)) {
  stop("Identificador da execucao invalido.")
}

# Retentativa de uma execucao ja publicada: o snapshot e imutavel e esta
# completo (marcador gravado por ultimo), entao nao ha o que refazer.
if (tolower(Sys.getenv("TRENDS_GOLD_PUBLICAR", "false")) %in% c("true", "1", "yes") &&
    gt_objeto_existe(paste0("gold/base_dengue_trends/google_trends/", geo, "/execucao=", run_id_limpo, "/_SUCCESS.json"), s3_args)) {
  cat("GOLD_JA_PUBLICADA: execucao=", run_id_limpo, "\n", sep = "")
  quit(status = 0)
}

publicar_gold <- tolower(
  Sys.getenv("TRENDS_GOLD_PUBLICAR", "false")
) %in% c("true", "1", "yes")

pasta_resultados <- Sys.getenv(
  "TRENDS_GOLD_RESULTADOS",
  "/resultados_gold"
)

source("/app/metodologia_estadual.R")

cat("Termo: ", termo, "\n", sep = "")
cat("Geo: ", geo, "\n", sep = "")
cat("Execucao: ", run_id_limpo, "\n", sep = "")
cat("Publicar Gold: ", publicar_gold, "\n", sep = "")


# ============================================================
# 4. DIRETORIO DE RESULTADOS
# ============================================================

dir.create(
  pasta_resultados,
  recursive = TRUE,
  showWarnings = FALSE
)

if (!dir.exists(pasta_resultados)) {
  stop(
    "Diretorio de resultados inacessivel: ",
    pasta_resultados
  )
}

pasta_execucao <- file.path(
  pasta_resultados,
  run_id_limpo
)

if (
  dir.exists(pasta_execucao) &&
  length(list.files(pasta_execucao)) > 0
) {
  stop(
    "Pasta Gold ja contem arquivos: ",
    pasta_execucao,
    ". Utilize outro TRENDS_RUN_ID."
  )
}

dir.create(
  pasta_execucao,
  recursive = TRUE,
  showWarnings = FALSE
)


# ============================================================
# 5. CONEXAO DUCKDB
# ============================================================

con <- DBI::dbConnect(
  duckdb::duckdb(),
  dbdir = ":memory:"
)

on.exit_desconexao <- function() {
  try(
    DBI::dbDisconnect(con, shutdown = TRUE),
    silent = TRUE
  )
}


# ============================================================
# 6. FUNCOES MINIO
# ============================================================

listar_objetos <- function(prefixo) gt_listar_objetos(prefixo, s3_args)


baixar_objeto <- function(chave) gt_baixar_objeto(chave, s3_args)


# ============================================================
# 7. LEITURA DE PARQUET DO MINIO
# ============================================================

ler_parquet_remoto <- function(chave) {
  
  arquivo <- tempfile(fileext = ".parquet")
  
  on.exit(
    unlink(arquivo),
    add = TRUE
  )
  
  writeBin(
    baixar_objeto(chave),
    arquivo
  )
  
  caminho <- gsub(
    "'",
    "''",
    normalizePath(
      arquivo,
      winslash = "/",
      mustWork = TRUE
    ),
    fixed = TRUE
  )
  
  dados <- DBI::dbGetQuery(
    con,
    paste0(
      "SELECT * FROM read_parquet('",
      caminho,
      "')"
    )
  )
  
  dados
}


# ============================================================
# 8. FUNCAO DE ESCRITA PARQUET
# ============================================================

salvar_parquet <- function(dados, nome) {
  
  arquivo <- file.path(
    pasta_execucao,
    nome
  )
  
  tabela <- paste0(
    "gold_",
    gsub(
      "[^A-Za-z0-9_]",
      "_",
      nome
    )
  )
  
  DBI::dbWriteTable(
    con,
    tabela,
    dados,
    overwrite = TRUE
  )
  
  destino_sql <- gsub(
    "'",
    "''",
    normalizePath(
      arquivo,
      winslash = "/",
      mustWork = FALSE
    ),
    fixed = TRUE
  )
  
  DBI::dbExecute(
    con,
    paste0(
      "COPY ",
      tabela,
      " TO '",
      destino_sql,
      "' (FORMAT PARQUET)"
    )
  )
  
  if (
    !file.exists(arquivo) ||
    is.na(file.info(arquivo)$size) ||
    file.info(arquivo)$size == 0
  ) {
    stop(
      "Falha ao gerar Parquet Gold: ",
      nome
    )
  }
  
  cat(
    "GOLD_LOCAL_OK: ",
    nome,
    " | linhas: ",
    nrow(dados),
    "\n",
    sep = ""
  )
  
  arquivo
}


# ============================================================
# 9. INVENTARIO DA SILVER
# ============================================================

prefixo_silver <- paste0(
  "silver/base_dengue_trends/google_trends/",
  geo,
  "/"
)

chaves <- listar_objetos(prefixo_silver)

chaves_series <- chaves[
  endsWith(
    chaves,
    "/serie_temporal.parquet"
  )
]

padrao <- paste0(
  "^",
  prefixo_silver,
  "janela=([0-9]{4}-[0-9]{2}-[0-9]{2}_",
  "[0-9]{4}-[0-9]{2}-[0-9]{2})/",
  "execucao=([^/]+)/serie_temporal[.]parquet$"
)

chaves_series <- chaves_series[
  grepl(padrao, chaves_series)
]

if (length(chaves_series) == 0) {
  stop("Nenhuma serie temporal encontrada na Silver.")
}

inventario <- lapply(
  chaves_series,
  function(chave) {
    
    janela <- sub(
      padrao,
      "\\1",
      chave
    )
    
    execucao <- sub(
      padrao,
      "\\2",
      chave
    )
    
    pasta <- sub(
      "serie_temporal[.]parquet$",
      "",
      chave
    )
    
    trio <- paste0(
      pasta,
      c(
        "serie_temporal.parquet",
        "interesse_geografico.parquet",
        "qualidade_dados.parquet"
      )
    )
    
    data.frame(
      janela = janela,
      execucao = execucao,
      chave_serie = chave,
      chave_qualidade = trio[3],
      completa = all(trio %in% chaves),
      stringsAsFactors = FALSE
    )
  }
)

inventario <- do.call(
  rbind,
  inventario
)

inventario <- inventario[
  order(
    inventario$janela,
    inventario$execucao
  ),
  ,
  drop = FALSE
]

# Inicio da base em 2011-01-01: janelas que comecam antes disso nao entram na Gold.
antes_corte <- as.Date(substr(inventario$janela, 1L, 10L)) < as.Date("2011-01-01")
if (any(antes_corte)) {
  cat("JANELAS_ANTES_DE_2011_IGNORADAS: ", paste(unique(inventario$janela[antes_corte]), collapse = ", "), "\n", sep = "")
  inventario <- inventario[!antes_corte, , drop = FALSE]
}

cat(
  "\nVERSOES_SILVER_ENCONTRADAS: ",
  nrow(inventario),
  "\n",
  sep = ""
)

# O acervo pode conter janelas de larguras diferentes. A serie estadual e o
# recorte municipal consomem fontes distintas: o municipal exige janelas de sete
# dias, porque o mapa por cidade devolve um valor por municipio para todo o
# periodo consultado e uma janela larga nao produz serie municipal; a estadual
# pode vir de janelas largas, onde a sobreposicao contem dias de alta temporada
# e a calibracao fica identificada.
inventario_completo <- inventario

GOLD_LARGURA <- suppressWarnings(as.integer(
  Sys.getenv("TRENDS_GOLD_LARGURA", "")
))
# Sem a variavel, uma execucao que declara largura_dias maior que sete usa
# essa largura como fonte da serie estadual.
if (is.na(GOLD_LARGURA) && !is.null(plano_lote$largura) && plano_lote$largura > 7L) {
  GOLD_LARGURA <- as.integer(plano_lote$largura)
}
# Execucao de sete dias (rotina diaria de passo um ou lote semanal de passo sete):
# janelas de sete dias nao formam uma cadeia confiavel de escala. Em baixa
# temporada a sobreposicao so tem zeros, nenhuma razao e finita e cada janela vira
# um componente isolado, que a Gold bloqueia (GOLD_BLOQUEADA_COMPONENTES). A serie
# estadual vem entao das janelas mais largas do acervo; as de sete dias seguem
# alimentando so o recorte municipal. Sem janelas largas no acervo, nada muda.
if (is.na(GOLD_LARGURA) && !is.null(plano_lote$largura) && plano_lote$largura == 7L) {
  largura_maxima <- suppressWarnings(max(largura_declarada(inventario$janela), na.rm = TRUE))
  if (is.finite(largura_maxima) && largura_maxima > 7L) {
    GOLD_LARGURA <- as.integer(largura_maxima)
  }
}
if (!is.na(GOLD_LARGURA)) {
  larguras <- largura_declarada(inventario$janela)
  cat(
    "FONTE_SERIE_ESTADUAL: janelas de ", GOLD_LARGURA, " dias | disponiveis: ",
    sum(larguras == GOLD_LARGURA), " de ", nrow(inventario), "\n",
    sep = ""
  )
  inventario <- inventario[larguras == GOLD_LARGURA, , drop = FALSE]
  if (nrow(inventario) == 0L) {
    stop("Nenhuma janela Silver com ", GOLD_LARGURA, " dias de largura.")
  }
}

# Recorte opcional: publica somente as janelas inteiramente contidas no periodo
# declarado em gold_inicio/gold_fim. Existe para publicar um componente de escala
# quando o acervo tem mais de um, em vez de afrouxar o portao de comparabilidade.
# Sem as chaves, a Gold processa o acervo inteiro, como sempre.
if (!is.null(plano_lote$gold_inicio) || !is.null(plano_lote$gold_fim)) {

  janela_inicio_inv <- as.Date(substr(inventario$janela, 1L, 10L))
  janela_fim_inv <- as.Date(substr(inventario$janela, 12L, 21L))
  manter <- !is.na(janela_inicio_inv) & !is.na(janela_fim_inv)

  if (!is.null(plano_lote$gold_inicio))
    manter <- manter & janela_inicio_inv >= plano_lote$gold_inicio
  if (!is.null(plano_lote$gold_fim))
    manter <- manter & janela_fim_inv <= plano_lote$gold_fim

  cat(
    "RECORTE_GOLD: ",
    if (is.null(plano_lote$gold_inicio)) "inicio do acervo" else as.character(plano_lote$gold_inicio),
    " a ",
    if (is.null(plano_lote$gold_fim)) "fim do acervo" else as.character(plano_lote$gold_fim),
    " | janelas mantidas: ", sum(manter), " de ", nrow(inventario),
    "\n",
    sep = ""
  )

  inventario <- inventario[manter, , drop = FALSE]

  if (nrow(inventario) == 0L) {
    stop("RECORTE_GOLD vazio: nenhuma janela Silver no periodo declarado.")
  }
}


# ============================================================
# 10. SELECAO DAS VERSOES VALIDAS
# ============================================================

selecionadas <- list()

for (janela in unique(inventario$janela)) {
  
  candidatas <- inventario[
    inventario$janela == janela &
      inventario$completa,
    ,
    drop = FALSE
  ]
  
  candidatas <- candidatas[
    order(
      candidatas$execucao,
      decreasing = TRUE
    ),
    ,
    drop = FALSE
  ]
  
  if (nrow(candidatas) == 0) {
    next
  }
  
  for (i in seq_len(nrow(candidatas))) {
    
    candidata <- candidatas[
      i,
      ,
      drop = FALSE
    ]
    
    qualidade <- tryCatch(
      ler_parquet_remoto(
        candidata$chave_qualidade
      ),
      error = function(e) {
        warning(
          "Qualidade nao acessivel: ",
          conditionMessage(e)
        )
        NULL
      }
    )
    
    if (
      is.null(qualidade) ||
      nrow(qualidade) != 1L
    ) {
      next
    }
    
    colunas <- c("datas_completas", "quantidade_dias", "id_execucao",
                 "janela_inicio", "janela_fim", "termo", "geo")
    
    if (!all(colunas %in% names(qualidade))) {
      next
    }
    
    if (
      !isTRUE(
        as.logical(
          qualidade$datas_completas[1]
        )
      ) ||
      is.na(qualidade$quantidade_dias[1]) ||
      qualidade$quantidade_dias[1] != largura_declarada(candidata$janela[1])
    ) {
      next
    }
    
    # Proveniencia da qualidade deve corresponder a particao e ao objeto.
    identidade_qualidade <- c(
      identical(as.character(qualidade$id_execucao[1]), candidata$execucao[1]),
      identical(as.character(qualidade$janela_inicio[1]), substr(candidata$janela[1], 1L, 10L)),
      identical(as.character(qualidade$janela_fim[1]), substr(candidata$janela[1], 12L, 21L)),
      identical(as.character(qualidade$termo[1]), termo),
      identical(as.character(qualidade$geo[1]), geo)
    )
    if (!all(identidade_qualidade)) next

    selecionadas[[
      length(selecionadas) + 1L
    ]] <- candidata
    
    # Todas as leituras validadas contribuem para a media do grupo original.
  }
}

if (length(selecionadas) == 0) {
  stop(
    "Nenhuma janela Silver valida encontrada."
  )
}

versoes <- do.call(
  rbind,
  selecionadas
)

versoes <- versoes[
  order(
    versoes$janela,
    versoes$execucao
  ),
  ,
  drop = FALSE
]

rownames(versoes) <- NULL

cat(
  "JANELAS_SELECIONADAS: ",
  nrow(versoes),
  "\n",
  sep = ""
)


# ============================================================
# 11. LEITURA E VALIDACAO DAS SERIES
# ============================================================

series <- vector(
  "list",
  nrow(versoes)
)

for (i in seq_len(nrow(versoes))) {
  
  d <- ler_parquet_remoto(
    versoes$chave_serie[i]
  )
  
  colunas_necessarias <- c(
    "data",
    "indice",
    "status_indice",
    "janela_inicio",
    "janela_fim",
    "id_execucao",
    "termo",
    "geo"
  )
  
  if (
    !all(colunas_necessarias %in% names(d))
  ) {
    stop(
      "Esquema Silver invalido: ",
      versoes$chave_serie[i]
    )
  }
  
  # ----------------------------------------------------------
  # CORRECAO: NORMALIZAR TIPOS DE DATA
  # ----------------------------------------------------------
  
  d$data <- as.Date(d$data)
  
  d$janela_inicio <- as.Date(
    d$janela_inicio
  )
  
  d$janela_fim <- as.Date(
    d$janela_fim
  )
  
  partes <- strsplit(
    versoes$janela[i],
    "_",
    fixed = TRUE
  )[[1]]
  
  inicio_esperado <- as.Date(partes[1])
  fim_esperado <- as.Date(partes[2])
  
  datas_esperadas <- seq(
    inicio_esperado,
    fim_esperado,
    by = "day"
  )
  
  # ----------------------------------------------------------
  # CORRECAO: VALIDACAO INDIVIDUAL
  # ----------------------------------------------------------
  
  verificacoes <- c(
    registros_conforme_largura = (
      nrow(d) == largura_declarada(versoes$janela[i])
    ),
    
    datas_sem_na = (
      !anyNA(d$data)
    ),
    
    datas_sem_duplicatas = (
      !anyDuplicated(d$data)
    ),
    
    datas_correspondentes = (
      length(d$data) == length(datas_esperadas) &&
        !anyNA(d$data) &&
        setequal(
          as.character(d$data),
          as.character(datas_esperadas)
        )
    ),
    
    inicio_correto = (
      !anyNA(d$janela_inicio) &&
        all(
          d$janela_inicio == inicio_esperado
        )
    ),
    
    fim_correto = (
      !anyNA(d$janela_fim) &&
        all(
          d$janela_fim == fim_esperado
        )
    ),
    
    execucao_correta = (
      !anyNA(d$id_execucao) &&
        all(
          as.character(d$id_execucao) ==
            versoes$execucao[i]
        )
    ),
    
    termo_correto = (
      !anyNA(d$termo) &&
        all(
          as.character(d$termo) == termo
        )
    ),
    
    geo_correto = (
      !anyNA(d$geo) &&
        all(
          as.character(d$geo) == geo
        )
    )
  )
  
  cat("\nVALIDACAO JANELA GOLD\n")
  cat("Janela: ", versoes$janela[i], "\n", sep = "")
  cat("Execucao: ", versoes$execucao[i], "\n", sep = "")
  
  print(verificacoes)
  
  if (!all(verificacoes)) {
    
    cat("\nDATAS ENCONTRADAS:\n")
    print(as.character(d$data))
    
    cat("\nDATAS ESPERADAS:\n")
    print(as.character(datas_esperadas))
    
    cat("\nIDENTIFICADORES ENCONTRADOS:\n")
    print(unique(as.character(d$id_execucao)))
    
    falhas <- names(verificacoes)[
      !verificacoes
    ]
    
    stop(
      "Validacao Silver reprovada: ",
      paste(falhas, collapse = ", "),
      " | ",
      versoes$chave_serie[i]
    )
  }
  
  cat("JANELA_GOLD_VALIDADA\n")
  
  # ----------------------------------------------------------
  # VALIDACAO DOS INDICES
  # ----------------------------------------------------------
  
  d$indice <- as.numeric(d$indice)
  
  indices_validos <- is.finite(
    d$indice
  )
  
  if (
    any(
      indices_validos &
      (
        d$indice < 0 |
        d$indice > 100
      )
    )
  ) {
    stop(
      "Indices fora do intervalo 0-100: ",
      versoes$janela[i]
    )
  }
  
  d <- d[
    order(d$data),
    ,
    drop = FALSE
  ]
  
  series[[i]] <- d
}


# ============================================================
# 12-16. METODO ORIGINAL ESTADUAL COM PROTECOES
# ============================================================

resultado_estadual <- gt_calcular_estadual(series, versoes, termo, geo)
serie_historica <- resultado_estadual$serie_historica
janelas_processadas <- resultado_estadual$janelas_processadas
qualidade_historico <- resultado_estadual$qualidade_historico
cat("METODOLOGIA_ESTADUAL: ", GT_METODO_ESTADUAL, "\n", sep = "")
cat("LEITURAS_UTILIZADAS: ", resultado_estadual$leituras_utilizadas, "\n", sep = "")
cat("COMPONENTES_ESCALA: ", resultado_estadual$componentes, "\n", sep = "")

# ============================================================
# 16B. PORTAO DE COMPARABILIDADE
#
# Cada componente e normalizado pelo proprio maximo. Como o Google
# normaliza dentro de cada janela de sete dias, um componente solto
# quase sempre contem um 100: um periodo de baixa temporada aparece
# com a mesma altura de um pico epidemico para quem ler a serie sem
# filtrar componente_escala.
#
# Componentes inteiramente zerados nao criam esse artefato e nao
# contam aqui. Mais de um componente com sinal positivo interrompe a
# etapa: o caminho normal e recoletar o trecho que nao ligou com
# "passo_dias" menor, aumentando os dias sobrepostos. A liberacao
# existe para inspecao deliberada, nao para a rotina.
# ============================================================

componentes_com_sinal <- sum(
  is.finite(
    qualidade_historico$maximo_antes_normalizacao
  ) &
    qualidade_historico$maximo_antes_normalizacao > 0
)

permitir_componentes <- tolower(
  Sys.getenv(
    "TRENDS_GOLD_PERMITIR_COMPONENTES",
    "false"
  )
) %in% c("true", "1", "yes")

cat(
  "COMPONENTES_COM_SINAL: ",
  componentes_com_sinal,
  "\n",
  sep = ""
)

if (
  componentes_com_sinal > 1L &&
  !permitir_componentes
) {

  cat("\nCOMPONENTES SEM ESCALA COMPARAVEL:\n")

  print(
    qualidade_historico[
      ,
      c(
        "componente_escala",
        "data_inicio",
        "data_fim",
        "quantidade_janelas",
        "maximo_antes_normalizacao"
      )
    ],
    row.names = FALSE
  )

  cat("\nJANELAS QUE INICIARAM COMPONENTE:\n")

  print(
    janelas_processadas[
      janelas_processadas$status_calibracao !=
        "calibrada",
      c(
        "janela",
        "componente_escala",
        "dias_sobrepostos_validos",
        "pares_positivos",
        "motivo_calibracao"
      )
    ],
    row.names = FALSE
  )

  stop(
    "GOLD_BLOQUEADA_COMPONENTES: ",
    componentes_com_sinal,
    " componentes com sinal positivo nao possuem escala comum. ",
    "Recolete o trecho sem ligacao com passo_dias menor ou ",
    "defina TRENDS_GOLD_PERMITIR_COMPONENTES=true para inspecionar."
  )
}

# ============================================================
# 16C. GOLD MUNICIPAL
# ============================================================
# Participacao do municipio nas buscas do estado, ponderada pelo proxy
# Populacao x PIB, multiplicada pelo total estadual acumulado em sete dias.
# O nivel vem da Gold estadual: sem uma escala unica nao ha serie municipal.

gold_municipal_ativa <- tolower(
  Sys.getenv("TRENDS_GOLD_MUNICIPAL", "true")
) %in% c("true", "1", "yes")

resultado_municipal <- NULL

if (gold_municipal_ativa && resultado_estadual$componentes != 1L) {
  cat(
    "\nGOLD_MUNICIPAL_IGNORADA: a serie estadual tem ",
    resultado_estadual$componentes,
    " componentes de escala; o nivel municipal exige escala unica.\n",
    sep = ""
  )
  gold_municipal_ativa <- FALSE
}

if (gold_municipal_ativa) {

  source("/app/metodologia_municipal.R")

  pesos_municipais <- utils::read.csv(
    "/app/pesos_municipais.csv",
    stringsAsFactors = FALSE,
    encoding = "UTF-8"
  )
  pesos_municipais <- data.frame(
    municipio_padronizado = pesos_municipais$municipio_padronizado,
    proxy = suppressWarnings(as.numeric(pesos_municipais$proxy)),
    stringsAsFactors = FALSE
  )
  pesos_municipais <- pesos_municipais[is.finite(pesos_municipais$proxy), , drop = FALSE]

  # O municipal usa sempre as janelas de sete dias, qualquer que seja a fonte da
  # serie estadual, e so as que caem dentro do periodo efetivamente publicado.
  larguras_completo <- largura_declarada(inventario_completo$janela)
  inicio_mun <- as.Date(substr(inventario_completo$janela, 1L, 10L))
  fim_mun <- as.Date(substr(inventario_completo$janela, 12L, 21L))
  manter_mun <- larguras_completo == 7L &
    fim_mun >= min(serie_historica$data) &
    inicio_mun <= max(serie_historica$data)

  versoes_municipais <- inventario_completo[manter_mun, , drop = FALSE]
  versoes_municipais <- versoes_municipais[
    !duplicated(versoes_municipais$janela), , drop = FALSE
  ]

  if (!nrow(versoes_municipais)) {
    stop("Nenhuma janela de sete dias no periodo da Gold estadual.")
  }

  cat(
    "\nGOLD_MUNICIPAL: lendo interesse geografico de ",
    nrow(versoes_municipais),
    " janelas de sete dias | municipios com peso: ",
    nrow(pesos_municipais),
    "\n",
    sep = ""
  )

  geograficos <- vector("list", nrow(versoes_municipais))
  janelas_sem_municipio <- character()

  for (i in seq_len(nrow(versoes_municipais))) {

    chave_geo <- sub(
      "serie_temporal[.]parquet$",
      "interesse_geografico.parquet",
      versoes_municipais$chave_serie[i]
    )

    g <- ler_parquet_remoto(chave_geo)

    obrigatorias <- c(
      "municipio_padronizado",
      "indice",
      "status_indice",
      "status_municipio",
      "janela_fim"
    )

    if (!all(obrigatorias %in% names(g))) {
      stop("Silver geografica sem as colunas esperadas: ", versoes_municipais$janela[i])
    }

    # Localidade fora da referencia capixaba nao entra na ponderacao.
    g <- g[
      g$status_municipio == "municipio_es_reconhecido" &
        !is.na(g$municipio_padronizado),
      ,
      drop = FALSE
    ]

    # Semana rala: o Google pode listar so localidades fora da referencia (distrito,
    # nome nao reconhecido). A janela nao informa participacao de municipio nenhum;
    # fica registrada e fora do calculo, sem interromper a Gold dos demais.
    if (!nrow(g)) {
      janelas_sem_municipio <- c(janelas_sem_municipio, versoes_municipais$janela[i])
      next
    }

    g$janela_fim <- as.Date(g$janela_fim)

    if (!identical(
      as.character(g$janela_fim[1L]),
      substr(versoes_municipais$janela[i], 12L, 21L)
    )) {
      stop("Silver geografica com janela divergente: ", versoes_municipais$janela[i])
    }

    geograficos[[i]] <- g
  }

  geograficos <- Filter(Negate(is.null), geograficos)
  if (length(janelas_sem_municipio)) {
    cat(
      "JANELAS_SEM_MUNICIPIO_RECONHECIDO: ", length(janelas_sem_municipio),
      " | primeiras: ", paste(utils::head(janelas_sem_municipio, 10L), collapse = ", "),
      "\n", sep = ""
    )
  }
  if (!length(geograficos)) {
    stop("Nenhuma janela de sete dias com municipio reconhecido.")
  }

  resultado_municipal <- gt_calcular_municipal(
    geograficos,
    serie_historica,
    pesos_municipais
  )

  cat(
    "METODOLOGIA_MUNICIPAL: ", GT_METODO_MUNICIPAL, "\n",
    "MUNICIPIOS_PUBLICADOS: ", resultado_municipal$municipios, "\n",
    "DATAS_MUNICIPAIS: ", resultado_municipal$datas, " | ",
    as.character(resultado_municipal$data_inicio), " a ",
    as.character(resultado_municipal$data_fim), "\n",
    "JANELAS_SEM_SINAL: ", resultado_municipal$janelas_sem_sinal, "\n",
    sep = ""
  )

  # Trava de qualidade: sequencia de semanas sem sinal em nenhum municipio no final da serie.
  sinal_municipal <- gt_avaliar_sinal_municipal(
    resultado_municipal$serie_municipal,
    limite_final = suppressWarnings(as.integer(Sys.getenv("TRENDS_GOLD_LIMITE_SEMANAS_SEM_SINAL", "4")))
  )
  cat(
    "GATE_SINAL_MUNICIPAL: ", sinal_municipal$semanas_zeradas, " de ", sinal_municipal$semanas,
    " semanas sem sinal | sem sinal no final: ", sinal_municipal$zeradas_no_final,
    " (limite ", sinal_municipal$limite_final, ")\n", sep = ""
  )
  if (isTRUE(sinal_municipal$excede)) {
    aviso_sinal <- sprintf(
      "as ultimas %d semanas (desde %s ate %s) nao tem sinal em nenhum municipio; conferir a coleta e a Silver (tests/diagnosticos/diagnostico_municipios_por_janela.R).",
      sinal_municipal$zeradas_no_final, format(sinal_municipal$primeira_zerada_do_final),
      format(sinal_municipal$ultima_data))
    if (tolower(Sys.getenv("TRENDS_GOLD_EXIGIR_SINAL_MUNICIPAL", "false")) %in% c("true", "1", "yes"))
      stop("GATE_SINAL_MUNICIPAL: ", aviso_sinal)
    cat("ALERTA_SINAL_MUNICIPAL: ", aviso_sinal, "\n", sep = "")
  }

  if (length(resultado_municipal$municipios_sem_peso)) {
    cat(
      "MUNICIPIOS_SEM_PESO: ",
      paste(resultado_municipal$municipios_sem_peso, collapse = ", "),
      "\n",
      sep = ""
    )
  }

  if (length(resultado_municipal$municipios_descartados)) {
    cat(
      "MUNICIPIOS_SEM_VALOR_POSITIVO: ",
      paste(resultado_municipal$municipios_descartados, collapse = ", "),
      "\n",
      sep = ""
    )
  }
}


# ============================================================
# 17. GERACAO DOS ARQUIVOS PARQUET
# ============================================================

serie_historica$regime_google <- gt_regime_google(serie_historica$data)
if (!is.null(resultado_municipal)) {
  resultado_municipal$serie_municipal$regime_google <-
    gt_regime_google(resultado_municipal$serie_municipal$data)
}

arquivo_serie <- salvar_parquet(
  serie_historica,
  "serie_historica.parquet"
)

arquivo_janelas <- salvar_parquet(
  janelas_processadas,
  "janelas_processadas.parquet"
)

arquivo_qualidade <- salvar_parquet(
  qualidade_historico,
  "qualidade_historico.parquet"
)

arquivos <- c(
  arquivo_serie,
  arquivo_janelas,
  arquivo_qualidade
)

if (!is.null(resultado_municipal)) {
  arquivos <- c(
    arquivos,
    salvar_parquet(
      resultado_municipal$serie_municipal,
      "serie_municipal.parquet"
    ),
    salvar_parquet(
      resultado_municipal$qualidade_municipal,
      "qualidade_municipal.parquet"
    )
  )
}


# ============================================================
# 18. RESUMO
# ============================================================

cat("\n========================================\n")
cat("RESUMO GOLD\n")
cat("========================================\n")

print(
  janelas_processadas[
    ,
    c(
      "janela",
      "fator_escala",
      "componente_escala",
      "pares_positivos",
      "status_calibracao"
    )
  ],
  row.names = FALSE
)

print(
  qualidade_historico,
  row.names = FALSE
)


# ============================================================
# 19. PUBLICACAO GOLD VERSIONADA
# ============================================================

if (publicar_gold) {
  
  prefixo_gold <- paste0(
    "gold/base_dengue_trends/google_trends/",
    geo,
    "/execucao=",
    run_id_limpo,
    "/"
  )
  
  nomes <- basename(arquivos)
  
  objetos_destino <- paste0(
    prefixo_gold,
    c(
      nomes,
      "_SUCCESS.json"
    )
  )
  
  existentes <- listar_objetos(
    prefixo_gold
  )
  
  if (
    length(existentes) > 0L
  ) {
    stop(
      "Snapshot Gold ja contem objetos. ",
      "Publicacao bloqueada: ",
      prefixo_gold
    )
  }
  
  for (i in seq_along(arquivos)) {
    
    chave <- paste0(
      prefixo_gold,
      nomes[i]
    )
    
    resultado <- do.call(
      aws.s3::put_object,
      c(
        list(
          file = arquivos[i],
          object = chave
        ),
        s3_args
      )
    )
    
    if (!isTRUE(resultado)) {
      stop(
        "Falha na publicacao Gold: ",
        chave
      )
    }
    
    local <- readBin(
      arquivos[i],
      what = "raw",
      n = as.integer(
        file.info(arquivos[i])$size
      )
    )
    
    remoto <- baixar_objeto(chave)
    
    if (!identical(local, remoto)) {
      stop(
        "Falha na integridade Gold: ",
        chave
      )
    }
    
    cat(
      "GOLD_PUBLICADA_E_VALIDADA: ",
      nomes[i],
      "\n",
      sep = ""
    )
  }
  
  # Copias planas no padrao do datalake (G-6.3): <conteudo>_<AAAAMMDD>.parquet.
  itens_planos <- list()
  for (i in seq_along(arquivos)) {
    conteudo <- paste0("trends_", sub("[.]parquet$", "", nomes[i]))
    chave_plana <- gt_publicar_plano(arquivos[i], "gold", conteudo, s3_args)
    itens_planos[[conteudo]] <- list(arquivo = chave_plana, origem = paste0(prefixo_gold, nomes[i]))
    cat("GOLD_PLANA_PUBLICADA: ", chave_plana, "\n", sep = "")
  }

  # Marcador de conclusao enviado por ultimo.
  
  arquivo_marcador <- file.path(
    pasta_execucao,
    "_SUCCESS.json"
  )
  
  jsonlite::write_json(
    list(
      run_id = run_id,
      ambiente = "homologacao",
      gold_municipal = !is.null(resultado_municipal),
      metodologia_municipal = if (is.null(resultado_municipal)) NA_character_ else GT_METODO_MUNICIPAL,
      municipios_publicados = if (is.null(resultado_municipal)) NA_integer_ else resultado_municipal$municipios,
      municipios_sem_peso = if (is.null(resultado_municipal)) NA_character_ else paste(resultado_municipal$municipios_sem_peso, collapse = "; "),
      pesos_municipais = "proxy Populacao x PIB; PIB dos Municipios 2023 e populacao do Censo 2022 (IBGE)",
      pesos_qualidade = FALSE,
      metodologia = GT_METODO_ESTADUAL,
      versao_schema = GT_SCHEMA_GOLD,
      referencia_original = "dengue_trends-main/manipula/atualiza_trends_es.R",
      referencia_zip_sha256 = "0B9D6AC31DF9E39DF44EEFD09181C9ED269BDF7ADC65CEE88689A123DF787168",
      normalizacao = "maximo_100_por_componente",
      largura_janelas_estadual = if (is.na(GOLD_LARGURA)) "acervo completo" else GOLD_LARGURA,
      largura_janelas_municipal = 7L,
      # Declara o recorte quando a Gold nao cobre o acervo inteiro: um snapshot
      # recortado nao pode ser lido como se fosse a serie completa.
      recorte_declarado = !is.null(plano_lote$gold_inicio) || !is.null(plano_lote$gold_fim),
      recorte_inicio = if (is.null(plano_lote$gold_inicio)) NA_character_ else as.character(plano_lote$gold_inicio),
      recorte_fim = if (is.null(plano_lote$gold_fim)) NA_character_ else as.character(plano_lote$gold_fim),
      protecoes_adicionais = c("fatores_finitos_positivos", "componentes_separados", "snapshot_sem_sobrescrita"),
      janelas = nrow(janelas_processadas),
      janelas_entrada = resultado_estadual$janelas_entrada,
      leituras_entrada = resultado_estadual$leituras_entrada,
      leituras_utilizadas = resultado_estadual$leituras_utilizadas,
      leituras_descartadas = nrow(resultado_estadual$leituras_descartadas),
      componentes = resultado_estadual$componentes,
      linhas_historico = nrow(
        serie_historica
      ),
      arquivos = nomes
    ),
    arquivo_marcador,
    auto_unbox = TRUE,
    pretty = TRUE
  )
  
  chave_marcador <- paste0(
    prefixo_gold,
    "_SUCCESS.json"
  )
  
  resultado <- do.call(
    aws.s3::put_object,
    c(
      list(
        file = arquivo_marcador,
        object = chave_marcador
      ),
      s3_args
    )
  )
  
  if (!isTRUE(resultado)) {
    stop(
      "Falha ao publicar marcador Gold."
    )
  }
  
  marcador_local <- readBin(
    arquivo_marcador,
    what = "raw",
    n = as.integer(
      file.info(arquivo_marcador)$size
    )
  )
  
  marcador_remoto <- baixar_objeto(
    chave_marcador
  )
  
  if (
    !identical(
      marcador_local,
      marcador_remoto
    )
  ) {
    stop(
      "Falha na integridade do marcador Gold."
    )
  }
  
  gt_registrar_ultima_versao("gold", itens_planos, run_id_limpo, s3_args)

  cat(
    "GOLD_PUBLICADA: ",
    prefixo_gold,
    "\n",
    sep = ""
  )
  
} else {
  
  cat(
    "\nGOLD_PUBLICACAO_DESATIVADA\n"
  )
  
  cat(
    "Arquivos gerados somente no diretorio local.\n"
  )
}


# ============================================================
# 20. FINALIZACAO
# ============================================================

on.exit_desconexao()

cat("\n========================================\n")
cat("GOLD_GOOGLE_TRENDS_OK\n")
cat("PROCESSAMENTO CONCLUIDO\n")
cat("========================================\n")
