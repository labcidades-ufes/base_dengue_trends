# ============================================================
# BASE DENGUE TRENDS - ETAPA DE COLETA (BRONZE)
#
# Fonte unica: Google Trends (termo Dengue, ES). Os casos de dengue (InfoDengue e
# SINAN) pertencem a outra base, base_dengue_casos.
# Prefixo na Bronze: bronze/base_dengue_trends/google_trends/BR-ES/...
#
# Sem DENGUE_MODO, este arquivo roda o lote: percorre as janelas planejadas por
# /controle/lote_trends.R e chama a si mesmo, com DENGUE_MODO=janela, para coletar
# UMA janela por consulta.
# ============================================================

orquestrar_coleta <- function() {
  source("/app/minio_compartilhado.R")
  source("/controle/lote_trends.R")
  gt_executar_lote("coleta")
  cat("\nCOLETA_TRENDS_OK\n")
}

if (Sys.getenv("DENGUE_MODO", "orquestrar") != "janela") {
  orquestrar_coleta()
  quit(status = 0)
}


# ============================================================
# LABCIDADES - BASE GOOGLE TRENDS
# Etapa: COLETA -> BRONZE
#
# Fonte: Google Trends
# Termo: Dengue
# Regiao: Espirito Santo (BR-ES)
#
# Responsabilidades:
# 1. Consultar o Google Trends via Selenium/Firefox
# 2. Exportar os dois CSVs originais
# 3. Validar os arquivos recebidos
# 4. Preservar a coleta em diretorio persistente
# 5. Enviar os arquivos originais ao MinIO - Bronze
# 6. Verificar a integridade dos objetos publicados
#
# Nao realiza limpezas, interpolacoes ou reconstrucoes.
# ============================================================

options(warn = 1)

suppressPackageStartupMessages({
  library(httr)
  library(jsonlite)
})

source("/app/minio_compartilhado.R", local = TRUE)

# ------------------------------------------------------------
# 1. CONFIGURACOES
# ------------------------------------------------------------

# O navegador roda dentro desta imagem: o geckodriver escuta em 127.0.0.1 e a
# base nao depende de servico, volume ou variavel nova do datalake. A variavel
# continua existindo para apontar um WebDriver externo, se um dia for preciso.
SELENIUM_URL <- sub(
  "/+$", "",
  Sys.getenv(
    "SELENIUM_URL",
    "http://127.0.0.1:4444"
  )
)

# O Google entrega granularidade diaria em consultas de ate nove meses; acima
# disso agrega por semana e a serie deixa de ser diaria.
LARGURA_MAXIMA_DIAS <- 269L

# Perfil do Firefox embutido na imagem: so preferencias, sem cookies e sem
# conta. E recriado a cada execucao, porque o container e efemero.
PERFIL_FIREFOX <- Sys.getenv("TRENDS_PERFIL_FIREFOX", "/perfil")

# Headless e o padrao. TRENDS_XVFB=true no container troca o headless por um
# servidor X virtual, caso o Trends nao renderize sem ele.
SEM_JANELA <- !(tolower(Sys.getenv("TRENDS_XVFB", "false")) %in%
                  c("true", "1", "yes"))

PASTA_DOWNLOADS <- Sys.getenv(
  "TRENDS_DOWNLOADS",
  "/downloads"
)

PASTA_RESULTADOS <- Sys.getenv(
  "TRENDS_RESULTADOS",
  "/resultados"
)

TERMO <- Sys.getenv("TRENDS_TERMO", "Dengue")
GEO <- Sys.getenv("TRENDS_GEO", "BR-ES")

# Janela padrao: sete dias, terminando quatro dias
# antes da data atual. Parametros podem ser sobrescritos.
fim_padrao <- Sys.Date() - 4
inicio_padrao <- fim_padrao - 6

DATA_INICIO <- as.Date(
  Sys.getenv(
    "TRENDS_INICIO",
    as.character(inicio_padrao)
  )
)

DATA_FIM <- as.Date(
  Sys.getenv(
    "TRENDS_FIM",
    as.character(fim_padrao)
  )
)

# Identificador estavel, quando fornecido pelo Airflow.
# Em uma tentativa repetida, reutiliza a coleta anterior.
RUN_ID <- Sys.getenv("TRENDS_RUN_ID", "")

ARQUIVOS_CSV <- c(
  "multiTimeline.csv",
  "geoMap.csv"
)

ARQUIVOS_BRONZE <- c(
  ARQUIVOS_CSV,
  "metadados.json"
)

PREFIXO_BRONZE <- paste0(
  "bronze/base_dengue_trends/google_trends/BR-ES"
)

# Recuperacao de falhas temporarias do Google Trends.
# Cada tentativa utiliza uma nova sessao Selenium.
TENTATIVAS_SESSAO <- suppressWarnings(as.integer(
  Sys.getenv("TRENDS_TENTATIVAS_SESSAO", "3")
))
ESPERA_REINICIO_SEG <- suppressWarnings(as.integer(
  Sys.getenv("TRENDS_ESPERA_REINICIO_SEG", "20")
))

# Tempo apos o qual um bloqueio de downloads deixado por um container
# interrompido deixa de ser considerado valido. Sem isso, uma unica
# interrupcao abrupta impede todas as coletas seguintes.
LOCK_TTL_SEG <- suppressWarnings(as.integer(
  Sys.getenv("TRENDS_LOCK_TTL_SEG", "21600")
))

# Registro do filtro "incluir regioes com baixo volume" aplicado na consulta.
# Sem o filtro o Google devolve apenas as localidades acima do limiar, o que
# muda o conteudo do geoMap.csv e precisa ficar registrado na Bronze.
BAIXO_VOLUME_APLICADO <- NA

# ------------------------------------------------------------
# 2. VALIDAR CONFIGURACOES
# ------------------------------------------------------------

validar_configuracao <- function() {
  
  if (is.na(TENTATIVAS_SESSAO) ||
      TENTATIVAS_SESSAO < 1L ||
      TENTATIVAS_SESSAO > 5L ||
      is.na(ESPERA_REINICIO_SEG) ||
      ESPERA_REINICIO_SEG < 0L ||
      ESPERA_REINICIO_SEG > 120L) {
    stop("Configuracao de tentativas Selenium invalida.")
  }

  if (is.na(LOCK_TTL_SEG) ||
      LOCK_TTL_SEG < 60L ||
      LOCK_TTL_SEG > 172800L) {
    stop("TRENDS_LOCK_TTL_SEG invalido.")
  }
  
  if (
    is.na(DATA_INICIO) ||
    is.na(DATA_FIM) ||
    DATA_INICIO > DATA_FIM
  ) {
    stop("Intervalo de datas invalido.")
  }
  
  # A largura e declarada pelas datas da propria janela. Sete dias e o padrao
  # do protocolo; janelas longas existem para a serie estadual, onde a
  # sobreposicao precisa conter dias de alta temporada para calibrar.
  largura <- as.integer(DATA_FIM - DATA_INICIO) + 1L

  if (largura < 7L || largura > LARGURA_MAXIMA_DIAS) {
    stop("Largura de janela invalida: ", largura, " dias. ",
         "Minimo sete, maximo ", LARGURA_MAXIMA_DIAS, ".")
  }
  
  if (
    TERMO != "Dengue" ||
    GEO != "BR-ES"
  ) {
    stop(
      "Esta base esta configurada exclusivamente ",
      "para Dengue no Espirito Santo."
    )
  }
  
  variaveis <- c(
    "MINIO_ENDPOINT",
    "MINIO_ACCESS_KEY",
    "MINIO_SECRET_KEY",
    "MINIO_BUCKET"
  )
  
  faltantes <- variaveis[
    !nzchar(Sys.getenv(variaveis))
  ]
  
  if (length(faltantes) > 0) {
    stop(
      "Configuracoes MinIO ausentes: ",
      paste(faltantes, collapse = ", ")
    )
  }
  
  endpoint <- Sys.getenv("MINIO_ENDPOINT")
  
  if (grepl("localhost|127\\.0\\.0\\.1", endpoint)) {
    stop(
      "MINIO_ENDPOINT aponta para localhost. ",
      "Dentro do Docker, utilize o endereco ",
      "do servico MinIO na rede."
    )
  }
  
  if (!dir.exists(PASTA_DOWNLOADS)) {
    stop("Diretorio de downloads nao encontrado.")
  }
  
  if (!dir.exists(PASTA_RESULTADOS)) {
    stop("Diretorio de resultados nao encontrado.")
  }
  
  invisible(TRUE)
}

# ------------------------------------------------------------
# 3. FUNCOES SELENIUM - PROTOCOLO W3C
# ------------------------------------------------------------

requisicao_selenium <- function(
    metodo,
    caminho,
    corpo = NULL,
    timeout_seg = 30
) {
  
  url <- paste0(SELENIUM_URL, caminho)
  
  argumentos <- list(
    url = url,
    httr::timeout(timeout_seg)
  )
  
  if (!is.null(corpo)) {
    
    payload <- as.character(
      jsonlite::toJSON(
        corpo,
        auto_unbox = TRUE,
        null = "null"
      )
    )
    
    argumentos <- c(
      argumentos,
      list(
        httr::add_headers(
          "Content-Type" = "application/json"
        ),
        body = charToRaw(payload),
        encode = "raw"
      )
    )
  }
  
  resposta <- do.call(
    switch(
      toupper(metodo),
      "GET" = httr::GET,
      "POST" = httr::POST,
      "DELETE" = httr::DELETE,
      stop("Metodo HTTP nao suportado.")
    ),
    argumentos
  )
  
  if (httr::status_code(resposta) >= 400) {
    
    detalhes <- httr::content(
      resposta,
      as = "text",
      encoding = "UTF-8"
    )
    
    stop(
      "Erro Selenium HTTP ",
      httr::status_code(resposta),
      ": ",
      substr(detalhes, 1, 500)
    )
  }
  
  httr::content(
    resposta,
    as = "parsed",
    type = "application/json"
  )
}

criar_sessao <- function() {
  
  cat("Criando sessao Selenium...\n")
  
  argumentos <- c(
    if (SEM_JANELA) "-headless" else character(),
    "-profile",
    PERFIL_FIREFOX
  )

  resposta <- requisicao_selenium(
    "POST",
    "/session",
    corpo = list(
      capabilities = list(
        alwaysMatch = list(
          browserName = "firefox",
          "moz:firefoxOptions" = list(
            args = as.list(argumentos)
          )
        )
      )
    ),
    timeout_seg = 120
  )
  
  session_id <- resposta$value$sessionId
  
  if (is.null(session_id)) {
    session_id <- resposta$sessionId
  }
  
  if (
    is.null(session_id) ||
    !nzchar(session_id)
  ) {
    stop("Nao foi possivel criar a sessao Selenium.")
  }
  
  cat("Sessao Selenium criada.\n")
  
  session_id
}

encerrar_sessao <- function(session_id) {
  
  if (is.null(session_id)) {
    return(invisible(NULL))
  }
  
  tryCatch(
    {
      requisicao_selenium(
        "DELETE",
        paste0("/session/", session_id)
      )
      
      cat("Sessao Selenium encerrada.\n")
    },
    error = function(e) {
      warning(
        "Falha ao encerrar Selenium: ",
        conditionMessage(e)
      )
    }
  )
  
  invisible(NULL)
}

executar_javascript <- function(
    session_id,
    script,
    args = list()
) {
  
  resposta <- requisicao_selenium(
    "POST",
    paste0(
      "/session/",
      session_id,
      "/execute/sync"
    ),
    corpo = list(
      script = script,
      args = args
    )
  )
  
  resposta$value
}

# Aquecimento da sessao.
#
# O perfil embutido na imagem nasce sem cookies a cada execucao. Visitar a home
# e dispensar o aviso de consentimento antes da consulta deixa a sessao parecida
# com a de um navegador comum. Nao contorna limite de requisicoes: o 429 e por
# IP e por volume, e nenhum aquecimento resolve isso.
#
# Falhas aqui nao interrompem a coleta: o aquecimento e uma cortesia, nao um
# requisito.
aquecer_sessao <- function(session_id, espera = 5) {

  cat("Aquecendo a sessao...\n")

  try(
    requisicao_selenium(
      "POST",
      paste0("/session/", session_id, "/url"),
      corpo = list(url = "https://trends.google.com/trends/"),
      timeout_seg = 90
    ),
    silent = TRUE
  )

  Sys.sleep(espera)

  try(
    executar_javascript(
      session_id,
      "
      const textos = ['Aceitar tudo', 'Aceito', 'Accept all', 'Concordo'];
      const botao = Array.from(document.querySelectorAll('button'))
        .find(b => textos.some(t => (b.innerText || '').includes(t)));
      if (botao) { botao.click(); return true; }
      return false;
      "
    ),
    silent = TRUE
  )

  Sys.sleep(espera)

  invisible(NULL)
}

abrir_google_trends <- function(session_id) {
  
  intervalo <- paste(
    DATA_INICIO,
    DATA_FIM
  )
  
  url <- paste0(
    "https://trends.google.com/trends/explore?",
    "date=",
    utils::URLencode(intervalo, reserved = TRUE),
    "&geo=",
    GEO,
    "&q=",
    utils::URLencode(TERMO, reserved = TRUE),
    "&hl=pt-BR"
  )
  
  cat("Abrindo Google Trends...\n")
  cat("Janela:", intervalo, "\n")
  
  requisicao_selenium(
    "POST",
    paste0("/session/", session_id, "/url"),
    corpo = list(url = url),
    timeout_seg = 90
  )
  
  invisible(TRUE)
}

# ------------------------------------------------------------
# 4. IDENTIFICACAO DOS WIDGETS
# ------------------------------------------------------------

identificar_widgets <- function(session_id) {
  
  executar_javascript(
    session_id,
    "
    const widgets = Array.from(
      document.querySelectorAll('trends-widget')
    );

    const encontrados = widgets.map((w, i) => ({
      indice: i,
      texto: (w.innerText || '').toLowerCase(),
      csv: !!w.querySelector('button[title=\"CSV\"]')
    }));

    const serie = encontrados.find(
      x => x.csv && /tempo/.test(x.texto)
    );

    const cidades = encontrados.find(
      x => x.csv && /cidade/.test(x.texto)
    );

    return {
      total: widgets.length,
      serie: serie ? serie.indice : -1,
      cidades: cidades ? cidades.indice : -1
    };
    "
  )
}

diagnosticar_widgets <- function(session_id) {
  diagnostico <- tryCatch(
    executar_javascript(
      session_id,
      "
      const widgets = Array.from(document.querySelectorAll('trends-widget'));
      return {
        titulo: (document.title || '').slice(0, 150),
        widgets: widgets.map((w, i) => ({
          indice: i,
          titulo: (w.innerText || '').trim().slice(0, 100)
            .replace(/\\s+/g, ' '),
          csv: !!w.querySelector('button[title=\"CSV\"]')
        }))
      };
      "
    ),
    error = function(e) {
      list(erro = conditionMessage(e))
    }
  )
  cat("DIAGNOSTICO_WIDGETS: ",
      jsonlite::toJSON(diagnostico, auto_unbox = TRUE), "\n", sep = "")
  invisible(diagnostico)
}

aguardar_widgets <- function(
    session_id,
    tentativas = 30
) {
  
  for (i in seq_len(tentativas)) {
    
    info <- identificar_widgets(session_id)
    
    serie_ok <- !is.null(info$serie) &&
      info$serie >= 0
    
    cidades_ok <- !is.null(info$cidades) &&
      info$cidades >= 0
    
    cat(
      "Tentativa:", i,
      "| Widgets:", info$total,
      "| Serie:", serie_ok,
      "| Cidades:", cidades_ok,
      "\n"
    )
    
    if (serie_ok && cidades_ok) {
      return(info)
    }
    
    Sys.sleep(3)
  }
  
  diagnosticar_widgets(session_id)
  stop(
    "Os widgets necessarios nao foram encontrados. ",
    "Verifique a pagina do Google Trends."
  )
}

clicar_csv <- function(
    session_id,
    indice
) {
  
  resposta <- executar_javascript(
    session_id,
    "
    const indice = arguments[0];

    const widgets = document.querySelectorAll(
      'trends-widget'
    );

    const widget = widgets[indice];

    if (!widget) {
      return false;
    }

    const botao = widget.querySelector(
      'button[title=\"CSV\"]'
    );

    if (!botao) {
      return false;
    }

    botao.click();

    return true;
    ",
    args = list(as.integer(indice))
  )
  
  if (!isTRUE(resposta)) {
    stop("Nao foi possivel acionar a exportacao CSV.")
  }

  invisible(TRUE)
}

# ------------------------------------------------------------
# 4B. FILTRO DE BAIXO VOLUME
#
# O projeto original marcava "incluir regioes com baixo volume"
# antes de exportar o interesse por cidade. Sem essa marcacao o
# Google devolve apenas as localidades acima do limiar e os
# municipios pequenos do ES nao aparecem.
#
# O elemento e procurado de novo a cada tentativa porque o
# Angular refaz o widget e a referencia anterior fica obsoleta.
# Como no original, nao marcar e um aviso, nao uma falha: um
# geoMap reduzido e melhor do que nenhum geoMap.
# ------------------------------------------------------------

estado_baixo_volume <- function(session_id, clicar = FALSE) {

  executar_javascript(
    session_id,
    "
    const clicar = arguments[0];

    const alvo = document.querySelector(
      'low-search-volume-filter md-checkbox'
    );

    if (!alvo) {
      return {achou: false, marcado: false};
    }

    const marcado = alvo.getAttribute('aria-checked') === 'true';

    if (clicar && !marcado) {
      alvo.scrollIntoView({block: 'center'});
      alvo.click();
    }

    return {achou: true, marcado: marcado};
    ",
    args = list(isTRUE(clicar))
  )
}

marcar_baixo_volume <- function(
    session_id,
    tentativas = 5
) {

  for (i in seq_len(tentativas)) {

    estado <- tryCatch(
      estado_baixo_volume(session_id, clicar = TRUE),
      error = function(e) NULL
    )

    if (is.null(estado) || !isTRUE(estado$achou)) {
      Sys.sleep(2)
      next
    }

    if (isTRUE(estado$marcado)) {
      cat("BAIXO_VOLUME_MARCADO: tentativa ", i, "\n", sep = "")
      return(TRUE)
    }

    # O clique acima foi disparado; aguardar o widget recarregar.
    Sys.sleep(3)

    confirmado <- tryCatch(
      estado_baixo_volume(session_id, clicar = FALSE),
      error = function(e) NULL
    )

    if (isTRUE(confirmado$marcado)) {
      cat("BAIXO_VOLUME_MARCADO: tentativa ", i, "\n", sep = "")
      return(TRUE)
    }
  }

  cat(
    "BAIXO_VOLUME_NAO_MARCADO: ",
    "o geoMap tera apenas as localidades de maior volume\n",
    sep = ""
  )

  FALSE
}

# ------------------------------------------------------------
# 5. CONTROLE DOS DOWNLOADS
# ------------------------------------------------------------

preparar_downloads <- function() {
  
  for (nome in ARQUIVOS_CSV) {
    
    caminho <- file.path(
      PASTA_DOWNLOADS,
      nome
    )
    
    if (file.exists(caminho)) {
      unlink(caminho)
    }
    
    if (file.exists(caminho)) {
      stop(
        "Nao foi possivel limpar o download anterior: ",
        nome
      )
    }
  }
  
  invisivel <- TRUE
  invisible(invisivel)
}

aguardar_download <- function(
    nome,
    timeout_seg = 120
) {
  
  arquivo <- file.path(
    PASTA_DOWNLOADS,
    nome
  )
  
  inicio <- Sys.time()
  tamanho_anterior <- -1
  confirmacoes <- 0L
  
  repeat {
    
    if (file.exists(arquivo)) {
      
      tamanho <- file.size(arquivo)
      
      if (
        !is.na(tamanho) &&
        tamanho > 0
      ) {
        
        if (tamanho == tamanho_anterior) {
          confirmacoes <- confirmacoes + 1L
        } else {
          confirmacoes <- 0L
        }
        
        tamanho_anterior <- tamanho
        
        if (confirmacoes >= 2L) {
          
          cat(
            "Download confirmado:",
            nome,
            "|",
            tamanho,
            "bytes\n"
          )
          
          return(arquivo)
        }
      }
    }
    
    decorrido <- as.numeric(
      difftime(
        Sys.time(),
        inicio,
        units = "secs"
      )
    )
    
    if (decorrido > timeout_seg) {
      stop("Timeout no download: ", nome)
    }
    
    Sys.sleep(2)
  }
}

# ------------------------------------------------------------
# 6. LEITURA E VALIDACAO DOS CSVs
# ------------------------------------------------------------

ler_csv_trends <- function(arquivo, permitir_vazia = FALSE) {

  linhas <- readLines(
    arquivo,
    warn = FALSE,
    encoding = "UTF-8"
  )
  
  if (length(linhas) < 3) {
    stop("CSV incompleto: ", arquivo)
  }
  
  # O Google Trends inclui linhas iniciais de metadados.
  # Identificamos o cabecalho antes de ler a tabela.
  cabecalho <- which(
    grepl(
      "^(Dia|Data|Cidade|City)[,;]",
      trimws(
        sub("^\ufeff", "", linhas),
        which = "both"
      ),
      ignore.case = TRUE
    )
  )
  
  if (length(cabecalho) == 0) {
    stop(
      "Cabecalho nao reconhecido no arquivo: ",
      basename(arquivo)
    )
  }
  
  indice <- cabecalho[1]
  linha <- linhas[indice]
  
  separador <- if (
    grepl(";", linha, fixed = TRUE)
  ) ";" else ","
  
  tabela <- utils::read.table(
    arquivo,
    header = TRUE,
    sep = separador,
    skip = indice - 1,
    stringsAsFactors = FALSE,
    check.names = FALSE,
    na.strings = c("", "NA"),
    quote = "\"",
    fill = TRUE,
    comment.char = "",
    fileEncoding = "UTF-8-BOM"
  )
  
  # Tabela sem linhas so e aceita quando o chamador pede (serie diaria de uma
  # janela de sete dias em que o Google nao devolve dado): o arquivo e preservado
  # como veio e a ausencia fica registrada nos metadados.
  if (ncol(tabela) < 2 || (nrow(tabela) < 1 && !permitir_vazia)) {
    stop("Tabela vazia ou incompleta: ", arquivo)
  }

  tabela
}

validar_arquivos <- function(pasta) {
  
  for (nome in ARQUIVOS_CSV) {
    
    caminho <- file.path(pasta, nome)
    
    if (
      !file.exists(caminho) ||
      is.na(file.size(caminho)) ||
      file.size(caminho) == 0
    ) {
      stop("Arquivo invalido: ", nome)
    }
  }
  
  # Em janela de sete dias o Google pode nao devolver a serie diaria mesmo
  # listando municipios (volume baixo demais para a serie, suficiente para o mapa).
  # O mapa municipal e o que a Gold municipal usa; a serie diaria da janela, nao.
  sete_dias <- as.integer(DATA_FIM - DATA_INICIO) + 1L == 7L

  serie <- ler_csv_trends(
    file.path(pasta, "multiTimeline.csv"),
    permitir_vazia = sete_dias
  )

  cidades <- ler_csv_trends(
    file.path(pasta, "geoMap.csv")
  )

  serie_vazia <- nrow(serie) == 0L

  datas <- as.Date(
    as.character(serie[[1]]),
    tryFormats = c(
      "%Y-%m-%d",
      "%d/%m/%Y"
    )
  )

  esperadas <- seq(
    DATA_INICIO,
    DATA_FIM,
    by = "day"
  )

  datas_validas <- serie_vazia || (
    !anyNA(datas) &&
      !anyDuplicated(datas) &&
      length(datas) == length(esperadas) &&
      setequal(datas, esperadas)
  )

  if (!datas_validas) {
    stop(
      "A serie temporal nao corresponde ",
      "a janela de sete dias solicitada."
    )
  }
  
  if (nrow(cidades) < 1) {
    stop("Nenhum registro geografico encontrado.")
  }
  
  # Preservar os valores exatamente como recebidos.
  # NA, 0 e <1 nao sao tratados nesta etapa.
  
  indices <- trimws(
    as.character(cidades[[2]])
  )
  
  indices_na <- sum(
    is.na(indices) |
      indices == "" |
      tolower(indices) %in% c("na", "n/a")
  )
  
  cat("\nVALIDACAO CONCLUIDA\n")
  cat("Datas completas:", datas_validas, "\n")
  cat("Dias:", length(datas), "\n")
  if (serie_vazia) cat("SERIE_DIARIA_VAZIA: o Google nao devolveu a serie desta janela\n")
  cat("Registros geograficos:", nrow(cidades), "\n")
  cat("Indices geograficos NA:", indices_na, "\n")

  list(
    serie = serie,
    cidades = cidades,
    indices_na = indices_na,
    serie_vazia = serie_vazia
  )
}

# ------------------------------------------------------------
# 7. ORGANIZACAO DA EXECUCAO
# ------------------------------------------------------------

identificar_execucao <- function() {
  
  if (nzchar(RUN_ID)) {
    
    identificador <- gsub(
      "[^A-Za-z0-9._-]",
      "_",
      RUN_ID
    )
    
    if (nchar(identificador) > 120) {
      identificador <- substr(
        identificador,
        1,
        120
      )
    }
    
    return(identificador)
  }
  
  paste0(
    format(Sys.time(), "%Y%m%d_%H%M%S"),
    "_",
    Sys.getpid()
  )
}

definir_destino <- function() {
  
  janela <- paste0(
    format(DATA_INICIO, "%Y%m%d"),
    "_",
    format(DATA_FIM, "%Y%m%d")
  )
  
  file.path(
    PASTA_RESULTADOS,
    janela,
    identificar_execucao()
  )
}

criar_metadados <- function(
    pasta,
    dados
) {
  
  metadados <- list(
    base = "base_dengue_trends",
    termo = TERMO,
    geo = GEO,
    data_inicio = as.character(DATA_INICIO),
    data_fim = as.character(DATA_FIM),
    coletado_em = format(
      Sys.time(),
      "%Y-%m-%dT%H:%M:%S%z"
    ),
    registros_temporais = nrow(dados$serie),
    serie_diaria_vazia = isTRUE(dados$serie_vazia),
    registros_geograficos = nrow(dados$cidades),
    indices_geograficos_na = dados$indices_na,
    # NA quando a aquisicao nao passou pelo navegador (fixture de teste).
    baixo_volume_aplicado = get0(
      "BAIXO_VOLUME_APLICADO",
      ifnotfound = NA
    ),
    arquivos = ARQUIVOS_CSV,
    camada = "bronze"
  )
  
  jsonlite::write_json(
    metadados,
    file.path(pasta, "metadados.json"),
    auto_unbox = TRUE,
    pretty = TRUE
  )
  
  invisible(metadados)
}

# ------------------------------------------------------------
# 8. COLETA GOOGLE TRENDS
# ------------------------------------------------------------

# Tenta toda a aquisicao dos CSVs com sessao independente.
# Nunca publica uma Bronze parcial e nao altera a etapa Silver.
coletar_csvs_com_recuperacao <- function() {
  ultima_falha <- NULL
  
  for (tentativa in seq_len(TENTATIVAS_SESSAO)) {
    cat("\nTENTATIVA_SESSAO_SELENIUM: ", tentativa, "/",
        TENTATIVAS_SESSAO, "\n", sep = "")
    
    # Evita reaproveitar CSVs de uma tentativa com falha.
    preparar_downloads()
    
    sessao <- NULL
    sucesso <- tryCatch(
      {
        sessao <- criar_sessao()
        aquecer_sessao(sessao)
        abrir_google_trends(sessao)
        widgets <- aguardar_widgets(sessao)
        
        cat("Exportando serie temporal...\n")
        clicar_csv(sessao, widgets$serie)
        aguardar_download("multiTimeline.csv")

        # O filtro de baixo volume refaz o widget geografico, entao os
        # indices dos widgets sao reconsultados antes da exportacao.
        marcado <- marcar_baixo_volume(sessao)
        widgets <- aguardar_widgets(sessao)
        BAIXO_VOLUME_APLICADO <<- marcado

        cat("Exportando interesse geografico...\n")
        clicar_csv(sessao, widgets$cidades)
        aguardar_download("geoMap.csv")
        
        TRUE
      },
      error = function(e) {
        ultima_falha <<- conditionMessage(e)
        cat("FALHA_SESSAO_SELENIUM: ", ultima_falha, "\n", sep = "")
        FALSE
      },
      finally = {
        if (!is.null(sessao)) {
          encerrar_sessao(sessao)
        }
      }
    )
    
    if (isTRUE(sucesso)) {
      cat("DOWNLOADS_SELENIUM_OK: sessao ", tentativa, "\n", sep = "")
      return(invisible(TRUE))
    }
    
    # CSVs incompletos permanecem fora da pasta de resultados.
    preparar_downloads()
    if (tentativa < TENTATIVAS_SESSAO) {
      espera <- ESPERA_REINICIO_SEG * tentativa
      cat("REINICIANDO_SELENIUM_APOS_SEGUNDOS: ", espera, "\n", sep = "")
      Sys.sleep(espera)
    }
  }
  
  stop("Coleta Selenium falhou apos ", TENTATIVAS_SESSAO,
       " sessoes independentes. Ultimo erro: ", ultima_falha)
}

# O bloqueio e um diretorio: dir.create e atomico. O registro de horario
# permite distinguir uma coleta em andamento de um bloqueio deixado por um
# container interrompido, que antes travava todas as execucoes seguintes.
adquirir_bloqueio <- function(lock) {

  marca <- file.path(lock, "criado_em.txt")

  registrar <- function() {
    writeLines(
      format(Sys.time(), "%Y-%m-%dT%H:%M:%S%z"),
      marca
    )
  }

  if (dir.create(lock, showWarnings = FALSE)) {
    registrar()
    return(invisible(TRUE))
  }

  referencia <- file.info(
    if (file.exists(marca)) marca else lock
  )$mtime

  idade <- if (is.na(referencia)) {
    NA_real_
  } else {
    as.numeric(
      difftime(Sys.time(), referencia, units = "secs")
    )
  }

  if (is.na(idade) || idade < LOCK_TTL_SEG) {
    stop(
      "Outra coleta pode estar usando os downloads",
      if (is.na(idade)) "" else paste0(
        " (bloqueio criado ha ", round(idade), " segundos)"
      ),
      ". Verifique o diretorio de bloqueio."
    )
  }

  cat(
    "BLOQUEIO_EXPIRADO_REMOVIDO: ",
    round(idade),
    " segundos\n",
    sep = ""
  )

  unlink(lock, recursive = TRUE)

  if (!dir.create(lock, showWarnings = FALSE)) {
    stop("Nao foi possivel assumir o bloqueio de downloads.")
  }

  registrar()
  invisible(TRUE)
}

executar_coleta <- function(destino) {

  lock <- file.path(
    PASTA_DOWNLOADS,
    ".google_trends_dengue.lock"
  )

  adquirir_bloqueio(lock)

  on.exit(
    unlink(lock, recursive = TRUE),
    add = TRUE
  )
  
  coletar_csvs_com_recuperacao()
  
  dir.create(
    destino,
    recursive = TRUE,
    showWarnings = FALSE
  )
  
  for (nome in ARQUIVOS_CSV) {
    
    origem <- file.path(
      PASTA_DOWNLOADS,
      nome
    )
    
    destino_arquivo <- file.path(
      destino,
      nome
    )
    
    sucesso <- file.copy(
      origem,
      destino_arquivo,
      overwrite = FALSE
    )
    
    if (!sucesso) {
      stop("Falha ao preservar arquivo: ", nome)
    }
    
    cat("Arquivo preservado:", nome, "\n")
  }
  
  dados <- validar_arquivos(destino)
  
  criar_metadados(
    destino,
    dados
  )
  
  cat("COLETA_VALIDADA\n")
  
  invisible(destino)
}

# ------------------------------------------------------------
# 9A. PUBLICACAO SEGURA, EXCLUSIVA DO GOOGLE TRENDS
# ------------------------------------------------------------

configurar_s3_google_trends <- function() gt_configurar_minio()

# A listagem deve funcionar: problemas de rede/permissao interrompem
# a tarefa em vez de serem tratados como 'objeto inexistente'.
objeto_existente_gt <- function(chave, s3_args) gt_objeto_existe(chave, s3_args)

ler_objeto_gt <- function(chave, s3_args) gt_baixar_objeto(chave, s3_args)

publicar_bronze_seguro <- function(origem, objeto, s3_args) {
  
  tamanho <- file.info(origem)$size
  if (!file.exists(origem) || is.na(tamanho) || tamanho <= 0) {
    stop("Arquivo local ausente ou vazio: ", origem)
  }
  
  local <- readBin(origem, what = "raw", n = as.integer(tamanho))
  
  if (objeto_existente_gt(objeto, s3_args)) {
    remoto <- ler_objeto_gt(objeto, s3_args)
    if (!identical(local, remoto)) {
      stop("SOBRESCRITA_BLOQUEADA_BRONZE: ", objeto)
    }
    cat("BRONZE_REUTILIZADA: ", basename(objeto), "\n", sep = "")
    return(invisible(TRUE))
  }
  
  resultado <- do.call(
    aws.s3::put_object,
    c(list(file = origem, object = objeto), s3_args)
  )
  if (!isTRUE(resultado)) stop("Falha ao publicar Bronze: ", objeto)
  
  remoto <- ler_objeto_gt(objeto, s3_args)
  if (!identical(local, remoto)) {
    stop("Falha de integridade na Bronze: ", objeto)
  }
  
  cat("BRONZE_PUBLICADA_E_VALIDADA: ", basename(objeto), "\n", sep = "")
  invisible(TRUE)
}

# ------------------------------------------------------------
# 9. PUBLICACAO NA BRONZE DO MINIO
# ------------------------------------------------------------

publicar_bronze <- function(pasta) {
  
  s3_args <- configurar_s3_google_trends()
  
  arquivos_ausentes <- ARQUIVOS_BRONZE[
    !file.exists(
      file.path(pasta, ARQUIVOS_BRONZE)
    )
  ]
  
  if (length(arquivos_ausentes) > 0) {
    stop(
      "Arquivos ausentes para publicacao: ",
      paste(arquivos_ausentes, collapse = ", ")
    )
  }
  
  # Confirma que a coleta armazenada corresponde
  # aos parametros desta execucao.
  metadados <- jsonlite::read_json(
    file.path(pasta, "metadados.json"),
    simplifyVector = TRUE
  )
  
  if (
    !identical(metadados$termo, TERMO) ||
    !identical(metadados$geo, GEO) ||
    !identical(
      metadados$data_inicio,
      as.character(DATA_INICIO)
    ) ||
    !identical(
      metadados$data_fim,
      as.character(DATA_FIM)
    )
  ) {
    stop(
      "Os metadados nao correspondem ",
      "aos parametros da execucao."
    )
  }
  
  # Validar novamente antes da publicacao.
  validar_arquivos(pasta)
  
  janela <- paste0(
    "janela=",
    DATA_INICIO,
    "_",
    DATA_FIM
  )
  
  execucao <- basename(pasta)
  
  prefixo <- paste0(
    PREFIXO_BRONZE,
    "/",
    janela,
    "/execucao=",
    execucao,
    "/"
  )
  
  cat("\nPUBLICACAO BRONZE\n")
  cat("Bucket:", Sys.getenv("MINIO_BUCKET"), "\n")
  cat("Prefixo:", prefixo, "\n")
  
  for (nome in ARQUIVOS_BRONZE) {
    
    origem <- file.path(pasta, nome)
    
    if (
      is.na(file.size(origem)) ||
      file.size(origem) == 0
    ) {
      stop("Arquivo vazio: ", nome)
    }
    
    objeto <- paste0(prefixo, nome)
    
    publicar_bronze_seguro(
      origem = origem,
      objeto = objeto,
      s3_args = s3_args
    )
  }
  
  cat("\nBRONZE_GOOGLE_TRENDS_OK\n")
  
  invisible(prefixo)
}

# ------------------------------------------------------------
# 10. EXECUCAO PRINCIPAL
# ------------------------------------------------------------

main <- function() {
  
  cat("\n====================================\n")
  cat("LABCIDADES - GOOGLE TRENDS\n")
  cat("COLETA E ARMAZENAMENTO NA BRONZE\n")
  cat("====================================\n")
  
  validar_configuracao()
  
  cat("Termo:", TERMO, "\n")
  cat("Regiao:", GEO, "\n")
  cat("Inicio:", DATA_INICIO, "\n")
  cat("Fim:", DATA_FIM, "\n")
  
  destino <- definir_destino()
  
  arquivos_existentes <- all(
    file.exists(
      file.path(destino, ARQUIVOS_BRONZE)
    )
  )
  
  if (arquivos_existentes) {
    
    cat(
      "Coleta preservada encontrada. ",
      "Validando para reutilizacao...\n"
    )
    
    validar_arquivos(destino)
    
  } else {
    
    if (dir.exists(destino)) {
      stop(
        "Execucao parcial encontrada em: ",
        destino,
        ". Verifique antes de repetir."
      )
    }
    
    executar_coleta(destino)
  }
  
  # Os arquivos locais nao sao excluidos quando
  # o upload falha. A execucao pode ser retomada
  # usando o mesmo TRENDS_RUN_ID.
  prefixo <- publicar_bronze(destino)
  
  cat("\n====================================\n")
  cat("PIPELINE DE COLETA CONCLUIDO\n")
  cat("====================================\n")
  cat("Pasta local:", destino, "\n")
  cat("Bronze:", prefixo, "\n")
  
  invisible(TRUE)
}

main()
