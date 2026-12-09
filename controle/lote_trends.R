# Coordenacao especifica desta base. Nao altera dags/utils/utils.R.
gt_data <- function(x) {
  if (!is.character(x) || length(x) != 1L || is.na(x) ||
      !grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", x)) stop("Data deve ser YYYY-MM-DD.")
  d <- tryCatch(as.Date(x), error = function(e) as.Date(NA))
  if (is.na(d) || as.character(d) != x) stop("Data invalida: ", x)
  d
}

gt_planejar_lote <- function(texto = Sys.getenv("TRENDS_CONFIG_JSON", "{}"),
                             hoje = as.Date(format(Sys.time(), tz = "America/Sao_Paulo"))) {
  conf <- jsonlite::fromJSON(texto, simplifyVector = FALSE)
  if (!is.list(conf) || !startsWith(trimws(texto), "{") ||
      anyDuplicated(names(conf))) stop("Configuracao deve ser um objeto JSON sem chaves duplicadas.")
  # gold_inicio e gold_fim nao afetam o planejamento da coleta: recortam o que a
  # Gold publica. Servem para publicar um componente de escala quando o acervo
  # tem mais de um, sem afrouxar o portao de comparabilidade.
  permitidos <- c("data_inicio", "data_fim", "limite_janelas",
                  "pausa_entre_coletas_segundos", "passo_dias", "largura_dias",
                  "gold_inicio", "gold_fim", "semanas")
  if (length(setdiff(names(conf), permitidos))) stop("Parametros inesperados na configuracao.")
  inteiro <- function(x, padrao, minimo, maximo) {
    if (is.null(x)) return(padrao)
    if (!is.numeric(x) || length(x) != 1L || !is.finite(x) ||
        x != floor(x) || x < minimo || x > maximo) stop("Limite ou pausa invalidos.")
    as.integer(x)
  }
  limite <- inteiro(conf$limite_janelas, 4L, 1L, 32L)
  pausa <- inteiro(conf$pausa_entre_coletas_segundos, 60L, 0L, 600L)
  # Sem datas no disparo, a execucao e a rotina diaria: as ultimas janelas
  # terminando em D-4, passo de um dia. O controle reutiliza as que ja estao
  # completas, entao so a janela nova consulta o Google e uma parada de poucos
  # dias se recupera sozinha. Com datas, vale o periodo informado, que e como
  # se recupera historico ("os dias anteriores ate uma data").
  # "semanas": lista de datas iniciais de janelas de sete dias, nao necessariamente
  # contiguas. Serve a recuperar so as semanas em que o Google lista municipios
  # (varredura de presenca municipal), sem tentar as demais. Janela de sete dias,
  # passo sete; nao se combina com periodo, largura ou passo.
  if (!is.null(conf$semanas)) {
    if (!is.null(conf$data_inicio) || !is.null(conf$data_fim) ||
        !is.null(conf$largura_dias) || !is.null(conf$passo_dias))
      stop("semanas nao se combina com data_inicio, data_fim, largura_dias ou passo_dias.")
    if (!is.list(conf$semanas) || !length(conf$semanas) ||
        !all(vapply(conf$semanas, is.character, logical(1))))
      stop("semanas deve ser uma lista nao vazia de datas YYYY-MM-DD.")
    inicios <- sort(unique(as.Date(vapply(conf$semanas, function(x) as.character(gt_data(x)),
                                          character(1)))))
    if (length(inicios) != length(conf$semanas)) stop("semanas com datas repetidas.")
    if (length(inicios) > limite)
      stop("Periodo requer ", length(inicios), " janelas; limite: ", limite)
    # Semana epidemiologica brasileira: domingo a sabado, como data_inicio_se dos casos.
    if (any(format(inicios, "%u") != "7"))
      stop("semanas devem comecar no domingo (semana epidemiologica dos casos).")
    if (any(inicios < as.Date("2011-01-01")) || any(inicios + 6L > hoje - 4L))
      stop("Semana invalida: desde 2011-01-01 (inicio da base), fim ate hoje menos quatro dias.")
    gold_inicio <- if (is.null(conf$gold_inicio)) NULL else gt_data(conf$gold_inicio)
    gold_fim <- if (is.null(conf$gold_fim)) NULL else gt_data(conf$gold_fim)
    if (!is.null(gold_inicio) && !is.null(gold_fim) && gold_fim < gold_inicio)
      stop("Recorte da Gold invalido: gold_fim anterior a gold_inicio.")
    return(list(janelas = data.frame(inicio = as.character(inicios),
                                     fim = as.character(inicios + 6L)),
                pausa = pausa, limite = limite, passo = 7L, largura = 7L,
                gold_inicio = gold_inicio, gold_fim = gold_fim,
                modo = "semanas_informadas"))
  }
  automatico <- is.null(conf$data_inicio) && is.null(conf$data_fim)
  if (!automatico && (is.null(conf$data_inicio) || is.null(conf$data_fim)))
    stop("Informe data_inicio e data_fim juntas, ou nenhuma das duas.")
  # Passo menor = mais dias sobrepostos entre janelas vizinhas = ligacao mais
  # provavel na Gold. Um dia e o avanco do projeto original. O padrao 3 do modo
  # com datas preserva o protocolo homologado de recuperacao de historico.
  # Largura da janela. Sete dias e o protocolo original e continua sendo o
  # padrao; o recorte municipal depende dele, porque o mapa por cidade devolve
  # um valor por municipio para todo o periodo consultado. Janelas largas
  # existem para a serie estadual: com meses de sobreposicao, a calibracao
  # encontra dias de alta temporada e deixa de depender de razoes entre zeros.
  # O teto de 269 dias e o limite do Google para granularidade diaria.
  largura <- inteiro(conf$largura_dias, 7L, 7L, 269L)
  # Janelas largas precisam se sobrepor (a serie estadual depende da ligacao entre
  # elas), entao o passo e menor que a largura. Janelas de sete dias servem ao recorte
  # municipal, em que cada janela e independente (participacao dentro da janela vezes o
  # total estadual): para recuperar historico semanal basta uma janela por semana, com
  # passo sete e sem sobreposicao.
  passo_padrao <- if (largura > 7L) largura %/% 2L else if (automatico) 1L else 3L
  passo_max <- if (largura == 7L) 7L else largura - 1L
  passo <- inteiro(conf$passo_dias, passo_padrao, 1L, passo_max)
  if (automatico) {
    fim <- hoje - 4L
    inicio <- fim - (largura - 1L) - passo * (limite - 1L)
  } else {
    inicio <- gt_data(conf$data_inicio)
    fim <- gt_data(conf$data_fim)
  }
  # Inicio da base: 2011-01-01, data da melhoria de atribuicao geografica do Google
  # Trends (aplicada retroativamente a partir de 1/1/2011); antes dela nao se coleta.
  if (inicio < as.Date("2011-01-01") || fim > hoje - 4L || fim - inicio < largura - 1L)
    stop("Periodo invalido: desde 2011-01-01 (inicio da base), minimo ", largura,
         " dias, fim ate hoje menos quatro dias.")
  inicios <- seq(inicio, fim - (largura - 1L), by = paste(passo, "days"))
  # Compatibilidade com o ZIP: a ultima janela fecha exatamente o periodo.
  # Apenas esta janela pode ter avanco inferior ao passo.
  if (tail(inicios, 1) != fim - (largura - 1L)) inicios <- c(inicios, fim - (largura - 1L))
  if (length(inicios) > limite) stop("Periodo requer ", length(inicios), " janelas; limite: ", limite)
  gold_inicio <- if (is.null(conf$gold_inicio)) NULL else gt_data(conf$gold_inicio)
  gold_fim <- if (is.null(conf$gold_fim)) NULL else gt_data(conf$gold_fim)
  if (!is.null(gold_inicio) && !is.null(gold_fim) && gold_fim < gold_inicio)
    stop("Recorte da Gold invalido: gold_fim anterior a gold_inicio.")
  list(janelas = data.frame(inicio = as.character(inicios),
                            fim = as.character(inicios + (largura - 1L))),
       pausa = pausa, limite = limite, passo = passo, largura = largura,
       gold_inicio = gold_inicio, gold_fim = gold_fim,
       modo = if (automatico) "rotina_diaria" else "periodo_informado")
}

gt_com_ambiente <- function(valores, acao) {
  anteriores <- Sys.getenv(names(valores), unset = NA_character_)
  on.exit({
    Sys.unsetenv(names(anteriores)[is.na(anteriores)])
    manter <- anteriores[!is.na(anteriores)]
    if (length(manter)) do.call(Sys.setenv, as.list(manter))
  }, add = TRUE)
  do.call(Sys.setenv, as.list(valores))
  acao()
}

gt_consultar_controle <- function() {
  ambiente <- new.env(parent = globalenv())
  sys.source("/controle/controle_janelas_trends.R", envir = ambiente)
  ambiente$resultado
}

gt_executar_script <- function(script) {
  # DENGUE_MODO=janela: o mesmo script de etapa processa uma unica janela do Trends.
  status <- system2(file.path(R.home("bin"), "Rscript"), shQuote(script),
                    env = "DENGUE_MODO=janela")
  if (!identical(status, 0L)) stop("Etapa falhou: ", script, " (exit ", status, ")")
}

gt_executar_lote <- function(etapa, plano = gt_planejar_lote(),
                              consultar = gt_consultar_controle,
                              executar = gt_executar_script,
                              dormir = Sys.sleep,
                              relogio = function() unname(proc.time()["elapsed"])) {
  stopifnot(etapa %in% c("coleta", "silver"))
  run_id <- Sys.getenv("TRENDS_RUN_ID")
  if (!nzchar(run_id)) stop("TRENDS_RUN_ID nao informado.")
  novas <- 0L
  reutilizadas <- 0L
  ultima <- NULL
  # Uma janela que o Google nao renderiza nao deve impedir a coleta das demais.
  # A falha e registrada, o lote segue e a tarefa termina em erro no final, com
  # a relacao das janelas pendentes para a proxima execucao.
  falhas <- list()
  for (i in seq_len(nrow(plano$janelas))) {
    j <- plano$janelas[i, ]
    tryCatch(
    gt_com_ambiente(c(TRENDS_INICIO = j$inicio, TRENDS_FIM = j$fim), function() {
      resultado <- consultar()
      decisao <- resultado$decisao
      if (length(decisao) != 1L || !decisao %in% c("COLETAR", "PROCESSAR_SILVER", "JANELA_CONCLUIDA"))
        stop("Janela bloqueada ou decisao inesperada.")
      if (etapa == "coleta") {
        if (decisao != "COLETAR") {
          reutilizadas <<- reutilizadas + 1L
          return(invisible(NULL))
        }
        if (!is.null(ultima)) {
          restante <- max(0, plano$pausa - (relogio() - ultima))
          if (restante > 0) {
            cat("PAUSA_ENTRE_COLETAS: ", restante, " segundos\n", sep = "")
            dormir(restante)
          }
        }
        executar("/app/coleta_trends.R")
        if (!consultar()$decisao %in% c("PROCESSAR_SILVER", "JANELA_CONCLUIDA"))
          stop("Bronze nao confirmada apos coleta.")
        ultima <<- relogio()
      } else {
        if (decisao == "JANELA_CONCLUIDA") {
          reutilizadas <<- reutilizadas + 1L
          return(invisible(NULL))
        }
        original <- resultado$execucao_reutilizada
        if (decisao != "PROCESSAR_SILVER" || length(original) != 1L ||
            !nzchar(original) || grepl("[/\\\\]", original)) stop("Silver sem Bronze valida/ID original.")
        gt_com_ambiente(c(TRENDS_RUN_ID = original, TRENDS_EXECUCAO_ORIGINAL = "true"), function() {
          executar("/app/pre_processamento_trends.R")
        })
        if (consultar()$decisao != "JANELA_CONCLUIDA") stop("Silver nao confirmada.")
      }
      novas <<- novas + 1L
    }),
    error = function(e) {
      falhas[[length(falhas) + 1L]] <<- list(
        janela = paste0(j$inicio, "_", j$fim), erro = conditionMessage(e))
      cat("JANELA_FALHOU: ", j$inicio, "_", j$fim, " | ", conditionMessage(e), "\n", sep = "")
      # Uma consulta que falhou tambem atingiu a fonte: preservar a pausa.
      if (etapa == "coleta") ultima <<- relogio()
      invisible(NULL)
    })
  }
  pendentes <- vapply(falhas, function(f) f$janela, character(1))
  cat("LOTE_CONCLUIDO: ", etapa, "; novas=", novas, "; reutilizadas=", reutilizadas,
      "; falhas=", length(falhas), "\n", sep = "")
  if (length(falhas)) {
    cat("JANELAS_PENDENTES: ", paste(pendentes, collapse = ", "), "\n", sep = "")
    stop("Etapa ", etapa, " concluiu ", novas, " janela(s) e deixou ",
         length(falhas), " pendente(s): ", paste(pendentes, collapse = ", "))
  }
  invisible(list(novas = novas, reutilizadas = reutilizadas, pendentes = pendentes))
}
