source("/controle/lote_trends.R")
falha <- function(f) stopifnot(inherits(tryCatch({f(); NULL}, error = identity), "error"))
conf <- '{"data_inicio":"2024-06-27","data_fim":"2024-07-10"}'
p <- gt_planejar_lote(conf, as.Date("2026-11-10"))
stopifnot(nrow(p$janelas) == 4L, p$pausa == 60L,
          identical(p$janelas$inicio, c("2024-06-27", "2024-06-30", "2024-07-03", "2024-07-04")),
          all(as.Date(p$janelas$fim) - as.Date(p$janelas$inicio) == 6))
# Sem datas: rotina diaria com as ultimas janelas terminando em D-4, passo um dia.
a <- gt_planejar_lote('{}', as.Date("2026-11-10"))
stopifnot(a$modo == "rotina_diaria", a$passo == 1L, nrow(a$janelas) == 4L,
          identical(a$janelas$fim, c("2026-11-03", "2026-11-04", "2026-11-05", "2026-11-06")),
          identical(a$janelas$inicio[4], "2026-10-31"))
stopifnot(nrow(gt_planejar_lote('{"limite_janelas":1}', as.Date("2026-11-10"))$janelas) == 1L)
stopifnot(p$modo == "periodo_informado", p$passo == 3L)
# Recorte da Gold: aceito, devolvido como Date e sem efeito no plano de coleta.
stopifnot(is.null(p$gold_inicio), is.null(p$gold_fim))
g <- gt_planejar_lote('{"gold_inicio":"2024-01-01","gold_fim":"2024-07-31"}',
                      as.Date("2026-11-10"))
stopifnot(inherits(g$gold_inicio, "Date"), inherits(g$gold_fim, "Date"),
          as.character(g$gold_inicio) == "2024-01-01",
          as.character(g$gold_fim) == "2024-07-31",
          g$modo == "rotina_diaria", nrow(g$janelas) == 4L,
          identical(g$janelas, a$janelas))
h <- gt_planejar_lote('{"gold_fim":"2024-07-31"}', as.Date("2026-11-10"))
stopifnot(is.null(h$gold_inicio), as.character(h$gold_fim) == "2024-07-31")
for (c in c('[]', 'null',
  '{"data_inicio":"2024-06-27"}', '{"data_fim":"2024-07-10"}',
  '{"data_inicio":"2024-02-30","data_fim":"2024-03-10"}',
  '{"data_inicio":"2024-06-27","data_fim":"2024-07-13"}',
  '{"data_inicio":"2024-06-27","data_fim":"2024-07-10","limite_janelas":true}',
  '{"data_inicio":"2024-06-27","data_fim":"2024-07-10","pausa_entre_coletas_segundos":601}',
  '{"data_inicio":"2024-06-27","data_fim":"2024-07-10","extra":1}',
  '{"gold_inicio":"2024-13-01"}', '{"gold_fim":"ontem"}',
  '{"gold_inicio":"2024-07-31","gold_fim":"2024-01-01"}',
  '{"data_inicio":"2024-06-27","data_fim":"2026-11-07"}')) falha(function() gt_planejar_lote(c, as.Date("2026-11-10")))
Sys.setenv(TRENDS_RUN_ID = "teste_atual")
estado <- c("COLETAR", "JANELA_CONCLUIDA", "COLETAR", "PROCESSAR_SILVER")
pausas <- numeric()
ids <- character()
idx <- function() match(Sys.getenv("TRENDS_INICIO"), p$janelas$inicio)
consulta <- function() list(decisao = estado[idx()], execucao_reutilizada = "manual__original:00+00")
executor <- function(script) {
  i <- idx()
  if (endsWith(script, "/coleta_trends.R")) estado[i] <<- "PROCESSAR_SILVER"
  else {
    ids <<- c(ids, Sys.getenv("TRENDS_RUN_ID"))
    estado[i] <<- "JANELA_CONCLUIDA"
  }
}
r <- gt_executar_lote("coleta", p, consulta, executor,
  dormir = function(x) pausas <<- c(pausas, x), relogio = function() 100)
stopifnot(r$novas == 2L, r$reutilizadas == 2L, identical(pausas, 60))
gt_executar_lote("silver", p, consulta, executor, dormir = function(x) stop("Pausa na Silver"))
stopifnot(length(ids) == 3L, all(ids == "manual__original:00+00"), Sys.getenv("TRENDS_RUN_ID") == "teste_atual")
gt_executar_lote("coleta", p, consulta, executor, dormir = function(x) stop("Pausa no reuso"))
falha(function() gt_executar_lote("silver", p, function() list(decisao = "COLETAR"), executor))
falha(function() gt_executar_lote("coleta", p, function() list(decisao = "BLOQUEAR"), executor))
# Passo configuravel: aumenta os dias sobrepostos entre janelas vizinhas.
p1 <- gt_planejar_lote('{"data_inicio":"2024-06-27","data_fim":"2024-07-06","passo_dias":1}',
  as.Date("2026-11-10"))
stopifnot(nrow(p1$janelas) == 4L, p1$passo == 1L,
          identical(p1$janelas$inicio, c("2024-06-27", "2024-06-28", "2024-06-29", "2024-06-30")))
stopifnot(gt_planejar_lote(conf, as.Date("2026-11-10"))$passo == 3L)
# Nada antes de 2011-01-01 (inicio da base).
stopifnot(inherits(tryCatch(gt_planejar_lote('{"data_inicio":"2010-12-26","data_fim":"2011-01-08","largura_dias":7,"passo_dias":7}', as.Date("2026-11-10")), error = identity), "error"))
ok2011 <- gt_planejar_lote('{"data_inicio":"2011-01-02","data_fim":"2011-01-15","largura_dias":7,"passo_dias":7}', as.Date("2026-11-10"))
stopifnot(nrow(ok2011$janelas) == 2L)
# Janela de sete dias aceita passo sete (historico semanal do recorte municipal).
ps <- gt_planejar_lote('{"data_inicio":"2023-12-03","data_fim":"2023-12-30","largura_dias":7,"passo_dias":7}', as.Date("2026-11-10"))
stopifnot(ps$passo == 7L, nrow(ps$janelas) == 4L, ps$janelas$inicio[1] == "2023-12-03", ps$janelas$fim[4] == "2023-12-30")
for (c in c('{"data_inicio":"2024-06-27","data_fim":"2024-07-10","passo_dias":0}',
            '{"data_inicio":"2024-06-27","data_fim":"2024-07-10","passo_dias":8}',
            '{"data_inicio":"2024-06-27","data_fim":"2024-07-10","passo_dias":1.5}'))
  falha(function() gt_planejar_lote(c, as.Date("2026-11-10")))

# Falha de uma janela nao impede as demais: todas sao tentadas e a etapa
# termina em erro, nomeando as pendentes.
chamadas <- 0L
erro <- tryCatch({
  gt_executar_lote("coleta", p, function() list(decisao = "COLETAR"),
    function(script) { chamadas <<- chamadas + 1L; stop("Selenium indisponivel") },
    dormir = function(x) invisible(NULL), relogio = function() 100)
  NULL
}, error = identity)
stopifnot(inherits(erro, "error"), chamadas == 4L,
          grepl("4 pendente", conditionMessage(erro)),
          grepl("2024-07-04_2024-07-10", conditionMessage(erro)))

# Uma janela ruim no meio nao descarta as boas.
chamadas <- 0L
estado2 <- rep("COLETAR", nrow(p$janelas))
erro <- tryCatch({
  gt_executar_lote("coleta", p, function() list(decisao = estado2[idx()]),
    function(script) {
      chamadas <<- chamadas + 1L
      if (Sys.getenv("TRENDS_INICIO") == "2024-06-30") stop("Janela sem dados")
      estado2[idx()] <<- "PROCESSAR_SILVER"
    },
    dormir = function(x) invisible(NULL), relogio = function() 100)
  NULL
}, error = identity)
stopifnot(inherits(erro, "error"), chamadas == 4L,
          grepl("1 pendente", conditionMessage(erro)),
          sum(estado2 == "PROCESSAR_SILVER") == 3L)
# Lista de semanas informadas: janelas de sete dias, ordenadas, sem combinar com periodo.
hoje_t <- as.Date("2026-11-10")
sm <- gt_planejar_lote('{"semanas":["2019-04-07","2016-07-03","2019-01-06"]}', hoje_t)
stopifnot(sm$modo == "semanas_informadas", sm$largura == 7L, sm$passo == 7L,
          identical(sm$janelas$inicio, c("2016-07-03", "2019-01-06", "2019-04-07")),
          identical(sm$janelas$fim, c("2016-07-09", "2019-01-12", "2019-04-13")))
for (c in c('{"semanas":[]}', '{"semanas":"2019-04-07"}', '{"semanas":[20190407]}',
            '{"semanas":["2019-04-07","2019-04-07"]}', '{"semanas":["2010-12-26"]}',
            '{"semanas":["2026-11-01"]}', '{"semanas":["2019-02-30"]}',
            '{"semanas":["2019-04-07"],"data_inicio":"2019-04-07","data_fim":"2019-04-20"}',
            '{"semanas":["2019-04-07"],"largura_dias":7}', '{"semanas":["2019-04-07"],"passo_dias":7}',
            '{"semanas":["2019-04-07","2019-04-14"],"limite_janelas":1}',
            '{"semanas":["2019-04-08"]}'))
  falha(function() gt_planejar_lote(c, hoje_t))
cat("TESTES_LOTE_OK\n")
