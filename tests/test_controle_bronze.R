# Largura da Bronze no controle incremental, sem MinIO: avalia so a funcao do script real.
# Regressao do log de 09/12/2026: janelas de sete dias em que o Google devolveu so o mapa
# (serie diaria vazia) eram marcadas como "nenhuma Bronze validada" e bloqueavam a janela.
caminho <- Sys.getenv("TRENDS_CONTROLE", "/controle/controle_janelas_trends.R")
env <- new.env()
for (e in parse(caminho))
  if (is.call(e) && identical(e[[1]], as.name("<-")) && identical(as.character(e[[2]]), "gt_bronze_largura_correta")) eval(e, env)
f <- env$gt_bronze_largura_correta
ok <- function(cond, msg) if (!isTRUE(cond)) stop("FALHOU: ", msg, call. = FALSE)

ok(f(list(registros_temporais = 7L, serie_diaria_vazia = FALSE), 7L), "sete dias completos")
ok(f(list(registros_temporais = 240L, serie_diaria_vazia = FALSE), 240L), "janela larga completa")
ok(!f(list(registros_temporais = 3L, serie_diaria_vazia = FALSE), 7L), "serie parcial nao vale")
ok(f(list(registros_temporais = 0L, serie_diaria_vazia = TRUE), 7L), "sete dias com serie vazia e so o mapa vale")
ok(!f(list(registros_temporais = 0L, serie_diaria_vazia = TRUE), 240L), "janela larga com serie vazia nao vale")
ok(!f(list(registros_temporais = 0L, serie_diaria_vazia = FALSE), 7L), "zero registros sem a marca de serie vazia nao vale")
ok(!f(list(registros_temporais = 0L), 7L), "metadados antigos sem a marca nao valem")
ok(!f(list(serie_diaria_vazia = TRUE), 7L), "sem registros_temporais nao vale")
ok(!f(list(registros_temporais = 5L, serie_diaria_vazia = TRUE), 7L), "serie vazia exige zero registros")
cat("TESTE_CONTROLE_BRONZE_OK\n")
