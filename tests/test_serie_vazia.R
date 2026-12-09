# Janela de sete dias em que o Google nao devolve a serie diaria, mas lista
# municipios. Avalia o script real sem Selenium, rede ou MinIO.
Sys.setenv(DENGUE_MODO = "janela", TRENDS_INICIO = "2016-07-17", TRENDS_FIM = "2016-07-23")
expressoes <- parse("/app/coleta_trends.R")
for (e in expressoes[-length(expressoes)]) eval(e, envir = globalenv())
falha <- function(f) stopifnot(inherits(tryCatch({f(); NULL}, error = identity), "error"))

preparar <- function(serie, mapa) {
  pasta <- tempfile("bronze_"); dir.create(pasta)
  writeLines(serie, file.path(pasta, "multiTimeline.csv"))
  writeLines(mapa, file.path(pasta, "geoMap.csv"))
  pasta
}
cab_serie <- c("Categoria: Todas as categorias", "", "Dia,Dengue")
mapa_ok <- c("Categoria: Todas as categorias", "", "Cidade,Dengue", "Serra,100", "Vitoria,40")
mapa_vazio <- c("Categoria: Todas as categorias", "", "Cidade,Dengue")

# 1. Serie vazia + mapa com cidades, janela de sete dias: aceita e registra.
d <- validar_arquivos(preparar(cab_serie, mapa_ok))
stopifnot(isTRUE(d$serie_vazia), nrow(d$serie) == 0L, nrow(d$cidades) == 2L)
meta <- criar_metadados(preparar(cab_serie, mapa_ok), d)
stopifnot(isTRUE(meta$serie_diaria_vazia), meta$registros_temporais == 0L,
          meta$registros_geograficos == 2L)

# 2. Serie completa continua normal e marcada como nao vazia.
completa <- c(cab_serie, paste(seq(DATA_INICIO, DATA_FIM, by = "day"), 1:7, sep = ","))
d2 <- validar_arquivos(preparar(completa, mapa_ok))
stopifnot(!isTRUE(d2$serie_vazia), nrow(d2$serie) == 7L)

# 3. Mapa vazio continua sendo erro (sem municipio nao ha o que coletar).
falha(function() validar_arquivos(preparar(cab_serie, mapa_vazio)))
falha(function() validar_arquivos(preparar(completa, mapa_vazio)))

# 4. Serie parcial (menos de sete dias) continua sendo erro.
parcial <- c(cab_serie, paste(seq(DATA_INICIO, DATA_FIM, by = "day")[1:3], 1:3, sep = ","))
falha(function() validar_arquivos(preparar(parcial, mapa_ok)))

# 5. Janela longa com serie vazia continua sendo erro.
DATA_FIM <- DATA_INICIO + 239L
falha(function() validar_arquivos(preparar(cab_serie, mapa_ok)))
DATA_FIM <- DATA_INICIO + 6L

# Silver: a mesma tolerancia, avaliada so nas funcoes de leitura.
silver <- new.env()
for (e in parse("/app/pre_processamento_trends.R"))
  if (is.call(e) && identical(e[[1]], as.name("<-")) &&
      as.character(e[[2]]) %in% c("ler_csv_trends", "interpretar_indice")) eval(e, silver)
cab_t <- c("dia", "data", "day", "date", "semana", "week")
arq <- file.path(preparar(cab_serie, mapa_ok), "multiTimeline.csv")
falha(function() silver$ler_csv_trends(arq, cab_t))
v <- silver$ler_csv_trends(arq, cab_t, permitir_vazia = TRUE)
stopifnot(nrow(v) == 0L, ncol(v) == 2L)
sintetica <- data.frame(dia = as.character(seq(DATA_INICIO, DATA_FIM, by = "day")),
                        indice = "", stringsAsFactors = FALSE)
s <- silver$interpretar_indice(sintetica[[2]])
stopifnot(nrow(s) == 7L, all(s$status_indice == "ausente"), all(is.na(s$indice)))
cat("TESTE_SERIE_VAZIA_OK\n")
