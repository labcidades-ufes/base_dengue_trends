source("/app/metodologia_municipal.R")
provas <- list()
teste <- function(nome, f) { f(); provas[[nome]] <<- "APROVADO"; cat("OK:", nome, "\n") }
falha <- function(f) stopifnot(inherits(tryCatch({f(); NULL}, error = identity), "error"))

janela <- function(fim, municipios, indices, status) data.frame(
  municipio_padronizado = municipios, indice = indices, status_indice = status,
  janela_fim = as.Date(fim), stringsAsFactors = FALSE)

estadual <- data.frame(data = seq(as.Date("2024-01-01"), as.Date("2024-01-10"), by = "day"),
                       indice_reconstruido = 10, componente_escala = 1L)
pesos <- data.frame(municipio_padronizado = c("A", "B"), proxy = c(100, 300),
                    stringsAsFactors = FALSE)

g <- list(
  janela("2024-01-07", c("A","B"), c(100, 50), c("observado","observado")),
  janela("2024-01-08", c("A","B"), c(0, 100), c("zero_observado","observado")),
  janela("2024-01-09", c("A","B"), c(NA, 100), c("censurado_menor_1","observado")),
  janela("2024-01-10", c("A","B"), c(NA, 100), c("ausente","observado")))
r <- gt_calcular_municipal(g, estadual, pesos)
valor <- function(res, m, d) res$serie_municipal$valor[
  res$serie_municipal$municipio_padronizado == m & res$serie_municipal$data == as.Date(d)]

teste("nivel_e_soma_movel_de_sete_dias", function() {
  # 10 por dia durante sete dias = 70; participacao de A em 07/01 = 100/(100+150)
  stopifnot(abs(valor(r, "A", "2024-01-07") - (100 / 250) * 70) < 1e-12,
            abs(valor(r, "B", "2024-01-07") - (150 / 250) * 70) < 1e-12)
})

teste("participacao_soma_um_em_cada_janela", function() {
  for (d in c("2024-01-07", "2024-01-09"))
    stopifnot(abs(valor(r, "A", d) + valor(r, "B", d) - 70) < 1e-10)
})

teste("censura_menor_um_vale_meio", function() {
  esperado <- (0.5 / 100 * 100) / ((0.5 / 100 * 100) + (100 / 100 * 300)) * 70
  stopifnot(abs(valor(r, "A", "2024-01-09") - esperado) < 1e-12)
})

teste("ausente_vale_zero_e_nao_meio", function() {
  stopifnot(valor(r, "B", "2024-01-10") == 70)
})

teste("zero_isolado_e_interpolado", function() {
  # 08/01 ficou zero entre 07/01 e 09/01, entao vira a media dos vizinhos.
  stopifnot(abs(valor(r, "A", "2024-01-08") -
                mean(c(valor(r, "A", "2024-01-07"), valor(r, "A", "2024-01-09")))) < 1e-12)
})

teste("janela_toda_zerada_nao_aborta", function() {
  g2 <- c(g, list(janela("2024-01-06", c("A","B"), c(0, 0),
                         c("zero_observado","zero_observado"))))
  r2 <- gt_calcular_municipal(g2, estadual, pesos)
  stopifnot(r2$janelas_sem_sinal == 1L, r2$municipios == 2L)
})

teste("municipio_sem_peso_fica_fora_do_denominador", function() {
  g3 <- lapply(g, function(x) rbind(x, data.frame(
    municipio_padronizado = "FORA", indice = 100, status_indice = "observado",
    janela_fim = x$janela_fim[1], stringsAsFactors = FALSE)))
  r3 <- gt_calcular_municipal(g3, estadual, pesos)
  stopifnot(identical(r3$municipios_sem_peso, "FORA"),
            !"FORA" %in% r3$serie_municipal$municipio_padronizado,
            abs(valor(r3, "A", "2024-01-07") - valor(r, "A", "2024-01-07")) < 1e-12)
})

teste("mais_de_um_componente_bloqueia", function() {
  e2 <- estadual; e2$componente_escala <- c(rep(1L, 5), rep(2L, 5))
  falha(function() gt_calcular_municipal(g, e2, pesos))
})

teste("lacuna_curta_da_estadual_e_interpolada", function() {
  e3 <- estadual[estadual$data != as.Date("2024-01-04"), ]
  v <- gt_calendario_estadual(e3)
  stopifnot(length(v) == 10L, is.finite(v[["2024-01-04"]]), v[["2024-01-04"]] == 10)
})

teste("municipio_sempre_zero_e_descartado", function() {
  g4 <- lapply(g, function(x) { x$indice[x$municipio_padronizado == "A"] <- 0
    x$status_indice[x$municipio_padronizado == "A"] <- "zero_observado"; x })
  r4 <- gt_calcular_municipal(g4, estadual, pesos)
  stopifnot(identical(r4$municipios_descartados, "A"), r4$municipios == 1L)
})

teste("zeros_so_sao_interpolados_entre_dias_consecutivos", function() {
  D <- matrix(c(5, 0, 0, 5), nrow = 1)
  dias <- gt_interpolar_por_trechos(D, as.Date("2024-01-01") + 0:3)       # dias seguidos: interpola
  semanas <- gt_interpolar_por_trechos(D, as.Date("2024-01-06") + 7 * (0:3)) # semanas: nao interpola
  stopifnot(all(dias == 5), identical(as.numeric(semanas), c(5, 0, 0, 5)))
})

teste("trava_sinal_municipal_conta_sequencia_zerada_no_final", function() {
  sm <- data.frame(municipio_padronizado = rep(c("A", "B"), each = 8),
                   data = rep(as.Date("2024-01-07") + 7 * (0:7), 2),
                   valor = c(5, 0, 3, 2, 0, 0, 0, 0,  1, 0, 2, 4, 0, 0, 0, 0))
  a <- gt_avaliar_sinal_municipal(sm, limite_final = 3L)
  stopifnot(a$semanas == 8L, a$semanas_zeradas == 5L, a$zeradas_no_final == 4L, isTRUE(a$excede),
            a$primeira_zerada_do_final == as.Date("2024-01-07") + 7 * 4,
            !gt_avaliar_sinal_municipal(sm, limite_final = 4L)$excede)
  sem_final <- sm; sem_final$valor[sem_final$data == max(sem_final$data)] <- 1
  b <- gt_avaliar_sinal_municipal(sem_final)
  stopifnot(b$zeradas_no_final == 0L, !b$excede, is.na(b$primeira_zerada_do_final))
})

cat("\nTESTES_MUNICIPAIS_OK:", length(provas), "\n")
