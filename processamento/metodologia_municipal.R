# Cadeia municipal do projeto original (manipula/atualiza_trends_m.R), adaptada
# ao acervo do datalake. Reproduzida e conferida contra o D.rds do autor em
# 18/11/2026: 53 municipios x 1.377 datas, erro maximo zero.
#
# O que a medida e: para cada municipio e cada janela de sete dias, a
# participacao do municipio nas buscas do estado naquela janela, multiplicada
# pelo total estadual acumulado nos mesmos sete dias. O valor e indexado pelo
# DIA FINAL da janela e acumula sete dias; nao e um valor diario.
#
# Nao inventa observacao: censura e ausencia seguem o tratamento do autor.

GT_METODO_MUNICIPAL <- "participacao_ponderada_v1"

# Tratamento do autor: "<1" vira 0,5 e celula vazia vira 0.
gt_valor_municipal <- function(indice, status) {
  v <- as.numeric(indice)
  v[status == "censurado_menor_1"] <- 0.5
  v[status == "ausente"] <- 0
  v[is.na(v)] <- 0
  v
}

# Completa o calendario diario e interpola apenas lacunas curtas, como o
# atualiza_trends_es.R faz antes da soma movel: um dia faltando deslocaria a soma.
gt_calendario_estadual <- function(serie) {
  if (length(unique(serie$componente_escala)) != 1L)
    stop("GOLD_MUNICIPAL: serie estadual com mais de um componente de escala.")
  serie <- serie[order(serie$data), , drop = FALSE]
  todos <- seq(min(serie$data), max(serie$data), by = "day")
  v <- setNames(rep(NA_real_, length(todos)), as.character(todos))
  v[as.character(serie$data)] <- serie$indice_reconstruido
  v[!is.finite(v)] <- NA_real_
  r <- rle(is.na(v)); fim <- cumsum(r$lengths); ini <- fim - r$lengths + 1L
  for (k in which(r$values & r$lengths < 7L & ini > 1L & fim < length(v)))
    v[ini[k]:fim[k]] <- approx(c(ini[k] - 1L, fim[k] + 1L),
                               v[c(ini[k] - 1L, fim[k] + 1L)], ini[k]:fim[k])$y
  v
}

# Interpola sequencias de zeros menores que sete dias dentro de um municipio.
gt_interpolar_zeros <- function(x) {
  n <- length(x); z <- x == 0
  grupo <- cumsum(c(1L, diff(z) != 0)); r <- rle(z)
  for (i in seq_along(r$lengths)) {
    if (r$values[i] && r$lengths[i] < 7L) {
      ind <- which(grupo == i)
      a <- max(ind[1L] - 1L, 1L); b <- min(ind[length(ind)] + 1L, n)
      x[ind] <- approx(c(a, b), c(x[a], x[b]), ind)$y
    }
  }
  x
}

# Interpola zeros curtos so entre datas consecutivas. Quando ha saltos no calendario
# (janelas semanais, semanas faltando), cada trecho continuo e tratado separadamente:
# interpolar por cima de um salto trataria semanas como dias.
gt_interpolar_por_trechos <- function(D, datas) {
  trecho <- cumsum(c(1L, as.integer(diff(datas)) != 1L))
  for (s in unique(trecho)) {
    j <- which(trecho == s)
    if (length(j) < 2L) next
    D[, j] <- t(apply(D[, j, drop = FALSE], 1L, gt_interpolar_zeros))
  }
  D
}

# geograficos: lista de data.frames da Silver, um por janela.
# serie_estadual: serie_historica da Gold estadual (data, indice_reconstruido,
#                 componente_escala).
# pesos: data.frame com municipio_padronizado e proxy.
gt_calcular_municipal <- function(geograficos, serie_estadual, pesos) {

  stopifnot(length(geograficos) > 0L, nrow(serie_estadual) > 0L, nrow(pesos) > 0L)

  datas_janela <- vapply(geograficos, function(g) as.character(g$janela_fim[1L]), character(1))
  municipios <- sort(unique(unlist(lapply(geograficos, function(g) g$municipio_padronizado))))

  # Matriz municipio x janela, com o tratamento de censura e ausencia do autor.
  valores <- vapply(geograficos, function(g) {
    v <- gt_valor_municipal(g$indice, g$status_indice)
    v[match(municipios, g$municipio_padronizado)]
  }, numeric(length(municipios)))
  valores <- matrix(valores, nrow = length(municipios),
                    dimnames = list(municipios, datas_janela))
  valores[is.na(valores)] <- 0

  proxy <- pesos$proxy[match(municipios, pesos$municipio_padronizado)]
  sem_peso <- municipios[is.na(proxy)]

  # Participacao do municipio nas buscas do estado, dentro de cada janela.
  produto <- (valores / 100) * proxy
  soma <- colSums(produto, na.rm = TRUE)
  # Em semana de baixa extrema todos os municipios vem zerados: a janela nao
  # informa participacao nenhuma. O autor deixa virar NaN e zera depois; aqui a
  # participacao fica explicitamente em zero e a janela e contada.
  janelas_sem_sinal <- sum(!is.finite(soma) | soma <= 0)
  soma[!is.finite(soma) | soma <= 0] <- NA_real_
  participacao <- sweep(produto, 2L, soma, "/")
  participacao[!is.finite(participacao)] <- 0

  # Janelas repetidas para a mesma data final entram pela media, como no original.
  if (anyDuplicated(datas_janela)) {
    participacao <- t(apply(participacao, 1L, function(x)
      tapply(x, datas_janela, mean, na.rm = TRUE)))
  } else {
    participacao <- participacao[, order(datas_janela), drop = FALSE]
  }
  colunas <- colnames(participacao)

  # Nivel: total estadual acumulado nos sete dias que terminam na data da janela.
  estadual <- gt_calendario_estadual(serie_estadual)
  acumulado <- setNames(as.numeric(stats::filter(estadual, rep(1, 7), sides = 1)),
                        names(estadual))

  usar <- colunas[colunas %in% names(acumulado)]
  if (!length(usar))
    stop("GOLD_MUNICIPAL: nenhuma janela coincide com o calendario da Gold estadual.")

  D <- participacao[, usar, drop = FALSE]
  D <- sweep(D, 2L, acumulado[usar], "*")
  D[!is.finite(D)] <- 0
  D <- gt_interpolar_por_trechos(D, as.Date(usar))
  dimnames(D) <- list(municipios, usar)

  vazios <- rowSums(D) == 0
  D <- D[!vazios, , drop = FALSE]
  if (!nrow(D)) stop("GOLD_MUNICIPAL: nenhum municipio com valor positivo.")

  # Saida longa, que e o formato do acervo; o painel reconstroi a forma larga.
  serie <- data.frame(
    municipio_padronizado = rep(rownames(D), times = ncol(D)),
    data = as.Date(rep(colnames(D), each = nrow(D))),
    valor = as.numeric(D),
    stringsAsFactors = FALSE
  )
  serie$dias_acumulados <- 7L
  serie$status_valor <- ifelse(serie$valor > 0, "estimado", "zero_estimado")

  qualidade <- data.frame(
    municipio_padronizado = rownames(D),
    dias = ncol(D),
    dias_positivos = rowSums(D > 0),
    participacao_media = rowMeans(participacao[rownames(D), usar, drop = FALSE]),
    valor_maximo = apply(D, 1L, max),
    stringsAsFactors = FALSE
  )
  rownames(qualidade) <- NULL

  for (nome in c("serie", "qualidade")) {
    d <- get(nome); d$metodologia <- GT_METODO_MUNICIPAL; assign(nome, d)
  }

  list(
    serie_municipal = serie[order(serie$municipio_padronizado, serie$data), ],
    qualidade_municipal = qualidade,
    municipios_sem_peso = sem_peso,
    municipios_descartados = municipios[vazios],
    municipios = nrow(D),
    datas = ncol(D),
    data_inicio = min(as.Date(usar)),
    data_fim = max(as.Date(usar)),
    janelas_entrada = length(geograficos),
    janelas_utilizadas = length(usar),
    janelas_sem_sinal = janelas_sem_sinal
  )
}


# Trava de qualidade da Gold municipal: semanas em que NENHUM municipio tem sinal.
# Em baixa extrema isso e esperado; uma sequencia longa no FINAL da serie indica que a
# fonte ou a coleta parou de trazer municipios, e o painel mostraria isso como lacuna.
# Devolve o balanco; quem chama decide se so avisa ou interrompe (ver o Processamento).
gt_avaliar_sinal_municipal <- function(serie_municipal, limite_final = 4L) {
  soma <- tapply(serie_municipal$valor, as.character(serie_municipal$data),
                 function(x) sum(x, na.rm = TRUE))
  datas <- as.Date(names(soma))
  ordem <- order(datas)
  datas <- datas[ordem]
  soma <- as.numeric(soma)[ordem]
  zeradas <- !is.finite(soma) | soma <= 0
  final <- 0L
  i <- length(zeradas)
  while (i >= 1L && zeradas[i]) { final <- final + 1L; i <- i - 1L }
  list(semanas = length(soma),
       semanas_zeradas = sum(zeradas),
       zeradas_no_final = final,
       primeira_zerada_do_final = if (final > 0L) datas[length(datas) - final + 1L] else as.Date(NA),
       ultima_data = max(datas),
       limite_final = as.integer(limite_final),
       excede = final > limite_final)
}
