# Teste de quebra nas mudancas de medicao do Google Trends (2016-01-01 e 2022-01-01).
# Entrada: CSV exportado do Trends (grafico "Interesse ao longo do tempo"), consulta unica
# ES, pesquisa na web, 2011-01-01 ate hoje, com "Dengue" e termos de controle (serie mensal).
# Os termos da mesma consulta compartilham escala.
# Ideia: uma mudanca do Google desloca todos os termos na mesma data; uma epidemia, so "Dengue".
# Para cada data D (janeiro), compara os 12 meses depois com os 12 meses antes, mes a mes
# (mesmos meses do calendario, o que remove a sazonalidade), em log. O mesmo calculo em todo
# janeiro de 2012 a 2025 forma a distribuicao "placebo" da variacao anual comum. Ha indicio de
# quebra quando, em D, os controles saem da faixa placebo no mesmo sentido.
# Uso: Rscript teste_quebra_google.R <arquivo.csv>   (sem argumento: /diag/trends_controle.csv)
args <- commandArgs(TRUE)
arq <- if (length(args)) args[1] else "/diag/trends_controle.csv"
linhas <- readLines(arq, encoding = "UTF-8", warn = FALSE)
ini <- grep('^"?(M.{1,2}s|Month|Semana|Week|Time|Tempo)"?[,;]', linhas, useBytes = TRUE)[1]
if (is.na(ini)) stop("Cabecalho do CSV do Trends nao encontrado (esperado 'Mês,...').")
sep <- if (grepl(";", linhas[ini])) ";" else ","
d <- utils::read.csv(text = linhas[ini:length(linhas)], sep = sep, check.names = FALSE,
                     stringsAsFactors = FALSE, encoding = "UTF-8")
names(d)[1] <- "mes"
d$mes <- as.Date(paste0(substr(d$mes, 1, 7), "-01"))
for (j in 2:ncol(d)) d[[j]] <- suppressWarnings(as.numeric(sub("<1", "0.5", d[[j]], fixed = TRUE)))
termos <- names(d)[-1]
nomes <- sub(":.*", "", termos)
dengue <- termos[grepl("^dengue", tolower(nomes))][1]
if (is.na(dengue)) stop("Coluna 'Dengue' nao encontrada no CSV.")
controles <- setdiff(termos, dengue)
if (!length(controles)) stop("O CSV precisa de pelo menos um termo de controle.")
d <- d[d$mes >= as.Date("2011-01-01"), ]
cat("Meses:", format(min(d$mes)), "a", format(max(d$mes)), "| termos:", paste(nomes, collapse = ", "), "\n")

variacao <- function(x, ano) {
  antes <- x[d$mes >= as.Date(sprintf("%d-01-01", ano - 1)) & d$mes < as.Date(sprintf("%d-01-01", ano))]
  depois <- x[d$mes >= as.Date(sprintf("%d-01-01", ano)) & d$mes < as.Date(sprintf("%d-01-01", ano + 1))]
  if (length(antes) != 12 || length(depois) != 12 || any(antes <= 0) || any(depois <= 0)) return(NA_real_)
  stats::median(log(depois) - log(antes))     # mediana da variacao mes a mes, em log
}
anos <- 2012:2025
tab <- do.call(rbind, lapply(termos, function(t) data.frame(termo = sub(":.*", "", t), ano = anos,
                    variacao_log = vapply(anos, function(a) variacao(d[[t]], a), 0))))

cat("\n== Variacao anual (mediana mes a mes, em %) ==\n")
w <- stats::reshape(tab, idvar = "ano", timevar = "termo", direction = "wide")
names(w) <- sub("variacao_log.", "", names(w))
w[-1] <- round(100 * (exp(w[-1]) - 1), 1)
print(w, row.names = FALSE)

cat("\n== Teste nas datas do Google ==\n")
for (a in c(2016, 2022)) {
  cat("\n-- ", a, "-01-01 --\n", sep = "")
  for (t in controles) {
    v <- tab$variacao_log[tab$termo == sub(":.*", "", t)]
    placebo <- v[!anos %in% c(2016, 2017, 2022) & !is.na(v)]   # sem as datas de mudanca anotadas pelo Google
    x <- v[anos == a]
    if (is.na(x) || length(placebo) < 5) { cat(sub(":.*", "", t), ": sem dados suficientes\n"); next }
    p <- mean(abs(placebo - stats::median(placebo)) >= abs(x - stats::median(placebo)))
    cat(sprintf("%-25s variacao %+6.1f%% | placebo mediano %+6.1f%% | faixa %+6.1f%% a %+6.1f%% | p ~ %.2f\n",
                sub(":.*", "", t), 100 * (exp(x) - 1), 100 * (exp(stats::median(placebo)) - 1),
                100 * (exp(min(placebo)) - 1), 100 * (exp(max(placebo)) - 1), p))
  }
}

cat("\n== Piso de 'Dengue' por ano (percentil 25 dos meses) ==\n")
piso <- tapply(d[[dengue]], format(d$mes, "%Y"), stats::quantile, probs = 0.25, na.rm = TRUE)
print(round(piso, 1))
saida <- file.path(dirname(arq), "teste_quebra_google_resultado.csv")
utils::write.csv(tab, saida, row.names = FALSE)
cat("\nLeitura: p pequeno (<= 0,10) e o mesmo sentido em todos os controles indicam quebra do Google.\n")
cat("TESTE_QUEBRA_OK:", saida, "\n")
