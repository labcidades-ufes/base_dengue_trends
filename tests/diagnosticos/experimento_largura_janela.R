# Experimento, fora da base: efeito da largura da janela no geoMap municipal do Google Trends.
#
# Pergunta: janelas mais largas (14 e 28 dias) recuperam mais municipios que as de sete dias?
# O geoMap de uma consulta devolve um numero por municipio para o periodo inteiro (nao uma
# serie), entao uma janela de L dias so permite comparar com os casos agregados em blocos de
# L dias. Este script apenas COLETA; a analise vem depois, sobre os CSV guardados.
#
# NAO escreve no MinIO nem na Bronze: as janelas fora do protocolo (14 e 28 dias) nao devem
# entrar no acervo que alimenta a Gold. Os CSV ficam em /saida.
#
# Janelas contiguas e sem sobreposicao, de INICIO a FIM, para cada largura. Com o periodo
# padrao (2024-01-07 a 2025-01-04, 364 dias) cada largura cobre o periodo exatamente:
# 52 janelas de 7 dias, 26 de 14 e 13 de 28. A cada REPETIR_A_CADA janelas, a mesma consulta e
# repetida (rep2) para medir o ruido de amostragem do Google.
#
# Retomavel: janela ja coletada (geoMap.csv e multiTimeline.csv presentes) e pulada.
# Falha de uma janela e registrada em log_coleta.csv e nao interrompe o lote; rode de novo.
#
# Uso (imagem da coleta; nao precisa de rede do MinIO nem de .env):
#   docker run --rm --shm-size=2g --entrypoint Rscript \
#     -v <dags>/base_dengue_trends/tests/diagnosticos:/s -v <pasta>/saida_janelas:/saida \
#     base_dengue_trends-coleta:latest /s/experimento_largura_janela.R
# Variaveis opcionais: TRENDS_LARGURAS ("7,14,28"), TRENDS_PERIODO_INICIO, TRENDS_PERIODO_FIM,
# TRENDS_REPETIR_A_CADA (4; 0 desliga), TRENDS_PAUSA (60), TRENDS_SAIDA (/saida).

# Sem isso o arquivo roda o lote (orquestrar_coleta) em vez de so definir as funcoes.
Sys.setenv(DENGUE_MODO = "janela")
expressoes <- parse("/app/coleta_trends.R")
for (e in expressoes[-length(expressoes)]) eval(e, envir = globalenv())   # sem o main()

SAIDA <- Sys.getenv("TRENDS_SAIDA", "/saida")
LARGURAS <- as.integer(strsplit(Sys.getenv("TRENDS_LARGURAS", "7,14,28"), ",")[[1]])
INICIO <- as.Date(Sys.getenv("TRENDS_PERIODO_INICIO", "2024-01-07"))
FIM <- as.Date(Sys.getenv("TRENDS_PERIODO_FIM", "2025-01-04"))
REPETIR <- as.integer(Sys.getenv("TRENDS_REPETIR_A_CADA", "4"))
PAUSA <- as.integer(Sys.getenv("TRENDS_PAUSA", "60"))
if (anyNA(LARGURAS) || any(LARGURAS < 7L | LARGURAS > LARGURA_MAXIMA_DIAS)) stop("TRENDS_LARGURAS invalido.")
if (FIM > Sys.Date() - 4L) stop("TRENDS_PERIODO_FIM precisa ser no maximo hoje - 4 dias.")
dir.create(SAIDA, recursive = TRUE, showWarnings = FALSE)

PORTA_GECKO <- Sys.getenv("TRENDS_GECKODRIVER_PORTA", "4444")
cat("Subindo geckodriver na porta ", PORTA_GECKO, "...\n", sep = "")
system2("geckodriver", c("--port", PORTA_GECKO, "--host", "127.0.0.1", "--log", "warn"),
        wait = FALSE, stdout = FALSE, stderr = FALSE)
pronto <- FALSE
for (i in seq_len(30)) {
  pronto <- tryCatch(httr::status_code(httr::GET(paste0("http://127.0.0.1:", PORTA_GECKO, "/status"),
                                                 httr::timeout(2))) == 200L, error = function(e) FALSE)
  if (pronto) break
  Sys.sleep(1)
}
if (!pronto) stop("geckodriver nao subiu na porta ", PORTA_GECKO)

# Plano: (largura, inicio, fim, repeticao)
plano <- do.call(rbind, lapply(LARGURAS, function(L) {
  inicios <- seq(INICIO, FIM - L + 1L, by = paste(L, "days"))
  base <- data.frame(largura = L, inicio = inicios, fim = inicios + L - 1L, rep = 1L)
  if (REPETIR > 0L) {
    r <- base[seq(1L, nrow(base), by = REPETIR), ]
    r$rep <- 2L
    base <- rbind(base, r)
  }
  base
}))
# Intercala por data para que uma interrupcao deixe todas as larguras com cobertura parecida.
plano <- plano[order(plano$rep, plano$inicio, plano$largura), ]
cat("JANELAS_PLANEJADAS: ", nrow(plano), " (", paste(LARGURAS, collapse = "/"), " dias)\n", sep = "")

log_arq <- file.path(SAIDA, "log_coleta.csv")
registrar <- function(j, estado, detalhe = "") {
  linha <- data.frame(quando = format(Sys.time(), "%Y-%m-%d %H:%M:%S"), largura = j$largura,
                      inicio = j$inicio, fim = j$fim, rep = j$rep, estado = estado,
                      baixo_volume = as.character(BAIXO_VOLUME_APLICADO), detalhe = detalhe)
  utils::write.table(linha, log_arq, sep = ",", row.names = FALSE, qmethod = "double",
                     col.names = !file.exists(log_arq), append = file.exists(log_arq))
}

feitas <- 0L
for (k in seq_len(nrow(plano))) {
  j <- plano[k, ]
  destino <- file.path(SAIDA, sprintf("L%02d", j$largura), sprintf("%s_%s", j$inicio, j$fim), paste0("rep", j$rep))
  if (all(file.exists(file.path(destino, ARQUIVOS_CSV)))) next
  cat(sprintf("\n[%d/%d] largura %d: %s a %s (rep %d)\n", k, nrow(plano), j$largura, j$inicio, j$fim, j$rep))
  DATA_INICIO <- j$inicio
  DATA_FIM <- j$fim
  ok <- tryCatch({
    coletar_csvs_com_recuperacao()
    dir.create(destino, recursive = TRUE, showWarnings = FALSE)
    for (nome in ARQUIVOS_CSV) file.copy(file.path(PASTA_DOWNLOADS, nome), file.path(destino, nome), overwrite = TRUE)
    registrar(j, "ok")
    TRUE
  }, error = function(e) {
    registrar(j, "falha", conditionMessage(e))
    cat("FALHA_JANELA: ", conditionMessage(e), "\n", sep = "")
    FALSE
  })
  feitas <- feitas + 1L
  Sys.sleep(PAUSA)
}
cat("\nEXPERIMENTO_COLETA_FIM: consultas novas nesta execucao: ", feitas, "\n", sep = "")
