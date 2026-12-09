# Exclusao dos dados anteriores a 2011-01-01 no Bronze e na Silver (etapa 1).
# Decisao de 01/12/2026: a base comeca em 2011-01-01 (melhoria de atribuicao
# geografica do Google Trends aplicada a partir dessa data). Alcance:
#   - Trends: janelas cujo inicio e anterior a 2011-01-01 (Bronze e Silver);
#   - SINAN: anos anteriores a 2011 (Bronze e Silver).
# Nao toca InfoDengue (arquivos com todos os anos; filtrado na Gold), nem Gold e
# Silver plana, que serao regeradas e so depois terao as versoes antigas apagadas.
# Sem CONFIRMAR=APAGAR o script so lista. Roda no container base_dengue-processamento.
suppressPackageStartupMessages(library(aws.s3))
source("/app/minio_compartilhado.R")
s3 <- gt_configurar_minio()
CORTE <- as.Date("2011-01-01")
executar <- identical(Sys.getenv("CONFIRMAR"), "APAGAR")

listar <- function(p) {
  b <- do.call(aws.s3::get_bucket, c(s3, list(prefix = p, max = Inf)))
  if (!length(b)) return(data.frame(chave = character(), bytes = numeric()))
  data.frame(chave = vapply(b, function(o) as.character(o$Key), ""),
             bytes = vapply(b, function(o) as.numeric(o$Size), 0), stringsAsFactors = FALSE)
}
prefixos <- c("bronze/base_dengue/google_trends/", "silver/base_dengue/google_trends/",
              "bronze/base_dengue/sinan/", "silver/base_dengue/sinan/")
obj <- do.call(rbind, lapply(prefixos, listar))

tem_janela <- grepl("/janela=[0-9]{4}-[0-9]{2}-[0-9]{2}_", obj$chave)
ini <- as.Date(ifelse(tem_janela, sub(".*/janela=([0-9-]{10})_.*", "\\1", obj$chave), NA))
tem_ano <- grepl("/sinan/.*/ano=[0-9]{4}/", obj$chave)
ano <- suppressWarnings(as.integer(ifelse(tem_ano, sub(".*/ano=([0-9]{4})/.*", "\\1", obj$chave), NA)))
alvo <- obj[(tem_janela & !is.na(ini) & ini < CORTE) | (tem_ano & !is.na(ano) & ano < 2011L), , drop = FALSE]
alvo$camada <- sub("/.*", "", alvo$chave)
alvo$fonte <- ifelse(grepl("google_trends", alvo$chave), "trends", "sinan")

cat("== Objetos a apagar ==\n")
if (!nrow(alvo)) { cat("nenhum\nAPAGAR_PRE2011_NADA_A_FAZER\n"); quit(save = "no") }
r <- aggregate(cbind(objetos = 1, mb = alvo$bytes / 1e6) ~ camada + fonte, alvo, sum)
r$mb <- round(r$mb, 1); print(r, row.names = FALSE)
cat("\nJanelas do Trends: ", paste(sort(unique(sub(".*/janela=([^/]+)/.*", "\\1", alvo$chave[alvo$fonte == "trends"]))), collapse = ", "), "\n", sep = "")
cat("Anos do SINAN: ", paste(sort(unique(sub(".*/ano=([0-9]{4})/.*", "\\1", alvo$chave[alvo$fonte == "sinan"]))), collapse = ", "), "\n", sep = "")
utils::write.csv(alvo, "/diag/apagar_pre2011_lista.csv", row.names = FALSE)

if (!executar) { cat("\nSIMULACAO: nada foi apagado. Lista em /diag/apagar_pre2011_lista.csv\n"); quit(save = "no") }

ok <- vapply(alvo$chave, function(k) isTRUE(tryCatch(
  do.call(aws.s3::delete_object, c(list(object = k), s3)), error = function(e) FALSE)), logical(1))
alvo$apagado <- ok
alvo$apagado_em <- format(Sys.time(), "%Y-%m-%dT%H:%M:%S", tz = "America/Sao_Paulo")
utils::write.csv(alvo, "/diag/apagar_pre2011_log.csv", row.names = FALSE)
restantes <- do.call(rbind, lapply(prefixos, listar))$chave
sobrou <- intersect(alvo$chave, restantes)
cat("\nAPAGADOS: ", sum(ok), " de ", nrow(alvo), " | ainda presentes: ", length(sobrou), "\n", sep = "")
if (length(sobrou)) { print(head(sobrou, 20)); stop("APAGAR_PRE2011_INCOMPLETO") }
cat("APAGAR_PRE2011_OK: log em /diag/apagar_pre2011_log.csv\n")
