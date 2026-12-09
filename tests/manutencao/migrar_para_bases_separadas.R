# Copia (nunca apaga) os objetos de base_dengue para os prefixos das duas bases:
#   */base_dengue/google_trends/...  ->  */base_dengue_trends/google_trends/...
#   */base_dengue/infodengue/...     ->  */base_dengue_casos/infodengue/...
#   */base_dengue/sinan/...          ->  */base_dengue_casos/sinan/...
# Camadas: bronze, silver e gold (so as execucoes de google_trends). Ficam de fora,
# porque as bases novas os regeram: copias planas, ultima_versao.json e a Gold antiga
# de casos (gold/base_dengue/casos/), que misturava casos e buscas.
#
# Sem CONFIRMAR=COPIAR so lista e conta (nao escreve nada). A copia e feita no
# proprio MinIO, objeto a objeto, e conferida pelo tamanho. Objeto ja existente no
# destino com o mesmo tamanho e pulado; com tamanho diferente e relatado e NAO
# sobrescrito. Roda numa imagem R com aws.s3 e variaveis MINIO_*; relatorio em
# /saida/migracao_prefixos.csv.
suppressPackageStartupMessages(library(aws.s3))
source("/app/minio_compartilhado.R")
s3 <- gt_configurar_minio()
confirmar <- identical(Sys.getenv("CONFIRMAR"), "COPIAR")

listar <- function(prefixo) {
  o <- do.call(aws.s3::get_bucket, c(s3, list(prefix = prefixo, max = Inf)))
  if (is.null(o) || identical(o, FALSE)) stop("Falha ao listar: ", prefixo)
  if (!length(o)) return(data.frame(chave = character(), bytes = numeric()))
  data.frame(chave = vapply(o, function(x) as.character(x$Key), character(1)),
             bytes = vapply(o, function(x) as.numeric(x$Size), numeric(1)),
             stringsAsFactors = FALSE)
}

regras <- list(
  list(de = "google_trends/", para = "base_dengue_trends/google_trends/"),
  list(de = "infodengue/", para = "base_dengue_casos/infodengue/"),
  list(de = "sinan/", para = "base_dengue_casos/sinan/"))
camadas <- c("bronze", "silver", "gold")

plano <- list()
for (camada in camadas) for (r in regras) {
  o <- listar(sprintf("%s/base_dengue/%s", camada, r$de))
  if (!nrow(o)) next
  # Gold: so as execucoes do Trends (a Gold antiga de casos fica fora).
  if (camada == "gold" && r$de != "google_trends/") next
  o$destino <- paste0(camada, "/", r$para, substring(o$chave, nchar(sprintf("%s/base_dengue/%s", camada, r$de)) + 1L))
  o$camada <- camada; o$grupo <- sub("/$", "", r$de)
  plano[[length(plano) + 1L]] <- o
}
plano <- do.call(rbind, plano)
if (is.null(plano) || !nrow(plano)) { cat("MIGRACAO_NADA_A_COPIAR\n"); quit(status = 0) }

destinos <- rbind(listar("bronze/base_dengue_trends/"), listar("silver/base_dengue_trends/"), listar("gold/base_dengue_trends/"),
                  listar("bronze/base_dengue_casos/"), listar("silver/base_dengue_casos/"), listar("gold/base_dengue_casos/"))
plano$bytes_destino <- destinos$bytes[match(plano$destino, destinos$chave)]
plano$situacao <- ifelse(is.na(plano$bytes_destino), "copiar",
                  ifelse(plano$bytes_destino == plano$bytes, "ja_existe", "tamanho_diferente"))

cat("MIGRACAO_PLANO\n")
print(aggregate(cbind(objetos = 1, bytes = bytes) ~ camada + grupo + situacao, data = plano, FUN = sum))

if (confirmar) {
  for (i in which(plano$situacao == "copiar")) {
    ok <- do.call(aws.s3::copy_object, c(list(from_object = plano$chave[i], to_object = plano$destino[i],
                                              from_bucket = s3$bucket, to_bucket = s3$bucket),
                                         s3[setdiff(names(s3), "bucket")]))
    if (!isTRUE(ok) && !is.list(ok)) { plano$situacao[i] <- "falha_copia"; next }
    novo <- listar(plano$destino[i])
    plano$bytes_destino[i] <- if (nrow(novo) && plano$destino[i] %in% novo$chave) novo$bytes[novo$chave == plano$destino[i]][1] else NA
    plano$situacao[i] <- if (identical(plano$bytes_destino[i], plano$bytes[i])) "copiado" else "copia_divergente"
    if (i %% 200 == 0) cat("MIGRACAO_PROGRESSO: ", i, " de ", nrow(plano), "\n", sep = "")
  }
  cat("MIGRACAO_RESULTADO\n"); print(table(plano$situacao))
} else cat("MIGRACAO_SIMULADA: use CONFIRMAR=COPIAR para copiar\n")
utils::write.csv(plano, "/saida/migracao_prefixos.csv", row.names = FALSE)
cat("MIGRACAO_RELATORIO: /saida/migracao_prefixos.csv\n")
