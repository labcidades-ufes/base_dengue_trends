# Apaga do MinIO os prefixos antigos de base_dengue, DEPOIS de conferir que o que importa
# esta nas bases novas. Autorizado em 09/12/2026 (confirmacao explicita do responsavel).
#
# Prefixos tratados (sempre com a barra final, para nunca alcancar base_dengue_trends/_casos):
#   bronze/base_dengue/   silver/base_dengue/   gold/base_dengue/   dataviz/base_dengue/
#
# Regras de seguranca, objeto a objeto:
#  1. google_trends/, infodengue/, sinan/ (bronze, silver) e google_trends/ (gold) foram COPIADOS
#     para base_dengue_trends/ e base_dengue_casos/: so apaga se o destino existe com o MESMO tamanho.
#  2. O resto (copias planas, ultima_versao.json, gold/base_dengue/casos/) foi regerado pelas bases
#     novas: so apaga se as quatro ultima_versao.json novas existem
#     (silver e gold de base_dengue_trends e de base_dengue_casos).
#  3. dataviz/base_dengue/ (exportacao antiga): so apaga se ja existe alguma saida em
#     dataviz/base_dengue_trends/ e em dataviz/base_dengue_casos/.
#  Objeto que nao cumpre a regra fica, e vai para o relatorio como "bloqueado".
#
# Sem CONFIRMAR=APAGAR so lista e conta (nao apaga nada). Relatorio em /saida/apagar_base_dengue.csv.
# Imagem utils-r_duckdb (tem aws.s3), variaveis MINIO_*, pasta de saida montada em /saida.
suppressPackageStartupMessages(library(aws.s3))

configurar_minio <- function() {
  obrigatorias <- c("MINIO_ENDPOINT", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "MINIO_BUCKET")
  ausentes <- obrigatorias[!nzchar(Sys.getenv(obrigatorias))]
  if (length(ausentes)) stop("Configuracoes MinIO ausentes: ", paste(ausentes, collapse = ", "))
  origem <- Sys.getenv("MINIO_ENDPOINT")
  endpoint <- sub("/+$", "", sub("^https?://", "", origem))
  https <- tolower(Sys.getenv("MINIO_USE_SSL", "false")) %in% c("true", "1", "yes")
  if (grepl("^https://", origem)) https <- TRUE
  if (grepl("^http://", origem)) https <- FALSE
  Sys.setenv(AWS_ACCESS_KEY_ID = Sys.getenv("MINIO_ACCESS_KEY"),
             AWS_SECRET_ACCESS_KEY = Sys.getenv("MINIO_SECRET_KEY"),
             AWS_REGION = "", AWS_DEFAULT_REGION = "")
  list(bucket = Sys.getenv("MINIO_BUCKET"), base_url = endpoint,
       region = "", use_https = https, url_style = "path", check_region = FALSE)
}
s3 <- configurar_minio()
confirmar <- identical(Sys.getenv("CONFIRMAR"), "APAGAR")

listar <- function(prefixo) {
  o <- do.call(aws.s3::get_bucket, c(s3, list(prefix = prefixo, max = Inf)))
  if (is.null(o) || identical(o, FALSE)) stop("Falha ao listar: ", prefixo)
  if (!length(o)) return(data.frame(chave = character(), bytes = numeric(), stringsAsFactors = FALSE))
  data.frame(chave = vapply(o, function(x) as.character(x$Key), character(1)),
             bytes = vapply(o, function(x) as.numeric(x$Size), numeric(1)),
             stringsAsFactors = FALSE)
}

PREFIXOS_ANTIGOS <- c("bronze/base_dengue/", "silver/base_dengue/", "gold/base_dengue/", "dataviz/base_dengue/")
plano <- do.call(rbind, lapply(PREFIXOS_ANTIGOS, function(p) {
  d <- listar(p)
  if (nrow(d)) d$prefixo <- p
  d
}))
if (is.null(plano) || !nrow(plano)) { cat("APAGAR_NADA_A_APAGAR\n"); quit(status = 0) }
# Trava final: so chaves exatamente sob um prefixo antigo.
stopifnot(all(startsWith(plano$chave, plano$prefixo)), all(plano$prefixo %in% PREFIXOS_ANTIGOS))
cat("APAGAR_OBJETOS_ENCONTRADOS: ", nrow(plano), "\n", sep = "")

# ---- Regra 1: destino da copia -------------------------------------------------
migrados <- list(c("google_trends/", "base_dengue_trends/google_trends/"),
                 c("infodengue/", "base_dengue_casos/infodengue/"),
                 c("sinan/", "base_dengue_casos/sinan/"))
plano$destino <- NA_character_
plano$grupo <- NA_character_
for (camada in c("bronze", "silver", "gold")) for (m in migrados) {
  if (camada == "gold" && m[1] != "google_trends/") next
  de <- sprintf("%s/base_dengue/%s", camada, m[1])
  i <- startsWith(plano$chave, de)
  plano$destino[i] <- paste0(camada, "/", m[2], substring(plano$chave[i], nchar(de) + 1L))
  plano$grupo[i] <- "migrado"
}
novos <- do.call(rbind, lapply(c("bronze/base_dengue_trends/", "silver/base_dengue_trends/", "gold/base_dengue_trends/",
                                 "bronze/base_dengue_casos/", "silver/base_dengue_casos/", "gold/base_dengue_casos/"), listar))
plano$bytes_destino <- novos$bytes[match(plano$destino, novos$chave)]

# ---- Regras 2 e 3: bases novas ja publicaram ---------------------------------
tem_versao <- function(camada, base) sprintf("%s/%s/ultima_versao.json", camada, base) %in% novos$chave
versoes_ok <- all(tem_versao("silver", "base_dengue_trends"), tem_versao("gold", "base_dengue_trends"),
                  tem_versao("silver", "base_dengue_casos"), tem_versao("gold", "base_dengue_casos"))
exportacao_ok <- nrow(listar("dataviz/base_dengue_trends/")) > 0 && nrow(listar("dataviz/base_dengue_casos/")) > 0
cat("APAGAR_BASES_NOVAS_PUBLICADAS: ", versoes_ok, " | EXPORTACAO_NOVA_EXISTE: ", exportacao_ok, "\n", sep = "")

plano$grupo[is.na(plano$grupo) & plano$prefixo == "dataviz/base_dengue/"] <- "exportacao_antiga"
plano$grupo[is.na(plano$grupo)] <- "regerado"
plano$situacao <- ifelse(plano$grupo == "migrado",
                    ifelse(!is.na(plano$bytes_destino) & plano$bytes_destino == plano$bytes, "apagar", "bloqueado_sem_copia_igual"),
                  ifelse(plano$grupo == "regerado",
                    ifelse(versoes_ok, "apagar", "bloqueado_bases_novas_sem_publicacao"),
                    ifelse(exportacao_ok, "apagar", "bloqueado_exportacao_nova_ausente")))

cat("APAGAR_PLANO\n")
print(aggregate(cbind(objetos = 1, bytes = bytes) ~ prefixo + grupo + situacao, data = plano, FUN = sum))

if (confirmar) {
  for (i in which(plano$situacao == "apagar")) {
    ok <- do.call(aws.s3::delete_object, c(list(object = plano$chave[i]), s3))
    plano$situacao[i] <- if (isTRUE(ok)) "apagado" else "falha_ao_apagar"
    if (i %% 500 == 0) cat("APAGAR_PROGRESSO: ", i, " de ", nrow(plano), "\n", sep = "")
  }
  restantes <- do.call(rbind, lapply(PREFIXOS_ANTIGOS, listar))
  cat("APAGAR_RESULTADO\n"); print(table(plano$situacao))
  cat("APAGAR_OBJETOS_RESTANTES_SOB_PREFIXOS_ANTIGOS: ", if (is.null(restantes)) 0L else nrow(restantes), "\n", sep = "")
} else cat("APAGAR_SIMULADO: use CONFIRMAR=APAGAR para apagar\n")

dir.create("/saida", showWarnings = FALSE, recursive = TRUE)
utils::write.csv(plano[, c("chave", "bytes", "grupo", "destino", "bytes_destino", "situacao")],
                 "/saida/apagar_base_dengue.csv", row.names = FALSE)
cat("APAGAR_RELATORIO: /saida/apagar_base_dengue.csv\n")
