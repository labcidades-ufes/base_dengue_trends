# Executar somente em MinIO descartavel com bucket exclusivo de teste.
source("/controle/lote_trends.R")
source("/app/minio_compartilhado.R")
# Conferir a configuracao efetivamente carregada antes da primeira escrita.
# O guard rejeita arquivo de segredos e endpoint/bucket/credenciais de producao.
source("/tests/retomada_automatica/guard_recuperacao.R")
stopifnot(all(nzchar(Sys.getenv(c("RECUP_PROD_ENDPOINT", "RECUP_PROD_BUCKET")))))
s3 <- recup_guard("integracao_legado")
stopifnot(identical(s3$bucket, "trends-teste-isolado"))
stopifnot(isTRUE(do.call(aws.s3::put_bucket, s3[setdiff(names(s3), "check_region")])))
Sys.setenv(TRENDS_CONFIG_JSON = '{"data_inicio":"2024-06-27","data_fim":"2024-07-06","pausa_entre_coletas_segundos":0}',
           TRENDS_RUN_ID = "manual__fixture_001", TRENDS_DOWNLOADS = "/tmp/downloads", TRENDS_RESULTADOS = "/tmp/bronze",
           TRENDS_GOLD_RESULTADOS = "/tmp/gold", TRENDS_GOLD_PUBLICAR = "true")
dir.create("/tmp/downloads"); dir.create("/tmp/bronze")
executar <- function(script) gt_executar_script(if (script == "/app/coleta_trends.R") "/tests/coleta_fixture.R" else script)
r <- gt_executar_lote("coleta", executar = executar)
stopifnot(r$novas == 2L)
bronze_antes <- gt_listar_objetos("bronze/", s3)
stopifnot(length(bronze_antes) == 6L)
# Outra execucao deve produzir Silver usando os IDs da Bronze, literalmente.
Sys.setenv(TRENDS_RUN_ID = "manual__fixture_002")
r <- gt_executar_lote("silver")
stopifnot(r$novas == 2L)
silver_antes <- gt_listar_objetos("silver/", s3)
stopifnot(length(silver_antes) == 6L, all(grepl("execucao=manual__fixture_001/", silver_antes, fixed = TRUE)))
bytes_antes <- lapply(c(bronze_antes, silver_antes), gt_baixar_objeto, s3_args = s3)
# Repeticao completa: nao pode abrir Selenium, reescrever ou esperar.
r <- gt_executar_lote("coleta", executar = function(...) stop("Coleta no reuso"), dormir = function(...) stop("Pausa no reuso"))
stopifnot(r$novas == 0L, r$reutilizadas == 2L)
r <- gt_executar_lote("silver", executar = function(...) stop("Silver no reuso"))
stopifnot(r$novas == 0L, r$reutilizadas == 2L)
stopifnot(identical(bytes_antes, lapply(c(bronze_antes, silver_antes), gt_baixar_objeto, s3_args = s3)))
gt_executar_script("/app/processamento_trends.R")
gold <- gt_listar_objetos("gold/", s3)
stopifnot(length(gold) == 4L, sum(endsWith(gold, "/_SUCCESS.json")) == 1L)
marcador <- jsonlite::fromJSON(rawToChar(gt_baixar_objeto(gold[endsWith(gold, "/_SUCCESS.json")], s3)))
stopifnot(marcador$ambiente == "homologacao", marcador$janelas == 2L,
          marcador$linhas_historico == 10L, !marcador$gold_municipal)
for (nome in c("serie_historica.parquet", "janelas_processadas.parquet", "qualidade_historico.parquet")) {
  local <- file.path("/tmp/gold/manual__fixture_002", nome)
  remoto <- gold[endsWith(gold, paste0("/", nome))]
  stopifnot(identical(readBin(local, "raw", n = file.size(local)), gt_baixar_objeto(remoto, s3)))
}
# Snapshot repetido e proibido, e nao altera os objetos publicados.
antes <- lapply(gold, gt_baixar_objeto, s3_args = s3)
status <- system2(file.path(R.home("bin"), "Rscript"), "/app/processamento_trends.R")
stopifnot(status != 0L, identical(antes, lapply(gold, gt_baixar_objeto, s3_args = s3)))
# Mesmo sem a pasta local anterior, o destino remoto existente e protegido.
Sys.setenv(TRENDS_GOLD_RESULTADOS = "/tmp/gold_outro_local")
status <- system2(file.path(R.home("bin"), "Rscript"), "/app/processamento_trends.R")
stopifnot(status != 0L, identical(antes, lapply(gold, gt_baixar_objeto, s3_args = s3)))
# ID legado com caracteres que a coleta nova sanitizaria: reaproveitar literalmente.
Sys.setenv(TRENDS_INICIO = "2024-09-01", TRENDS_FIM = "2024-09-07", TRENDS_RUN_ID = "fixture_legado")
gt_executar_script("/tests/coleta_fixture.R")
legado <- gt_listar_objetos("bronze/base_dengue_trends/google_trends/BR-ES/janela=2024-09-01_2024-09-07/", s3)
for (chave in legado) {
  bytes <- gt_baixar_objeto(chave, s3)
  arq <- tempfile(); writeBin(bytes, arq)
  nova <- sub("execucao=fixture_legado/", "execucao=zz_original:00+00/", chave, fixed = TRUE)
  stopifnot(isTRUE(do.call(aws.s3::put_object, c(list(file = arq, object = nova), s3))))
}
Sys.setenv(TRENDS_CONFIG_JSON = '{"data_inicio":"2024-09-01","data_fim":"2024-09-07"}', TRENDS_RUN_ID = "novo_disparo")
r <- gt_executar_lote("silver")
legado_silver <- gt_listar_objetos("silver/base_dengue_trends/google_trends/BR-ES/janela=2024-09-01_2024-09-07/", s3)
stopifnot(r$novas == 1L, length(legado_silver) == 3L,
          all(grepl("execucao=zz_original:00+00/", legado_silver, fixed = TRUE)))
# Bronze parcial deve bloquear em vez de consultar Selenium novamente.
Sys.setenv(TRENDS_INICIO = "2024-08-01", TRENDS_FIM = "2024-08-07")
f <- tempfile(); writeLines("parcial", f)
stopifnot(isTRUE(do.call(aws.s3::put_object, c(list(file = f,
  object = "bronze/base_dengue_trends/google_trends/BR-ES/janela=2024-08-01_2024-08-07/execucao=parcial/multiTimeline.csv"), s3))))
stopifnot(inherits(tryCatch({gt_consultar_controle(); NULL}, error = identity), "error"))
cat("TESTES_INTEGRACAO_OK\n")
