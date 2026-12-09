recup_guard <- function(etapa) {
  if (file.exists('/run/secrets/minio.env')) stop('ISOLAMENTO: arquivo de segredos inesperado')
  source('/app/minio_compartilhado.R', local=TRUE)
  s3 <- gt_configurar_minio()
  esperado <- Sys.getenv('RECUP_EXPECTED_ENDPOINT')
  bucket <- Sys.getenv('RECUP_EXPECTED_BUCKET')
  stopifnot(nzchar(esperado), nzchar(bucket),
    identical(s3$base_url, esperado), identical(s3$bucket, bucket),
    !identical(s3$base_url, Sys.getenv('RECUP_PROD_ENDPOINT')),
    !identical(s3$bucket, Sys.getenv('RECUP_PROD_BUCKET')),
    identical(s3$url_style, 'path'), identical(s3$use_https, FALSE),
    identical(Sys.getenv('MINIO_ACCESS_KEY'), Sys.getenv('RECUP_EXPECTED_ACCESS')),
    identical(Sys.getenv('MINIO_SECRET_KEY'), Sys.getenv('RECUP_EXPECTED_SECRET')),
    identical(Sys.getenv('AWS_ACCESS_KEY_ID'), Sys.getenv('RECUP_EXPECTED_ACCESS')),
    identical(Sys.getenv('AWS_SECRET_ACCESS_KEY'), Sys.getenv('RECUP_EXPECTED_SECRET')))
  prova <- list(etapa=etapa, endpoint=s3$base_url, bucket=s3$bucket,
    credenciais_esperadas=TRUE, segredos_producao_montados=FALSE)
  cat('ISOLAMENTO_CONFIRMADO:', jsonlite::toJSON(prova,auto_unbox=TRUE), '\n')
  jsonlite::write_json(prova, paste0('/evidence/isolamento_',etapa,'.json'), auto_unbox=TRUE, pretty=TRUE)
  s3
}
