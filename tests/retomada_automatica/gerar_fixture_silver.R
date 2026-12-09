# Os scripts de etapa so processam uma janela com DENGUE_MODO=janela.
Sys.setenv(DENGUE_MODO = "janela")
# Apenas gera os Parquet de referencia localmente; nao publica objetos Silver.
source('/tests/guard_recuperacao.R')
config <- recup_guard('fixture_sem_publicacao')
ambiente <- new.env(parent=globalenv())
substituido <- FALSE
for (expressao in parse('/app/pre_processamento_trends.R')) {
  eval(expressao,envir=ambiente)
  if (!substituido && exists('publicar_objeto',envir=ambiente,inherits=FALSE)) {
    stopifnot(identical(ambiente$s3_args$base_url,config$base_url),identical(ambiente$s3_args$bucket,config$bucket))
    ambiente$publicar_objeto <- function(arquivo,chave) {
      destino <- paste0('/evidence/',Sys.getenv('AUTO_CASO'),'/referencia/',basename(chave))
      stopifnot(file.copy(arquivo,destino,overwrite=FALSE))
    }
    substituido <- TRUE
  }
}
stopifnot(substituido)
cat('FIXTURE_LOCAL_GERADA_SEM_PUBLICACAO_SILVER\n')
