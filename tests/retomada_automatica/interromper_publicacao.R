# Os scripts de etapa so processam uma janela com DENGUE_MODO=janela.
Sys.setenv(DENGUE_MODO = "janela")
# Injecao de falha exclusivamente no processo R de teste.
source('/tests/guard_recuperacao.R')
config <- recup_guard('antes_subprocesso_interrompido')
alvo <- Sys.getenv('INTERRUPCAO_ARQUIVO_ALVO')
stopifnot(alvo %in% c('serie_temporal.parquet','interesse_geografico.parquet'))
ambiente <- new.env(parent=globalenv())
instrumentado <- FALSE
for (expressao in parse('/app/pre_processamento_trends.R')) {
  eval(expressao,envir=ambiente)
  if (!instrumentado && exists('publicar_objeto',envir=ambiente,inherits=FALSE)) {
    stopifnot(identical(ambiente$s3_args$base_url,config$base_url),
              identical(ambiente$s3_args$bucket,config$bucket))
    trace('publicar_objeto',where=ambiente,print=FALSE,exit=quote({
      if (endsWith(chave,paste0('/',Sys.getenv('INTERRUPCAO_ARQUIVO_ALVO')))) {
        jsonlite::write_json(list(arquivo=chave,pid=Sys.getpid(),sinal='SIGKILL',
          momento='apos_publicacao_e_verificacao_do_objeto'),
          paste0('/evidence/',Sys.getenv('INTERRUPCAO_CASO'),'/ponto_interrupcao.json'),
          auto_unbox=TRUE,pretty=TRUE)
        cat('INJETANDO_SIGKILL_APOS_OBJETO_VALIDADO: ',chave,'\n',sep='')
        flush.console()
        tools::pskill(Sys.getpid(),signal=9L)
        stop('SIGKILL nao encerrou o processo como esperado')
      }
    }))
    instrumentado <- TRUE
  }
}
stop('A injecao de interrupcao nao foi acionada')
