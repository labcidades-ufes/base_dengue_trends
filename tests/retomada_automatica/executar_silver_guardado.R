# Os scripts de etapa so processam uma janela com DENGUE_MODO=janela.
Sys.setenv(DENGUE_MODO = "janela")
source('/tests/guard_recuperacao.R')
config_antes <- recup_guard('subprocesso_antes_silver')
ambiente_silver <- new.env(parent=globalenv())
sys.source('/app/pre_processamento_trends.R',envir=ambiente_silver)
stopifnot(identical(ambiente_silver$s3_args$base_url,config_antes$base_url),
          identical(ambiente_silver$s3_args$bucket,config_antes$bucket))
cat('CONFIGURACAO_EFETIVA_SILVER_CONFERIDA\n')
