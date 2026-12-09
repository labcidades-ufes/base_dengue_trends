options(warn=1)
source('/tests/guard_recuperacao.R')
source('/app/minio_compartilhado.R')
source('/controle/lote_trends.R')
s3 <- recup_guard('antes_primeira_escrita')
stopifnot(nzchar(Sys.getenv('RECUP_PROD_ENDPOINT')),nzchar(Sys.getenv('RECUP_PROD_BUCKET')))
criado <- do.call(aws.s3::put_bucket,s3[setdiff(names(s3),'check_region')])
stopifnot(isTRUE(criado),length(gt_listar_objetos('',s3))==0L)
nomes <- c('serie_temporal.parquet','interesse_geografico.parquet','qualidade_dados.parquet')
resultados <- list()
contador_exec <- 0L

child <- function(script) {
  contador_exec <<- contador_exec+1L
  saida <- suppressWarnings(system2(file.path(R.home('bin'),'Rscript'),shQuote(script),stdout=TRUE,stderr=TRUE))
  status <- attr(saida,'status');if(is.null(status))status<-0L
  log <- paste0('/evidence/',Sys.getenv('AUTO_CASO'),'/subprocesso_',contador_exec,'.log')
  writeLines(saida,log)
  cat(paste(tail(saida,5),collapse='\n'),'\n')
  if(status!=0L) {
    detalhe <- saida[grepl('SOBRESCRITA_BLOQUEADA_SILVER|ARQUIVOS_SILVER_INESPERADOS',saida)]
    stop('Subprocesso ',script,' (exit ',status,'): ',paste(detalhe,collapse='; '))
  }
}
executor <- function(script) {
  stopifnot(identical(script,'/app/pre_processamento_trends.R'))
  child('/tests/executar_silver_guardado.R')
}
erro_esperado <- function(acao,padrao) {
  erro <- tryCatch({acao();NULL},error=identity)
  stopifnot(inherits(erro,'error'),grepl(padrao,conditionMessage(erro),fixed=TRUE))
  conditionMessage(erro)
}
preparar <- function(caso,deslocamento) {
  inicio<-as.Date('2024-09-01')+deslocamento;fim<-inicio+6L
  id<-paste0('bronze_original:',caso,'+01');janela<-paste0(inicio,'_',fim)
  raiz<-paste0('base_dengue_trends/google_trends/BR-ES/janela=',janela,'/')
  ctx<-list(caso=caso,id=id,inicio=as.character(inicio),fim=as.character(fim),bw=paste0('bronze/',raiz),sw=paste0('silver/',raiz))
  ctx$pb<-paste0(ctx$bw,'execucao=',id,'/');ctx$ps<-paste0(ctx$sw,'execucao=',id,'/')
  dir.create(paste0('/evidence/',caso));dir.create(paste0('/evidence/',caso,'/referencia'))
  Sys.setenv(AUTO_CASO=caso,TRENDS_INICIO=ctx$inicio,TRENDS_FIM=ctx$fim,
    TRENDS_RUN_ID=paste0('novo_disparo_',caso),TRENDS_TERMO='Dengue',TRENDS_GEO='BR-ES',SELENIUM_URL='http://127.0.0.1:1')
  Sys.setenv(TRENDS_CONFIG_JSON=jsonlite::toJSON(list(data_inicio=ctx$inicio,data_fim=ctx$fim),auto_unbox=TRUE))
  pasta<-tempfile();dir.create(pasta)
  writeLines(c('Categoria: Todas as categorias','','Dia,Dengue',paste(seq(inicio,fim,by='day'),c(10,20,0,40,50,60,70),sep=',')),file.path(pasta,'multiTimeline.csv'))
  writeLines(c('Categoria: Todas as categorias','','Cidade,Dengue','Serra,100','Vitoria,0','Vila Velha,<1','Localidade sem referencia,'),file.path(pasta,'geoMap.csv'))
  jsonlite::write_json(list(base='base_dengue_trends',termo='Dengue',geo='BR-ES',data_inicio=ctx$inicio,data_fim=ctx$fim,
    registros_temporais=7L,registros_geograficos=4L,camada='bronze',arquivos=c('multiTimeline.csv','geoMap.csv')),
    file.path(pasta,'metadados.json'),auto_unbox=TRUE,pretty=TRUE)
  for(n in c('multiTimeline.csv','geoMap.csv','metadados.json')) publicar_fixture(file.path(pasta,n),paste0(ctx$pb,n))
  stopifnot(length(gt_listar_objetos(ctx$sw,s3))==0L)
  ctx
}
publicar_fixture <- function(arquivo,chave) {
  stopifnot(!gt_objeto_existe(chave,s3),isTRUE(do.call(aws.s3::put_object,c(list(file=arquivo,object=chave),s3))))
}
snapshot <- function(ctx,nome) {
  objetos<-c(do.call(aws.s3::get_bucket,c(s3,list(prefix=ctx$bw,max=Inf))),do.call(aws.s3::get_bucket,c(s3,list(prefix=ctx$sw,max=Inf))))
  itens<-lapply(objetos,function(x)list(key=as.character(x$Key),etag=as.character(x$ETag),modified=as.character(x$LastModified),size=as.character(x$Size)))
  itens<-unname(itens[order(vapply(itens,function(x)x$key,character(1)))])
  bytes<-setNames(lapply(itens,function(x)gt_baixar_objeto(x$key,s3)),vapply(itens,function(x)x$key,character(1)))
  jsonlite::write_json(itens,paste0('/evidence/',ctx$caso,'/',nome,'.json'),auto_unbox=TRUE,pretty=TRUE)
  list(itens=itens,bytes=bytes)
}
preservados <- function(antes,depois) {
  k<-names(antes$bytes);stopifnot(identical(antes$bytes,depois$bytes[k]))
  mapa<-setNames(depois$itens,vapply(depois$itens,function(x)x$key,character(1)))
  stopifnot(identical(antes$itens,unname(mapa[k])))
}
controle <- function(ctx,nome) {
  e<-new.env(parent=globalenv())
  erro<-tryCatch({sys.source('/controle/controle_janelas_trends.R',envir=e);NULL},error=identity)
  stopifnot(identical(e$s3_args$base_url,s3$base_url),identical(e$s3_args$bucket,s3$bucket))
  out<-list(resultado=e$resultado,erro=if(is.null(erro))NULL else conditionMessage(erro))
  jsonlite::write_json(out,paste0('/evidence/',ctx$caso,'/',nome,'.json'),auto_unbox=TRUE,pretty=TRUE)
  out
}
ler_parquet <- function(f) {
  con<-DBI::dbConnect(duckdb::duckdb(),dbdir=':memory:');on.exit(DBI::dbDisconnect(con,shutdown=TRUE))
  DBI::dbGetQuery(con,paste0("SELECT * FROM read_parquet('",f,"')"))
}
salvar_parquet <- function(d,f) {
  con<-DBI::dbConnect(duckdb::duckdb(),dbdir=':memory:');on.exit(DBI::dbDisconnect(con,shutdown=TRUE))
  DBI::dbWriteTable(con,'dados',d);DBI::dbExecute(con,paste0("COPY dados TO '",f,"' (FORMAT PARQUET)"))
}
referencias <- function(ctx) {
  gt_com_ambiente(c(TRENDS_RUN_ID=ctx$id,TRENDS_EXECUCAO_ORIGINAL='true'),function()child('/tests/gerar_fixture_silver.R'))
  stopifnot(length(gt_listar_objetos(ctx$sw,s3))==0L)
  setNames(paste0('/evidence/',ctx$caso,'/referencia/',nomes),nomes)
}
concluir <- function(ctx,antes) {
  r<-gt_executar_lote('silver',executar=executor)
  stopifnot(r$novas==1L,r$reutilizadas==0L)
  depois<-snapshot(ctx,'depois_retomada');preservados(antes,depois)
  stopifnot(setequal(gt_listar_objetos(ctx$sw,s3),paste0(ctx$ps,nomes)))
  for(n in nomes) {
    f<-tempfile(fileext='.parquet');writeBin(gt_baixar_objeto(paste0(ctx$ps,n),s3),f)
    d<-ler_parquet(f);stopifnot(all(d$id_execucao==ctx$id),!anyNA(d$id_execucao));unlink(f)
  }
  ctrl<-controle(ctx,'controle_final');stopifnot(is.null(ctrl$erro),ctrl$resultado$decisao=='JANELA_CONCLUIDA')
  reuso<-gt_executar_lote('silver',executar=function(...)stop('Reprocessamento indevido'))
  stopifnot(reuso$novas==0L,reuso$reutilizadas==1L,identical(depois,snapshot(ctx,'apos_repeticao')))
  resultados[[ctx$caso]]<<-list(status='APROVADO',id_original=ctx$id,retomada=r,reuso=reuso,existentes_preservados=TRUE)
}

# Interrupcoes reais apos o primeiro e segundo arquivos, agora com retomada pelo lote.
for(apos in c(1L,2L)) {
  ctx<-preparar(paste0('sigkill_apos_',apos),3L*(apos-1L))
  Sys.setenv(INTERRUPCAO_CASO=ctx$caso,INTERRUPCAO_ARQUIVO_ALVO=nomes[apos])
  inicial<-snapshot(ctx,'bronze_inicial')
  erro_esperado(function()gt_executar_lote('silver',executar=function(script){
    stopifnot(script=='/app/pre_processamento_trends.R');child('/tests/interromper_publicacao.R')
  }),'exit 137')
  stopifnot(file.exists(paste0('/evidence/',ctx$caso,'/ponto_interrupcao.json')),
            length(gt_listar_objetos(ctx$ps,s3))==apos)
  parcial<-snapshot(ctx,'apos_sigkill');preservados(inicial,parcial)
  if(apos==1L) {
    # Uma Bronze mais nova nao deve fazer a retomada abandonar o ID parcial.
    for(n in c('multiTimeline.csv','geoMap.csv','metadados.json')) {
      f<-tempfile();writeBin(gt_baixar_objeto(paste0(ctx$pb,n),s3),f)
      publicar_fixture(f,paste0(ctx$bw,'execucao=zzz_bronze_mais_nova/',n))
    }
    parcial<-snapshot(ctx,'com_bronze_mais_nova')
  }
  ctrl<-controle(ctx,'controle_parcial')
  stopifnot(is.null(ctrl$erro),ctrl$resultado$decisao=='PROCESSAR_SILVER',ctrl$resultado$execucao_reutilizada==ctx$id)
  coleta<-gt_executar_lote('coleta',executar=function(...)stop('Selenium indevido'),dormir=function(...)stop('Pausa indevida'))
  stopifnot(coleta$novas==0L,coleta$reutilizadas==1L)
  concluir(ctx,parcial)
}

ctx<-preparar('silver_ausente',12L);concluir(ctx,snapshot(ctx,'antes'))

ctx<-preparar('qualidade_auditoria',21L);refs<-referencias(ctx)
publicar_fixture(refs[['qualidade_dados.parquet']],paste0(ctx$ps,'qualidade_dados.parquet'))
antes<-snapshot(ctx,'antes');Sys.sleep(1.1);concluir(ctx,antes)

# Divergencia no segundo arquivo enquanto o primeiro esta ausente: zero novas escritas.
for(tipo in c('geografico_divergente','diferenca_numerica_minima','parquet_corrompido','arquivo_desconhecido')) {
  idx<-match(tipo,c('geografico_divergente','diferenca_numerica_minima','parquet_corrompido','arquivo_desconhecido'))
  ctx<-preparar(tipo,30L+idx*9L);refs<-referencias(ctx)
  f<-tempfile(fileext='.parquet');esperado<-'SOBRESCRITA_BLOQUEADA_SILVER'
  if(tipo=='geografico_divergente') {
    d<-ler_parquet(refs[['interesse_geografico.parquet']]);d$indice[1]<-99
    salvar_parquet(d,f);alvo<-'interesse_geografico.parquet'
  } else if(tipo=='diferenca_numerica_minima') {
    d<-ler_parquet(refs[['serie_temporal.parquet']]);d$indice[1]<-d$indice[1]+1e-10
    salvar_parquet(d,f);alvo<-'serie_temporal.parquet'
  } else if(tipo=='parquet_corrompido') {
    writeLines('isto nao e um parquet',f);alvo<-'qualidade_dados.parquet'
    publicar_fixture(refs[['serie_temporal.parquet']],paste0(ctx$ps,'serie_temporal.parquet'))
  } else {
    writeLines('arquivo inesperado',f);alvo<-'legado.txt';esperado<-'ARQUIVOS_SILVER_INESPERADOS'
  }
  publicar_fixture(f,paste0(ctx$ps,alvo));antes<-snapshot(ctx,'antes_bloqueio')
  ctrl<-controle(ctx,'controle_antes');stopifnot(is.null(ctrl$erro),ctrl$resultado$decisao=='PROCESSAR_SILVER')
  erro<-erro_esperado(function()gt_executar_lote('silver',executar=executor),esperado)
  stopifnot(identical(antes,snapshot(ctx,'depois_bloqueio')))
  resultados[[tipo]]<-list(status='APROVADO',erro_esperado=erro,nenhuma_escrita=TRUE)
}

# Um conjunto completo, mas com qualidade invalida, continua bloqueado no controle.
ctx<-preparar('completa_invalida',84L);refs<-referencias(ctx)
for(n in nomes) {
  f<-refs[[n]]
  if(n=='qualidade_dados.parquet') {
    d<-ler_parquet(f);d$datas_completas<-FALSE;f<-tempfile(fileext='.parquet');salvar_parquet(d,f)
  }
  publicar_fixture(f,paste0(ctx$ps,n))
}
antes<-snapshot(ctx,'antes_bloqueio');ctrl<-controle(ctx,'controle_antes')
stopifnot(ctrl$resultado$decisao=='BLOQUEAR',!is.null(ctrl$erro))
erro_esperado(function()gt_executar_lote('silver',executar=function(...)stop('EXECUTOR_INDEVIDO')),'Intervencao necessaria')
stopifnot(identical(antes,snapshot(ctx,'depois_bloqueio')))
resultados[['completa_invalida']]<-list(status='APROVADO',controle='BLOQUEAR',nenhuma_escrita=TRUE)
stopifnot(length(resultados)==9L,length(gt_listar_objetos('gold/',s3))==0L,
  !file.exists('/evidence/http_post_attempts.log'))
jsonlite::write_json(list(status='APROVADO',endpoint=s3$base_url,bucket=s3$bucket,casos=resultados,
  selenium_consultas=0L,gold_executada=FALSE),'/evidence/resultado.json',auto_unbox=TRUE,pretty=TRUE)
cat('TESTE_RETOMADA_AUTOMATICA_OK\n')
