# Metodo estadual do ZIP dengue_trends, com protecoes explicitas.
# Modulo puro: nao le, publica ou remove objetos e nao executa coleta.
GT_METODO_ESTADUAL <- 'media_razoes_protegida_v1'
GT_SCHEMA_GOLD <- '2'

gt_media_observada <- function(x) {
  x<-x[is.finite(x)]
  if(length(x))mean(x)else NA_real_
}

gt_calcular_estadual <- function(series,versoes,termo='Dengue',geo='BR-ES') {
  stopifnot(length(series)>0L,length(series)==nrow(versoes))
  if(anyDuplicated(paste(versoes$janela,versoes$execucao)))stop('Leitura Silver duplicada no inventario')
  leituras_entrada<-length(series)
  janelas_entrada<-length(unique(versoes$janela))
  for(i in seq_along(series)) {
    d<-series[[i]]
    if(!all(c('data','indice','status_indice')%in%names(d)))stop('Esquema temporal invalido')
    d$data<-as.Date(d$data)
    # A largura e a que as datas da propria janela declaram: sete dias no
    # protocolo original, mais em janelas largas para a serie estadual.
    largura<-as.integer(as.Date(substr(versoes$janela[i],12L,21L))-
                        as.Date(substr(versoes$janela[i],1L,10L)))+1L
    if(nrow(d)!=largura||anyNA(d$data)||anyDuplicated(d$data))stop('Janela temporal invalida')
    if(!is.numeric(d$indice)||any(is.infinite(d$indice))||any(d$indice<0|d$indice>100,na.rm=TRUE))stop('Indice invalido')
    status<-as.character(d$status_indice)
    if(anyNA(status)||any(!status%in%c('observado','zero_observado','ausente','censurado_menor_1')))stop('Status de indice invalido')
    if(any((status=='observado')&(!is.finite(d$indice)|d$indice<=0))||
       any((status=='zero_observado')&(!is.finite(d$indice)|d$indice!=0))||
       any((status%in%c('ausente','censurado_menor_1'))&!is.na(d$indice)))stop('Indice e status inconsistentes')
    series[[i]]<-d[order(d$data),,drop=FALSE]
  }
  # Original: descarta leituras com menos de seis observacoes e agrupa por
  # ultimo dia observado e quantidade de observacoes, antes da calibracao.
  quantidades<-vapply(series,function(d)sum(is.finite(d$indice)),integer(1))
  descartadas<-data.frame(janela=versoes$janela[quantidades<6L],id_execucao=versoes$execucao[quantidades<6L],
    motivo=rep('menos_de_seis_observacoes',sum(quantidades<6L)),stringsAsFactors=FALSE)
  manter<-quantidades>=6L
  if(!any(manter))stop('Nenhuma leitura com pelo menos seis observacoes validas')
  series<-series[manter];versoes<-versoes[manter,,drop=FALSE];quantidades<-quantidades[manter]
  chaves<-vapply(seq_along(series),function(i)paste0(max(series[[i]]$data[is.finite(series[[i]]$indice)]),'.',quantidades[i]),character(1))
  grupos<-split(seq_along(series),chaves)
  primeiras<-vapply(grupos,function(idx)min(vapply(idx,function(i)as.numeric(min(series[[i]]$data[is.finite(series[[i]]$indice)])),numeric(1))),numeric(1))
  grupos<-grupos[order(primeiras,names(grupos))]
  agregadas<-list();proveniencias<-list()
  for(g in seq_along(grupos)) {
    ids<-grupos[[g]]
    datas<-sort(unique(do.call(c,lapply(series[ids],function(d)d$data))))
    matriz<-vapply(ids,function(i)series[[i]]$indice[match(datas,series[[i]]$data)],numeric(length(datas)))
    if(is.null(dim(matriz)))matriz<-matrix(matriz,ncol=1L)
    agregadas[[g]]<-data.frame(data=datas,indice=apply(matriz,1,gt_media_observada),
      leituras_validas=rowSums(is.finite(matriz)),zeros=rowSums(matriz==0,na.rm=TRUE),
      positivos=rowSums(matriz>0,na.rm=TRUE),ausentes=rowSums(is.na(matriz)))
    representante<-ids[order(versoes$execucao[ids],decreasing=TRUE)][1]
    proveniencias[[g]]<-data.frame(janela=versoes$janela[representante],id_execucao=versoes$execucao[representante],
      origem_silver=versoes$chave_serie[representante],grupo_leituras=names(grupos)[g],
      versoes_disponiveis=length(ids),versoes_utilizadas=length(ids),
      ids_execucoes_origem=as.character(jsonlite::toJSON(sort(unique(versoes$execucao[ids])))),
      origens_silver=as.character(jsonlite::toJSON(sort(unique(versoes$chave_serie[ids])))),
      janelas_origem_grupo=paste(sort(unique(versoes$janela[ids])),collapse=';'),stringsAsFactors=FALSE)
  }
  pv<-do.call(rbind,proveniencias);rownames(pv)<-NULL
  n<-length(agregadas);divisores<-rep(1,n);componentes<-integer(n);referencias<-rep(NA_character_,n)
  pares_positivos<-integer(n);pares_finitos<-integer(n);sobrepostos<-integer(n);descartados<-integer(n)
  semi<-rep(NA_real_,n);dispersoes<-rep(NA_real_,n);motivos<-rep('primeira_janela',n)
  status<-rep('referencia_sem_ligacao',n);numero_componente<-0L
  for(i in seq_len(n)) {
    aceito<-FALSE
    if(i>1L) {
      comuns<-lapply(seq_len(i-1L),function(j)merge(agregadas[[j]][,c('data','indice')],
        agregadas[[i]][,c('data','indice')],by='data',suffixes=c('_anterior','_atual')))
      contagens<-vapply(comuns,function(z)sum(is.finite(z$indice_anterior)&is.finite(z$indice_atual)),integer(1))
      # Como no original: ultima referencia entre as empatadas com mais dados.
      j<-max(which(contagens==max(contagens)))
      z<-comuns[[j]];sobrepostos[i]<-contagens[j]
      pares_positivos[i]<-sum(is.finite(z$indice_anterior)&z$indice_anterior>0&is.finite(z$indice_atual)&z$indice_atual>0)
      razoes<-z$indice_atual/z$indice_anterior
      pares_finitos[i]<-sum(is.finite(razoes));descartados[i]<-sum(!is.finite(razoes))
      validas<-razoes[is.finite(razoes)]
      motivos[i]<-if(!sobrepostos[i])'sem_sobreposicao'else'sem_razoes_finitas'
      if(length(validas)) {
        semi[i]<-mean(validas) # Inclui razoes zero; nao e media apenas de positivos.
        candidato<-semi[i]*divisores[j]
        if(!is.finite(semi[i])||semi[i]<=0)motivos[i]<-'semi_fator_nao_positivo'
        else if(!is.finite(candidato)||candidato<=0||!is.finite(1/candidato))motivos[i]<-'fator_acumulado_invalido'
        else {
          divisores[i]<-candidato;componentes[i]<-componentes[j];referencias[i]<-pv$janela[j]
          dispersoes[i]<-median(abs(validas/semi[i]-1)) # Apenas diagnostico, sem corte.
          status[i]<-'calibrada';motivos[i]<-'media_razoes_original';aceito<-TRUE
        }
      }
    }
    if(!aceito){numero_componente<-numero_componente+1L;componentes[i]<-numero_componente;divisores[i]<-1}
  }
  obs<-do.call(rbind,lapply(seq_len(n),function(i){
    d<-agregadas[[i]];valor<-d$indice/divisores[i]
    if(any(!is.finite(valor)&!is.na(valor)))stop('Calibracao produziu valores nao finitos')
    data.frame(data=d$data,componente_escala=componentes[i],indice_calibrado=valor,
      leituras_validas=d$leituras_validas,zeros=d$zeros,positivos=d$positivos,ausentes=d$ausentes,
      janela=pv$janelas_origem_grupo[i],stringsAsFactors=FALSE)
  }))
  linhas<-lapply(split(seq_len(nrow(obs)),paste(obs$componente_escala,obs$data,sep='|')),function(idx){
    z<-obs[idx,,drop=FALSE];valor<-gt_media_observada(z$indice_calibrado)
    data.frame(data=z$data[1],termo=termo,geo=geo,componente_escala=z$componente_escala[1],
      indice_medio_calibrado=valor,quantidade_observacoes=nrow(z),
      quantidade_indices_positivos=sum(is.finite(z$indice_calibrado)&z$indice_calibrado>0),
      quantidade_leituras_validas=sum(z$leituras_validas),quantidade_zeros_origem=sum(z$zeros),
      quantidade_ausencias_origem=sum(z$ausentes),janelas_origem=paste(sort(unique(z$janela)),collapse=';'))
  })
  historico<-do.call(rbind,linhas);historico<-historico[order(historico$componente_escala,historico$data),,drop=FALSE];rownames(historico)<-NULL
  historico$indice_reconstruido<-NA_real_;historico$normalizador_componente<-NA_real_
  historico$status_indice<-'ausente_ou_censurado'
  qualidade<-list()
  for(k in sort(unique(componentes))) {
    idx<-which(historico$componente_escala==k);v<-historico$indice_medio_calibrado[idx]
    finitos<-v[is.finite(v)];maximo<-if(length(finitos))max(finitos)else NA_real_
    if(is.finite(maximo)&&maximo>0) {
      historico$indice_reconstruido[idx]<-v/maximo*100
      historico$status_indice[idx[is.finite(v)&v>0]]<-'observado_calibrado_normalizado'
    } else if(is.finite(maximo)&&maximo==0)historico$indice_reconstruido[idx[is.finite(v)]]<-0
    historico$status_indice[idx[is.finite(v)&v==0]]<-'zero_observado'
    historico$normalizador_componente[idx]<-maximo
    esperado<-seq(min(historico$data[idx]),max(historico$data[idx]),by='day')
    qualidade[[length(qualidade)+1L]]<-data.frame(componente_escala=k,data_inicio=min(esperado),data_fim=max(esperado),
      quantidade_janelas=sum(componentes==k),dias_unicos=length(idx),dias_esperados=length(esperado),
      dias_sem_observacao=length(setdiff(esperado,historico$data[idx])),dias_sem_indice=sum(!is.finite(historico$indice_reconstruido[idx])),
      dias_com_multiplas_janelas=sum(historico$quantidade_observacoes[idx]>1L),
      comparavel_com_outros_componentes=length(unique(componentes))==1L,
      maximo_antes_normalizacao=maximo,normalizacao=if(is.finite(maximo)&&maximo>0)'maximo_100'else'sem_escala_positiva')
  }
  jp<-cbind(pv,data.frame(fator_escala=1/divisores,fator_divisor_original=divisores,
    componente_escala=componentes,janela_referencia=referencias,pares_positivos=pares_positivos,
    pares_finitos=pares_finitos,dias_sobrepostos_validos=sobrepostos,razoes_descartadas=descartados,
    semi_fator=semi,dispersao_relativa=dispersoes,status_calibracao=status,motivo_calibracao=motivos,
    alerta_poucos_pares_positivos=pares_positivos<3L&status=='calibrada'))
  historico$natureza_valor<-'derivado_de_observacoes'
  q<-do.call(rbind,qualidade)
  for(nome in c('historico','jp','q')) {
    d<-get(nome);d$metodologia<-GT_METODO_ESTADUAL;d$versao_schema<-GT_SCHEMA_GOLD;assign(nome,d)
  }
  list(serie_historica=historico,janelas_processadas=jp,qualidade_historico=q,
    leituras_entrada=leituras_entrada,leituras_utilizadas=sum(manter),leituras_descartadas=descartadas,
    janelas_entrada=janelas_entrada,grupos=n,componentes=length(unique(componentes)))
}
