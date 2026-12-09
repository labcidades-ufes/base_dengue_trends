# Gold estadual: metodo original e protecoes

Versao metodologica `media_razoes_protegida_v1`, schema `2` (17/11/2026).
Referencia: projeto dengue_trends (LabCidades/UFES),
arquivo `manipula/atualiza_trends_es.R`. A copia local com ALS/interpolacao
nao e a referencia original utilizada.

## O que foi restaurado

1. Descartar leituras com menos de seis observacoes numericas.
2. Agrupar leituras pelo ultimo dia observado e quantidade de observacoes;
   calcular a media por dia dentro de cada grupo, incluindo zeros observados.
3. Ordenar grupos pelo primeiro dia observado. Para cada grupo, escolher a
   referencia anterior com mais dias numericos sobrepostos; a ultima vence empates.
4. Calcular `semi_fator = mean(atual / referencia)` nas razoes finitas,
   incluindo razoes zero. Acumular `divisor_atual = semi_fator * divisor_referencia`.
5. Dividir cada grupo pelo divisor acumulado; calcular a media diaria entre grupos.
6. Normalizar a serie pelo maximo, multiplicando por 100.

Nao ha corte por dispersao nem minimo de tres pares positivos no bloco original.
`pares_positivos < 3` gera alerta diagnostico, sem rejeitar automaticamente a ligacao.
Zeros continuam no calculo; `0/0` e razoes infinitas nao sao fatores utilizaveis.

## Protecoes adicionais e desvios explicitos

- Indices, datas, identidades e status invalidos bloqueiam o processamento.
  Ausencias e censura permanecem ausentes; nao ha interpolacao.
- Exigir divisor finito e estritamente positivo e inverso finito. Sem ligacao
  utilizavel, iniciar outro componente; nao propagar `Inf`/`NaN`.
- Remover razoes nao finitas tambem na primeira ligacao. O original so remove
  explicitamente infinitos a partir da terceira coluna.
- Normalizar cada componente separadamente. O original usa um maximo global
  e pode contaminar toda a serie quando encontra um periodo desconectado.
  Indices de componentes diferentes NAO possuem escala comparavel.
- Interromper a publicacao com mais de um componente de escala com maximo
  positivo. Numa janela de sete dias o Google normaliza dentro da propria
  janela, entao um componente solto quase sempre contem um 100: sem o portao,
  um periodo de baixa temporada aparece com a altura de um pico epidemico para
  quem le a serie sem filtrar `componente_escala`. Componentes inteiramente
  zerados permanecem zero e nao acionam o portao. A saida normal e recoletar o
  trecho sem ligacao com `passo_dias` menor, aumentando os dias sobrepostos;
  `TRENDS_GOLD_PERMITIR_COMPONENTES=true` existe para inspecao deliberada.
- Componente inteiramente zero permanece zero; uma ou duas janelas funcionam
  sem os problemas de limites do loop original.
- Versionar metodo e schema, registrar todos os IDs participantes e bloquear
  qualquer prefixo de snapshot ja ocupado. Marcador publicado por ultimo.

As protecoes tornam o processamento mais seguro; nao demonstram superioridade
estatistica. A versao anterior **mudou a metodologia**: usava mediana de razoes
inversas, corte de tres pares positivos, corte de dispersao e consolidacao por
mediana positiva, sem a normalizacao final original. Nao ha evidencia para chamar
essa alteracao de melhoria estatistica. Snapshots antigos continuam identificando
resultados anteriores e nao devem ser misturados automaticamente com o schema 2.

## Coleta e limites da equivalencia

O protocolo incremental permanece: sete dias, passo de tres dias por padrao,
quatro janelas por execucao e 60 segundos entre consultas novas. O projeto
original buscava dez leituras e avanco diario; esses aspectos da coleta nao
foram reproduzidos. O passo de tres dias deixa quatro dias sobrepostos entre
janelas vizinhas, contra seis do original: a ligacao entre grupos e mais fragil,
e e isso que produz componentes separados. `passo_dias` permite reduzir o avanco
no trecho problematico sem alterar codigo. A media de leituras repetidas
continua implementada, mas o controle incremental conclui a janela assim que
existe uma Silver valida, entao na rotina normal ha uma leitura por janela e o
ruido amostral que as dez leituras do original atenuavam passa integral.
Todas as versoes Silver validas disponiveis participam da media; nao se inventam
repeticoes. Reexecucoes podem mudar o maximo e os indices do novo snapshot.

A equivalencia testada e a do bloco matematico original nos mesmos dados de
entrada de 2024, nao a reproducao integral do protocolo de coleta anterior. A separacao
2024/2026 e a ligacao de julho nao provam estabilidade de toda a serie futura.
O indice e derivado de observacoes estaduais relativas, nao e contagem absoluta
nem observacao municipal estimada.

## Ideias adicionais, ainda nao implementadas

- Comparar media e estimadores robustos em analise de sensibilidade separada.
- Estimar incerteza com leituras repetidas e analisar residuos nas sobreposicoes.
- Comparar a cadeia original a uma calibracao global em grafo, sem substituir
  silenciosamente o metodo de referencia.
- Avaliar passo diario e repeticoes com dados novos e custo de coleta documentado.

Cada ideia exigiria resultados comparativos e justificativa antes de alterar a
Gold oficial. Nao foi criada pontuacao sintetica de qualidade.

## Publicacao e consumo

Usar novo `TRENDS_RUN_ID` por snapshot. Publicacao continua dependendo de
`TRENDS_GOLD_PUBLICAR=true`. Ler somente prefixos com `_SUCCESS.json`, verificar
`metodologia` e `versao_schema`, e separar `componente_escala` nos graficos.
`max_active_runs=1` serializa a DAG; nao executar gravadores externos concorrentes
no mesmo ID. O bloqueio por inventario nao e um lock transacional de S3.
Nenhum snapshot de producao e migrado ou recalculado automaticamente.

## Contrato operacional do Trends

Parâmetros que a ficha trazia na chave `contrato` e que saíram dela por não fazerem parte do modelo. Os padrões de janela e passo valem para a rotina diária; o histórico longo usa janelas de 240 dias com passo de 120.

```yaml
contrato:
  metodologia_gold: "media_razoes_protegida_v1"
  versao_schema_gold: "2"
  normalizacao: "máximo 100 por componente"
  janelas_dias: 7
  passo_dias: 3
  limite_janelas_padrao: 4
  passo_dias_padrao: "1 na rotina agendada; 3 quando o disparo informa data_inicio e data_fim"
  passo_dias_faixa: "1 a 7; menor aumenta a sobreposição e a chance de ligação na Gold"
  recorte_gold: "gold_inicio e gold_fim limitam as janelas que a Gold publica, sem afetar a coleta; o recorte é declarado no _SUCCESS.json e o portão de componentes continua valendo dentro dele"
  agendamento: "23 5 * * * (05:23 America/Sao_Paulo); dag_run.conf vazio planeja as últimas janelas terminando em D−4"
  pausa_segundos: 60
  defasagem_dias: 4
  portao_componentes: "Publicação bloqueada com mais de um componente de escala com máximo positivo; liberação explícita por TRENDS_GOLD_PERMITIR_COMPONENTES"
  filtro_baixo_volume: "Marcado antes de exportar o geoMap; resultado registrado em metadados.json"
  snapshots_anteriores: "Preservados com suas metodologias; não misturar automaticamente com schema 2"
  metodologia_gold_municipal: "participacao_ponderada_v1"
  gold_municipal: "Participação do município nas buscas do estado, ponderada pelo proxy População × PIB, multiplicada pelo total estadual acumulado em sete dias; valor indexado pelo dia final da janela e acumulando sete dias, não diário"
  pesos_municipais: "processamento/pesos_municipais.csv; proxy = População × PIB; PIB dos Municípios 2023 e população do Censo 2022 (IBGE); 78 de 78 municípios com peso"
  tratamento_censura_municipal: "<1 vale 0,5 e célula vazia vale 0, como no original; localidade fora da referência capixaba não entra na ponderação"
```
