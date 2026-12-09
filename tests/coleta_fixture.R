# Os scripts de etapa so processam uma janela com DENGUE_MODO=janela.
Sys.setenv(DENGUE_MODO = "janela")
# Substitui apenas a aquisicao Selenium por CSVs sinteticos.
# Publicacao, validacao, lock e metadados usam o script real.
expressoes <- parse("/app/coleta_trends.R")
for (e in expressoes[-length(expressoes)]) eval(e, envir = globalenv())
coletar_csvs_com_recuperacao <- function() {
  writeLines(c("Categoria: Todas as categorias", "", "Dia,Dengue",
    paste(seq(DATA_INICIO, DATA_FIM, by = "day"), c(10,20,30,40,50,60,70), sep = ",")),
    file.path(PASTA_DOWNLOADS, "multiTimeline.csv"))
  writeLines(c("Categoria: Todas as categorias", "", "Cidade,Dengue",
    "Serra,100", "Vitoria,0", "Vila Velha,<1", "Localidade sem referencia,"),
    file.path(PASTA_DOWNLOADS, "geoMap.csv"))
}
main()
