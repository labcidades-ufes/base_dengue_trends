ARG BASE_IMAGE=utils-r_duckdb:4.6.1-1
FROM ${BASE_IMAGE}
WORKDIR /app
# Usa o repositorio e snapshot configurados na imagem original do datalake.
RUN Rscript -e "p <- c('httr','aws.s3','jsonlite','DBI','duckdb'); f <- setdiff(p, rownames(installed.packages())); if (length(f)) install.packages(f); stopifnot(all(p %in% rownames(installed.packages())))"
COPY dags/base_dengue_trends/processamento/processamento_trends.R /app/processamento_trends.R
COPY dags/base_dengue_trends/processamento/metodologia_estadual.R /app/metodologia_estadual.R
COPY dags/base_dengue_trends/processamento/metodologia_municipal.R /app/metodologia_municipal.R
COPY dags/base_dengue_trends/processamento/pesos_municipais.csv /app/pesos_municipais.csv
COPY dags/base_dengue_trends/controle/ /controle/
COPY dags/base_dengue_trends/controle/minio_compartilhado.R /app/minio_compartilhado.R
RUN Rscript -e "for (f in list.files('/app', pattern='[.]R$', full.names=TRUE)) parse(f); for (f in list.files('/controle', pattern='[.]R$', full.names=TRUE)) parse(f)"
CMD ["Rscript", "--vanilla", "/app/processamento_trends.R"]
