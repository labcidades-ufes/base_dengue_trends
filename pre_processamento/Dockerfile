ARG BASE_IMAGE=utils-r_duckdb:4.6.1-1
FROM ${BASE_IMAGE}
WORKDIR /app
# Usa o repositorio e snapshot configurados na imagem original do datalake.
RUN Rscript -e "p <- c('httr','aws.s3','jsonlite','DBI','duckdb'); f <- setdiff(p, rownames(installed.packages())); if (length(f)) install.packages(f); stopifnot(all(p %in% rownames(installed.packages())))"
COPY dags/base_dengue_trends/pre_processamento/pre_processamento_trends.R /app/pre_processamento_trends.R
COPY dags/base_dengue_trends/controle/ /controle/
COPY dags/base_dengue_trends/controle/minio_compartilhado.R /app/minio_compartilhado.R
COPY dags/base_dengue_trends/pre_processamento/municipios.csv /app/municipios.csv
RUN Rscript -e "for (f in list.files('/app', pattern='[.]R$', full.names=TRUE)) parse(f); for (f in list.files('/controle', pattern='[.]R$', full.names=TRUE)) parse(f)"
CMD ["Rscript", "--vanilla", "/app/pre_processamento_trends.R"]
