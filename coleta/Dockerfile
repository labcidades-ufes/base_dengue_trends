ARG BASE_IMAGE=utils-r_duckdb:4.6.1-1
FROM ${BASE_IMAGE}
WORKDIR /app
# Usa o repositorio e snapshot configurados na imagem original do datalake.
RUN Rscript -e "p <- c('httr','aws.s3','jsonlite','DBI','duckdb'); f <- setdiff(p, rownames(installed.packages())); if (length(f)) install.packages(f); stopifnot(all(p %in% rownames(installed.packages())))"

# ------------------------------------------------------------------
# Navegador dentro da imagem.
#
# A coleta dirige a pagina do Google Trends porque nao ha API que entregue
# interesse por municipio. O navegador vive aqui, e nao como servico do stack,
# para a base nao exigir servico, volume ou variavel nova do datalake.
#
# A imagem base e Ubuntu, onde "apt install firefox" instala um atalho para o
# snap, que nao funciona em container. O repositorio oficial da Mozilla e a
# forma documentada de obter o Firefox em Ubuntu sem snap.
# ------------------------------------------------------------------
RUN apt-get update && apt-get install -y --no-install-recommends \
        wget ca-certificates xvfb && \
    install -d -m 0755 /etc/apt/keyrings && \
    wget -qO /etc/apt/keyrings/packages.mozilla.org.asc \
        https://packages.mozilla.org/apt/repo-signing-key.gpg && \
    echo "deb [signed-by=/etc/apt/keyrings/packages.mozilla.org.asc] https://packages.mozilla.org/apt mozilla main" \
        > /etc/apt/sources.list.d/mozilla.list && \
    printf 'Package: *\nPin: origin packages.mozilla.org\nPin-Priority: 1000\n' \
        > /etc/apt/preferences.d/mozilla && \
    apt-get update && apt-get install -y --no-install-recommends firefox && \
    rm -rf /var/lib/apt/lists/*

# O geckodriver atende o mesmo protocolo W3C que a coleta ja usava com o
# Selenium, entao o codigo R nao muda de protocolo. Sem versao fixada pega o
# ultimo release, porque o Firefox da Mozilla e recente e um geckodriver
# antigo quebra com ele. Para fixar: --build-arg GECKODRIVER=0.34.0
ARG GECKODRIVER=""
RUN set -eux; \
    v="${GECKODRIVER}"; \
    if [ -z "$v" ]; then \
      v="$(wget -qO- https://api.github.com/repos/mozilla/geckodriver/releases/latest \
           | sed -n 's/.*"tag_name"[ :]*"v\([^"]*\)".*/\1/p' | head -1)"; \
    fi; \
    [ -n "$v" ] || v=0.34.0; \
    wget -qO /tmp/gd.tar.gz \
      "https://github.com/mozilla/geckodriver/releases/download/v${v}/geckodriver-v${v}-linux64.tar.gz"; \
    tar -xzf /tmp/gd.tar.gz -C /usr/local/bin; \
    rm /tmp/gd.tar.gz; \
    geckodriver --version; firefox --version

# Perfil embutido: apenas preferencias de download e idioma. Nao ha cookies,
# conta ou estado de navegacao na imagem.
RUN mkdir -p /perfil /downloads /resultados && \
    printf 'user_pref("browser.download.folderList", 2);\nuser_pref("browser.download.dir", "/downloads");\nuser_pref("browser.download.useDownloadDir", true);\nuser_pref("browser.helperApps.neverAsk.saveToDisk", "text/csv,application/csv,application/octet-stream,text/comma-separated-values");\nuser_pref("browser.shell.checkDefaultBrowser", false);\nuser_pref("intl.accept_languages", "pt-BR,pt");\n' \
        > /perfil/user.js

# O Firefox nao roda bem como root; a imagem oficial do Selenium tambem usa
# um usuario comum pelo mesmo motivo.
RUN useradd -m -u 1200 coleta

COPY dags/base_dengue_trends/coleta/coleta_trends.R /app/coleta_trends.R
COPY dags/base_dengue_trends/controle/ /controle/
COPY dags/base_dengue_trends/controle/minio_compartilhado.R /app/minio_compartilhado.R
COPY dags/base_dengue_trends/coleta/iniciar_coleta.sh /app/iniciar_coleta.sh
RUN Rscript -e "for (f in list.files('/app', pattern='[.]R$', full.names=TRUE)) parse(f); for (f in list.files('/controle', pattern='[.]R$', full.names=TRUE)) parse(f)" && \
    chmod +x /app/iniciar_coleta.sh && \
    chown -R coleta:coleta /app /controle /perfil /downloads /resultados

USER coleta
CMD ["/app/iniciar_coleta.sh"]
