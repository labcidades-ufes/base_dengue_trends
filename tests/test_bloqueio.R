# Os scripts de etapa so processam uma janela com DENGUE_MODO=janela.
Sys.setenv(DENGUE_MODO = "janela")
# Bloqueio de downloads: exclusao mutua e recuperacao de bloqueio orfao.
# Avalia o script real sem a chamada final a main(), como em coleta_fixture.R.
# Nao aciona Selenium, rede ou MinIO.
Sys.setenv(TRENDS_LOCK_TTL_SEG = "60")
expressoes <- parse("/app/coleta_trends.R")
for (e in expressoes[-length(expressoes)]) eval(e, envir = globalenv())

falha <- function(f) stopifnot(inherits(tryCatch({f(); NULL}, error = identity), "error"))
lock <- file.path(tempdir(), paste0("lock_", as.integer(stats::runif(1, 1, 1e8))))

stopifnot(isTRUE(adquirir_bloqueio(lock)), dir.exists(lock),
          file.exists(file.path(lock, "criado_em.txt")))

# Bloqueio recente pertence a outra coleta: nao pode ser assumido.
falha(function() adquirir_bloqueio(lock))

# Bloqueio mais velho que o TTL e de um container interrompido.
Sys.setFileTime(file.path(lock, "criado_em.txt"), Sys.time() - 120)
stopifnot(isTRUE(adquirir_bloqueio(lock)), dir.exists(lock))

# Depois de liberado, a proxima coleta assume normalmente.
unlink(lock, recursive = TRUE)
stopifnot(!dir.exists(lock), isTRUE(adquirir_bloqueio(lock)))
unlink(lock, recursive = TRUE)

# Bloqueio sem registro de horario usa a data do proprio diretorio.
dir.create(lock)
falha(function() adquirir_bloqueio(lock))
Sys.setFileTime(lock, Sys.time() - 120)
stopifnot(isTRUE(adquirir_bloqueio(lock)))
unlink(lock, recursive = TRUE)

cat("TESTES_BLOQUEIO_OK\n")
