#!/bin/bash
# Sobe o geckodriver local e executa o lote de coleta.
#
# O navegador vive dentro desta imagem, entao nao ha servico a alcancar na rede
# nem volume a montar. O geckodriver escuta apenas em 127.0.0.1.
#
# TRENDS_XVFB=true roda o geckodriver sob um servidor X virtual, reproduzindo o
# caminho de renderizacao da imagem do Selenium. Use se o headless puro nao
# renderizar os widgets do Trends.
set -u

PORTA="${TRENDS_GECKODRIVER_PORTA:-4444}"

if [ "${TRENDS_XVFB:-false}" = "true" ]; then
  echo "[coleta] geckodriver sob Xvfb na porta ${PORTA}"
  xvfb-run -a --server-args="-screen 0 1920x1080x24" \
    geckodriver --port "${PORTA}" --host 127.0.0.1 --log warn &
else
  echo "[coleta] geckodriver headless na porta ${PORTA}"
  geckodriver --port "${PORTA}" --host 127.0.0.1 --log warn &
fi
GECKO_PID=$!

for _ in $(seq 1 30); do
  if wget -q -O /dev/null "http://127.0.0.1:${PORTA}/status" 2>/dev/null; then
    echo "[coleta] geckodriver no ar"
    break
  fi
  sleep 1
done

Rscript /app/coleta_trends.R
CODIGO=$?

kill "${GECKO_PID}" 2>/dev/null
wait "${GECKO_PID}" 2>/dev/null
exit "${CODIGO}"
