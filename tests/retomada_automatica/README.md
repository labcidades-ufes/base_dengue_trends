# Testes da retomada automatica Silver

`test_retomada_automatica.R` executa nove cenarios em um MinIO descartavel: duas interrupcoes SIGKILL, Silver ausente, arquivo de qualidade com horario de auditoria diferente, divergencia geografica, diferenca numerica de 1e-10, Parquet corrompido, arquivo desconhecido e conjunto completo com qualidade invalida.

Os helpers precisam ser montados juntos em `/tests`, com uma pasta de evidencias gravavel em `/evidence`. O cliente deve usar uma rede Docker interna exclusiva, sem acesso ao MinIO ou Selenium de producao. O servidor deve ter credenciais aleatorias e bucket exclusivo; nao montar o arquivo real de segredos no cliente funcional.

O guard exige `MINIO_ENDPOINT`, `MINIO_BUCKET`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `RECUP_EXPECTED_ENDPOINT`, `RECUP_EXPECTED_BUCKET`, `RECUP_EXPECTED_ACCESS`, `RECUP_EXPECTED_SECRET`, `RECUP_PROD_ENDPOINT` e `RECUP_PROD_BUCKET`. Os valores efetivos precisam corresponder ao ambiente de teste e diferir do endpoint/bucket de producao.

Os scripts da versao sob teste devem ser os mesmos presentes em `/controle`, `/app/minio_compartilhado.R`, `/app/pre_processamento_trends.R` e `/app/municipios.csv`. Utilize as imagens reconstruidas ou monte esses arquivos somente para leitura.

Nao execute este teste apontando para um bucket com dados reais. Ele so cria fixtures apos comprovar o isolamento e exige um bucket inicialmente vazio. A exclusao de containers/rede deve se limitar aos recursos descartaveis criados para a rodada. O teste nao apaga objetos para simular a retomada: mata somente o subprocesso R e preserva os arquivos publicados.

As referencias Parquet negativas sao geradas localmente pelo pre-processamento com publicacao substituida apenas no helper de fixture. A recuperacao e os bloqueios sao executados pelo pre-processamento real. `interromper_publicacao.R` instrumenta somente o subprocesso de teste, sem editar o codigo da DAG.

## Retomada automatica de Silver incompleta

A partir desta alteracao, uma janela com Bronze validada e Silver incompleta pode retornar `PROCESSAR_SILVER`. O lote preserva o identificador original, incluindo caracteres legados, e executa o pre-processamento. A etapa de coleta reutiliza a Bronze, sem consultar Selenium.

Se houver mais de uma Bronze valida e nenhuma Silver concluida, o controle prioriza uma execucao que ja tenha Silver incompleta. Isso evita abandonar os arquivos parciais ao selecionar uma Bronze mais nova. Havendo varias candidatas incompletas, permanece a ordenacao decrescente dos IDs dentro desse grupo.

Antes de qualquer upload Silver, o pre-processamento gera os tres Parquet esperados e confere **todos** os objetos existentes no prefixo da execucao. Cada objeto precisa ter bytes identicos ou conter exatamente a mesma tabela: esquema, tipos, ordem e valores. Nao ha tolerancia numerica. A unica excecao continua sendo `processamento_utc` em `qualidade_dados.parquet`, que registra o horario da tentativa. Esse campo nao e regravado no objeto remoto reutilizado.

Se todos os existentes forem equivalentes, eles permanecem intactos e somente os ausentes sao publicados. Uma divergencia, um Parquet ilegivel ou um arquivo inesperado interrompe a etapa antes de preencher qualquer lacuna. A verificacao de equivalencia se repete para cada objeto ja existente no momento da publicacao.

Uma Silver com os tres arquivos presentes, mas com registro de qualidade inconsistente, continua bloqueada para inspecao. Bronze sem validacao tambem continua bloqueada. Nenhum caminho de retomada apaga ou substitui objetos divergentes.

Mensagens de diagnostico:

- `SILVER_PREFLIGHT_OK`: conjunto de objetos existentes conferido antes de publicar.
- `SILVER_REUTILIZADA`: objeto equivalente preservado.
- `SOBRESCRITA_BLOQUEADA_SILVER`: conteudo divergente ou ilegivel; nenhuma lacuna e preenchida nessa tentativa.
- `ARQUIVOS_SILVER_INESPERADOS`: prefixo contem nomes fora dos tres arquivos previstos.

O JSON de controle acrescenta `execucoes_silver_incompletas`, sem remover os campos anteriores. Nao ha alteracao nos esquemas Parquet, nos criterios estatisticos Gold, no utils compartilhado nem nas tres tarefas Airflow.

O fluxo assume execucao serial por janela/ID, conforme `max_active_runs=1` da DAG. Esta alteracao nao fornece uma trava distribuida para escritores externos concorrentes. Depois de instalar os arquivos, reconstrua as imagens de coleta e pre-processamento, pois ambas incluem o controlador incremental. Nao e necessario consultar ou alterar dados de producao para instalar o codigo.
