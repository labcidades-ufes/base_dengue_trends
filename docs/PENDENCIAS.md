# Pendências e decisões

## Decisões em aberto

| Item | Situação |
|---|---|
| Início da base | Decidido em 01/12/2026: 2011-01-01 (melhoria de atribuição geográfica do Google, retroativa) |
| Separação de bases | Decidido em 08/12/2026: `base_dengue` virou `base_dengue_trends` e `base_dengue_casos`, dois DAGs e dois repositórios. Dados copiados para os novos prefixos; os antigos ficam até confirmação |
| Buscas municipais antes de 2024 | Coleta só das semanas em que o Google lista ao menos um município (varredura em `cobertura_dados.md`), em blocos de até 32 semanas com pausa de 60 s; ordem 2019–2022, 2023 em diante, 2014–2018. Pendente |
| Indicador de qualidade por semana | Gold e painel devem mostrar quantos municípios o Google listou na semana e marcar "não listado pelo Google" em vez de zero. Pendente |
| Mudanças de medição do Google | Decidido em 01/12/2026: não corrigir; marcar `regime_google`. Redação oficial do Google para as notas de 2016 e 2022 a confirmar |
| Ano da safra do PIB | PIB dos Municípios 2023 e população do Censo 2022 (IBGE) |
| Municípios sem buscas | 27 de 78 sem série municipal; Cariacica não é devolvida pelo Google em nenhuma janela. Quatro nomes do mapa sem correspondência (Itaipava, Bom Jesus do Itabapoana, Espera Feliz, Sapucaia) |
| Limpeza de dados antigos | Autorizada em 09/12/2026. A pasta antiga `dags/base_dengue` foi removida do repositório local; os prefixos `base_dengue/` do MinIO saem com `tests/manutencao/apagar_base_dengue_antiga.R`, que só apaga o que tem cópia idêntica nas bases novas |

## Admissão no datalake

1. Curador, contato e destinatário de alerta a definir; `owner=labcidades` é provisório.
2. A convenção `<camada>/<dominio>/<conteudo>_<AAAAMMDD>.parquet` vale para as cópias planas; a Bronze preserva CSV/JSON e partições por janela e execução (desvio de G-6.3 a aceitar).
3. Classificação interna, condições de uso do Google e licença do código original a confirmar.
4. Credenciais vêm das variáveis `MINIO_*`; cofre, conta nominal, políticas por prefixo e canal de alerta a definir.
5. Repositório próprio e registro como submódulo.

## Limitações conhecidas

- A Gold relê toda a Silver a cada execução, então um único objeto reprovado bloqueia o snapshot.
- `codigo_ibge` na referência municipal ainda não consome `base_municipios_brasil`.
- A coleta depende da interface externa do Google.

- [ ] Série estadual: a rotina diária coleta janelas de sete dias, que alimentam só o recorte municipal. A Gold estadual vem das janelas mais largas do acervo (240 dias) e avançava apenas quando uma janela larga nova era coletada (terminava em 2026-11-14). A DAG `base_dengue_trends_estadual` (mensal, pausada) foi criada para isso; falta rodá-la uma vez à mão, conferir que a Gold liga a janela nova ao acervo e despausar.
- [ ] Emendas frágeis entre janelas largas (poucos pares positivos: 2011-11, 2013-07, 2014-07, 2014-11, 2018-06). Avaliar recoleta com `passo_dias` menor nesses trechos antes de usar 2011–2014 em análises de correlação.

## Depois da entrega

- [ ] Trocar `controle/minio_compartilhado.R` pelas funções do `utils.R` do datalake. Não feito de propósito: `minio_compartilhado.R` traz a publicação plana (G-6.3), o `ultima_versao.json` e a leitura com MD5 que o `utils.R` não tem; a troca exige antes levar essas funções para o `utils.R`.
- [ ] Consumir a Silver de `base_municipios_brasil` no lugar de `municipios_ibge.csv`.
- [x] `painel_dengue`: base própria criada; consome a Gold de `base_dengue_trends` e a de `base_dengue_casos` e calcula a defasagem entre buscas e casos.

## Admissão em produção (checklist da wiki)

Curador com contato e data, duas pessoas aptas a operar, aceitação do desvio de G-6.3, destinatário de alerta testado (G-13.1), duas execuções completas em homologação e reconstrução limpa por `make build-dags`.
