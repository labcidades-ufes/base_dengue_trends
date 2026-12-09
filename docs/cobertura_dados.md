# Cobertura dos dados do Trends: o que existe, desde quando e onde há lacunas

Levantamento de 25/11/2026 sobre os dados publicados (Silver e Gold). Os scripts que
geraram os números estão em `tests/diagnosticos/`; a lista dos 78 municípios está em
`municipios_buscas.csv` (nesta pasta).

## 1. Buscas no Google Trends

**Estado.** Série diária de 25/11/2010 a 14/11/2026, 48 janelas de 240 dias com um único
componente de escala. No painel semanal, 833 de 836 semanas têm buscas; as três sem busca
estão na ponta final, por causa da defasagem de quatro dias da coleta.

**Municípios: só a partir de 07/01/2024.** O mapa geográfico do Google (`geoMap`) descreve o
interesse relativo entre localidades dentro da janela consultada. As janelas de 2010 a 2023
têm 240 dias (uma a três por ano), então o mapa delas é um agregado de oito meses e não
permite série semanal por município. Janelas de sete dias existem só desde 2024: 332 em
2024, 338 em 2025 e 274 em 2026. A Gold municipal (`participacao_ponderada_v1`) usa
apenas essas janelas e cobre 07/01/2024 a 14/11/2026 (940 dias, 51 municípios).
Dentro desse período faltam 15 semanas em todos os 51 municípios, que aparecem como
interrupção na curva.

**Quem não tem série municipal (27 de 78).**

- *Nunca aparecem no mapa do Google em nenhuma janela (25).* Água Doce do Norte, Águia
  Branca, Alto Rio Novo, Apiacá, Bom Jesus do Norte, Brejetuba, Cariacica, Divino de São
  Lourenço, Dores do Rio Preto, Governador Lindenberg, Ibitirama, Itarana, João Neiva, Laranja
  da Terra, Marechal Floriano, Marilândia, Mucurici, Pancas, Rio Bananal, Rio Novo do Sul,
  São Domingos do Norte, São José do Calçado, São Roque do Canaã, Vargem Alta e Vila Pavão.
  O Google só devolve localidades com volume mínimo de busca; a maioria é de município
  pequeno. **Cariacica é exceção**: município grande, mas o Google não o devolve em nenhuma janela, de nenhuma largura. A varredura dos nomes do mapa de 25/11/2026 não achou variação de grafia nem agregação com outra localidade. Ficam sem correspondência quatro nomes do mapa (Itaipava, Bom Jesus do Itabapoana, Espera Feliz e Sapucaia), que são localidades de outros estados ou distritos; Itaipava pode ser distrito de Itapemirim e não foi mapeado por falta de confirmação. Não há como corrigir isso na base: o dado não existe na fonte.
- *Aparecem no mapa, mas sem série final (2).* Pedro Canário (17 janelas de largura
  qualquer, nenhuma de sete dias) e Pinheiros (14 janelas de sete dias, todas com índice
  zero ou censurado). A Gold municipal descarta municípios com todos os valores zero.

**Para ter série municipal antes de 2024** é preciso coletar janelas de sete dias retroativas, sem sobreposição (passo 7): 675 janelas de 28/11/2010 a 04/11/2023, em 22 blocos de até 32 semanas. O piloto de 25/11/2026 (oito semanas, 05/11 a 30/12/2023) coletou 8 de 8 janelas em cerca de 17 minutos, com duas recusas do Google recuperadas pela própria coleta, e estendeu a Gold municipal para começar em 11/11/2023. A série estadual passa a vir só das janelas de 240 dias quando o lote é semanal, porque semanas soltas não se encadeiam. A rodada completa leva perto de 24 horas de coleta e está pendente (ver `PENDENCIAS.md`).

## 1B. Varredura de presença municipal (2011 a 2026)

O Google só lista municípios no mapa de uma janela de sete dias quando há volume mínimo de
busca. Uma varredura das 829 semanas de 2011-01-02 em diante (arquivo
`tests/diagnosticos/varredura_presenca_municipal.csv`) contou, por semana, quantos municípios
o Google devolveu. Por ano: semanas com ao menos um município / mediana de municípios por
semana com listagem.

| Ano | Semanas com ≥1 município | Semanas com ≥5 | Mediana de municípios (semanas com ≥1) |
|---|---:|---:|---:|
| 2011 | 0 | 0 | 0 |
| 2012 | 1 | 0 | 0 |
| 2013 | 8 | 0 | 0 |
| 2014 | 51 | 4 | 2 |
| 2015 | 52 | 25 | 4 |
| 2016 | 40 | 11 | 1,5 |
| 2017 | 53 | 23 | 4 |
| 2018 | 51 | 27 | 5 |
| 2019 | 52 | 45 | 8 |
| 2020 | 52 | 41 | 8,5 |
| 2021 | 52 | 23 | 4 |
| 2022 | 52 | 47 | 7 |
| 2023 | 53 | 53 | 13 |
| 2024 | 51 | 49 | 12 |
| 2025 | 50 | 45 | 7 |
| 2026 (46 semanas) | 46 | 41 | 7 |

Decisão operacional (08/12/2026): a coleta municipal retroativa usa só as semanas com ao menos
um município listado, pela chave `semanas` do disparo (domingos, em blocos de até 32, pausa de
60 s). As semanas sem listagem não são coletadas: no painel, o município aparece como "não
listado pelo Google", nunca como zero. Ordem de coleta: 2019–2022, depois 2023 em diante,
depois 2014–2018; 2011–2013 têm só nove semanas com um município. O primeiro semestre de 2016
tem um buraco de listagem, que deve ser lido como limite da fonte.

## 2. Início em 2011 e mudanças de medição do Google

**Início da base: 2011-01-01.** O gráfico do Google Trends para o ES anota que "uma melhoria
para nossa atribuição geográfica foi aplicada a partir de 1 de jan. de 2011". A FAQ do Google
de 2011 dizia que a melhoria foi lançada em 12/07/2011, aplicada retroativamente desde 1º/01/2011,
e que pode aparecer como descontinuidade na linha de tendência. Por decisão de 01/12/2026, a base
começa nessa data: a janela que cruzava 2011 e o SINAN de 2000 a 2010 foram apagados, e a coleta e
a Gold recusam datas anteriores.

**2016-01-01 e 2022-01-01.** O Google anota "uma melhoria no nosso sistema de coleta de dados",
sem documentação técnica pública. A de 2016 foi aplicada retroativamente durante 2017 (Ertl,
2018). Em outras regiões aparece também 2017-01-01, que não consta no gráfico do ES. A série não
é corrigida; a coluna `regime_google` marca `2011_2015`, `2016_2021` ou `2022_atual`.

**Teste de quebra.** Uma única consulta mensal no Trends (ES, pesquisa na web, 2011-01-01 até
hoje) com "Dengue" e termos de controle sem sazonalidade epidêmica põe todos na mesma escala.
Uma mudança do Google desloca todos os termos na mesma data; uma epidemia mexe só em "Dengue".
O teste compara o nível dos controles e o piso de "Dengue" fora de surtos nos 12 meses antes e
depois de cada data, e só sugere correção se o degrau aparecer nos controles. Script:
`tests/diagnosticos/teste_quebra_google.R`; arquivo de entrada e resultado ficam na mesma pasta.

**Resultado (01/12/2026).** Consulta mensal de 01/2011 a 11/2026 com "dengue", "previsão do
tempo" e "receita" (`tests/diagnosticos/trends_controle.csv`). Em 2016, "previsão do tempo"
dobrou (+105% contra +15% num ano comum; p ≈ 0,09), mas "receita" ficou estável (−5% contra
−4%; p ≈ 0,82): os controles não se movem juntos, e a alta de "previsão do tempo" segue a
tendência de crescimento que esse termo já tinha de 2012 a 2019. Em 2022 nenhum controle sai do
normal (+1% e +2%; p ≈ 0,73 e 0,36). Conclusão: sem evidência, em resolução mensal no ES, de
degrau comum nas datas de 2016 e 2022; a série segue sem correção e `regime_google` fica como
marcação. Limite: nessa consulta "dengue" fica entre 0 e 13 (a escala é dominada por "previsão
do tempo"), então o piso de "dengue" fora de surtos não tem resolução para teste próprio.
