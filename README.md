# 🌦️ Lab Airflow + Data Quality — Monitor Climático End-to-End

![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Soda Core](https://img.shields.io/badge/Soda%20Core-Data%20Quality-6366F1?style=for-the-badge)
![Streamlit](https://img.shields.io/badge/Streamlit-Plotly-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-10B981?style=for-the-badge)

Laboratório prático *end-to-end* de **Engenharia de Dados** focado em **containerização, orquestração de workflows e governança via Data Quality (Circuit Breaker)**.

O projeto consome dados meteorológicos e de **qualidade do ar** em tempo real de **30 cidades e municípios brasileiros** (todas as 27 capitais + Campinas, Petrópolis e Niterói) através das APIs públicas da **Open-Meteo** (Forecast + Air Quality + Previsão Horária 24h), aplica contratos declarativos de qualidade de dados com **Soda Core** antes e depois da transformação no **PostgreSQL** (gravando o histórico em `dq_scan_results`), e disponibiliza os indicadores em um **Dashboard Executivo em 4 abas (Streamlit + Plotly)** — 100% containerizado com **Docker Compose**.

---

## 📋 Índice

1. [Contexto e Problema Resolvido](#-1-contexto-e-problema-resolvido)
2. [Arquitetura e Fluxo de Dados](#-2-arquitetura-e-fluxo-de-dados)
3. [Fonte de Dados e Cobertura Geográfica](#-3-fonte-de-dados-e-cobertura-geográfica)
4. [Orquestração com Apache Airflow](#-4-orquestração-com-apache-airflow)
5. [Data Quality & Padrão Circuit Breaker (Soda Core)](#-5-data-quality--padrão-circuit-breaker-soda-core)
6. [Modelagem de Dados e Regras de Negócio (PostgreSQL DW)](#-6-modelagem-de-dados-e-regras-de-negócio-postgresql-dw)
7. [Dashboard Executivo (Streamlit + Plotly)](#-7-dashboard-executivo-streamlit--plotly)
8. [Estrutura de Pastas](#-8-estrutura-de-pastas)
9. [Como Executar Localmente](#-9-como-executar-localmente)
10. [Comandos Úteis e Testes](#-10-comandos-úteis-e-testes)
11. [Troubleshooting](#-11-troubleshooting)
12. [Roadmap e Licença](#-12-roadmap-e-licença)

---

## 🎯 1. Contexto e Problema Resolvido

Em ambientes reais de Engenharia de Dados, falhas silenciosas em APIs externas (valores nulos, temperaturas anômalas, registros duplicados ou queda no volume de linhas) frequentemente contaminam tabelas analíticas e quebram a confiança em dashboards executivos.

Este laboratório implementa uma arquitetura resiliente que resolve esse problema utilizando o padrão **Write-Audit-Publish / Circuit Breaker**:
* Os dados brutos são ingeridos em uma camada isolada (`raw_weather`) e salvos como *snapshots* JSON em `data/raw/`.
* Antes de qualquer transformação para a camada final (`gold_weather_summary`), o **Soda Core** audita os dados contra um contrato YAML.
* **Se qualquer regra falhar, a DAG é interrompida imediatamente**, impedindo que dados corrompidos cheguem ao dashboard.

---

## 🏗️ 2. Arquitetura e Fluxo de Dados

```text
┌─────────────────────────────┐
│  Open-Meteo Public APIs     │  Forecast + Hourly 24h + Air Quality (batch, 30 cidades)
└──────────────┬──────────────┘
               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                Apache Airflow 2.10 (LocalExecutor)                      │
│                Schedule: a cada 30 minutos (*/30 * * * *)               │
│                                                                         │
│  [1] extract_and_load_raw  ──► JSON (data/raw/) + raw_weather/_hourly   │
│                │                                                        │
│                ▼                                                        │
│  [2] dq_check_raw (Soda)   ──► Circuit Breaker + log em dq_scan_results │
│                │                                                        │
│                ▼                                                        │
│  [3] transform_to_gold     ──► Summary + Hourly 24h + History (append)  │
│                │                                                        │
│                ▼                                                        │
│  [4] dq_check_gold (Soda)  ──► Valida Gold + log em dq_scan_results     │
└────────────────────────────────────┬────────────────────────────────────┘
                                     ▼
┌────────────────────────────────────┴────────────────────────────────────┐
│                PostgreSQL 16 — Data Warehouse (:5433)                   │
│  gold_weather_summary · gold_weather_hourly_forecast · history · dq     │
└────────────────────────────────────┬────────────────────────────────────┘
                                     ▼
┌────────────────────────────────────┴────────────────────────────────────┐
│               Dashboard Streamlit + Plotly (:8505)                      │
│  5 abas: Visão Geral · 24h & Histórico · Ar · Impacto & 7d · Soda DQ    │
└─────────────────────────────────────────────────────────────────────────┘
```

### Serviços Containerizados (`docker-compose.yml`)
| Container | Imagem / Build | Porta Exposta | Função |
| :--- | :--- | :---: | :--- |
| `postgres-airflow` | `postgres:16-alpine` | Interna (`5432`) | Banco de metadados interno do Apache Airflow. |
| `postgres-dw` | `postgres:16-alpine` | `5433:5432` | Data Warehouse analítico (`analytics_dw`). Exposto na `5433` para consultas via DBeaver/VS Code. |
| `airflow-init` | `Dockerfile` (custom) | — | Executa `airflow db migrate` e cria o usuário administrador inicial. |
| `airflow-webserver` | `Dockerfile` (custom) | `8080:8080` | Interface web de monitoramento, logs e disparo manual de DAGs. |
| `airflow-scheduler` | `Dockerfile` (custom) | — | Agendador responsável por disparar a DAG no intervalo configurado. |
| `dashboard` | `./dashboard/Dockerfile` | `8505:8505` | Aplicação Streamlit + Plotly em 4 abas lendo diretamente do DW. |

---

## 🌍 3. Fonte de Dados e Cobertura Geográfica

Os dados são extraídos **em lote (batch)** da **Open-Meteo Forecast API** e da **Open-Meteo Air Quality API** (sem necessidade de API Key):
* **Condições atuais:** Temperatura (`°C`), Sensação térmica (`°C`), Umidade relativa (`%`), Precipitação atual (`mm`), Cobertura de nuvens (`%`), Velocidade e rajadas de vento (`km/h`), Pressão atmosférica (`hPa`) e Código meteorológico WMO (traduzido para português).
* **Previsão do dia & horária (24h):** Mínima/máxima (`°C`), Probabilidade máxima e horária de chuva (`%`), Volume previsto (`mm`), Índice UV máximo, Nascer e pôr do sol.
* **Qualidade do Ar:** `US AQI`, `European AQI`, `PM2.5`, `PM10` e `Ozônio` (µg/m³).
* **Previsão de 7 dias & Anomalia Histórica (5 anos):** Open-Meteo `forecast_days=7` + **Open-Meteo Historical Archive API** (`dim_climate_baseline`) para comparar a temperatura/chuva de hoje com a média dos últimos 5 anos (±7 dias).
* **Demografia (IBGE API):** População residente oficial (Censo 2022, `dim_cities_ibge`) para estimar a **população exposta ao risco de chuva**.

### Localidades Monitoradas (30)
| Região | Cidades e Municípios |
| :--- | :--- |
| **Sudeste (7)** | São Paulo (SP), Campinas (SP), Rio de Janeiro (RJ), Petrópolis (RJ), Niterói (RJ), Belo Horizonte (MG), Vitória (ES) |
| **Sul (3)** | Curitiba (PR), Florianópolis (SC), Porto Alegre (RS) |
| **Centro-Oeste (4)** | Brasília (DF), Goiânia (GO), Cuiabá (MT), Campo Grande (MS) |
| **Nordeste (9)** | Salvador (BA), Recife (PE), Fortaleza (CE), São Luís (MA), Natal (RN), João Pessoa (PB), Maceió (AL), Aracaju (SE), Teresina (PI) |
| **Norte (7)** | Manaus (AM), Belém (PA), Porto Velho (RO), Rio Branco (AC), Macapá (AP), Boa Vista (RR), Palmas (TO) |

---

## ⚙️ 4. Orquestração com Apache Airflow

A DAG **`weather_data_quality_pipeline`** (`dags/weather_quality_pipeline.py`) executa 4 tarefas sequenciais com `catchup=False`, `retries=1` e `retry_delay=2 minutos`:

1. **`extract_and_load_raw` (`PythonOperator`):**
   * Consulta a API da Open-Meteo para as 15 coordenadas.
   * Salva um *snapshot* histórico em JSON em `data/raw/weather_YYYYMMDD_HHMMSS.json`.
   * Recria/trunca a tabela `raw_weather` no `postgres-dw` e insere o lote atual.
2. **`dq_check_raw` (`BashOperator`):**
   * Executa `soda scan` usando `soda/checks_raw.yml`.
   * Se alguma checagem falhar, o código de saída diferente de zero interrompe a DAG antes da transformação.
3. **`transform_to_gold` (`PythonOperator`):**
   * Aplica deduplicação (`DISTINCT ON (city)`), calcula classificações de negócio (`will_rain`, `rain_risk`, `thermal_status`) e realiza `UPSERT` (`ON CONFLICT (city) DO UPDATE`) em `gold_weather_summary`.
4. **`dq_check_gold` (`BashOperator`):**
   * Executa `soda scan` usando `soda/checks_gold.yml` para garantir a integridade final antes do consumo pelo BI.

---

## 🛡️ 5. Data Quality & Padrão Circuit Breaker (Soda Core)

Os contratos ficam versionados em YAML na pasta `soda/` e conectados ao Data Warehouse via `soda/configuration.yml`.

### Regras da Camada Raw (`soda/checks_raw.yml`)
| Check | Regra | Objetivo |
| :--- | :--- | :--- |
| Volume | `row_count >= 15` | Garante que todas as 15 localidades foram extraídas. |
| Completude | `missing_count(city, temperature_c, rain_prob_max_pct) = 0` | Bloqueia registros críticos nulos. |
| Validade Física | `temperature_c` entre `-20` e `55` | Detecta anomalias de sensor ou erro de parsing. |
| Percentuais | `humidity_pct` e `rain_prob_max_pct` entre `0` e `100` | Garante domínio percentual válido. |
| Precipitação | `rain_sum_mm` entre `0` e `500` | Evita volumes negativos ou absurdos. |

### Regras da Camada Gold (`soda/checks_gold.yml`)
| Check | Regra | Objetivo |
| :--- | :--- | :--- |
| Volume | `row_count >= 15` | Confirma carga completa na tabela analítica. |
| Unicidade | `duplicate_count(city) = 0` | Garante granularidade de 1 linha por cidade. |
| Domínio | `thermal_status` em `['Frio', 'Agradável', 'Quente', 'Muito Quente']` | Valida categorização térmica. |
| Domínio | `rain_risk` em `['Sem Chuva', 'Baixo', 'Moderado', 'Alto']` | Valida classificação de risco de chuva. |
| Completude | `missing_count(will_rain) = 0` | Garante flag booleana sempre preenchida. |

---

## 🗄️ 6. Modelagem de Dados e Regras de Negócio (PostgreSQL DW)

A tabela final **`gold_weather_summary`** concentra as métricas prontas para consumo analítico com as seguintes regras de negócio aplicadas em SQL:

* **`will_rain` (Booleano):** `TRUE` quando `rain_prob_max_pct >= 50` **OU** `precipitation_now_mm > 0` **OU** `rain_sum_mm >= 1.0`.
* **`rain_risk` (Classificação de Risco):**
  * `Alto`: Probabilidade ≥ 70% ou volume ≥ 10 mm.
  * `Moderado`: Probabilidade ≥ 40% ou volume ≥ 2 mm.
  * `Baixo`: Probabilidade > 0% ou precipitação atual > 0 mm.
  * `Sem Chuva`: Demais casos.
* **`thermal_status` (Conforto Térmico):**
  * `Frio` (< 18 °C) · `Agradável` (18 °C a 25,9 °C) · `Quente` (26 °C a 31,9 °C) · `Muito Quente` (≥ 32 °C).

---

## 📊 7. Dashboard Executivo (Streamlit + Plotly)

O painel (`dashboard/app.py`) foi construído com foco em **UX limpa, tema escuro moderno, formatação numérica PT-BR e alta performance**:

* **Visão Geral:** KPIs, mapa geográfico (`px.scatter_map`), ranking de probabilidade de chuva e tabela completa (incluindo conforto térmico, vento, nuvens, chuva atual e AQI).
* **Previsão 24h & Histórico:** Seletor de cidade com curva horária de temperatura e probabilidade de chuva (`gold_weather_hourly_forecast`) + série histórica registrada pelo pipeline (`gold_weather_history`).
* **Qualidade do Ar & Vento:** KPIs e ranking de `US AQI`, dispersão Vento × Umidade por conforto térmico e tabela de poluentes (`PM2.5`, `PM10`, `Ozônio`, rajadas e pressão).
* **Data Quality (Soda Core):** Painel de observabilidade lendo `dq_scan_results` com taxa de aprovação, contagem por camada/status e histórico detalhado dos checks.
* **Impacto & Tendência (IBGE + 5 anos + 7 dias):** População exposta por nível de risco, anomalia térmica vs. média histórica dos últimos 5 anos e previsão diária de 7 dias por cidade.
* **Alerta Opcional (Webhook):** Defina `ALERT_WEBHOOK_URL` (Discord ou Slack) no ambiente do Airflow para receber notificações automáticas quando o *Circuit Breaker* do Soda Core falhar.
* **Performance & Sincronização:**
  * Cache de consulta (`@st.cache_data(ttl=1800)`) alinhado ao ciclo de **30 minutos** da DAG.
  * **Cronômetro regressivo em JavaScript puro** rodando 100% no navegador indicando o tempo restante para o próximo ciclo da DAG, acompanhado do botão **🔄 Atualizar dados**.

---

## 📁 8. Estrutura de Pastas

```text
lab-airflow-data-quality/
├── dags/
│   └── weather_quality_pipeline.py   # Definição da DAG no Apache Airflow
├── include/
│   └── etl.py                        # Extração Open-Meteo e transformação SQL
├── soda/
│   ├── configuration.yml             # Credenciais de conexão com postgres-dw
│   ├── checks_raw.yml                # Contratos de Data Quality (camada Raw)
│   └── checks_gold.yml               # Contratos de Data Quality (camada Gold)
├── dashboard/
│   ├── Dockerfile                    # Imagem isolada do Streamlit
│   └── app.py                        # Dashboard climático interativo
├── data/
│   └── raw/                          # Snapshots JSON (ignorado no Git)
├── logs/                             # Logs do Airflow (ignorado no Git)
├── plugins/                          # Plugins customizados do Airflow
├── Dockerfile                        # Imagem Airflow 2.10 + Soda Core + libs Python
├── docker-compose.yml                # Orquestração completa dos 6 serviços
├── .env                              # Variáveis de ambiente locais (AIRFLOW_UID)
├── .gitignore
└── README.md
```

---

## 🚀 9. Como Executar Localmente

### Pré-requisitos
* **Docker** e **Docker Compose** instalados e em execução.

### Passo 1 — Clonar o repositório
```bash
git clone https://github.com/Prog-LucasAlves/lab-airflow-data-quality.git
cd lab-airflow-data-quality
```

### Passo 2 — Criar o arquivo `.env`
Na raiz do projeto, crie um arquivo `.env` com:
```env
AIRFLOW_UID=50000
```

### Passo 3 — Subir toda a stack
```bash
docker compose up -d --build
```
*(Na primeira execução, o Docker fará o build da imagem do Airflow com Soda Core e da imagem do Dashboard. Aguarde ~1 minuto para o `airflow-init` concluir as migrações.)*

### Passo 4 — Acessar os serviços
| Serviço | URL / Host | Usuário | Senha |
| :--- | :--- | :--- | :--- |
| **Apache Airflow UI** | `http://localhost:8080` | `admin` | `admin` |
| **Dashboard Streamlit** | `http://localhost:8505` | — | — |
| **PostgreSQL DW** | `localhost:5433` (`analytics_dw`) | `dw_user` | `dw_password` |

### Passo 5 — Ativar a DAG
1. Acesse **`http://localhost:8080`**.
2. Ative o *toggle* da DAG **`weather_data_quality_pipeline`** e clique em **Trigger DAG (▶)** para executar a carga imediata.
3. Aguarde ~15 segundos até as 4 tarefas ficarem verdes e abra **`http://localhost:8505`**.

---

## 🧪 10. Comandos Úteis e Testes

### Consultar a camada Gold direto no terminal
```bash
docker compose exec postgres-dw psql -U dw_user -d analytics_dw -c \
"SELECT city, state, temperature_c, rain_prob_max_pct, rain_risk, thermal_status FROM gold_weather_summary ORDER BY rain_prob_max_pct DESC;"
```

### Testar o Circuit Breaker (Simulação de Falha)
Para validar o bloqueio de dados inválidos, você pode inserir temporariamente uma temperatura fora da faixa permitida (`999°C`) em `raw_weather` e rodar o scan do Soda manualmente:
```bash
docker compose exec airflow-webserver soda scan -d analytics_dw -c /opt/airflow/soda/configuration.yml /opt/airflow/soda/checks_raw.yml
```

### Acompanhar logs em tempo real
```bash
docker compose logs -f airflow-scheduler dashboard
```

### Encerrar os containers
```bash
docker compose down
```
*(Para apagar também os volumes/dados dos bancos, use `docker compose down -v`.)*

---

## 🛠️ 11. Troubleshooting

* **Dashboard exibe aviso de tabela inexistente:** Acontece apenas antes da primeira execução da DAG. Acesse o Airflow (`localhost:8080`), dispare `weather_data_quality_pipeline` e clique em **🔄 Atualizar dados** no painel.
* **Alteração de schema nas tabelas:** Se adicionar novas colunas em `include/etl.py`, remova as tabelas antigas antes da próxima execução:
  ```bash
  docker compose exec postgres-dw psql -U dw_user -d analytics_dw -c "DROP TABLE IF EXISTS raw_weather, gold_weather_summary;"
  ```
* **Conflito de portas (`8080`, `8501` ou `5433`):** Ajuste o mapeamento de portas no `docker-compose.yml` caso já possua outro serviço rodando localmente nessas portas.

---

## 🗺️ 12. Roadmap e Licença

### Próximos Passos
* [x] Criar tabela de série histórica (`gold_weather_history`) para gráficos de evolução temporal de temperatura e chuva.
* [x] Integrar API gratuita de Qualidade do Ar (`Open-Meteo Air Quality`) e Previsão Horária 24h.
* [x] Persistir histórico de scans do Soda Core (`dq_scan_results`) e exibir aba dedicada de observabilidade no dashboard.
* [x] Configurar CI no GitHub Actions para validação de lint (`ruff`), sintaxe Python e YAML do Soda.
* [x] Adicionar alertas automáticos via Webhook (Discord/Slack) opcionais via `ALERT_WEBHOOK_URL` quando o *Circuit Breaker* do Soda Core detectar falha.
* [x] Integrar IBGE API (`dim_cities_ibge`), Open-Meteo Archive (`dim_climate_baseline`) e Previsão de 7 dias (`gold_weather_daily_forecast`) com DAG mensal (`weather_dimensions_refresh`).

### Licença
Este projeto está sob a licença **MIT**. Consulte o arquivo [LICENSE](LICENSE) para mais detalhes.