# 🌦️ Lab Airflow + Data Quality — Monitor Climático End-to-End

![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Soda Core](https://img.shields.io/badge/Soda%20Core-Data%20Quality-6366F1?style=for-the-badge)
![Streamlit](https://img.shields.io/badge/Streamlit-Plotly-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-10B981?style=for-the-badge)

Laboratório prático *end-to-end* de **Engenharia de Dados** focado em **containerização, orquestração de workflows e governança via Data Quality (Circuit Breaker)**.

O projeto consome dados meteorológicos em tempo real de **15 cidades e municípios brasileiros** através da API pública da **Open-Meteo**, aplica contratos declarativos de qualidade de dados com **Soda Core** antes e depois da transformação no **PostgreSQL**, e disponibiliza os indicadores em um **Dashboard Executivo interativo em Streamlit + Plotly** — 100% containerizado com **Docker Compose**.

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
│    Open-Meteo Public API    │  15 capitais e municípios brasileiros
└──────────────┬──────────────┘
               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                Apache Airflow 2.10 (LocalExecutor)                      │
│                Schedule: a cada 15 minutos (*/15 * * * *)               │
│                                                                         │
│  [1] extract_and_load_raw  ──► Snapshot JSON (data/raw/) + raw_weather  │
│                │                                                        │
│                ▼                                                        │
│  [2] dq_check_raw (Soda)   ──► Circuit Breaker (audita raw_weather)     │
│                │                                                        │
│                ▼                                                        │
│  [3] transform_to_gold     ──► Upsert + regras de chuva/conforto        │
│                │                                                        │
│                ▼                                                        │
│  [4] dq_check_gold (Soda)  ──► Valida integridade da camada Gold        │
└────────────────────────────────────┬────────────────────────────────────┘
                                     ▼
┌────────────────────────────────────┴────────────────────────────────────┐
│                PostgreSQL 16 — Data Warehouse (:5433)                   │
│             raw_weather  ───►  gold_weather_summary                     │
└────────────────────────────────────┬────────────────────────────────────┘
                                     ▼
┌────────────────────────────────────┴────────────────────────────────────┐
│               Dashboard Streamlit + Plotly (:8501)                      │
│   Mapa Geográfico · KPIs · Filtros · Cache 15m · Timer Regressivo JS    │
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
| `dashboard` | `./dashboard/Dockerfile` | `8501:8501` | Aplicação Streamlit + Plotly lendo diretamente de `gold_weather_summary`. |

---

## 🌍 3. Fonte de Dados e Cobertura Geográfica

Os dados são extraídos da **Open-Meteo Forecast API** (sem necessidade de API Key), consultando variáveis instantâneas (`current`) e previsões diárias (`daily`):
* **Condições atuais:** Temperatura (`°C`), Sensação térmica (`°C`), Umidade relativa (`%`), Precipitação atual (`mm`), Cobertura de nuvens (`%`), Velocidade do vento (`km/h`) e Código meteorológico WMO (traduzido para português).
* **Previsão do dia:** Temperatura mínima e máxima (`°C`), Probabilidade máxima de chuva (`%`), Volume acumulado previsto (`mm`) e Índice UV máximo.

### Localidades Monitoradas (15)
| Região | Cidades e Municípios |
| :--- | :--- |
| **Sudeste** | São Paulo (SP), Campinas (SP), Rio de Janeiro (RJ), Petrópolis (RJ), Niterói (RJ), Belo Horizonte (MG), Vitória (ES) |
| **Sul** | Curitiba (PR), Florianópolis (SC), Porto Alegre (RS) |
| **Centro-Oeste** | Brasília (DF), Goiânia (GO) |
| **Nordeste** | Salvador (BA), Recife (PE) |
| **Norte** | Manaus (AM) |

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

* **KPIs em Cards Customizados:** Localidades monitoradas, contagem com previsão de chuva, temperatura/sensação térmica média e cidade com maior risco de chuva no momento.
* **Mapa Geográfico Interativo:** Construído com `px.scatter_map` (`carto-darkmatter`), dimensionando os marcadores pela probabilidade de chuva e colorindo por nível de risco.
* **Ranking de Probabilidade:** Gráfico de barras horizontais ordenado por risco de chuva.
* **Tabela Detalhada:** Visão completa por cidade com condição traduzida, mínima/máxima, umidade e índice UV.
* **Performance & Sincronização:**
  * Cache de consulta (`@st.cache_data(ttl=900)`) alinhado ao ciclo de 15 minutos da DAG.
  * **Cronômetro regressivo em JavaScript puro** rodando 100% no navegador (zero carga no servidor) indicando o tempo restante para o próximo ciclo da DAG, acompanhado do botão **🔄 Atualizar dados** para limpar o cache sob demanda.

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
| **Dashboard Streamlit** | `http://localhost:8501` | — | — |
| **PostgreSQL DW** | `localhost:5433` (`analytics_dw`) | `dw_user` | `dw_password` |

### Passo 5 — Ativar a DAG
1. Acesse **`http://localhost:8080`**.
2. Ative o *toggle* da DAG **`weather_data_quality_pipeline`** e clique em **Trigger DAG (▶)** para executar a carga imediata.
3. Aguarde ~15 segundos até as 4 tarefas ficarem verdes e abra **`http://localhost:8501`**.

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
* [ ] Criar tabela de série histórica (`gold_weather_history`) para gráficos de evolução temporal de temperatura e chuva.
* [ ] Adicionar alertas automáticos via Webhook (Discord/Telegram) quando o *Circuit Breaker* do Soda Core detectar falha.
* [ ] Configurar CI no GitHub Actions para validação de lint (`ruff`) e testes unitários da DAG.

### Licença
Este projeto está sob a licença **MIT**. Consulte o arquivo [LICENSE](LICENSE) para mais detalhes.