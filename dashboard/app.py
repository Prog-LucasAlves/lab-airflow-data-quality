import os
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st
import streamlit.components.v1 as components

st.set_page_config(
    page_title="Monitor Climático — Airflow + Soda",
    page_icon="🌦️",
    layout="wide",
)

st.markdown("""
<style>
    .stApp { background-color: #0B0F19; color: #F3F4F6; }
    .block-container { padding-top: 1.75rem; max-width: 1420px; }
    .kpi-card {
        background: #111827; border: 1px solid #1F2937;
        border-radius: 12px; padding: 1rem 1.15rem;
        height: 100%;
    }
    .kpi-label {
        font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.04em;
        color: #9CA3AF; font-weight: 600;
    }
    .kpi-value {
        font-size: clamp(1.25rem, 1.8vw, 1.65rem);
        font-weight: 700; color: #F9FAFB; margin: 0.35rem 0;
        white-space: nowrap;
    }
    .kpi-sub { font-size: 0.78rem; color: #9CA3AF; }
</style>
""", unsafe_allow_html=True)


def fmt_dec(val, casas=1):
    if pd.isna(val):
        return "—"
    return f"{float(val):,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def kpi_card(label, value, sub):
    st.markdown(
        f'<div class="kpi-card"><div class="kpi-label">{label}</div>'
        f'<div class="kpi-value">{value}</div><div class="kpi-sub">{sub}</div></div>',
        unsafe_allow_html=True,
    )


def get_next_cron_30m_ms() -> int:
    """Calcula o próximo marco de 30 minutos (:00 ou :30) em milissegundos."""
    now_utc = datetime.now(timezone.utc)
    next_min = ((now_utc.minute // 30) + 1) * 30
    if next_min == 60:
        next_run = now_utc.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    else:
        next_run = now_utc.replace(minute=next_min, second=0, microsecond=0)
    return int(next_run.timestamp() * 1000)


def _get_conn():
    return psycopg2.connect(
        host=os.getenv("DW_HOST", "postgres-dw"),
        port=int(os.getenv("DW_PORT", "5432")),
        dbname=os.getenv("DW_NAME", "analytics_dw"),
        user=os.getenv("DW_USER", "dw_user"),
        password=os.getenv("DW_PASSWORD", "dw_password"),
    )


def _safe_read(conn, query: str) -> pd.DataFrame:
    try:
        return pd.read_sql(query, conn)
    except Exception:
        conn.rollback()
        return pd.DataFrame()


@st.cache_data(ttl=1800)
def load_all_data():
    conn = _get_conn()
    try:
        summary = pd.read_sql(
            "SELECT * FROM gold_weather_summary ORDER BY rain_prob_max_pct DESC, temperature_c DESC",
            conn,
        )
        hourly = _safe_read(
            conn,
            "SELECT * FROM gold_weather_hourly_forecast ORDER BY city, forecast_time",
        )
        daily = _safe_read(
            conn,
            "SELECT * FROM gold_weather_daily_forecast ORDER BY city, forecast_date",
        )
        history = _safe_read(
            conn,
            "SELECT * FROM gold_weather_history ORDER BY recorded_at DESC, city LIMIT 5000",
        )
        dq = _safe_read(
            conn,
            "SELECT * FROM dq_scan_results ORDER BY scan_time DESC, id DESC LIMIT 1000",
        )
        return summary, hourly, daily, history, dq
    finally:
        conn.close()


try:
    df, df_hourly, df_daily, df_history, df_dq = load_all_data()
except Exception as e:
    st.warning("Aguardando a primeira execução da DAG no Airflow para popular `gold_weather_summary`.")
    st.caption(f"Detalhe: {e}")
    st.stop()

if df.empty:
    st.info("Nenhum dado encontrado. Execute a DAG no Airflow (`http://localhost:8080`).")
    st.stop()

# Garante compatibilidade caso a tabela ainda tenha sido gerada na versão anterior
for col, default in [
    ("wind_gusts_kmh", pd.NA),
    ("surface_pressure_hpa", pd.NA),
    ("sunrise", "—"),
    ("sunset", "—"),
    ("us_aqi", pd.NA),
    ("european_aqi", pd.NA),
    ("pm2_5", pd.NA),
    ("pm10", pd.NA),
    ("ozone", pd.NA),
    ("air_quality_status", "Indisponível"),
    ("population", pd.NA),
    ("temp_avg_5y_c", pd.NA),
    ("temp_anomaly_c", pd.NA),
    ("rain_avg_5y_mm", pd.NA),
    ("rain_anomaly_mm", pd.NA),
]:
    if col not in df.columns:
        df[col] = default


def fmt_pop(val):
    if pd.isna(val):
        return "—"
    v = float(val)
    if v >= 1_000_000:
        return f"{fmt_dec(v / 1_000_000, 1)} mi"
    if v >= 1_000:
        return f"{fmt_dec(v / 1_000, 0)} mil"
    return fmt_dec(v, 0)

last_update_utc = pd.to_datetime(df["updated_at"].max(), utc=True)
updated_str = last_update_utc.tz_convert("America/Sao_Paulo").strftime("%d/%m/%Y %H:%M")
next_update_ms = get_next_cron_30m_ms()

with st.sidebar:
    st.markdown("### Filtros")
    regioes = st.multiselect("Região", sorted(df["region"].unique()), default=sorted(df["region"].unique()))
    tipos = st.multiselect("Tipo", sorted(df["city_type"].unique()), default=sorted(df["city_type"].unique()))
    so_chuva = st.toggle("Apenas com previsão de chuva", value=False)

    st.divider()

    components.html(
        f"""
        <!-- refresh:{time.time()} -->
        <div style="
            background:#111827; border:1px solid #1F2937; border-radius:10px;
            padding:10px 12px; font-family:Inter,sans-serif; color:#E5E7EB; text-align:center;
        ">
            <div style="font-size:11px; text-transform:uppercase; letter-spacing:0.05em; color:#9CA3AF;">
                Próximo ciclo da DAG (30 min)
            </div>
            <div id="countdown" style="font-size:22px; font-weight:700; color:#3B82F6; margin-top:4px;">
                --:--
            </div>
        </div>
        <script>
            const target = {next_update_ms};
            const el = document.getElementById("countdown");
            function tick() {{
                const diff = Math.floor((target - Date.now()) / 1000);
                if (diff <= 0) {{
                    el.innerText = "Pronto!";
                    el.style.color = "#10B981";
                    return;
                }}
                const m = String(Math.floor(diff / 60)).padStart(2, "0");
                const s = String(diff % 60).padStart(2, "0");
                el.innerText = `${{m}}:${{s}}`;
            }}
            tick();
            setInterval(tick, 1000);
        </script>
        """,
        height=76,
    )

    if st.button("🔄 Atualizar dados", width="stretch"):
        st.cache_data.clear()
        st.toast("Dados atualizados a partir do Postgres!", icon="✅")
        st.rerun()

dff = df[df["region"].isin(regioes) & df["city_type"].isin(tipos)].copy()
if so_chuva:
    dff = dff[dff["will_rain"]]

if dff.empty:
    st.info("Nenhuma localidade corresponde aos filtros selecionados.")
    st.stop()

st.markdown("## 🌦️ Monitor Climático, Qualidade do Ar & Data Quality")
st.caption(
    f"Orquestrado pelo Apache Airflow (`*/30 * * * *`) · Validado via Soda Core · Última atualização: {updated_str}"
)

tab_overview, tab_forecast, tab_air, tab_impact, tab_dq = st.tabs(
    [
        "🗺️ Visão Geral",
        "📈 Previsão 24h & Histórico",
        "🌬️ Qualidade do Ar & Vento",
        "🌎 Impacto & Tendência",
        "🛡️ Data Quality (Soda Core)",
    ]
)

risk_order = ["Alto", "Moderado", "Baixo", "Sem Chuva"]
risk_colors = {"Sem Chuva": "#10B981", "Baixo": "#3B82F6", "Moderado": "#F59E0B", "Alto": "#EF4444"}
aqi_order = ["Boa", "Moderada", "Ruim (Sensíveis)", "Ruim", "Muito Ruim", "Indisponível"]
aqi_colors = {
    "Boa": "#10B981",
    "Moderada": "#F59E0B",
    "Ruim (Sensíveis)": "#F97316",
    "Ruim": "#EF4444",
    "Muito Ruim": "#991B1B",
    "Indisponível": "#6B7280",
}

# ── ABA 1: VISÃO GERAL ───────────────────────────────────────────────────────
with tab_overview:
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        kpi_card("Localidades Monitoradas", str(len(dff)), "Capitais e municípios")
    with c2:
        chuva_count = int(dff["will_rain"].sum())
        kpi_card("Previsão de Chuva", f"{chuva_count} / {len(dff)}", "Prob. ≥ 50% ou volume ≥ 1 mm")
    with c3:
        kpi_card(
            "Temperatura Média",
            f"{fmt_dec(dff['temperature_c'].mean())} °C",
            f"Sensação média: {fmt_dec(dff['apparent_temp_c'].mean())} °C",
        )
    with c4:
        max_row = dff.loc[dff["rain_prob_max_pct"].idxmax()]
        kpi_card(
            "Maior Risco de Chuva",
            f"{fmt_dec(max_row['rain_prob_max_pct'], 0)}%",
            f"{max_row['city']} ({max_row['state']})",
        )
    with c5:
        pop_risco = dff[dff["rain_risk"].isin(["Alto", "Moderado"])]["population"].sum(min_count=1)
        kpi_card(
            "População em Risco",
            fmt_pop(pop_risco),
            "Risco Alto ou Moderado (IBGE)",
        )

    st.markdown("<div style='height: 1rem;'></div>", unsafe_allow_html=True)

    chart_height = max(480, len(dff) * 22)
    col_a, col_b = st.columns([1.2, 1])

    with col_a:
        st.markdown("#### Mapa de Risco de Chuva no Brasil")
        fig_map = px.scatter_map(
            dff,
            lat="lat",
            lon="lon",
            size="rain_prob_max_pct",
            color="rain_risk",
            category_orders={"rain_risk": risk_order},
            hover_name="city",
            hover_data={
                "state": True,
                "temperature_c": ":.1f",
                "rain_prob_max_pct": ":.0f",
                "rain_sum_mm": ":.1f",
                "wind_speed_kmh": ":.1f",
                "weather_desc": True,
                "lat": False,
                "lon": False,
            },
            labels={
                "rain_risk": "Risco de Chuva",
                "rain_prob_max_pct": "Prob. de Chuva (%)",
                "state": "UF",
                "temperature_c": "Temperatura (°C)",
                "rain_sum_mm": "Volume Previsto (mm)",
                "wind_speed_kmh": "Vento (km/h)",
                "weather_desc": "Condição",
            },
            color_discrete_map=risk_colors,
            zoom=3.4,
            center={"lat": -14.5, "lon": -52.5},
            map_style="carto-darkmatter",
        )
        fig_map.update_layout(
            height=chart_height,
            margin=dict(l=0, r=0, t=35, b=0),
            paper_bgcolor="rgba(0,0,0,0)",
            font_color="#E5E7EB",
            legend=dict(title_text="", orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
        )
        st.plotly_chart(fig_map, width="stretch", config={"displayModeBar": False})

    with col_b:
        st.markdown("#### Probabilidade Máxima de Chuva Hoje (%)")
        fig_rain = px.bar(
            dff.sort_values("rain_prob_max_pct", ascending=True),
            x="rain_prob_max_pct",
            y="city",
            color="rain_risk",
            category_orders={"rain_risk": risk_order},
            orientation="h",
            text="rain_prob_max_pct",
            labels={"rain_prob_max_pct": "Probabilidade (%)", "city": "", "rain_risk": "Risco"},
            color_discrete_map=risk_colors,
        )
        fig_rain.update_traces(texttemplate="%{text:.0f}%", textposition="outside")
        fig_rain.update_layout(
            height=chart_height,
            margin=dict(l=0, r=35, t=35, b=10),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font_color="#E5E7EB",
            xaxis=dict(range=[0, 114], ticksuffix="%", gridcolor="#1F2937"),
            yaxis=dict(dtick=1, categoryorder="total ascending"),
            legend=dict(title_text="", orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
        )
        st.plotly_chart(fig_rain, width="stretch", config={"displayModeBar": False})

    st.markdown("### Detalhamento por Cidade e Município")
    view = dff[[
        "city", "state", "region", "weather_desc", "thermal_status", "rain_risk",
        "rain_prob_max_pct", "rain_sum_mm", "precipitation_now_mm", "temperature_c",
        "apparent_temp_c", "humidity_pct", "cloud_cover_pct", "wind_speed_kmh",
        "uv_index_max", "us_aqi", "air_quality_status",
    ]].copy()

    view["rain_prob_max_pct"] = view["rain_prob_max_pct"].apply(lambda v: f"{fmt_dec(v, 0)}%")
    view["rain_sum_mm"] = view["rain_sum_mm"].apply(lambda v: f"{fmt_dec(v, 1)} mm")
    view["precipitation_now_mm"] = view["precipitation_now_mm"].apply(lambda v: f"{fmt_dec(v, 1)} mm")
    view["temperature_c"] = view["temperature_c"].apply(lambda v: f"{fmt_dec(v, 1)} °C")
    view["apparent_temp_c"] = view["apparent_temp_c"].apply(lambda v: f"{fmt_dec(v, 1)} °C")
    view["humidity_pct"] = view["humidity_pct"].apply(lambda v: f"{fmt_dec(v, 0)}%")
    view["cloud_cover_pct"] = view["cloud_cover_pct"].apply(lambda v: f"{fmt_dec(v, 0)}%")
    view["wind_speed_kmh"] = view["wind_speed_kmh"].apply(lambda v: f"{fmt_dec(v, 1)} km/h")
    view["uv_index_max"] = view["uv_index_max"].apply(lambda v: fmt_dec(v, 1))
    view["us_aqi"] = view["us_aqi"].apply(lambda v: fmt_dec(v, 0))

    view.columns = [
        "Cidade", "UF", "Região", "Condição", "Conforto", "Risco Chuva",
        "Prob. Chuva", "Vol. Prev.", "Chuva Agora", "Temp.", "Sensação",
        "Umidade", "Nuvens", "Vento", "UV Máx.", "US AQI", "Qualidade Ar",
    ]
    st.dataframe(view, width="stretch", hide_index=True)

# ── ABA 2: PREVISÃO 24H & HISTÓRICO ──────────────────────────────────────────
with tab_forecast:
    cidades_disponiveis = sorted(dff["city"].unique())
    cidade_sel = st.selectbox("Selecione uma cidade para análise temporal", cidades_disponiveis)
    city_row = dff[dff["city"] == cidade_sel].iloc[0]

    fc1, fc2, fc3, fc4 = st.columns(4)
    with fc1:
        kpi_card("Temp. Atual / Conforto", f"{fmt_dec(city_row['temperature_c'])} °C", str(city_row["thermal_status"]))
    with fc2:
        kpi_card(
            "Mínima / Máxima Hoje",
            f"{fmt_dec(city_row['temp_min_c'])}° / {fmt_dec(city_row['temp_max_c'])}°",
            f"Pressão: {fmt_dec(city_row.get('surface_pressure_hpa'), 0)} hPa",
        )
    with fc3:
        kpi_card(
            "Nascer / Pôr do Sol",
            f"{city_row.get('sunrise') or '—'} · {city_row.get('sunset') or '—'}",
            "Horário de Brasília",
        )
    with fc4:
        kpi_card(
            "UV Máx. / Nuvens",
            f"{fmt_dec(city_row['uv_index_max'])}",
            f"Cobertura de nuvens: {fmt_dec(city_row['cloud_cover_pct'], 0)}%",
        )

    st.markdown("<div style='height: 0.75rem;'></div>", unsafe_allow_html=True)

    st.markdown(f"#### Previsão Horária (24h) — {cidade_sel} ({city_row['state']})")
    if not df_hourly.empty:
        ch = df_hourly[df_hourly["city"] == cidade_sel].copy()
        if not ch.empty:
            ch["forecast_time"] = pd.to_datetime(ch["forecast_time"])
            fig_h = go.Figure()
            fig_h.add_trace(
                go.Bar(
                    x=ch["forecast_time"],
                    y=ch["rain_prob_pct"],
                    name="Prob. Chuva (%)",
                    marker_color="rgba(59, 130, 246, 0.45)",
                    yaxis="y2",
                )
            )
            fig_h.add_trace(
                go.Scatter(
                    x=ch["forecast_time"],
                    y=ch["temperature_c"],
                    name="Temperatura (°C)",
                    mode="lines+markers",
                    line=dict(color="#F59E0B", width=2.5),
                    yaxis="y1",
                )
            )
            fig_h.update_layout(
                height=380,
                margin=dict(l=10, r=10, t=30, b=10),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font_color="#E5E7EB",
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
                xaxis=dict(title="", gridcolor="#1F2937"),
                yaxis=dict(title="Temperatura (°C)", gridcolor="#1F2937"),
                yaxis2=dict(
                    title="Prob. Chuva (%)",
                    overlaying="y",
                    side="right",
                    range=[0, 105],
                    showgrid=False,
                ),
            )
            st.plotly_chart(fig_h, width="stretch", config={"displayModeBar": False})
        else:
            st.info("Sem previsão horária para esta cidade.")
    else:
        st.info("Tabela `gold_weather_hourly_forecast` ainda não populada. Execute a nova DAG no Airflow.")

    st.markdown(f"#### Histórico Registrado pelo Pipeline — {cidade_sel}")
    if not df_history.empty:
        hist_city = df_history[df_history["city"] == cidade_sel].copy()
        if len(hist_city) >= 2:
            hist_city["recorded_at"] = pd.to_datetime(hist_city["recorded_at"], utc=True).dt.tz_convert(
                "America/Sao_Paulo"
            )
            hist_city = hist_city.sort_values("recorded_at")
            t_min = hist_city["recorded_at"].min().strftime("%d/%m %H:%M")
            t_max = hist_city["recorded_at"].max().strftime("%d/%m %H:%M")
            st.caption(
                f"{len(hist_city)} registros coletados entre **{t_min}** e **{t_max}** (BRT). "
                "Como o intervalo ainda é curto, os valores variam pouco — novos pontos são adicionados a cada 30 min."
            )

            fig_hist = go.Figure()
            fig_hist.add_trace(
                go.Scatter(
                    x=hist_city["recorded_at"],
                    y=hist_city["temperature_c"],
                    name="Temperatura (°C)",
                    mode="lines+markers",
                    line=dict(color="#F59E0B", width=2.5),
                    marker=dict(size=7),
                    hovertemplate="%{x|%d/%m %H:%M}<br>Temperatura: %{y:.1f} °C<extra></extra>",
                    yaxis="y1",
                )
            )
            fig_hist.add_trace(
                go.Scatter(
                    x=hist_city["recorded_at"],
                    y=hist_city["humidity_pct"],
                    name="Umidade (%)",
                    mode="lines+markers",
                    line=dict(color="#10B981", width=2.5),
                    marker=dict(size=7),
                    hovertemplate="%{x|%d/%m %H:%M}<br>Umidade: %{y:.0f}%<extra></extra>",
                    yaxis="y2",
                )
            )
            fig_hist.add_trace(
                go.Scatter(
                    x=hist_city["recorded_at"],
                    y=hist_city["rain_prob_max_pct"],
                    name="Prob. Máx. de Chuva (%)",
                    mode="lines+markers",
                    line=dict(color="#3B82F6", width=2.5, dash="dot"),
                    marker=dict(size=7),
                    hovertemplate="%{x|%d/%m %H:%M}<br>Prob. Chuva: %{y:.0f}%<extra></extra>",
                    yaxis="y2",
                )
            )
            fig_hist.update_layout(
                height=360,
                margin=dict(l=10, r=10, t=35, b=10),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font_color="#E5E7EB",
                legend=dict(title_text="", orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
                xaxis=dict(title="Horário (BRT)", gridcolor="#1F2937"),
                yaxis=dict(title="Temperatura (°C)", gridcolor="#1F2937"),
                yaxis2=dict(
                    title="Umidade / Prob. Chuva (%)",
                    overlaying="y",
                    side="right",
                    range=[0, 105],
                    showgrid=False,
                ),
            )
            st.plotly_chart(fig_hist, width="stretch", config={"displayModeBar": False})
        else:
            st.info(
                f"Há apenas {len(hist_city)} registro(s) histórico(s) para {cidade_sel}. "
                "A partir da 2ª execução da DAG a série temporal será exibida aqui."
            )
    else:
        st.info("Tabela `gold_weather_history` ainda não populada. Execute a nova DAG no Airflow.")

# ── ABA 3: QUALIDADE DO AR & VENTO ───────────────────────────────────────────
with tab_air:
    aq_valid = dff.dropna(subset=["us_aqi"])
    ac1, ac2, ac3, ac4 = st.columns(4)
    with ac1:
        kpi_card(
            "US AQI Médio",
            fmt_dec(aq_valid["us_aqi"].mean(), 0) if not aq_valid.empty else "—",
            "Índice padrão EPA (menor é melhor)",
        )
    with ac2:
        if not aq_valid.empty:
            worst = aq_valid.loc[aq_valid["us_aqi"].idxmax()]
            kpi_card(
                "Pior Qualidade do Ar",
                f"{fmt_dec(worst['us_aqi'], 0)} AQI",
                f"{worst['city']} ({worst['state']}) · {worst['air_quality_status']}",
            )
        else:
            kpi_card("Pior Qualidade do Ar", "—", "Aguardando carga Air Quality")
    with ac3:
        wind_row = dff.loc[dff["wind_speed_kmh"].idxmax()]
        kpi_card(
            "Vento Máximo",
            f"{fmt_dec(wind_row['wind_speed_kmh'])} km/h",
            f"{wind_row['city']} ({wind_row['state']})",
        )
    with ac4:
        pm_mean = aq_valid["pm2_5"].mean() if not aq_valid.empty else pd.NA
        kpi_card(
            "PM2.5 Médio",
            f"{fmt_dec(pm_mean)} µg/m³" if pd.notna(pm_mean) else "—",
            "Partículas finas inaláveis",
        )

    st.markdown("<div style='height: 1rem;'></div>", unsafe_allow_html=True)

    col_aq1, col_aq2 = st.columns(2)
    with col_aq1:
        st.markdown("#### Ranking US AQI por Cidade")
        if not aq_valid.empty:
            fig_aqi = px.bar(
                aq_valid.sort_values("us_aqi", ascending=True),
                x="us_aqi",
                y="city",
                color="air_quality_status",
                category_orders={"air_quality_status": aqi_order},
                color_discrete_map=aqi_colors,
                orientation="h",
                text="us_aqi",
                labels={"us_aqi": "US AQI", "city": "", "air_quality_status": "Status"},
            )
            fig_aqi.update_traces(texttemplate="%{text:.0f}", textposition="outside")
            fig_aqi.update_layout(
                height=max(460, len(aq_valid) * 21),
                margin=dict(l=0, r=35, t=35, b=10),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font_color="#E5E7EB",
                xaxis=dict(gridcolor="#1F2937"),
                yaxis=dict(dtick=1, categoryorder="total ascending"),
                legend=dict(title_text="", orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
            )
            st.plotly_chart(fig_aqi, width="stretch", config={"displayModeBar": False})
        else:
            st.info("Dados de qualidade do ar ainda não coletados. Execute a nova DAG no Airflow.")

    with col_aq2:
        st.markdown("#### Vento × Umidade por Conforto Térmico")
        fig_wind = px.scatter(
            dff,
            x="humidity_pct",
            y="wind_speed_kmh",
            size="cloud_cover_pct",
            color="thermal_status",
            hover_name="city",
            hover_data={"state": True, "temperature_c": ":.1f", "wind_gusts_kmh": ":.1f"},
            labels={
                "humidity_pct": "Umidade Relativa (%)",
                "wind_speed_kmh": "Vento (km/h)",
                "cloud_cover_pct": "Nuvens (%)",
                "thermal_status": "Conforto",
            },
            color_discrete_map={
                "Frio": "#60A5FA",
                "Agradável": "#10B981",
                "Quente": "#F59E0B",
                "Muito Quente": "#EF4444",
            },
        )
        fig_wind.update_layout(
            height=max(460, len(dff) * 16),
            margin=dict(l=0, r=15, t=35, b=10),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font_color="#E5E7EB",
            xaxis=dict(gridcolor="#1F2937"),
            yaxis=dict(gridcolor="#1F2937"),
            legend=dict(title_text="", orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
        )
        st.plotly_chart(fig_wind, width="stretch", config={"displayModeBar": False})

    st.markdown("### Detalhamento de Poluentes e Condições Atmosféricas")
    aq_table = dff[[
        "city", "state", "region", "air_quality_status", "us_aqi", "european_aqi",
        "pm2_5", "pm10", "ozone", "wind_speed_kmh", "wind_gusts_kmh", "surface_pressure_hpa",
    ]].copy()
    for col in ["us_aqi", "european_aqi", "surface_pressure_hpa"]:
        aq_table[col] = aq_table[col].apply(lambda v: fmt_dec(v, 0))
    for col in ["pm2_5", "pm10", "ozone", "wind_speed_kmh", "wind_gusts_kmh"]:
        aq_table[col] = aq_table[col].apply(lambda v: fmt_dec(v, 1))
    aq_table.columns = [
        "Cidade", "UF", "Região", "Status Ar", "US AQI", "EU AQI",
        "PM2.5 (µg/m³)", "PM10 (µg/m³)", "Ozônio (µg/m³)", "Vento (km/h)",
        "Rajadas (km/h)", "Pressão (hPa)",
    ]
    st.dataframe(aq_table, width="stretch", hide_index=True)

# ── ABA 4: IMPACTO & TENDÊNCIA (IBGE + HISTÓRICO 5 ANOS + 7 DIAS) ───────────
with tab_impact:
    pop_valid = dff.dropna(subset=["population"])
    anom_valid = dff.dropna(subset=["temp_anomaly_c"])

    ic1, ic2, ic3, ic4 = st.columns(4)
    with ic1:
        kpi_card(
            "População Monitorada",
            fmt_pop(pop_valid["population"].sum()) if not pop_valid.empty else "—",
            "Censo IBGE 2022",
        )
    with ic2:
        pop_alto = pop_valid[pop_valid["rain_risk"] == "Alto"]["population"].sum() if not pop_valid.empty else pd.NA
        kpi_card(
            "Risco Alto de Chuva",
            fmt_pop(pop_alto),
            "Habitantes em alerta alto",
        )
    with ic3:
        if not anom_valid.empty:
            avg_anom = anom_valid["temp_anomaly_c"].mean()
            sinal = "+" if avg_anom > 0 else ""
            kpi_card(
                "Anomalia Térmica Média",
                f"{sinal}{fmt_dec(avg_anom)} °C",
                "Hoje vs. média 5 anos (±7 dias)",
            )
        else:
            kpi_card("Anomalia Térmica Média", "—", "Aguardando baseline histórico")
    with ic4:
        if not anom_valid.empty:
            ext = anom_valid.loc[anom_valid["temp_anomaly_c"].abs().idxmax()]
            sinal = "+" if ext["temp_anomaly_c"] > 0 else ""
            kpi_card(
                "Maior Desvio Térmico",
                f"{sinal}{fmt_dec(ext['temp_anomaly_c'])} °C",
                f"{ext['city']} ({ext['state']})",
            )
        else:
            kpi_card("Maior Desvio Térmico", "—", "Aguardando baseline histórico")

    st.markdown("<div style='height: 1rem;'></div>", unsafe_allow_html=True)

    col_im1, col_im2 = st.columns(2)
    with col_im1:
        st.markdown("#### População Exposta por Risco de Chuva (Milhões)")
        if not pop_valid.empty:
            pop_grp = (
                pop_valid.groupby("rain_risk", as_index=False)["population"]
                .sum()
                .assign(pop_mi=lambda d: d["population"] / 1_000_000)
            )
            fig_pop = px.bar(
                pop_grp,
                x="rain_risk",
                y="pop_mi",
                color="rain_risk",
                category_orders={"rain_risk": risk_order},
                color_discrete_map=risk_colors,
                text="pop_mi",
                labels={"rain_risk": "Nível de Risco", "pop_mi": "População (Milhões)"},
            )
            fig_pop.update_traces(texttemplate="%{text:.1f} mi", textposition="outside")
            fig_pop.update_layout(
                height=380,
                margin=dict(l=10, r=10, t=30, b=10),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font_color="#E5E7EB",
                showlegend=False,
                xaxis=dict(gridcolor="#1F2937"),
                yaxis=dict(gridcolor="#1F2937"),
            )
            st.plotly_chart(fig_pop, width="stretch", config={"displayModeBar": False})
        else:
            st.info("População IBGE ainda não carregada. Execute a DAG no Airflow.")

    with col_im2:
        st.markdown("#### Anomalia Térmica vs. Média Histórica 5 Anos (°C)")
        if not anom_valid.empty:
            anom_plot = anom_valid.sort_values("temp_anomaly_c", ascending=True).copy()
            anom_plot["sentido"] = anom_plot["temp_anomaly_c"].apply(
                lambda v: "Acima da média" if v >= 0 else "Abaixo da média"
            )
            fig_anom = px.bar(
                anom_plot,
                x="temp_anomaly_c",
                y="city",
                color="sentido",
                orientation="h",
                color_discrete_map={"Acima da média": "#EF4444", "Abaixo da média": "#3B82F6"},
                labels={"temp_anomaly_c": "Desvio (°C)", "city": "", "sentido": ""},
            )
            fig_anom.add_vline(x=0, line_color="#9CA3AF", line_width=1)
            fig_anom.update_layout(
                height=max(380, len(anom_plot) * 19),
                margin=dict(l=0, r=20, t=30, b=10),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font_color="#E5E7EB",
                xaxis=dict(gridcolor="#1F2937"),
                yaxis=dict(dtick=1),
                legend=dict(orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
            )
            st.plotly_chart(fig_anom, width="stretch", config={"displayModeBar": False})
        else:
            st.info("Baseline climático ainda não carregado. Execute a DAG no Airflow.")

    st.markdown("### Previsão de 7 Dias")
    if not df_daily.empty:
        cidade_7d = st.selectbox(
            "Selecione uma cidade para ver a tendência de 7 dias",
            sorted(dff["city"].unique()),
            key="city_7d",
        )
        dcity = df_daily[df_daily["city"] == cidade_7d].copy()
        if not dcity.empty:
            dcity["forecast_date"] = pd.to_datetime(dcity["forecast_date"])
            dcity["data_lbl"] = dcity["forecast_date"].dt.strftime("%d/%m")
            fig_7d = go.Figure()
            fig_7d.add_trace(
                go.Bar(
                    x=dcity["data_lbl"],
                    y=dcity["rain_prob_max_pct"],
                    name="Prob. Máx. Chuva (%)",
                    marker_color="rgba(59, 130, 246, 0.45)",
                    yaxis="y2",
                )
            )
            fig_7d.add_trace(
                go.Scatter(
                    x=dcity["data_lbl"],
                    y=dcity["temp_max_c"],
                    name="Máxima (°C)",
                    mode="lines+markers",
                    line=dict(color="#EF4444", width=2.5),
                    marker=dict(size=7),
                    yaxis="y1",
                )
            )
            fig_7d.add_trace(
                go.Scatter(
                    x=dcity["data_lbl"],
                    y=dcity["temp_min_c"],
                    name="Mínima (°C)",
                    mode="lines+markers",
                    line=dict(color="#60A5FA", width=2.5),
                    marker=dict(size=7),
                    yaxis="y1",
                )
            )
            fig_7d.update_layout(
                height=340,
                margin=dict(l=10, r=10, t=35, b=10),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font_color="#E5E7EB",
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
                xaxis=dict(title="Data", gridcolor="#1F2937"),
                yaxis=dict(title="Temperatura (°C)", gridcolor="#1F2937"),
                yaxis2=dict(
                    title="Prob. Chuva (%)",
                    overlaying="y",
                    side="right",
                    range=[0, 105],
                    showgrid=False,
                ),
            )
            st.plotly_chart(fig_7d, width="stretch", config={"displayModeBar": False})

            dtable = dcity[[
                "data_lbl", "weather_desc", "temp_min_c", "temp_max_c",
                "rain_prob_max_pct", "rain_sum_mm", "uv_index_max",
            ]].copy()
            dtable["temp_min_c"] = dtable["temp_min_c"].apply(lambda v: f"{fmt_dec(v, 1)} °C")
            dtable["temp_max_c"] = dtable["temp_max_c"].apply(lambda v: f"{fmt_dec(v, 1)} °C")
            dtable["rain_prob_max_pct"] = dtable["rain_prob_max_pct"].apply(lambda v: f"{fmt_dec(v, 0)}%")
            dtable["rain_sum_mm"] = dtable["rain_sum_mm"].apply(lambda v: f"{fmt_dec(v, 1)} mm")
            dtable["uv_index_max"] = dtable["uv_index_max"].apply(lambda v: fmt_dec(v, 1))
            dtable.columns = ["Data", "Condição", "Mínima", "Máxima", "Prob. Chuva", "Volume", "UV Máx."]
            st.dataframe(dtable, width="stretch", hide_index=True)
    else:
        st.info("Previsão de 7 dias ainda não populada. Execute a nova DAG no Airflow.")

# ── ABA 5: DATA QUALITY (SODA CORE) ──────────────────────────────────────────
with tab_dq:
    if df_dq.empty:
        st.info(
            "Ainda não há registros em `dq_scan_results`. "
            "Assim que a próxima execução da DAG rodar com `include/dq.py`, o histórico do Soda Core aparecerá aqui."
        )
    else:
        df_dq = df_dq.copy()
        df_dq["scan_time_brt"] = pd.to_datetime(df_dq["scan_time"], utc=True).dt.tz_convert("America/Sao_Paulo")
        total_checks = len(df_dq)
        passed = int((df_dq["outcome"] == "PASS").sum())
        failed = int((df_dq["outcome"] == "FAIL").sum())
        pass_rate = (passed / total_checks * 100) if total_checks else 0.0
        last_scan_str = df_dq["scan_time_brt"].max().strftime("%d/%m/%Y %H:%M")

        dc1, dc2, dc3, dc4 = st.columns(4)
        with dc1:
            kpi_card("Taxa de Aprovação", f"{fmt_dec(pass_rate, 1)}%", f"{passed} de {total_checks} checks")
        with dc2:
            kpi_card("Checks Aprovados", str(passed), "Outcome = PASS")
        with dc3:
            kpi_card("Circuit Breaker (Falhas)", str(failed), "Outcome = FAIL")
        with dc4:
            kpi_card("Último Scan Soda", last_scan_str, "Horário de Brasília")

        st.markdown("<div style='height: 1rem;'></div>", unsafe_allow_html=True)

        grouped = df_dq.groupby(["layer", "outcome"], as_index=False).size()
        fig_dq = px.bar(
            grouped,
            x="layer",
            y="size",
            color="outcome",
            barmode="group",
            text="size",
            labels={"layer": "Camada", "size": "Quantidade de Checks", "outcome": "Resultado"},
            color_discrete_map={"PASS": "#10B981", "FAIL": "#EF4444", "WARN": "#F59E0B"},
        )
        fig_dq.update_layout(
            height=300,
            margin=dict(l=10, r=10, t=30, b=10),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font_color="#E5E7EB",
            xaxis=dict(gridcolor="#1F2937"),
            yaxis=dict(gridcolor="#1F2937"),
            legend=dict(title_text="", orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
        )
        st.plotly_chart(fig_dq, width="stretch", config={"displayModeBar": False})

        st.markdown("### Últimas Execuções dos Checks (Soda Core)")
        dq_view = df_dq[["scan_time_brt", "layer", "table_name", "check_name", "outcome", "metric_value"]].copy()
        dq_view["scan_time_brt"] = dq_view["scan_time_brt"].dt.strftime("%d/%m/%Y %H:%M:%S")
        dq_view.columns = ["Horário (BRT)", "Camada", "Tabela", "Check", "Resultado", "Valor Medido"]
        st.dataframe(dq_view, width="stretch", hide_index=True)
