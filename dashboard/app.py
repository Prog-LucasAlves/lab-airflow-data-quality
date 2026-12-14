import os
import time
from datetime import datetime, timedelta, timezone
import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st
import streamlit.components.v1 as components

st.set_page_config(page_title="Monitor Climático — Airflow + Soda", page_icon="🌦️", layout="wide")

st.markdown("""
<style>
    .stApp { background-color: #0B0F19; color: #F3F4F6; }
    .block-container { padding-top: 2rem; max-width: 1400px; }
    .kpi-card {
        background: #111827; border: 1px solid #1F2937;
        border-radius: 12px; padding: 1rem 1.15rem;
        height: 100%;
    }
    .kpi-label {
        font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.04em;
        color: #9CA3AF; font-weight: 600; word-break: normal;
    }
    .kpi-value {
        font-size: clamp(1.25rem, 1.8vw, 1.65rem);
        font-weight: 700; color: #F9FAFB; margin: 0.35rem 0;
        white-space: nowrap;
    }
    .kpi-sub { font-size: 0.78rem; color: #6B7280; }
</style>
""", unsafe_allow_html=True)


def fmt_dec(val, casas=1):
    return f"{float(val):,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def kpi_card(label, value, sub):
    st.markdown(
        f'<div class="kpi-card"><div class="kpi-label">{label}</div>'
        f'<div class="kpi-value">{value}</div><div class="kpi-sub">{sub}</div></div>',
        unsafe_allow_html=True,
    )


def get_next_cron_15m_ms() -> int:
    """Calcula o próximo marco de 15 minutos (:00, :15, :30, :45) em milissegundos."""
    now_utc = datetime.now(timezone.utc)
    next_min = ((now_utc.minute // 15) + 1) * 15
    if next_min == 60:
        next_run = now_utc.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    else:
        next_run = now_utc.replace(minute=next_min, second=0, microsecond=0)
    return int(next_run.timestamp() * 1000)


@st.cache_data(ttl=900)
def load_data() -> pd.DataFrame:
    conn = psycopg2.connect(
        host=os.getenv("DW_HOST", "postgres-dw"),
        port=int(os.getenv("DW_PORT", "5432")),
        dbname=os.getenv("DW_NAME", "analytics_dw"),
        user=os.getenv("DW_USER", "dw_user"),
        password=os.getenv("DW_PASSWORD", "dw_password"),
    )
    with conn:
        return pd.read_sql("SELECT * FROM gold_weather_summary ORDER BY rain_prob_max_pct DESC, temperature_c DESC", conn)


try:
    df = load_data()
except Exception as e:
    st.warning("Aguardando a primeira execução da DAG no Airflow para popular `gold_weather_summary`.")
    st.caption(f"Detalhe: {e}")
    st.stop()

if df.empty:
    st.info("Nenhum dado encontrado. Execute a DAG no Airflow (`http://localhost:8080`).")
    st.stop()

last_update_utc = pd.to_datetime(df["updated_at"].max(), utc=True)
updated_str = last_update_utc.tz_convert("America/Sao_Paulo").strftime("%d/%m/%Y %H:%M")
next_update_ms = get_next_cron_15m_ms()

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
                Próximo ciclo da DAG (15 min)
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

    if st.button("🔄 Atualizar dados", use_container_width=True):
        st.cache_data.clear()
        st.toast("Dados atualizados a partir do Postgres!", icon="✅")
        st.rerun()

dff = df[df["region"].isin(regioes) & df["city_type"].isin(tipos)]
if so_chuva:
    dff = dff[dff["will_rain"]]

if dff.empty:
    st.info("Nenhuma localidade corresponde aos filtros selecionados.")
    st.stop()

st.markdown("## 🌦️ Monitor Climático & Risco de Chuva")
st.caption(f"Dados orquestrados pelo Apache Airflow e validados via Soda Core · Última atualização: {updated_str}")

# KPIs
c1, c2, c3, c4 = st.columns(4)
with c1:
    kpi_card("Localidades Monitoradas", str(len(dff)), "Capitais e municípios")
with c2:
    chuva_count = int(dff["will_rain"].sum())
    kpi_card("Previsão de Chuva", f"{chuva_count} / {len(dff)}", "Prob. ≥ 50% ou volume ≥ 1 mm")
with c3:
    kpi_card("Temperatura Média", f"{fmt_dec(dff['temperature_c'].mean())} °C", f"Sensação média: {fmt_dec(dff['apparent_temp_c'].mean())} °C")
with c4:
    max_row = dff.loc[dff["rain_prob_max_pct"].idxmax()]
    kpi_card("Maior Risco de Chuva", f"{fmt_dec(max_row['rain_prob_max_pct'], 0)}%", f"{max_row['city']} ({max_row['state']})")

st.markdown("<div style='height: 1rem;'></div>", unsafe_allow_html=True)

chart_height = max(480, len(dff) * 24)
risk_order = ["Alto", "Moderado", "Baixo", "Sem Chuva"]
risk_colors = {"Sem Chuva": "#10B981", "Baixo": "#3B82F6", "Moderado": "#F59E0B", "Alto": "#EF4444"}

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
            "weather_desc": "Condição",
        },
        color_discrete_map=risk_colors,
        zoom=3.5,
        center={"lat": -14.5, "lon": -52.5},
        map_style="carto-darkmatter",
    )
    fig_map.update_layout(
        height=chart_height,
        margin=dict(l=0, r=0, t=35, b=0),
        paper_bgcolor="rgba(0,0,0,0)",
        font_color="#E5E7EB",
        legend=dict(
            title_text="",
            orientation="h",
            yanchor="bottom",
            y=1.01,
            xanchor="left",
            x=0,
        ),
    )
    st.plotly_chart(fig_map, use_container_width=True, config={"displayModeBar": False})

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
        legend=dict(
            title_text="",
            orientation="h",
            yanchor="bottom",
            y=1.01,
            xanchor="left",
            x=0,
        ),
    )
    st.plotly_chart(fig_rain, use_container_width=True, config={"displayModeBar": False})

st.markdown("### Detalhamento por Cidade e Município")
view = dff[[
    "city", "state", "region", "weather_desc", "rain_risk",
    "rain_prob_max_pct", "rain_sum_mm", "temperature_c", "apparent_temp_c",
    "temp_min_c", "temp_max_c", "humidity_pct", "uv_index_max"
]].copy()

view["rain_prob_max_pct"] = view["rain_prob_max_pct"].apply(lambda v: f"{fmt_dec(v, 0)}%")
view["rain_sum_mm"] = view["rain_sum_mm"].apply(lambda v: f"{fmt_dec(v, 1)} mm")
view["temperature_c"] = view["temperature_c"].apply(lambda v: f"{fmt_dec(v, 1)} °C")
view["apparent_temp_c"] = view["apparent_temp_c"].apply(lambda v: f"{fmt_dec(v, 1)} °C")
view["temp_min_c"] = view["temp_min_c"].apply(lambda v: f"{fmt_dec(v, 1)} °C")
view["temp_max_c"] = view["temp_max_c"].apply(lambda v: f"{fmt_dec(v, 1)} °C")
view["humidity_pct"] = view["humidity_pct"].apply(lambda v: f"{fmt_dec(v, 0)}%")
view["uv_index_max"] = view["uv_index_max"].apply(lambda v: fmt_dec(v, 1))

view.columns = [
    "Cidade", "UF", "Região", "Condição", "Risco Chuva",
    "Prob. Chuva", "Volume Prev.", "Temp. Atual", "Sensação",
    "Mínima", "Máxima", "Umidade", "UV Máx."
]
st.dataframe(view, use_container_width=True, hide_index=True)