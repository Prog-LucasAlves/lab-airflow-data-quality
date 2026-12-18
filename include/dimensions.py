from datetime import date, datetime, timedelta, timezone
import unicodedata

import psycopg2
from psycopg2.extras import execute_values
import requests

from include.etl import CITIES, DB_CONFIG


def _normalize(text: str) -> str:
    return "".join(
        ch for ch in unicodedata.normalize("NFKD", text.strip().lower()) if not unicodedata.combining(ch)
    )


def _as_list(payload):
    return payload if isinstance(payload, list) else [payload]


def _ensure_dimensions_schema(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS dim_cities_ibge (
            city VARCHAR(100) PRIMARY KEY,
            state VARCHAR(2) NOT NULL,
            region VARCHAR(20) NOT NULL,
            city_type VARCHAR(20) NOT NULL,
            ibge_code VARCHAR(10) NOT NULL,
            population BIGINT NOT NULL,
            ref_year INT NOT NULL,
            updated_at TIMESTAMP WITH TIME ZONE NOT NULL
        );

        CREATE TABLE IF NOT EXISTS dim_climate_baseline (
            city VARCHAR(100) PRIMARY KEY,
            state VARCHAR(2) NOT NULL,
            region VARCHAR(20) NOT NULL,
            month_day_window VARCHAR(40) NOT NULL,
            temp_avg_5y_c NUMERIC(5,2),
            rain_avg_5y_mm NUMERIC(6,2),
            sample_days INT NOT NULL,
            years_range VARCHAR(20) NOT NULL,
            updated_at TIMESTAMP WITH TIME ZONE NOT NULL
        );
    """)


def load_dim_cities_ibge():
    """Carrega código IBGE e população (Censo 2022) para as 30 cidades monitoradas."""
    mun_resp = requests.get(
        "https://servicodados.ibge.gov.br/api/v1/localidades/municipios",
        timeout=30,
    )
    mun_resp.raise_for_status()
    mun_index = {}
    for item in mun_resp.json():
        try:
            uf = item["microrregiao"]["mesorregiao"]["UF"]["sigla"]
        except (KeyError, TypeError):
            try:
                uf = item["regiao-imediata"]["regiao-intermediaria"]["UF"]["sigla"]
            except (KeyError, TypeError):
                continue
        mun_index[(_normalize(item["nome"]), uf)] = str(item["id"])

    city_codes = {}
    for c in CITIES:
        key = (_normalize(c["city"]), c["state"])
        code = mun_index.get(key)
        if not code:
            raise ValueError(f"Código IBGE não encontrado para {c['city']} ({c['state']})")
        city_codes[c["city"]] = code

    codes_str = ",".join(city_codes.values())
    pop_url = (
        "https://servicodados.ibge.gov.br/api/v3/agregados/4714/periodos/2022/"
        f"variaveis/93?localidades=N6[{codes_str}]"
    )
    pop_resp = requests.get(pop_url, timeout=30)
    pop_resp.raise_for_status()
    pop_payload = pop_resp.json()

    pop_by_code = {}
    for series in pop_payload[0]["resultados"][0]["series"]:
        loc_id = str(series["localidade"]["id"])
        val = series["serie"].get("2022")
        if val not in (None, "-", "..."):
            pop_by_code[loc_id] = int(val)

    now_utc = datetime.now(timezone.utc)
    rows = []
    for c in CITIES:
        code = city_codes[c["city"]]
        pop = pop_by_code.get(code)
        if pop is None:
            raise ValueError(f"População IBGE não retornada para {c['city']} ({code})")
        rows.append((c["city"], c["state"], c["region"], c["type"], code, pop, 2022, now_utc))

    with psycopg2.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            _ensure_dimensions_schema(cur)
            execute_values(
                cur,
                """
                INSERT INTO dim_cities_ibge (
                    city, state, region, city_type, ibge_code, population, ref_year, updated_at
                )
                VALUES %s
                ON CONFLICT (city) DO UPDATE SET
                    state = EXCLUDED.state,
                    region = EXCLUDED.region,
                    city_type = EXCLUDED.city_type,
                    ibge_code = EXCLUDED.ibge_code,
                    population = EXCLUDED.population,
                    ref_year = EXCLUDED.ref_year,
                    updated_at = EXCLUDED.updated_at;
                """,
                rows,
            )
        conn.commit()
    print(f"dim_cities_ibge atualizada com {len(rows)} cidades.")


def load_dim_climate_baseline():
    """Calcula a média climática histórica dos últimos 5 anos (±7 dias da data atual) via Open-Meteo Archive."""
    today = date.today()
    lats = ",".join(str(c["lat"]) for c in CITIES)
    lons = ",".join(str(c["lon"]) for c in CITIES)
    years = [today.year - offset for offset in range(5, 0, -1)]
    years_range = f"{years[0]}-{years[-1]}"

    # Acumula valores por cidade
    temps_acc = {c["city"]: [] for c in CITIES}
    rains_acc = {c["city"]: [] for c in CITIES}

    for yr in years:
        try:
            anchor = today.replace(year=yr)
        except ValueError:
            # 29/02 em ano não bissexto
            anchor = date(yr, 2, 28)
        start_d = (anchor - timedelta(days=7)).isoformat()
        end_d = (anchor + timedelta(days=7)).isoformat()

        url = (
            "https://archive-api.open-meteo.com/v1/archive"
            f"?latitude={lats}&longitude={lons}"
            f"&start_date={start_d}&end_date={end_d}"
            "&daily=temperature_2m_mean,precipitation_sum"
            "&timezone=America%2FSao_Paulo"
        )
        resp = requests.get(url, timeout=45)
        resp.raise_for_status()
        payloads = _as_list(resp.json())
        if len(payloads) != len(CITIES):
            raise ValueError(f"Retorno inesperado do Archive ({yr}): esperado {len(CITIES)}, recebido {len(payloads)}")

        for c, p in zip(CITIES, payloads):
            daily = p.get("daily", {})
            for t in daily.get("temperature_2m_mean") or []:
                if t is not None:
                    temps_acc[c["city"]].append(float(t))
            for r in daily.get("precipitation_sum") or []:
                if r is not None:
                    rains_acc[c["city"]].append(float(r))

    window_label = f"{(today - timedelta(days=7)).strftime('%d/%m')} a {(today + timedelta(days=7)).strftime('%d/%m')}"
    now_utc = datetime.now(timezone.utc)
    rows = []
    for c in CITIES:
        t_vals = temps_acc[c["city"]]
        r_vals = rains_acc[c["city"]]
        temp_avg = round(sum(t_vals) / len(t_vals), 2) if t_vals else None
        rain_avg = round(sum(r_vals) / len(r_vals), 2) if r_vals else None
        rows.append(
            (
                c["city"],
                c["state"],
                c["region"],
                window_label,
                temp_avg,
                rain_avg,
                max(len(t_vals), len(r_vals)),
                years_range,
                now_utc,
            )
        )

    with psycopg2.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            _ensure_dimensions_schema(cur)
            execute_values(
                cur,
                """
                INSERT INTO dim_climate_baseline (
                    city, state, region, month_day_window,
                    temp_avg_5y_c, rain_avg_5y_mm, sample_days, years_range, updated_at
                )
                VALUES %s
                ON CONFLICT (city) DO UPDATE SET
                    state = EXCLUDED.state,
                    region = EXCLUDED.region,
                    month_day_window = EXCLUDED.month_day_window,
                    temp_avg_5y_c = EXCLUDED.temp_avg_5y_c,
                    rain_avg_5y_mm = EXCLUDED.rain_avg_5y_mm,
                    sample_days = EXCLUDED.sample_days,
                    years_range = EXCLUDED.years_range,
                    updated_at = EXCLUDED.updated_at;
                """,
                rows,
            )
        conn.commit()
    print(f"dim_climate_baseline atualizada com {len(rows)} cidades ({years_range}, janela {window_label}).")


def ensure_dimensions_loaded():
    """Garante que as dimensões existam e estejam populadas (útil na primeira execução após clone)."""
    with psycopg2.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            _ensure_dimensions_schema(cur)
            cur.execute("SELECT COUNT(*) FROM dim_cities_ibge;")
            ibge_count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM dim_climate_baseline;")
            base_count = cur.fetchone()[0]
        conn.commit()

    if ibge_count < len(CITIES):
        load_dim_cities_ibge()
    if base_count < len(CITIES):
        load_dim_climate_baseline()
