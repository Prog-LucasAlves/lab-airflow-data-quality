import json
import os
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values
import requests

DB_CONFIG = {
    "host": os.getenv("DW_HOST", "postgres-dw"),
    "port": int(os.getenv("DW_PORT", "5432")),
    "dbname": os.getenv("DW_NAME", "analytics_dw"),
    "user": os.getenv("DW_USER", "dw_user"),
    "password": os.getenv("DW_PASSWORD", "dw_password"),
}

CITIES = [
    # Sudeste (4 capitais + 3 municípios)
    {"city": "São Paulo", "state": "SP", "region": "Sudeste", "type": "Capital", "lat": -23.5505, "lon": -46.6333},
    {"city": "Campinas", "state": "SP", "region": "Sudeste", "type": "Município", "lat": -22.9056, "lon": -47.0608},
    {"city": "Rio de Janeiro", "state": "RJ", "region": "Sudeste", "type": "Capital", "lat": -22.9068, "lon": -43.1729},
    {"city": "Petrópolis", "state": "RJ", "region": "Sudeste", "type": "Município", "lat": -22.5050, "lon": -43.1786},
    {"city": "Niterói", "state": "RJ", "region": "Sudeste", "type": "Município", "lat": -22.8832, "lon": -43.1034},
    {"city": "Belo Horizonte", "state": "MG", "region": "Sudeste", "type": "Capital", "lat": -19.9167, "lon": -43.9345},
    {"city": "Vitória", "state": "ES", "region": "Sudeste", "type": "Capital", "lat": -20.3155, "lon": -40.3128},
    # Sul (3 capitais)
    {"city": "Curitiba", "state": "PR", "region": "Sul", "type": "Capital", "lat": -25.4284, "lon": -49.2733},
    {"city": "Florianópolis", "state": "SC", "region": "Sul", "type": "Capital", "lat": -27.5954, "lon": -48.5480},
    {"city": "Porto Alegre", "state": "RS", "region": "Sul", "type": "Capital", "lat": -30.0346, "lon": -51.2177},
    # Centro-Oeste (4 capitais)
    {"city": "Brasília", "state": "DF", "region": "Centro-Oeste", "type": "Capital", "lat": -15.7975, "lon": -47.8919},
    {"city": "Goiânia", "state": "GO", "region": "Centro-Oeste", "type": "Capital", "lat": -16.6869, "lon": -49.2648},
    {"city": "Cuiabá", "state": "MT", "region": "Centro-Oeste", "type": "Capital", "lat": -15.6014, "lon": -56.0979},
    {"city": "Campo Grande", "state": "MS", "region": "Centro-Oeste", "type": "Capital", "lat": -20.4697, "lon": -54.6201},
    # Nordeste (9 capitais)
    {"city": "Salvador", "state": "BA", "region": "Nordeste", "type": "Capital", "lat": -12.9714, "lon": -38.5014},
    {"city": "Recife", "state": "PE", "region": "Nordeste", "type": "Capital", "lat": -8.0476, "lon": -34.8770},
    {"city": "Fortaleza", "state": "CE", "region": "Nordeste", "type": "Capital", "lat": -3.7319, "lon": -38.5267},
    {"city": "São Luís", "state": "MA", "region": "Nordeste", "type": "Capital", "lat": -2.5307, "lon": -44.3068},
    {"city": "Natal", "state": "RN", "region": "Nordeste", "type": "Capital", "lat": -5.7945, "lon": -35.2110},
    {"city": "João Pessoa", "state": "PB", "region": "Nordeste", "type": "Capital", "lat": -7.1195, "lon": -34.8450},
    {"city": "Maceió", "state": "AL", "region": "Nordeste", "type": "Capital", "lat": -9.6658, "lon": -35.7353},
    {"city": "Aracaju", "state": "SE", "region": "Nordeste", "type": "Capital", "lat": -10.9472, "lon": -37.0731},
    {"city": "Teresina", "state": "PI", "region": "Nordeste", "type": "Capital", "lat": -5.0892, "lon": -42.8019},
    # Norte (7 capitais)
    {"city": "Manaus", "state": "AM", "region": "Norte", "type": "Capital", "lat": -3.1190, "lon": -60.0217},
    {"city": "Belém", "state": "PA", "region": "Norte", "type": "Capital", "lat": -1.4558, "lon": -48.4902},
    {"city": "Porto Velho", "state": "RO", "region": "Norte", "type": "Capital", "lat": -8.7612, "lon": -63.9004},
    {"city": "Rio Branco", "state": "AC", "region": "Norte", "type": "Capital", "lat": -9.9754, "lon": -67.8249},
    {"city": "Macapá", "state": "AP", "region": "Norte", "type": "Capital", "lat": 0.0349, "lon": -51.0694},
    {"city": "Boa Vista", "state": "RR", "region": "Norte", "type": "Capital", "lat": 2.8235, "lon": -60.6758},
    {"city": "Palmas", "state": "TO", "region": "Norte", "type": "Capital", "lat": -10.1840, "lon": -48.3336},
]

WMO_CODES = {
    0: "Céu limpo",
    1: "Predominantemente limpo",
    2: "Parcialmente nublado",
    3: "Nublado",
    45: "Neblina",
    48: "Nevoeiro",
    51: "Garoa leve",
    53: "Garoa moderada",
    55: "Garoa intensa",
    61: "Chuva leve",
    63: "Chuva moderada",
    65: "Chuva forte",
    80: "Pancadas leves",
    81: "Pancadas moderadas",
    82: "Pancadas fortes",
    95: "Tempestade",
    96: "Tempestade com granizo",
    99: "Tempestade severa",
}


def _as_list(payload):
    return payload if isinstance(payload, list) else [payload]


def _fetch_open_meteo_batch():
    lats = ",".join(str(c["lat"]) for c in CITIES)
    lons = ",".join(str(c["lon"]) for c in CITIES)

    weather_url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lats}&longitude={lons}"
        "&current=temperature_2m,apparent_temperature,relative_humidity_2m,"
        "precipitation,rain,cloud_cover,wind_speed_10m,wind_gusts_10m,"
        "surface_pressure,weather_code"
        "&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,"
        "precipitation_probability_max,uv_index_max,sunrise,sunset,weather_code"
        "&hourly=temperature_2m,precipitation_probability,precipitation"
        "&timezone=America%2FSao_Paulo&forecast_days=7"
    )
    aq_url = (
        "https://air-quality-api.open-meteo.com/v1/air-quality"
        f"?latitude={lats}&longitude={lons}"
        "&current=us_aqi,european_aqi,pm10,pm2_5,ozone"
        "&timezone=America%2FSao_Paulo"
    )

    weather_resp = requests.get(weather_url, timeout=30)
    weather_resp.raise_for_status()
    weather_payloads = _as_list(weather_resp.json())

    aq_resp = requests.get(aq_url, timeout=30)
    aq_resp.raise_for_status()
    aq_payloads = _as_list(aq_resp.json())

    if len(weather_payloads) != len(CITIES) or len(aq_payloads) != len(CITIES):
        raise ValueError(
            f"Retorno inesperado da Open-Meteo: esperado {len(CITIES)}, "
            f"recebido weather={len(weather_payloads)} aq={len(aq_payloads)}"
        )

    return weather_payloads, aq_payloads


def _ensure_raw_schema(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS raw_weather (
            id SERIAL PRIMARY KEY,
            city VARCHAR(100),
            state VARCHAR(2),
            region VARCHAR(20),
            city_type VARCHAR(20),
            lat NUMERIC(8,4),
            lon NUMERIC(8,4),
            temperature_c NUMERIC(5,2),
            apparent_temp_c NUMERIC(5,2),
            humidity_pct NUMERIC(5,2),
            precipitation_now_mm NUMERIC(6,2),
            cloud_cover_pct NUMERIC(5,2),
            wind_speed_kmh NUMERIC(5,2),
            wind_gusts_kmh NUMERIC(5,2),
            surface_pressure_hpa NUMERIC(6,2),
            weather_code INT,
            weather_desc VARCHAR(50),
            temp_max_c NUMERIC(5,2),
            temp_min_c NUMERIC(5,2),
            rain_prob_max_pct NUMERIC(5,2),
            rain_sum_mm NUMERIC(6,2),
            uv_index_max NUMERIC(4,2),
            sunrise VARCHAR(20),
            sunset VARCHAR(20),
            us_aqi NUMERIC(5,1),
            european_aqi NUMERIC(5,1),
            pm2_5 NUMERIC(6,2),
            pm10 NUMERIC(6,2),
            ozone NUMERIC(6,2),
            extracted_at TIMESTAMP WITH TIME ZONE
        );

        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS wind_gusts_kmh NUMERIC(5,2);
        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS surface_pressure_hpa NUMERIC(6,2);
        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS sunrise VARCHAR(20);
        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS sunset VARCHAR(20);
        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS us_aqi NUMERIC(5,1);
        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS european_aqi NUMERIC(5,1);
        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS pm2_5 NUMERIC(6,2);
        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS pm10 NUMERIC(6,2);
        ALTER TABLE raw_weather ADD COLUMN IF NOT EXISTS ozone NUMERIC(6,2);

        CREATE TABLE IF NOT EXISTS raw_weather_hourly (
            id SERIAL PRIMARY KEY,
            city VARCHAR(100),
            state VARCHAR(2),
            region VARCHAR(20),
            forecast_time TIMESTAMP,
            temperature_c NUMERIC(5,2),
            rain_prob_pct NUMERIC(5,2),
            precipitation_mm NUMERIC(6,2),
            extracted_at TIMESTAMP WITH TIME ZONE
        );

        CREATE TABLE IF NOT EXISTS raw_weather_daily (
            id SERIAL PRIMARY KEY,
            city VARCHAR(100),
            state VARCHAR(2),
            region VARCHAR(20),
            forecast_date DATE,
            temp_min_c NUMERIC(5,2),
            temp_max_c NUMERIC(5,2),
            rain_prob_max_pct NUMERIC(5,2),
            rain_sum_mm NUMERIC(6,2),
            uv_index_max NUMERIC(4,2),
            weather_desc VARCHAR(50),
            extracted_at TIMESTAMP WITH TIME ZONE
        );
    """)


def _ensure_gold_schema(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS gold_weather_summary (
            city VARCHAR(100) PRIMARY KEY,
            state VARCHAR(2),
            region VARCHAR(20),
            city_type VARCHAR(20),
            lat NUMERIC(8,4),
            lon NUMERIC(8,4),
            temperature_c NUMERIC(5,2),
            apparent_temp_c NUMERIC(5,2),
            temp_min_c NUMERIC(5,2),
            temp_max_c NUMERIC(5,2),
            humidity_pct NUMERIC(5,2),
            cloud_cover_pct NUMERIC(5,2),
            wind_speed_kmh NUMERIC(5,2),
            wind_gusts_kmh NUMERIC(5,2),
            surface_pressure_hpa NUMERIC(6,2),
            precipitation_now_mm NUMERIC(6,2),
            rain_prob_max_pct NUMERIC(5,2),
            rain_sum_mm NUMERIC(6,2),
            uv_index_max NUMERIC(4,2),
            sunrise VARCHAR(20),
            sunset VARCHAR(20),
            us_aqi NUMERIC(5,1),
            european_aqi NUMERIC(5,1),
            pm2_5 NUMERIC(6,2),
            pm10 NUMERIC(6,2),
            ozone NUMERIC(6,2),
            air_quality_status VARCHAR(25),
            weather_desc VARCHAR(50),
            will_rain BOOLEAN,
            rain_risk VARCHAR(20),
            thermal_status VARCHAR(20),
            updated_at TIMESTAMP WITH TIME ZONE
        );

        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS wind_gusts_kmh NUMERIC(5,2);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS surface_pressure_hpa NUMERIC(6,2);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS sunrise VARCHAR(20);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS sunset VARCHAR(20);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS us_aqi NUMERIC(5,1);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS european_aqi NUMERIC(5,1);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS pm2_5 NUMERIC(6,2);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS pm10 NUMERIC(6,2);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS ozone NUMERIC(6,2);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS air_quality_status VARCHAR(25);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS population BIGINT;
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS temp_avg_5y_c NUMERIC(5,2);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS temp_anomaly_c NUMERIC(5,2);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS rain_avg_5y_mm NUMERIC(6,2);
        ALTER TABLE gold_weather_summary ADD COLUMN IF NOT EXISTS rain_anomaly_mm NUMERIC(6,2);

        CREATE TABLE IF NOT EXISTS gold_weather_hourly_forecast (
            city VARCHAR(100),
            state VARCHAR(2),
            region VARCHAR(20),
            forecast_time TIMESTAMP,
            temperature_c NUMERIC(5,2),
            rain_prob_pct NUMERIC(5,2),
            precipitation_mm NUMERIC(6,2),
            updated_at TIMESTAMP WITH TIME ZONE,
            PRIMARY KEY (city, forecast_time)
        );

        CREATE TABLE IF NOT EXISTS gold_weather_daily_forecast (
            city VARCHAR(100),
            state VARCHAR(2),
            region VARCHAR(20),
            forecast_date DATE,
            temp_min_c NUMERIC(5,2),
            temp_max_c NUMERIC(5,2),
            rain_prob_max_pct NUMERIC(5,2),
            rain_sum_mm NUMERIC(6,2),
            uv_index_max NUMERIC(4,2),
            weather_desc VARCHAR(50),
            updated_at TIMESTAMP WITH TIME ZONE,
            PRIMARY KEY (city, forecast_date)
        );

        CREATE TABLE IF NOT EXISTS gold_weather_history (
            city VARCHAR(100),
            state VARCHAR(2),
            region VARCHAR(20),
            recorded_at TIMESTAMP WITH TIME ZONE,
            temperature_c NUMERIC(5,2),
            apparent_temp_c NUMERIC(5,2),
            humidity_pct NUMERIC(5,2),
            rain_prob_max_pct NUMERIC(5,2),
            rain_sum_mm NUMERIC(6,2),
            wind_speed_kmh NUMERIC(5,2),
            us_aqi NUMERIC(5,1),
            pm2_5 NUMERIC(6,2),
            rain_risk VARCHAR(20),
            PRIMARY KEY (city, recorded_at)
        );
    """)


def extract_and_load_raw():
    extracted_at = datetime.now(timezone.utc)
    weather_payloads, aq_payloads = _fetch_open_meteo_batch()

    records = []
    hourly_records = []
    daily_records = []

    for c, w_payload, aq_payload in zip(CITIES, weather_payloads, aq_payloads):
        cur_data = w_payload["current"]
        daily = w_payload["daily"]
        hourly = w_payload.get("hourly", {})
        aq_cur = aq_payload.get("current", {})

        wmo = int(cur_data.get("weather_code", 0) or 0)
        sunrise_raw = (daily.get("sunrise") or [None])[0]
        sunset_raw = (daily.get("sunset") or [None])[0]

        records.append(
            {
                "city": c["city"],
                "state": c["state"],
                "region": c["region"],
                "city_type": c["type"],
                "lat": c["lat"],
                "lon": c["lon"],
                "temperature_c": cur_data["temperature_2m"],
                "apparent_temp_c": cur_data["apparent_temperature"],
                "humidity_pct": cur_data["relative_humidity_2m"],
                "precipitation_now_mm": cur_data["precipitation"],
                "cloud_cover_pct": cur_data["cloud_cover"],
                "wind_speed_kmh": cur_data["wind_speed_10m"],
                "wind_gusts_kmh": cur_data.get("wind_gusts_10m"),
                "surface_pressure_hpa": cur_data.get("surface_pressure"),
                "weather_code": wmo,
                "weather_desc": WMO_CODES.get(wmo, "Condição variada"),
                "temp_max_c": daily["temperature_2m_max"][0],
                "temp_min_c": daily["temperature_2m_min"][0],
                "rain_prob_max_pct": daily["precipitation_probability_max"][0] or 0,
                "rain_sum_mm": daily["precipitation_sum"][0] or 0.0,
                "uv_index_max": daily["uv_index_max"][0] or 0.0,
                "sunrise": sunrise_raw[-5:] if sunrise_raw else None,
                "sunset": sunset_raw[-5:] if sunset_raw else None,
                "us_aqi": aq_cur.get("us_aqi"),
                "european_aqi": aq_cur.get("european_aqi"),
                "pm2_5": aq_cur.get("pm2_5"),
                "pm10": aq_cur.get("pm10"),
                "ozone": aq_cur.get("ozone"),
                "extracted_at": extracted_at.isoformat(),
            }
        )

        times = (hourly.get("time") or [])[:24]
        temps = (hourly.get("temperature_2m") or [])[:24]
        probs = (hourly.get("precipitation_probability") or [])[:24]
        precs = (hourly.get("precipitation") or [])[:24]
        for t, temp, prob, prec in zip(times, temps, probs, precs):
            hourly_records.append(
                (
                    c["city"],
                    c["state"],
                    c["region"],
                    t,
                    temp,
                    prob if prob is not None else 0,
                    prec if prec is not None else 0.0,
                    extracted_at,
                )
            )

        d_dates = daily.get("time") or []
        d_mins = daily.get("temperature_2m_min") or []
        d_maxs = daily.get("temperature_2m_max") or []
        d_probs = daily.get("precipitation_probability_max") or []
        d_sums = daily.get("precipitation_sum") or []
        d_uvs = daily.get("uv_index_max") or []
        d_codes = daily.get("weather_code") or []
        for idx, d_date in enumerate(d_dates):
            d_wmo = int(d_codes[idx] or 0) if idx < len(d_codes) and d_codes[idx] is not None else 0
            daily_records.append(
                (
                    c["city"],
                    c["state"],
                    c["region"],
                    d_date,
                    d_mins[idx] if idx < len(d_mins) else None,
                    d_maxs[idx] if idx < len(d_maxs) else None,
                    d_probs[idx] if idx < len(d_probs) and d_probs[idx] is not None else 0,
                    d_sums[idx] if idx < len(d_sums) and d_sums[idx] is not None else 0.0,
                    d_uvs[idx] if idx < len(d_uvs) and d_uvs[idx] is not None else 0.0,
                    WMO_CODES.get(d_wmo, "Condição variada"),
                    extracted_at,
                )
            )

    raw_dir = Path("/opt/airflow/data/raw")
    raw_dir.mkdir(parents=True, exist_ok=True)
    file_path = raw_dir / f"weather_{extracted_at.strftime('%Y%m%d_%H%M%S')}.json"
    file_path.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")

    with psycopg2.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            _ensure_raw_schema(cur)
            cur.execute("TRUNCATE TABLE raw_weather, raw_weather_hourly, raw_weather_daily;")

            raw_rows = [
                (
                    r["city"], r["state"], r["region"], r["city_type"], r["lat"], r["lon"],
                    r["temperature_c"], r["apparent_temp_c"], r["humidity_pct"],
                    r["precipitation_now_mm"], r["cloud_cover_pct"], r["wind_speed_kmh"],
                    r["wind_gusts_kmh"], r["surface_pressure_hpa"], r["weather_code"],
                    r["weather_desc"], r["temp_max_c"], r["temp_min_c"],
                    r["rain_prob_max_pct"], r["rain_sum_mm"], r["uv_index_max"],
                    r["sunrise"], r["sunset"], r["us_aqi"], r["european_aqi"],
                    r["pm2_5"], r["pm10"], r["ozone"], r["extracted_at"],
                )
                for r in records
            ]
            execute_values(
                cur,
                """
                INSERT INTO raw_weather (
                    city, state, region, city_type, lat, lon,
                    temperature_c, apparent_temp_c, humidity_pct,
                    precipitation_now_mm, cloud_cover_pct, wind_speed_kmh,
                    wind_gusts_kmh, surface_pressure_hpa, weather_code,
                    weather_desc, temp_max_c, temp_min_c,
                    rain_prob_max_pct, rain_sum_mm, uv_index_max,
                    sunrise, sunset, us_aqi, european_aqi,
                    pm2_5, pm10, ozone, extracted_at
                )
                VALUES %s
                """,
                raw_rows,
            )

            if hourly_records:
                execute_values(
                    cur,
                    """
                    INSERT INTO raw_weather_hourly (
                        city, state, region, forecast_time,
                        temperature_c, rain_prob_pct, precipitation_mm, extracted_at
                    )
                    VALUES %s
                    """,
                    hourly_records,
                )

            if daily_records:
                execute_values(
                    cur,
                    """
                    INSERT INTO raw_weather_daily (
                        city, state, region, forecast_date, temp_min_c, temp_max_c,
                        rain_prob_max_pct, rain_sum_mm, uv_index_max, weather_desc, extracted_at
                    )
                    VALUES %s
                    """,
                    daily_records,
                )
        conn.commit()


def transform_to_gold():
    from include.dimensions import ensure_dimensions_loaded

    ensure_dimensions_loaded()

    with psycopg2.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            _ensure_gold_schema(cur)

            cur.execute("""
                INSERT INTO gold_weather_summary (
                    city, state, region, city_type, lat, lon,
                    temperature_c, apparent_temp_c, temp_min_c, temp_max_c,
                    humidity_pct, cloud_cover_pct, wind_speed_kmh,
                    wind_gusts_kmh, surface_pressure_hpa,
                    precipitation_now_mm, rain_prob_max_pct, rain_sum_mm, uv_index_max,
                    sunrise, sunset, us_aqi, european_aqi, pm2_5, pm10, ozone,
                    air_quality_status, weather_desc, will_rain, rain_risk,
                    thermal_status, population, temp_avg_5y_c, temp_anomaly_c,
                    rain_avg_5y_mm, rain_anomaly_mm, updated_at
                )
                SELECT DISTINCT ON (r.city)
                    r.city, r.state, r.region, r.city_type, r.lat, r.lon,
                    r.temperature_c, r.apparent_temp_c, r.temp_min_c, r.temp_max_c,
                    r.humidity_pct, r.cloud_cover_pct, r.wind_speed_kmh,
                    r.wind_gusts_kmh, r.surface_pressure_hpa,
                    r.precipitation_now_mm, r.rain_prob_max_pct, r.rain_sum_mm, r.uv_index_max,
                    r.sunrise, r.sunset, r.us_aqi, r.european_aqi, r.pm2_5, r.pm10, r.ozone,
                    CASE
                        WHEN r.us_aqi IS NULL THEN 'Indisponível'
                        WHEN r.us_aqi <= 50 THEN 'Boa'
                        WHEN r.us_aqi <= 100 THEN 'Moderada'
                        WHEN r.us_aqi <= 150 THEN 'Ruim (Sensíveis)'
                        WHEN r.us_aqi <= 200 THEN 'Ruim'
                        ELSE 'Muito Ruim'
                    END AS air_quality_status,
                    r.weather_desc,
                    (r.rain_prob_max_pct >= 50 OR r.precipitation_now_mm > 0 OR r.rain_sum_mm >= 1.0) AS will_rain,
                    CASE
                        WHEN r.rain_prob_max_pct >= 70 OR r.rain_sum_mm >= 10 THEN 'Alto'
                        WHEN r.rain_prob_max_pct >= 40 OR r.rain_sum_mm >= 2 THEN 'Moderado'
                        WHEN r.rain_prob_max_pct > 0 OR r.precipitation_now_mm > 0 THEN 'Baixo'
                        ELSE 'Sem Chuva'
                    END AS rain_risk,
                    CASE
                        WHEN r.temperature_c < 18 THEN 'Frio'
                        WHEN r.temperature_c < 26 THEN 'Agradável'
                        WHEN r.temperature_c < 32 THEN 'Quente'
                        ELSE 'Muito Quente'
                    END AS thermal_status,
                    d.population,
                    b.temp_avg_5y_c,
                    CASE
                        WHEN b.temp_avg_5y_c IS NOT NULL THEN ROUND(r.temperature_c - b.temp_avg_5y_c, 2)
                        ELSE NULL
                    END AS temp_anomaly_c,
                    b.rain_avg_5y_mm,
                    CASE
                        WHEN b.rain_avg_5y_mm IS NOT NULL THEN ROUND(r.rain_sum_mm - b.rain_avg_5y_mm, 2)
                        ELSE NULL
                    END AS rain_anomaly_mm,
                    r.extracted_at AS updated_at
                FROM raw_weather r
                LEFT JOIN dim_cities_ibge d ON d.city = r.city
                LEFT JOIN dim_climate_baseline b ON b.city = r.city
                ORDER BY r.city, r.extracted_at DESC
                ON CONFLICT (city) DO UPDATE SET
                    temperature_c = EXCLUDED.temperature_c,
                    apparent_temp_c = EXCLUDED.apparent_temp_c,
                    temp_min_c = EXCLUDED.temp_min_c,
                    temp_max_c = EXCLUDED.temp_max_c,
                    humidity_pct = EXCLUDED.humidity_pct,
                    cloud_cover_pct = EXCLUDED.cloud_cover_pct,
                    wind_speed_kmh = EXCLUDED.wind_speed_kmh,
                    wind_gusts_kmh = EXCLUDED.wind_gusts_kmh,
                    surface_pressure_hpa = EXCLUDED.surface_pressure_hpa,
                    precipitation_now_mm = EXCLUDED.precipitation_now_mm,
                    rain_prob_max_pct = EXCLUDED.rain_prob_max_pct,
                    rain_sum_mm = EXCLUDED.rain_sum_mm,
                    uv_index_max = EXCLUDED.uv_index_max,
                    sunrise = EXCLUDED.sunrise,
                    sunset = EXCLUDED.sunset,
                    us_aqi = EXCLUDED.us_aqi,
                    european_aqi = EXCLUDED.european_aqi,
                    pm2_5 = EXCLUDED.pm2_5,
                    pm10 = EXCLUDED.pm10,
                    ozone = EXCLUDED.ozone,
                    air_quality_status = EXCLUDED.air_quality_status,
                    weather_desc = EXCLUDED.weather_desc,
                    will_rain = EXCLUDED.will_rain,
                    rain_risk = EXCLUDED.rain_risk,
                    thermal_status = EXCLUDED.thermal_status,
                    population = EXCLUDED.population,
                    temp_avg_5y_c = EXCLUDED.temp_avg_5y_c,
                    temp_anomaly_c = EXCLUDED.temp_anomaly_c,
                    rain_avg_5y_mm = EXCLUDED.rain_avg_5y_mm,
                    rain_anomaly_mm = EXCLUDED.rain_anomaly_mm,
                    updated_at = EXCLUDED.updated_at;

                TRUNCATE TABLE gold_weather_hourly_forecast;
                INSERT INTO gold_weather_hourly_forecast (
                    city, state, region, forecast_time,
                    temperature_c, rain_prob_pct, precipitation_mm, updated_at
                )
                SELECT DISTINCT ON (city, forecast_time)
                    city, state, region, forecast_time,
                    temperature_c, rain_prob_pct, precipitation_mm, extracted_at
                FROM raw_weather_hourly
                ORDER BY city, forecast_time, extracted_at DESC;

                TRUNCATE TABLE gold_weather_daily_forecast;
                INSERT INTO gold_weather_daily_forecast (
                    city, state, region, forecast_date, temp_min_c, temp_max_c,
                    rain_prob_max_pct, rain_sum_mm, uv_index_max, weather_desc, updated_at
                )
                SELECT DISTINCT ON (city, forecast_date)
                    city, state, region, forecast_date, temp_min_c, temp_max_c,
                    rain_prob_max_pct, rain_sum_mm, uv_index_max, weather_desc, extracted_at
                FROM raw_weather_daily
                ORDER BY city, forecast_date, extracted_at DESC;

                INSERT INTO gold_weather_history (
                    city, state, region, recorded_at,
                    temperature_c, apparent_temp_c, humidity_pct,
                    rain_prob_max_pct, rain_sum_mm, wind_speed_kmh,
                    us_aqi, pm2_5, rain_risk
                )
                SELECT
                    city, state, region,
                    date_trunc('minute', updated_at) AS recorded_at,
                    temperature_c, apparent_temp_c, humidity_pct,
                    rain_prob_max_pct, rain_sum_mm, wind_speed_kmh,
                    us_aqi, pm2_5, rain_risk
                FROM gold_weather_summary
                ON CONFLICT (city, recorded_at) DO NOTHING;
            """)
        conn.commit()
