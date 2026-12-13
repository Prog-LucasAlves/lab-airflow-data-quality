import json
from datetime import datetime, timezone
from pathlib import Path
import psycopg2
import requests

DB_CONFIG = {
    "host": "postgres-dw",
    "port": 5432,
    "dbname": "analytics_dw",
    "user": "dw_user",
    "password": "dw_password",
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


def extract_and_load_raw():
    extracted_at = datetime.now(timezone.utc)
    records = []

    for c in CITIES:
        url = (
            "https://api.open-meteo.com/v1/forecast"
            f"?latitude={c['lat']}&longitude={c['lon']}"
            "&current=temperature_2m,apparent_temperature,relative_humidity_2m,"
            "precipitation,rain,cloud_cover,wind_speed_10m,weather_code"
            "&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,"
            "precipitation_probability_max,uv_index_max"
            "&timezone=America%2FSao_Paulo&forecast_days=1"
        )
        resp = requests.get(url, timeout=15)
        resp.raise_for_status()
        payload = resp.json()
        cur_data = payload["current"]
        daily = payload["daily"]

        wmo = int(cur_data.get("weather_code", 0))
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
                "weather_code": wmo,
                "weather_desc": WMO_CODES.get(wmo, "Condição variada"),
                "temp_max_c": daily["temperature_2m_max"][0],
                "temp_min_c": daily["temperature_2m_min"][0],
                "rain_prob_max_pct": daily["precipitation_probability_max"][0] or 0,
                "rain_sum_mm": daily["precipitation_sum"][0] or 0.0,
                "uv_index_max": daily["uv_index_max"][0] or 0.0,
                "extracted_at": extracted_at.isoformat(),
            }
        )

    raw_dir = Path("/opt/airflow/data/raw")
    raw_dir.mkdir(parents=True, exist_ok=True)
    file_path = raw_dir / f"weather_{extracted_at.strftime('%Y%m%d_%H%M%S')}.json"
    file_path.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")

    with psycopg2.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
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
                    weather_code INT,
                    weather_desc VARCHAR(50),
                    temp_max_c NUMERIC(5,2),
                    temp_min_c NUMERIC(5,2),
                    rain_prob_max_pct NUMERIC(5,2),
                    rain_sum_mm NUMERIC(6,2),
                    uv_index_max NUMERIC(4,2),
                    extracted_at TIMESTAMP WITH TIME ZONE
                );
                TRUNCATE TABLE raw_weather;
            """)
            for r in records:
                cur.execute(
                    """
                    INSERT INTO raw_weather (
                        city, state, region, city_type, lat, lon,
                        temperature_c, apparent_temp_c, humidity_pct,
                        precipitation_now_mm, cloud_cover_pct, wind_speed_kmh,
                        weather_code, weather_desc, temp_max_c, temp_min_c,
                        rain_prob_max_pct, rain_sum_mm, uv_index_max, extracted_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        r["city"], r["state"], r["region"], r["city_type"], r["lat"], r["lon"],
                        r["temperature_c"], r["apparent_temp_c"], r["humidity_pct"],
                        r["precipitation_now_mm"], r["cloud_cover_pct"], r["wind_speed_kmh"],
                        r["weather_code"], r["weather_desc"], r["temp_max_c"], r["temp_min_c"],
                        r["rain_prob_max_pct"], r["rain_sum_mm"], r["uv_index_max"], r["extracted_at"],
                    ),
                )
        conn.commit()


def transform_to_gold():
    with psycopg2.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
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
                    precipitation_now_mm NUMERIC(6,2),
                    rain_prob_max_pct NUMERIC(5,2),
                    rain_sum_mm NUMERIC(6,2),
                    uv_index_max NUMERIC(4,2),
                    weather_desc VARCHAR(50),
                    will_rain BOOLEAN,
                    rain_risk VARCHAR(20),
                    thermal_status VARCHAR(20),
                    updated_at TIMESTAMP WITH TIME ZONE
                );

                INSERT INTO gold_weather_summary (
                    city, state, region, city_type, lat, lon,
                    temperature_c, apparent_temp_c, temp_min_c, temp_max_c,
                    humidity_pct, cloud_cover_pct, wind_speed_kmh,
                    precipitation_now_mm, rain_prob_max_pct, rain_sum_mm, uv_index_max,
                    weather_desc, will_rain, rain_risk, thermal_status, updated_at
                )
                SELECT DISTINCT ON (city)
                    city, state, region, city_type, lat, lon,
                    temperature_c, apparent_temp_c, temp_min_c, temp_max_c,
                    humidity_pct, cloud_cover_pct, wind_speed_kmh,
                    precipitation_now_mm, rain_prob_max_pct, rain_sum_mm, uv_index_max,
                    weather_desc,
                    (rain_prob_max_pct >= 50 OR precipitation_now_mm > 0 OR rain_sum_mm >= 1.0) AS will_rain,
                    CASE
                        WHEN rain_prob_max_pct >= 70 OR rain_sum_mm >= 10 THEN 'Alto'
                        WHEN rain_prob_max_pct >= 40 OR rain_sum_mm >= 2 THEN 'Moderado'
                        WHEN rain_prob_max_pct > 0 OR precipitation_now_mm > 0 THEN 'Baixo'
                        ELSE 'Sem Chuva'
                    END AS rain_risk,
                    CASE
                        WHEN temperature_c < 18 THEN 'Frio'
                        WHEN temperature_c < 26 THEN 'Agradável'
                        WHEN temperature_c < 32 THEN 'Quente'
                        ELSE 'Muito Quente'
                    END AS thermal_status,
                    extracted_at AS updated_at
                FROM raw_weather
                ORDER BY city, extracted_at DESC
                ON CONFLICT (city) DO UPDATE SET
                    temperature_c = EXCLUDED.temperature_c,
                    apparent_temp_c = EXCLUDED.apparent_temp_c,
                    temp_min_c = EXCLUDED.temp_min_c,
                    temp_max_c = EXCLUDED.temp_max_c,
                    humidity_pct = EXCLUDED.humidity_pct,
                    cloud_cover_pct = EXCLUDED.cloud_cover_pct,
                    wind_speed_kmh = EXCLUDED.wind_speed_kmh,
                    precipitation_now_mm = EXCLUDED.precipitation_now_mm,
                    rain_prob_max_pct = EXCLUDED.rain_prob_max_pct,
                    rain_sum_mm = EXCLUDED.rain_sum_mm,
                    uv_index_max = EXCLUDED.uv_index_max,
                    weather_desc = EXCLUDED.weather_desc,
                    will_rain = EXCLUDED.will_rain,
                    rain_risk = EXCLUDED.rain_risk,
                    thermal_status = EXCLUDED.thermal_status,
                    updated_at = EXCLUDED.updated_at;
            """)
        conn.commit()