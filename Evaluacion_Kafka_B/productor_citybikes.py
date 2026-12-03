import json
import os
import time
import requests
from kafka import KafkaProducer

URL_API = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "bicing_abastecimiento_usuario")
INTERVALO_SEG = int(os.getenv("POLL_INTERVAL_SEC", "30"))
MAX_CICLOS = int(os.getenv("MAX_CYCLES", "0"))  # 0 = infinito hasta Ctrl+C


def obtener_estaciones(url: str) -> list[dict]:
    resp = requests.get(url, timeout=20)
    resp.raise_for_status()
    payload = resp.json()
    stations = payload.get("data", {}).get("stations", [])
    registros = []
    for st in stations:
        station_id = st.get("station_id")
        if station_id is None:
            continue
        registros.append({
            "station_id": str(station_id),
            "num_bikes_available": int(st.get("num_bikes_available") or 0),
            "num_docks_available": int(st.get("num_docks_available") or 0),
            "last_reported": int(st.get("last_reported") or 0),
        })
    return registros


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=[s.strip() for s in BOOTSTRAP_SERVERS.split(",") if s.strip()],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
    )

    print(f"Iniciando productor Citybikes -> broker={BOOTSTRAP_SERVERS} | topic={TOPIC} | intervalo={INTERVALO_SEG}s")
    ciclo = 0
    try:
        while MAX_CICLOS == 0 or ciclo < MAX_CICLOS:
            ciclo += 1
            t_inicio = time.strftime("%Y-%m-%d %H:%M:%S")
            try:
                estaciones = obtener_estaciones(URL_API)
                enviados = 0
                ultima_meta = None
                for reg in estaciones:
                    future = producer.send(TOPIC, key=reg["station_id"], value=reg)
                    meta = future.get(timeout=15)
                    ultima_meta = meta
                    enviados += 1
                producer.flush()
                if ultima_meta is not None:
                    print(
                        f"[{t_inicio}] Ciclo {ciclo}: {enviados} estaciones publicadas | "
                        f"ultima confirmacion -> topic={ultima_meta.topic}, partition={ultima_meta.partition}, offset={ultima_meta.offset}"
                    )
                else:
                    print(f"[{t_inicio}] Ciclo {ciclo}: 0 estaciones recibidas desde la API.")
            except Exception as exc:
                print(f"[{t_inicio}] Error en ciclo {ciclo}: {exc}")

            if MAX_CICLOS > 0 and ciclo >= MAX_CICLOS:
                break
            time.sleep(INTERVALO_SEG)
    except KeyboardInterrupt:
        print("\nProductor detenido manualmente por el usuario.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
