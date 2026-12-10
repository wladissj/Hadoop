import requests, json, time

URL = "https://api.adsb.lol/v2/point/-33.393/-70.785/150"
SALIDA = "../datos/observaciones.jsonl"
N_CONSULTAS = 30
INTERVALO = 10

total = 0
with open(SALIDA, "w", encoding="utf-8") as f:
    for i in range(1, N_CONSULTAS + 1):
        try:
            d = requests.get(URL, timeout=15).json()
            now = d.get("now")
            ac = d.get("ac", [])
            for obs in ac:
                obs["now"] = now
                f.write(json.dumps(obs, ensure_ascii=False) + "\n")
            f.flush()
            total += len(ac)
            print(f"Consulta {i}/{N_CONSULTAS} | now={now} | aeronaves={len(ac)} | acumulado={total}", flush=True)
        except Exception as e:
            print(f"Consulta {i} falló: {e}", flush=True)
        if i < N_CONSULTAS:
            time.sleep(INTERVALO)

print("Total observaciones:", total, flush=True)
