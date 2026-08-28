#!/usr/bin/env python3
"""Genera un histórico batch sintético para el Proyecto Sello:

Amarre autocompensado / profundidad libre bajo la red
(bahía de Chucuito, lago Titicaca).

Los CSV imitan lecturas a la salida del nodo/gateway (ESP32 + LoRa),
no cuentas ADC crudas del MS5837/HX711. La suciedad (nulos I2C, duplicados
LoRa, tara invertida, fechas mezcladas) es típica de campo, inyectada a
tasas un poco más densas para practicar el ETL de S2.

Salida (gitignorada: pyspark/sesiones/*/data/):
  data/jaulas.csv
  data/lecturas.csv

Uso:
  python generar_lecturas_jaulas.py
  python generar_lecturas_jaulas.py --rows 100000 --seed 26
"""

from __future__ import annotations

import argparse
import csv
import math
import random
from datetime import datetime, timedelta
from pathlib import Path

# Agua dulce ~12 °C: 1 m ≈ 98.07 mbar. El MS5837-30BA es presión ABSOLUTA.
MBAR_POR_METRO = 98.07
P_ATM_TITICACA = 644.0  # ~3810 m s.n.m.; no usar 1013 (nivel del mar)
CALADO_OBJETIVO_M = 5.0
N_JAULAS = 12


def parse_args() -> argparse.Namespace:
    here = Path(__file__).resolve().parent
    p = argparse.ArgumentParser(
        description="Genera jaulas.csv + lecturas.csv (~100k filas sucias)."
    )
    p.add_argument("--out", default=str(here / "data"))
    p.add_argument("--rows", type=int, default=100_000, help="Filas objetivo de lecturas.")
    p.add_argument("--interval-min", type=int, default=30)
    p.add_argument("--seed", type=int, default=26)
    p.add_argument("--start", default="2026-03-01T00:00:00")
    return p.parse_args()


def jaulas_catalogo() -> list[dict]:
    filas = []
    for i in range(1, N_JAULAS + 1):
        sitio0 = round(5.35 + (i % 7) * 0.35 + (i * 0.04), 2)
        filas.append(
            {
                "jaula_id": f"{i:02d}",
                "nombre": f"Jaula {i:02d}",
                "productor": "Asoc. Truchicultores Chucuito",
                "zona": "Chucuito" if i % 5 else "Chucuito ",
                "lat": round(-16.216 + i * 0.0012, 6),
                "lon": round(-69.294 - i * 0.0009, 6),
                "calado_objetivo_m": CALADO_OBJETIVO_M,
                "profundidad_sitio_inicial_m": sitio0,
                "umbral_tension_kg": 80 + (i % 4) * 10,
                "fw_nodo": "1.2.0" if i != 7 else "v1.2.0",
            }
        )
    return filas


def presion_superficie(t: datetime, rng: random.Random) -> float:
    hora = t.hour + t.minute / 60
    marea = 3.5 * math.sin(2 * math.pi * hora / 24)
    viento = 4.0 * max(0.0, math.sin(math.pi * (hora - 13) / 8)) if 13 <= hora <= 21 else 0.0
    return P_ATM_TITICACA + marea + viento + rng.gauss(0, 0.4)


def es_tormenta(t: datetime) -> bool:
    return datetime(2026, 5, 18) <= t < datetime(2026, 5, 25)


def registro_fisico(
    j: dict,
    t: datetime,
    k: int,
    n_pasos: int,
    rng: random.Random,
) -> dict:
    sitio0 = float(j["profundidad_sitio_inicial_m"])
    descenso_total = (0.10 / 30) * (n_pasos * 0.5 / 24)  # ~10 cm/mes a lo largo del histórico
    frac = k / max(n_pasos - 1, 1)
    sitio_k = max(4.6, sitio0 - descenso_total * frac)

    p_sup = presion_superficie(t, rng)
    oleaje = 0.35 if es_tormenta(t) else 0.06
    calado_real = CALADO_OBJETIVO_M + rng.gauss(0, oleaje)
    if es_tormenta(t):
        calado_real += abs(rng.gauss(0.15, 0.12))

    p_fondo = p_sup + calado_real * MBAR_POR_METRO + rng.gauss(0, 0.8)
    temp_agua = 12.4 + 1.8 * math.sin(2 * math.pi * (t.timetuple().tm_yday / 365))
    temp_agua += rng.gauss(0, 0.15)
    if es_tormenta(t):
        temp_agua += rng.gauss(0.4, 0.2)

    tension = 35 + (8 if j["jaula_id"] == "03" else 0) + rng.gauss(0, 6)
    if es_tormenta(t):
        tension += abs(rng.gauss(70, 25))
    if calado_real > CALADO_OBJETIVO_M + 0.25:
        tension += 20

    sonar = sitio_k + rng.gauss(0, 0.08)
    calado_est = (p_fondo - p_sup) / MBAR_POR_METRO
    libre = sonar - calado_est

    estado = "OK"
    mensaje = "telemetria periodica nodo lora"
    umbral = int(j["umbral_tension_kg"])
    if libre < 0.15:
        estado = "ALERTA"
        mensaje = (
            "riesgo de contacto de la red con el fondo blando; "
            "posible resuspension de sedimento anoxico en jaula de engorde"
        )
    elif tension > umbral:
        estado = "ALERTA"
        mensaje = "amarre tensionado por descenso; compensador cerca del limite"
    elif es_tormenta(t) and rng.random() < 0.25:
        estado = "ALERTA"
        mensaje = "oleaje anomalo; picos de tension en cabo de amarre"

    return {
        "ts": t.strftime("%Y-%m-%d %H:%M:%S"),
        "jaula_id": j["jaula_id"],
        "p_superficie_mbar": round(p_sup, 2),
        "p_fondo_mbar": round(p_fondo, 2),
        "temp_superficie_c": round(temp_agua + rng.gauss(0.3, 0.2), 2),
        "temp_fondo_c": round(temp_agua, 2),
        "calado_m": round(calado_est, 3),
        "profundidad_sitio_m": round(sonar, 3),
        "profundidad_libre_m": round(libre, 3),
        "tension_kg": round(max(tension, 0.0), 2),
        "rssi_dbm": int(rng.gauss(-98, 8)),
        "snr_db": round(rng.gauss(7.5, 2.5), 1),
        "vbat_v": round(rng.gauss(13.1, 0.15), 2),
        "estado_nodo": estado,
        "mensaje_evento": mensaje,
    }


def ensuciar(rec: dict, rng: random.Random, pegado: dict) -> dict | None:
    """Devuelve el registro sucio, o None si este tick se pierde (hueco LoRa)."""
    jaula_id = rec["jaula_id"]
    if pegado.get(jaula_id, 0) > 0:
        rec["p_fondo_mbar"] = pegado[f"{jaula_id}_val"]
        pegado[jaula_id] -= 1

    u = rng.random()
    if u < 0.010:
        return None
    if 0.010 <= u < 0.014 and pegado.get(jaula_id, 0) == 0:
        pegado[jaula_id] = rng.randint(8, 24)
        pegado[f"{jaula_id}_val"] = rec["p_fondo_mbar"]

    if u < 0.03:
        rec["profundidad_sitio_m"] = None
        rec["profundidad_libre_m"] = None
    elif u < 0.045:
        rec["p_fondo_mbar"] = None
        rec["calado_m"] = None
        rec["profundidad_libre_m"] = None
        rec["estado_nodo"] = "FALLO_I2C"
        rec["mensaje_evento"] = "timeout i2c ms5837 marco inferior; cable humedo"
    elif u < 0.052:
        rec["p_fondo_mbar"] = 0.0
        rec["estado_nodo"] = "FALLO_I2C"
        rec["mensaje_evento"] = "lectura cruda 0 del ms5837; no usar para calado"
    elif u < 0.06:
        rec["temp_fondo_c"] = 999.0
        rec["mensaje_evento"] = "temperatura fuera de rango del ms5837"
    elif u < 0.075:
        rec["tension_kg"] = round(-abs(rng.gauss(4, 2)), 2)
        rec["mensaje_evento"] = "celda de carga con tara invertida o deriva hx711"
    elif u < 0.082:
        rec["tension_kg"] = round(200 + rng.random() * 40, 2)
        rec["mensaje_evento"] = "saturacion celda 200 kg durante oleaje"
    elif u < 0.10:
        rec["estado_nodo"] = rng.choice(["ok", "Ok ", "OK", "timeout", "TIMEOUT"])
    elif u < 0.11:
        ts = datetime.strptime(rec["ts"], "%Y-%m-%d %H:%M:%S")
        rec["ts"] = ts.strftime("%d/%m/%Y %H:%M")
    elif u < 0.118:
        ts = datetime.strptime(rec["ts"], "%Y-%m-%d %H:%M:%S")
        rec["ts"] = ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    elif u < 0.122:
        rec["ts"] = None
        rec["mensaje_evento"] = "rtc del esp32 sin sync; timestamp nulo"
    elif u < 0.13:
        rec["p_superficie_mbar"] = f"{rec['p_superficie_mbar']:.2f}".replace(".", ",")
    elif u < 0.136 and rec["jaula_id"] == "01":
        rec["jaula_id"] = "1"
    elif u < 0.15:
        rec["mensaje_evento"] = ""
    elif u < 0.16:
        rec["mensaje_evento"] = (
            "fw usa 1013 mbar como atmosfera; calado inflado en el altiplano"
        )

    if rng.random() < 0.012:
        rec["vbat_v"] = None
    return rec


def generar_lecturas(
    jaulas: list[dict],
    start: datetime,
    n_pasos: int,
    interval_min: int,
    rng: random.Random,
) -> list[dict]:
    rows: list[dict] = []
    pegado: dict = {}
    for j in jaulas:
        for k in range(n_pasos):
            t = start + timedelta(minutes=interval_min * k)
            rec = registro_fisico(j, t, k, n_pasos, rng)
            sucio = ensuciar(dict(rec), rng, pegado)
            if sucio is None:
                continue
            rows.append(sucio)
            if rng.random() < 0.018:
                rows.append(dict(sucio))
    rng.shuffle(rows)
    return rows


def ajustar_a_objetivo(rows: list[dict], objetivo: int, rng: random.Random) -> list[dict]:
    """Recorta o clona filas sucias para caer cerca del --rows pedido."""
    if len(rows) == objetivo:
        return rows
    if len(rows) > objetivo:
        rng.shuffle(rows)
        return rows[:objetivo]
    extra = []
    falta = objetivo - len(rows)
    for _ in range(falta):
        extra.append(dict(rng.choice(rows)))
    rows.extend(extra)
    rng.shuffle(rows)
    return rows


def escribir_csv(path: Path, filas: list[dict], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        for fila in filas:
            w.writerow(fila)


def main() -> None:
    args = parse_args()
    rng = random.Random(args.seed)
    out = Path(args.out)
    start = datetime.fromisoformat(args.start)

    n_pasos = math.ceil(args.rows / N_JAULAS)
    jaulas = jaulas_catalogo()
    lecturas = generar_lecturas(jaulas, start, n_pasos, args.interval_min, rng)
    lecturas = ajustar_a_objetivo(lecturas, args.rows, rng)

    escribir_csv(
        out / "jaulas.csv",
        jaulas,
        [
            "jaula_id",
            "nombre",
            "productor",
            "zona",
            "lat",
            "lon",
            "calado_objetivo_m",
            "profundidad_sitio_inicial_m",
            "umbral_tension_kg",
            "fw_nodo",
        ],
    )
    cols_lecturas = [
        "ts",
        "jaula_id",
        "p_superficie_mbar",
        "p_fondo_mbar",
        "temp_superficie_c",
        "temp_fondo_c",
        "calado_m",
        "profundidad_sitio_m",
        "profundidad_libre_m",
        "tension_kg",
        "rssi_dbm",
        "snr_db",
        "vbat_v",
        "estado_nodo",
        "mensaje_evento",
    ]
    escribir_csv(out / "lecturas.csv", lecturas, cols_lecturas)

    dias = n_pasos * args.interval_min / (24 * 60)
    print(f"jaulas:    {len(jaulas):>7}  -> {out / 'jaulas.csv'}")
    print(f"lecturas:  {len(lecturas):>7}  -> {out / 'lecturas.csv'}")
    print(f"pasos/jaula: {n_pasos}  (~{dias:.1f} días cada {args.interval_min} min)")
    print("Sintético con defectos de campo. No es un volcado ADC del prototipo.")


if __name__ == "__main__":
    main()
