#!/usr/bin/env python3
"""Amplía uso_atmos.csv conservando todas las filas originales.

Inserta lecturas interpoladas (con ruido pequeño) entre timestamps
existentes, mismos 3 nodos y las mismas columnas. No reemplaza el histórico.

Uso:
  python expandir_uso_atmos.py
  python expandir_uso_atmos.py --src uso_atmos.csv --rows 300000
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

CAMPOS = [
    "event_time",
    "topic",
    "nodo_id",
    "presion_atm_hpa",
    "nivel_lago_cm",
    "profundidad_fondo_m",
    "calado_m",
    "profundidad_libre_m",
    "profundidad_libre_sin_compensar_m",
    "temperatura_agua_c",
    "mecanismo_activo",
    "estado_alerta",
]

NUMERICOS = [
    "presion_atm_hpa",
    "nivel_lago_cm",
    "profundidad_fondo_m",
    "calado_m",
    "profundidad_libre_m",
    "profundidad_libre_sin_compensar_m",
    "temperatura_agua_c",
]

DECIMALES = {
    "presion_atm_hpa": 2,
    "nivel_lago_cm": 2,
    "profundidad_fondo_m": 3,
    "calado_m": 3,
    "profundidad_libre_m": 3,
    "profundidad_libre_sin_compensar_m": 3,
    "temperatura_agua_c": 2,
}

RUIDO = {
    "presion_atm_hpa": 0.04,
    "nivel_lago_cm": 0.08,
    "profundidad_fondo_m": 0.012,
    "calado_m": 0.012,
    "temperatura_agua_c": 0.08,
}


def parse_args() -> argparse.Namespace:
    here = Path(__file__).resolve().parent
    p = argparse.ArgumentParser(description="Amplía uso_atmos.csv hasta ~300k filas.")
    p.add_argument("--src", default=str(here / "uso_atmos.csv"))
    p.add_argument("--out", default="", help="Por defecto sobrescribe --src.")
    p.add_argument("--rows", type=int, default=300_000)
    p.add_argument("--seed", type=int, default=26)
    return p.parse_args()


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def fmt_ts(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%S")


def fmt_num(value: float, nd: int) -> str:
    if abs(value) < 0.5 * 10 ** (-nd):
        value = 0.0
    s = f"{value:.{nd}f}"
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s


def to_bool_str(value: str | bool) -> str:
    if isinstance(value, bool):
        return "True" if value else "False"
    return "True" if str(value).strip().lower() == "true" else "False"


def load_rows(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def indexar(rows: list[dict]) -> tuple[list[datetime], dict[str, dict[datetime, dict]]]:
    por_nodo: dict[str, dict[datetime, dict]] = {}
    stamps: set[datetime] = set()
    for row in rows:
        ts = parse_ts(row["event_time"])
        stamps.add(ts)
        por_nodo.setdefault(row["nodo_id"], {})[ts] = row
    return sorted(stamps), por_nodo


def lerp(a: float, b: float, t: float) -> float:
    return a + (b - a) * t


def num(row: dict, campo: str) -> float:
    return float(row[campo])


def interpolar_fila(
    nodo_id: str,
    ts: datetime,
    izq: dict,
    der: dict,
    presion: float,
    frac: float,
    rng: random.Random,
) -> dict:
    fondo = lerp(num(izq, "profundidad_fondo_m"), num(der, "profundidad_fondo_m"), frac)
    calado = lerp(num(izq, "calado_m"), num(der, "calado_m"), frac)
    fondo += rng.gauss(0, RUIDO["profundidad_fondo_m"])
    calado += rng.gauss(0, RUIDO["calado_m"])
    libre = fondo - calado

    mec_izq = to_bool_str(izq["mecanismo_activo"]) == "True"
    sin_comp_izq = num(izq, "profundidad_libre_sin_compensar_m")
    libre_izq = num(izq, "profundidad_libre_m")
    offset = sin_comp_izq - libre_izq if mec_izq else 0.0
    if mec_izq:
        libre_comp = libre
        libre_sin = libre + offset + rng.gauss(0, 0.004)
    else:
        libre_comp = libre
        libre_sin = libre

    nivel = lerp(num(izq, "nivel_lago_cm"), num(der, "nivel_lago_cm"), frac)
    nivel += rng.gauss(0, RUIDO["nivel_lago_cm"])
    temp = lerp(num(izq, "temperatura_agua_c"), num(der, "temperatura_agua_c"), frac)
    temp += rng.gauss(0, RUIDO["temperatura_agua_c"])

    # Estado: hereda el del extremo más cercano (no inventa un régimen nuevo).
    base = izq if frac < 0.5 else der
    return {
        "event_time": fmt_ts(ts),
        "topic": "uso-atmos",
        "nodo_id": nodo_id,
        "presion_atm_hpa": fmt_num(presion, 2),
        "nivel_lago_cm": fmt_num(nivel, 2),
        "profundidad_fondo_m": fmt_num(fondo, 3),
        "calado_m": fmt_num(calado, 3),
        "profundidad_libre_m": fmt_num(libre_comp, 3),
        "profundidad_libre_sin_compensar_m": fmt_num(libre_sin, 3),
        "temperatura_agua_c": fmt_num(temp, 2),
        "mecanismo_activo": to_bool_str(base["mecanismo_activo"]),
        "estado_alerta": base["estado_alerta"],
    }


def repartir_inserts(n_gaps: int, n_inserts: int) -> list[int]:
    """Cuántos puntos nuevos van en cada hueco entre timestamps originales."""
    base, resto = divmod(n_inserts, n_gaps)
    return [base + (1 if i < resto else 0) for i in range(n_gaps)]


def generar(originales: list[dict], objetivo: int, rng: random.Random) -> list[dict]:
    stamps, por_nodo = indexar(originales)
    nodos = sorted(por_nodo)
    n_orig = len(originales)
    if objetivo <= n_orig:
        return originales

    faltan_filas = objetivo - n_orig
    # Completar ticks de 3 nodos; el remanente se recorta al final.
    n_ts_nuevos = (faltan_filas + len(nodos) - 1) // len(nodos)
    n_gaps = len(stamps) - 1
    if n_gaps < 1:
        raise SystemExit("Se necesitan al menos 2 timestamps originales.")

    por_hueco = repartir_inserts(n_gaps, n_ts_nuevos)
    nuevas: list[dict] = []

    for i, n_extra in enumerate(por_hueco):
        if n_extra <= 0:
            continue
        t0, t1 = stamps[i], stamps[i + 1]
        span = (t1 - t0).total_seconds()
        p0 = num(por_nodo[nodos[0]][t0], "presion_atm_hpa")
        p1 = num(por_nodo[nodos[0]][t1], "presion_atm_hpa")
        for j in range(1, n_extra + 1):
            frac = j / (n_extra + 1)
            ts = t0 + timedelta(seconds=span * frac)
            # Evitar colisión exacta con un timestamp original.
            if ts in {t0, t1}:
                ts = t0 + timedelta(seconds=span * frac + 1)
            presion = lerp(p0, p1, frac) + rng.gauss(0, RUIDO["presion_atm_hpa"])
            for nodo_id in nodos:
                serie = por_nodo[nodo_id]
                if t0 not in serie or t1 not in serie:
                    continue
                nuevas.append(
                    interpolar_fila(
                        nodo_id, ts, serie[t0], serie[t1], presion, frac, rng
                    )
                )

    extra = objetivo - n_orig
    if len(nuevas) > extra:
        nuevas = nuevas[:extra]
    combinadas = originales + nuevas
    combinadas.sort(key=lambda r: (r["event_time"], r["nodo_id"]))
    return combinadas


def escribir(path: Path, rows: list[dict]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CAMPOS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    tmp.replace(path)


def main() -> None:
    args = parse_args()
    src = Path(args.src)
    out = Path(args.out) if args.out else src
    if not src.exists():
        raise SystemExit(f"No existe {src}")

    rng = random.Random(args.seed)
    originales = load_rows(src)
    print(f"originales: {len(originales):>7}  ({src})")
    ampliadas = generar(originales, args.rows, rng)
    escribir(out, ampliadas)
    print(f"salida:     {len(ampliadas):>7}  ({out})")
    print("Las filas originales se conservan; lo nuevo es interpolación entre timestamps.")


if __name__ == "__main__":
    main()
