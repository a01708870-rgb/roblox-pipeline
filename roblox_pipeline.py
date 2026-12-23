#!/usr/bin/env python3
"""Captura periódica de datos públicos de Roblox (charts + detalle por juego).

- Solo usa la librería estándar de Python 3.8+ (no hay que instalar nada).
- Cada corrida AGREGA filas al histórico; nunca lo sobrescribe.
- Genera CSV listos para Power BI en la carpeta ./data

Archivos de salida (carpeta data/):
  snapshots.csv          tabla de hechos: una fila por juego por captura
  chart_ranks.csv        posición de cada juego en cada chart por captura
  dim_juego.csv          dimensión: datos descriptivos de cada juego (se actualiza)
  sorts_discovered.json  charts disponibles según Roblox en la última corrida
  run_log.csv            bitácora de corridas (para detectar capturas fallidas)
"""
import csv
import json
import logging
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib import error, parse, request

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
CONFIG_FILE = BASE / "config.json"

EXPLORE = "https://apis.roblox.com/explore-api/v1"   # no documentado oficialmente
GAMES = "https://games.roblox.com/v1/games"          # documentado en Creator Hub
UA = "roblox-analytics-pipeline/1.0 (proyecto academico de analisis de datos)"

DEFAULT_CONFIG = {
    "sorts": [
        "top-playing-now",
        "top-trending",
        "up-and-coming",
        "top-earning",
        "top-rated",
        "most-popular",
    ],
    "countries": ["all"],
    "devices": ["computer"],
    "watchlist_universe_ids": [],
    "batch_size": 50,
    "request_pause_seconds": 0.5,
}

SNAPSHOT_FIELDS = ["captured_at", "universe_id", "playing", "visits",
                   "favorites", "up_votes", "down_votes"]
RANK_FIELDS = ["captured_at", "sort_id", "country", "device", "rank", "universe_id"]
DIM_FIELDS = ["universe_id", "root_place_id", "name", "creator_name", "creator_type",
              "genre", "genre_l1", "genre_l2", "max_players", "created", "updated",
              "first_seen", "last_seen"]
LOG_FIELDS = ["captured_at", "games_captured", "chart_rows", "errors"]

log = logging.getLogger("roblox")


# ----------------------------------------------------------------- utilidades
def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_FILE.exists():
        cfg.update(json.loads(CONFIG_FILE.read_text(encoding="utf-8")))
    return cfg


def get_json(url, params=None, retries=4):
    """GET con reintentos. Reintenta en 429, 5xx y errores de red."""
    if params:
        url = f"{url}?{parse.urlencode(params)}"
    req = request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    last = None
    for attempt in range(1, retries + 1):
        wait = 2 ** attempt
        try:
            with request.urlopen(req, timeout=30) as resp:
                return json.load(resp)
        except error.HTTPError as e:
            last = e
            if e.code == 429:
                wait = int(e.headers.get("Retry-After", wait))
            elif e.code < 500:
                raise  # 4xx distinto de 429: reintentar no ayuda
        except (error.URLError, TimeoutError) as e:
            last = e
        log.warning("Intento %s/%s falló (%s); espero %ss", attempt, retries, last, wait)
        time.sleep(wait)
    raise RuntimeError(f"Falló {url}: {last}")


def append_rows(path, fields, rows):
    if not rows:
        return
    new_file = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if new_file:
            w.writeheader()
        w.writerows(rows)


def chunks(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


# ------------------------------------------------------------ charts (explore)
def discover_sorts(session_id, country, device):
    data = get_json(f"{EXPLORE}/get-sorts",
                    {"sessionId": session_id, "device": device, "country": country})
    (DATA / "sorts_discovered.json").write_text(
        json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    sorts = data.get("sorts", []) if isinstance(data, dict) else []
    return {s.get("sortId") for s in sorts if isinstance(s, dict) and s.get("sortId")}


def universe_id_of(item):
    for key in ("universeId", "id"):
        if item.get(key):
            return int(item[key])
    return None


def fetch_chart(session_id, sort_id, country, device):
    data = get_json(f"{EXPLORE}/get-sort-content", {
        "sessionId": session_id, "sortId": sort_id,
        "device": device, "country": country})
    games = data.get("games", []) if isinstance(data, dict) else []
    ids = [universe_id_of(g) for g in games]
    return [u for u in ids if u]


# ---------------------------------------------------------- detalle por juego
def fetch_details(ids, batch, pause):
    details, votes = {}, {}
    for chunk in chunks(ids, batch):
        q = {"universeIds": ",".join(map(str, chunk))}
        for g in get_json(GAMES, q).get("data", []):
            details[g["id"]] = g
        time.sleep(pause)
        for v in get_json(f"{GAMES}/votes", q).get("data", []):
            votes[v["id"]] = v
        time.sleep(pause)
    return details, votes


def read_dim():
    path = DATA / "dim_juego.csv"
    if not path.exists():
        return {}
    with path.open(newline="", encoding="utf-8") as f:
        return {int(r["universe_id"]): r for r in csv.DictReader(f)}


def write_dim(dim):
    path = DATA / "dim_juego.csv"
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=DIM_FIELDS)
        w.writeheader()
        w.writerows(dim[k] for k in sorted(dim))
    tmp.replace(path)


# ----------------------------------------------------------------------- main
def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    DATA.mkdir(exist_ok=True)

    captured_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    session_id = str(uuid.uuid4())
    errors = 0
    rank_rows, ids_seen = [], []

    for country in cfg["countries"]:
        for device in cfg["devices"]:
            try:
                available = discover_sorts(session_id, country, device)
                log.info("Charts disponibles (%s/%s): %s", country, device, sorted(available))
            except Exception as e:  # el descubrimiento es informativo, no bloquea
                available = set()
                log.warning("No pude listar charts (%s/%s): %s", country, device, e)

            for sort_id in cfg["sorts"]:
                if available and sort_id not in available:
                    log.warning("Chart '%s' no existe en Roblox; revisa data/sorts_discovered.json", sort_id)
                    continue
                try:
                    ids = fetch_chart(session_id, sort_id, country, device)
                except Exception as e:
                    errors += 1
                    log.error("Chart %s (%s/%s) falló: %s", sort_id, country, device, e)
                    continue
                log.info("Chart %s (%s/%s): %s juegos", sort_id, country, device, len(ids))
                for pos, uid in enumerate(ids, start=1):
                    rank_rows.append({"captured_at": captured_at, "sort_id": sort_id,
                                      "country": country, "device": device,
                                      "rank": pos, "universe_id": uid})
                ids_seen.extend(ids)
                time.sleep(cfg["request_pause_seconds"])

    ids_seen.extend(int(i) for i in cfg["watchlist_universe_ids"])
    unique_ids = sorted(set(ids_seen))
    if not unique_ids:
        log.error("No se obtuvo ningún juego. Revisa la conexión o los endpoints.")
        append_rows(DATA / "run_log.csv", LOG_FIELDS,
                    [{"captured_at": captured_at, "games_captured": 0,
                      "chart_rows": 0, "errors": errors + 1}])
        return 1

    try:
        details, votes = fetch_details(unique_ids, cfg["batch_size"], cfg["request_pause_seconds"])
    except Exception as e:
        log.error("Falló la consulta de detalle: %s", e)
        append_rows(DATA / "run_log.csv", LOG_FIELDS,
                    [{"captured_at": captured_at, "games_captured": 0,
                      "chart_rows": len(rank_rows), "errors": errors + 1}])
        return 1

    dim = read_dim()
    snap_rows = []
    for uid in unique_ids:
        g = details.get(uid)
        if not g:
            continue  # juego eliminado o privado
        v = votes.get(uid, {})
        snap_rows.append({
            "captured_at": captured_at, "universe_id": uid,
            "playing": g.get("playing"), "visits": g.get("visits"),
            "favorites": g.get("favoritedCount"),
            "up_votes": v.get("upVotes"), "down_votes": v.get("downVotes")})
        creator = g.get("creator") or {}
        prev = dim.get(uid, {})
        dim[uid] = {
            "universe_id": uid, "root_place_id": g.get("rootPlaceId"),
            "name": g.get("name"), "creator_name": creator.get("name"),
            "creator_type": creator.get("type"), "genre": g.get("genre"),
            "genre_l1": g.get("genre_l1"), "genre_l2": g.get("genre_l2"),
            "max_players": g.get("maxPlayers"), "created": g.get("created"),
            "updated": g.get("updated"),
            "first_seen": prev.get("first_seen") or captured_at,
            "last_seen": captured_at}

    append_rows(DATA / "snapshots.csv", SNAPSHOT_FIELDS, snap_rows)
    append_rows(DATA / "chart_ranks.csv", RANK_FIELDS, rank_rows)
    write_dim(dim)
    append_rows(DATA / "run_log.csv", LOG_FIELDS,
                [{"captured_at": captured_at, "games_captured": len(snap_rows),
                  "chart_rows": len(rank_rows), "errors": errors}])
    log.info("Listo: %s juegos, %s filas de charts, %s errores.",
             len(snap_rows), len(rank_rows), errors)
    return 0


if __name__ == "__main__":
    sys.exit(main())
