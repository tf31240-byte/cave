"""Échange avec un PC local : liste des vins à chercher, et import des notes Vivino calculées ailleurs.

Vivino traite les serveurs Streamlit Cloud (adresse aux États-Unis, détectés comme robots) autrement qu'un
navigateur en France : la recherche y échoue. `vivino_local.py` la fait depuis le PC de l'utilisateur ;
ce module prépare la liste et fusionne le résultat dans le cache de l'app."""
import time
# AUTO-IMPORTS
from .storage import load_leclerc_cache, load_vivino_cache, save_vivino_cache
from .config import WINE_TYPES
from .vivino import build_query
# END-AUTO


def export_todo() -> dict:
    """Vins disponibles sans note ni lien Vivino (et non verrouillés), tous rayons confondus."""
    wines = []
    for slug in WINE_TYPES.values():
        lc = load_leclerc_cache(slug)
        if not lc:
            continue
        vc = load_vivino_cache(slug)
        for w in lc["wines"]:
            if w.get("available") is False:
                continue
            e = vc.get(build_query(w["name"]), {})
            if e.get("rating") or e.get("vivino_url") or e.get("locked") or e.get("manual_override"):
                continue
            wines.append({"slug": slug, "name": w["name"], "vintage": w.get("vintage"), "ean": w.get("ean")})
    return {"version": 1, "created": time.strftime("%Y-%m-%d %H:%M:%S"), "wines": wines}


def import_results(data: dict) -> dict:
    """Fusionne `{"results": [{"slug", "name", "data": {…résultat fetch_vivino…}}]}` dans les caches Vivino.
    Ne touche ni aux corrections manuelles ni aux notes existantes quand le nouveau résultat est vide."""
    stats = {"imported": 0, "empty": 0, "skipped": 0, "unknown": 0}
    by_slug: dict[str, list] = {}
    for r in (data or {}).get("results", []):
        by_slug.setdefault(r.get("slug"), []).append(r)
    valid = set(WINE_TYPES.values())
    for slug, rows in by_slug.items():
        if slug not in valid:
            stats["unknown"] += len(rows)
            continue
        vc = load_vivino_cache(slug)
        changed = False
        for r in rows:
            d, name = r.get("data") or {}, r.get("name") or ""
            if not name:
                stats["unknown"] += 1
                continue
            key = build_query(name)
            old = vc.get(key, {})
            has_new = bool(d.get("rating") or d.get("vivino_url"))
            if old.get("locked") or old.get("manual_override"):
                stats["skipped"] += 1
            elif has_new:
                vc[key] = {**d, "cached_at": time.time(), "locked": False, "manual_override": False,
                           "suppressed": False}
                stats["imported"] += 1
                changed = True
            elif old.get("rating") or old.get("vivino_url"):
                stats["skipped"] += 1
            else:
                vc[key] = {**d, "cached_at": time.time(), "locked": False, "manual_override": False,
                           "suppressed": False}
                stats["empty"] += 1
                changed = True
        if changed:
            save_vivino_cache(vc, slug, _force_gist=True)
    return stats
