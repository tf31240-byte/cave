#!/usr/bin/env python3
"""Cherche les notes Vivino depuis VOTRE ordinateur (adresse en France, vrai Chrome).

Pourquoi : depuis les serveurs Streamlit Cloud, Vivino répond 403 / n'affiche aucun vin.

Utilisation :
  1. Dans l'app : Réglages → « Notes Vivino depuis mon PC » → télécharger  vivino_a_chercher.json
  2. Installer une fois :  pip install -r requirements.txt     (Python 3.10+ et Google Chrome requis)
  3. Lancer :              python vivino_local.py vivino_a_chercher.json
     (option --visible pour voir la fenêtre Chrome ; --workers 2 pour aller plus vite)
  4. Dans l'app : Réglages → « Notes Vivino depuis mon PC » → importer  vivino_resultats.json

Le script peut être interrompu (Ctrl+C) et relancé : il reprend là où il s'est arrêté.
"""
import argparse
import json
import os
import sys
import threading
import time
from pathlib import Path

os.environ.setdefault("CAVE_CACHE_DIR", str(Path(__file__).resolve().parent / ".cache_local"))


def _save(path: Path, results: list) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"version": 1, "results": results}, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("todo", help="vivino_a_chercher.json téléchargé depuis l'app")
    ap.add_argument("-o", "--output", default="vivino_resultats.json")
    ap.add_argument("--workers", type=int, default=1, help="navigateurs en parallèle (1 à 3)")
    ap.add_argument("--visible", action="store_true", help="afficher la fenêtre Chrome")
    ap.add_argument("--limit", type=int, default=0, help="ne traiter que N vins (test)")
    args = ap.parse_args()

    from cave.browser import LazyDriver, make_driver
    from cave.vivino import build_query, extract_region, fetch_vivino

    todo = json.loads(Path(args.todo).read_text(encoding="utf-8"))["wines"]
    out = Path(args.output)
    results: list = []
    if out.exists():
        results = json.loads(out.read_text(encoding="utf-8")).get("results", [])
    done = {(r["slug"], r["name"]) for r in results}
    queue = [w for w in todo if (w["slug"], w["name"]) not in done]
    if args.limit:
        queue = queue[:args.limit]
    total = len(queue)
    print(f"{len(todo)} vins dans la liste · {len(done)} déjà faits · {total} à traiter", flush=True)
    if not total:
        return 0

    lock = threading.Lock()
    counter = {"n": 0, "found": 0}
    t0 = time.time()

    def worker(chunk):
        drv = LazyDriver(lambda: make_driver(fast=True, headless=not args.visible))
        try:
            for w in chunk:
                try:
                    vd = fetch_vivino(drv, w["name"], w.get("vintage"), slug=w["slug"],
                                      region=extract_region(w["name"]))
                except Exception as e:
                    print(f"  ❌ {w['name'][:50]} — {type(e).__name__}: {str(e)[:100]}", flush=True)
                    continue
                with lock:
                    results.append({"slug": w["slug"], "name": w["name"], "key": build_query(w["name"]), "data": vd})
                    counter["n"] += 1
                    ok = bool(vd.get("rating"))
                    counter["found"] += ok
                    el = time.time() - t0
                    eta = el / counter["n"] * (total - counter["n"])
                    print(f"  {'✅' if ok else '🔍'} [{counter['n']}/{total}] {w['name'][:50]} — "
                          f"{('★ %s · %s avis' % (vd['rating'], vd.get('ratings_count'))) if ok else 'introuvable'}"
                          f" · reste ~{int(eta // 60)} min", flush=True)
                    if counter["n"] % 10 == 0:
                        _save(out, results)
        finally:
            try:
                drv.quit()
            except Exception:
                pass

    n_w = max(1, min(args.workers, 3, total))
    threads = [threading.Thread(target=worker, args=(queue[i::n_w],), daemon=True) for i in range(n_w)]
    try:
        for t in threads:
            t.start()
        while any(t.is_alive() for t in threads):
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nInterrompu : sauvegarde…", flush=True)
    finally:
        _save(out, results)
    print(f"\nTerminé : {counter['found']} notes trouvées sur {counter['n']} vins → {out}", flush=True)
    print("Importez ce fichier dans l'app (Réglages → Notes Vivino depuis mon PC).", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
