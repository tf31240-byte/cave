#!/usr/bin/env python3
"""Cherche les notes Vivino depuis VOTRE ordinateur (adresse en France, vrai Chrome).

Pourquoi : depuis les serveurs Streamlit Cloud, Vivino répond 403 / n'affiche aucun vin.

En 3 gestes (Windows) :
  1. App → Réglages → « Notes Vivino depuis mon PC » → télécharger la liste.
  2. Double-cliquer sur  Lancer_Vivino.bat  (il installe ce qu'il faut et trouve tout seul la liste
     dans Téléchargements ; il crée  vivino_resultats.json  au même endroit).
  3. App → même section → importer  vivino_resultats.json.

Ligne de commande : python vivino_local.py [liste.json] [--visible] [--workers 2] [--limit N]
Le script peut être interrompu (Ctrl+C / fenêtre fermée) et relancé : il reprend où il s'est arrêté.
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
    ap.add_argument("todo", nargs="?", help="vivino_a_chercher.json (par défaut : le plus récent de Téléchargements)")
    ap.add_argument("-o", "--output", help="défaut : vivino_resultats.json à côté de la liste")
    ap.add_argument("--workers", type=int, default=2, help="navigateurs en parallèle (1 à 3)")
    ap.add_argument("--visible", action="store_true", help="afficher la fenêtre Chrome")
    ap.add_argument("--limit", type=int, default=0, help="ne traiter que N vins (test)")
    args = ap.parse_args()

    from cave.browser import LazyDriver, make_driver
    from cave.vivino import build_query, extract_region, fetch_vivino, last_search_diag

    if args.todo:
        todo_path = Path(args.todo)
    else:
        found = sorted((Path.home() / "Downloads").glob("vivino_a_chercher*.json"), key=lambda p: p.stat().st_mtime)
        if not found:
            print("Aucune liste trouvée dans Téléchargements : téléchargez d'abord « vivino_a_chercher.json » "
                  "depuis l'app (Réglages → Notes Vivino depuis mon PC).")
            return 1
        todo_path = found[-1]
    print(f"Liste : {todo_path}", flush=True)
    todo = json.loads(todo_path.read_text(encoding="utf-8"))["wines"]
    out = Path(args.output) if args.output else todo_path.with_name("vivino_resultats.json")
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
                t_w = time.time()
                try:
                    vd = fetch_vivino(drv, w["name"], w.get("vintage"), slug=w["slug"],
                                      region=extract_region(w["name"]))
                except Exception as e:
                    print(f"  ❌ {w['name'][:50]} — {type(e).__name__}: {str(e)[:100]}", flush=True)
                    continue
                with lock:
                    dg = last_search_diag()
                    secs = round(time.time() - t_w, 1)
                    results.append({"slug": w["slug"], "name": w["name"], "key": build_query(w["name"]), "data": vd,
                                    "secs": secs, "diag": dg})
                    counter["n"] += 1
                    ok = bool(vd.get("rating"))
                    counter["found"] += ok
                    el = time.time() - t0
                    eta = el / counter["n"] * (total - counter["n"])
                    ss = dg.get("searches") or []
                    why = ("" if ok else " (" + ", ".join(f"{x['n']} résultats, meilleur score {x['score']}" for x in ss[:3]) + ")")
                    print(f"  {'✅' if ok else '🔍'} [{counter['n']}/{total}] {w['name'][:50]} — "
                          f"{('★ %s · %s avis' % (vd['rating'], vd.get('ratings_count'))) if ok else 'introuvable' + why}"
                          f" · {secs:.0f} s · reste ~{int(eta // 60)} min", flush=True)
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
