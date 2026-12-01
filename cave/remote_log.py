"""Publication des journaux de l'app sur GitHub (branche `app-logs`) pour les consulter à distance.

Pourquoi : l'app tourne sur Streamlit Cloud, hors de portée de l'assistant qui la développe. En poussant le
journal, les rapports et quelques pages de diagnostic sur une branche dédiée du dépôt, il peut lire ce qui se
passe sans que l'utilisateur ait à copier-coller les logs.

Configuration (Streamlit Cloud → Settings → Secrets) :
    [logs]
    github_token = "github_pat_..."     # jeton fine-grained : dépôt « cave », permission Contents = Read and write
    repo   = "tf31240-byte/cave"        # facultatif
    branch = "app-logs"                 # facultatif

Tout est « au mieux » : une erreur de publication ne doit jamais perturber un scraping.
"""
import base64
import hashlib
import json
import os
import threading
import time

from .config import CACHE_DIR
# AUTO-IMPORTS
from .activity import format_event, load_report, read_events
# END-AUTO

_API = "https://api.github.com"
_DEFAULT_REPO = "tf31240-byte/cave"
_DEFAULT_BRANCH = "app-logs"
_MAX_DEBUG_CHARS = 250_000          # pages de diagnostic tronquées
_MAX_EVENTS = 1500
_MIN_INTERVAL_S = 20                # entre deux publications automatiques
_lock = threading.Lock()
_last = {"t": 0.0, "ok": None, "msg": "jamais publié"}


def _conf() -> dict:
    conf: dict = {}
    try:
        import streamlit as st
        conf = dict(st.secrets.get("logs", {}))
    except Exception:
        pass
    conf.setdefault("github_token", os.environ.get("CAVE_LOGS_TOKEN", ""))
    conf.setdefault("repo", _DEFAULT_REPO)
    conf.setdefault("branch", _DEFAULT_BRANCH)
    return conf


def remote_logs_configured() -> bool:
    return is_configured()


def remote_logs_status() -> dict:
    return status()


def is_configured() -> bool:
    return bool(_conf().get("github_token"))


def status() -> dict:
    return dict(_last)


def _headers(conf: dict) -> dict:
    return {"Authorization": f"Bearer {conf['github_token']}", "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "cave-app"}


def _rss_mb() -> float:
    try:
        for line in open("/proc/self/status"):
            if line.startswith("VmRSS:"):
                return round(int(line.split()[1]) / 1024, 1)
    except Exception:
        pass
    return 0.0


def _chromium_processes() -> int:
    n = 0
    try:
        for pid in os.listdir("/proc"):
            if pid.isdigit():
                try:
                    cmd = open(f"/proc/{pid}/cmdline", "rb").read(200).decode("utf-8", "ignore")
                except Exception:
                    continue
                if "chrom" in cmd.lower():
                    n += 1
    except Exception:
        pass
    return n


def collect_files(reason: str = "") -> dict:
    """Contenu à publier : {chemin dans le dépôt: texte}."""
    files: dict[str, str] = {}
    evs = read_events(limit=_MAX_EVENTS)
    files["logs/journal.txt"] = "\n".join(f"{e.get('level', 'info'):5} {e.get('kind', ''):9} {format_event(e)}"
                                          for e in evs) + "\n"
    for name in ("catalogue", "vivino"):
        rep = load_report(name)
        if rep:
            files[f"logs/report_{name}.json"] = json.dumps(rep, ensure_ascii=False, indent=1)
    sizes = {}
    try:
        for f in sorted(CACHE_DIR.glob("*.json")):
            sizes[f.name] = f.stat().st_size
    except Exception:
        pass
    try:
        import streamlit
        st_version = streamlit.__version__
    except Exception:
        st_version = "?"
    files["logs/meta.json"] = json.dumps({
        "publie_le": time.strftime("%Y-%m-%d %H:%M:%S"), "raison": reason,
        "memoire_mo": _rss_mb(), "processus_chromium": _chromium_processes(),
        "streamlit": st_version, "fichiers_cache": sizes}, ensure_ascii=False, indent=1)
    try:
        for f in (sorted(CACHE_DIR.glob("debug_leclerc*.html")) + sorted(CACHE_DIR.glob("debug_vivino*.html")))[:10]:
            txt = f.read_text("utf-8", "ignore")
            files[f"logs/debug/{f.name}"] = txt[:_MAX_DEBUG_CHARS] + (
                "\n<!-- tronqué -->" if len(txt) > _MAX_DEBUG_CHARS else "")
    except Exception:
        pass
    return files


def _blob_sha(text: str) -> str:
    data = text.encode("utf-8")
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def _ensure_branch(sess, conf: dict) -> None:
    repo, br = conf["repo"], conf["branch"]
    r = sess.get(f"{_API}/repos/{repo}/git/ref/heads/{br}", timeout=20)
    if r.status_code == 200:
        return
    base = sess.get(f"{_API}/repos/{repo}", timeout=20).json().get("default_branch", "main")
    sha = sess.get(f"{_API}/repos/{repo}/git/ref/heads/{base}", timeout=20).json()["object"]["sha"]
    c = sess.post(f"{_API}/repos/{repo}/git/refs", json={"ref": f"refs/heads/{br}", "sha": sha}, timeout=20)
    if c.status_code not in (200, 201):
        raise RuntimeError(f"création de la branche impossible (HTTP {c.status_code})")


def publish_logs(reason: str = "") -> tuple[bool, str]:
    """Pousse les journaux sur GitHub. Retourne (succès, message)."""
    conf = _conf()
    if not conf.get("github_token"):
        return False, "non configuré (secret [logs] github_token absent)"
    try:
        import requests
    except Exception:
        return False, "requests indisponible"
    with _lock:
        try:
            sess = requests.Session()
            sess.headers.update(_headers(conf))
            _ensure_branch(sess, conf)
            repo, br = conf["repo"], conf["branch"]
            tree = sess.get(f"{_API}/repos/{repo}/git/trees/{br}?recursive=1", timeout=30).json().get("tree", [])
            known = {t["path"]: t["sha"] for t in tree if t.get("type") == "blob"}
            pushed = 0
            for path, text in collect_files(reason).items():
                if known.get(path) == _blob_sha(text):
                    continue
                body = {"message": f"logs: {reason or 'mise à jour'}", "branch": br,
                        "content": base64.b64encode(text.encode("utf-8")).decode()}
                if path in known:
                    body["sha"] = known[path]
                r = sess.put(f"{_API}/repos/{repo}/contents/{path}", json=body, timeout=60)
                if r.status_code not in (200, 201):
                    raise RuntimeError(f"{path} : HTTP {r.status_code} {r.text[:120]}")
                pushed += 1
            msg = f"{pushed} fichier(s) publié(s) sur {repo}@{br}"
            _last.update(t=time.time(), ok=True, msg=msg)
            return True, msg
        except Exception as e:
            msg = f"échec : {type(e).__name__}: {str(e)[:160]}"
            _last.update(t=time.time(), ok=False, msg=msg)
            return False, msg


def publish_logs_async(reason: str = "") -> None:
    """Publication en arrière-plan, au plus une fois toutes les 20 s ; sans effet si non configuré."""
    if not is_configured() or time.time() - _last["t"] < _MIN_INTERVAL_S:
        return
    _last["t"] = time.time()
    threading.Thread(target=publish_logs, args=(reason,), daemon=True).start()
