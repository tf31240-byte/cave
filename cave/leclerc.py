"""Leclerc : lecture du catalogue (pages produits)."""
import re
import time
from bs4 import BeautifulSoup
# AUTO-IMPORTS
from .vivino import _CARD_VINTAGE_RE, _EAN_OFFER_RE, _EAN_URL_RE, _PAGE_NUM_RE, _PRICE_CSS1_RE, _PRICE_CSS2_RE, _PRICE_FALLBACK_RE, extract_grapes_from_name, extract_volume_cl
from .config import CACHE_DIR, MAX_PAGES, STORE_CODE
from .storage import update_price_history
from .browser import make_driver
# END-AUTO

# ═══════════════════════════════════════════════════════════════════════════
# SCRAPING LECLERC
# ═══════════════════════════════════════════════════════════════════════════

def leclerc_url(slug: str, page: int = 1) -> str:
    # Le magasin se passe en paramètre de requête (c'est ce que fait le bouton « Disponible en rayon » du site) :
    # l'ancien fragment « #oaf-sign-code= » n'est jamais envoyé au serveur.
    return f"https://www.e.leclerc/cat/{slug}?oaf-sign-code={STORE_CODE}&page={page}"

_PER_UNIT_RE = re.compile(r"^\s*(?:€\s*)?/\s*(?:L|l|kg|KG|100\s*g)(?![a-z])|/\s*(?:L|kg)(?![a-z])")


def _parse_price(card) -> float:
    """
    Extrait le prix d'une carte produit Leclerc.
    Plusieurs patterns en cascade pour résister aux changements de HTML du site.
    """
    # Pattern 1 : bloc dédié prix + dispo
    blk = card.find(class_=lambda c: c and "block-price-and-availability" in c.split())
    if blk:
        m = _PRICE_CSS1_RE.search(blk.get_text())
        if m: return float(f"{m.group(1)}.{m.group(2)}")

    # Pattern 2 : classes price-unit + price-cents (ancienne structure)
    ue = card.find_all(class_=lambda c: c and "price-unit"  in c.split())
    ce = card.find_all(class_=lambda c: c and "price-cents" in c.split())
    if ue and ce:
        try:
            return float(f"{ue[0].get_text(strip=True)}.{ce[0].get_text(strip=True).lstrip(',').strip()}")
        except ValueError: pass

    # Pattern 3 : microdata itemprop="price"
    mp = card.find(itemprop="price")
    if mp:
        val = mp.get("content") or mp.get_text(strip=True)
        try:
            return float(str(val).replace(",", ".").replace("€", "").strip())
        except ValueError: pass

    # Pattern 4b : prix éclaté « 8 € , 95 » (euros, symbole et centimes dans des éléments séparés)
    m = re.search(r"(?<![\d,.])(\d{1,3})\s*€\s*[,.]\s*(\d{2})(?!\d)", card.get_text(" "))
    if m:
        val = float(f"{m.group(1)}.{m.group(2)}")
        if 1.0 <= val <= 999.0:
            return val

    # Pattern 4 : tout élément dont la classe contient "price" ou "prix"
    for el in card.find_all(class_=lambda c: c and any(
            p in " ".join(c.split()).lower() for p in ("price", "prix", "amount"))):
        txt = el.get_text(strip=True)
        if _PER_UNIT_RE.search(txt):      # « 11,96 € / L » : prix au litre, pas le prix de vente
            continue
        m = _PRICE_CSS2_RE.search(txt)
        if m:
            try:
                val = float(f"{m.group(1)}.{m.group(2)}")
                if 1.0 <= val <= 999.0:   # sanity check : un vin coûte entre 1€ et 999€
                    return val
            except ValueError: pass

    # Pattern 5 (fallback ultime) : regex XX,XX € n'importe où dans le HTML de la carte
    # Robuste à tout changement CSS — on cherche le premier montant plausible
    _txt = card.get_text()
    for m in _PRICE_FALLBACK_RE.finditer(_txt):
        if _PER_UNIT_RE.match(_txt[m.end():m.end() + 8]):
            continue
        try:
            val = float(f"{m.group(1)}.{m.group(2)}")
            if 1.0 <= val <= 999.0:
                return val
        except ValueError: pass

    return 0.0

def _parse_cards_by_links(soup) -> list:
    """Plan B si la balise <app-product-card> a disparu : on repart des liens produit `/fp/<nom>-<EAN13>`.
    Pour chaque produit, on remonte jusqu'au plus petit bloc qui contient son prix sans toucher un autre produit."""
    import re as _re
    ean_re = _re.compile(r"/fp/[^?#\s]*?-(\d{13})(?:[/?#]|$)")
    by_ean: dict[str, list] = {}
    for a in soup.find_all("a", href=True):
        m = ean_re.search(a["href"])
        if m:
            by_ean.setdefault(m.group(1), []).append(a)
    wines = []
    for ean, links in by_ean.items():
        node, box = links[0], None
        for _ in range(8):
            node = node.parent
            if node is None or getattr(node, "name", None) in (None, "body", "html"):
                break
            eans = {ean_re.search(x["href"]).group(1) for x in node.find_all("a", href=True)
                    if ean_re.search(x["href"])}
            if len(eans) > 1:
                break
            box = node
            if "€" in node.get_text():
                break
        box = box or links[0]
        head = box.find(["h1", "h2", "h3", "h4"]) if hasattr(box, "find") else None
        name = (head.get_text(" ", strip=True) if head else "") or \
               max((a.get_text(" ", strip=True) for a in links), key=len, default="")
        name = " ".join(name.split())
        if not name:
            continue
        href = links[0]["href"]
        url = href if href.startswith("http") else f"https://www.e.leclerc{href}"
        img = box.find("img") if hasattr(box, "find") else None
        image = (img.get("src") or img.get("data-src") or "") if img else ""
        ym = _CARD_VINTAGE_RE.search(name)
        wines.append({"name": name, "price": _parse_price(box), "url": url, "ean": ean, "image": image,
                      "vintage": int(ym.group(1)) if ym else None,
                      "grapes_hint": extract_grapes_from_name(name), "volume_cl": extract_volume_cl(name)})
    return wines


def parse_page(html: str) -> tuple[list, int]:
    """
    Parse une page Leclerc en une seule passe BeautifulSoup.
    Retourne (wines: list[dict], nb_pages: int).
    Évite de parser le même HTML deux fois (parse_cards puis get_nb_pages).
    """
    soup  = BeautifulSoup(html, "html.parser")
    wines = []
    for card in soup.find_all("app-product-card"):
        lbl  = card.find(class_="product-label")
        name = lbl.get_text(strip=True) if lbl else ""
        if not name: continue
        lnk  = card.find("a", href=True)
        href = lnk["href"] if lnk else ""
        url  = href if href.startswith("http") else f"https://www.e.leclerc{href}"
        em   = _EAN_OFFER_RE.search(card.decode_contents())
        ean  = em.group(1) if em else ""
        if not ean:
            m2 = _EAN_URL_RE.search(url)
            ean = m2.group(1) if m2 else ""
        img   = card.find("img")
        image = ""
        if img:
            image = img.get("src") or img.get("data-src") or \
                    img.get("data-srcset", "").split()[0] or ""
        ym = _CARD_VINTAGE_RE.search(name)
        wines.append({"name": name, "price": _parse_price(card),
                      "url": url, "ean": ean, "image": image,
                      "vintage":     int(ym.group(1)) if ym else None,
                      "grapes_hint": extract_grapes_from_name(name),
                      "volume_cl":   extract_volume_cl(name)})
    if not wines:
        wines = _parse_cards_by_links(soup)
    nums = [int(m.group(1))
            for a in soup.find_all("a", href=True)
            if (m := _PAGE_NUM_RE.search(a["href"]))]
    return wines, (max(nums) if nums else 1)


def parse_cards(html: str) -> list:
    """Extrait uniquement les cartes produit (sans pagination). Voir parse_page() pour l'usage combiné."""
    return parse_page(html)[0]


def get_nb_pages(html: str) -> int:
    """Nombre de pages de résultats. Voir parse_page() pour l'usage combiné."""
    return parse_page(html)[1]



def store_cookies() -> dict:
    """Cookies que le nouveau site e.leclerc lit pour connaître le magasin (relevés sur un navigateur réel)."""
    return {
        "default_pickup": f"signCode={STORE_CODE}",
        "selected_pickup": f"signCode={STORE_CODE}_pickupId=FR97524_storeName=BLAGNAC",
        # valeur exacte relevée sur un navigateur réel (magasin de Blagnac)
        "store": (f"id={STORE_CODE}t101t1_name=BLAGNAC_slug=blagnac_urlStore="
                  f"https://www.e.leclerc/mag/e-leclerc-blagnac_postCode=31715_signCode={STORE_CODE}"),
        "store_priority": "default",
        "oafSignCode": STORE_CODE,
        "oaf-sign-code": STORE_CODE,
    }


def _set_store_cookie(driver) -> None:
    """
    Injecte le cookie de sélection de magasin avant de scraper.
    Sans ce cookie, e.leclerc affiche les prix à 0 car le JS ne sait
    pas quel magasin charger (le fragment #oaf-sign-code= n'est pas fiable).
    """
    try:
        # Naviguer sur la page d'accueil pour établir le domaine
        driver.get("https://www.e.leclerc/")  # domaine cookie — catégorie indépendante
        # Injecter le cookie AVANT de recharger la vraie page
        from urllib.parse import quote
        for _n, _v in store_cookies().items():
            try:
                driver.add_cookie({"name": _n, "value": quote(_v, safe="") if _n in ("store", "selected_pickup", "default_pickup") else _v,
                                   "domain": ".e.leclerc", "path": "/", "secure": True})
            except Exception:
                pass
    except Exception:
        pass   # non-bloquant : l'app fonctionne même sans cookie



_BLOCK_MARKERS = {
    "captcha": "captcha", "datadome": "DataDome", "access denied": "Access Denied",
    "robot": "détection de robot", "are you a human": "vérification humaine",
    "cloudflare": "Cloudflare", "just a moment": "Cloudflare", "forbidden": "403 Forbidden",
    "unusual traffic": "trafic inhabituel", "pardon our interruption": "blocage anti-bot",
}


def _diagnose_page(driver, html: str) -> str:
    """Résumé lisible de ce que Leclerc a renvoyé + enregistrement de la page pour inspection."""
    low = (html or "").lower()
    try: title = (driver.title or "").strip()[:80]
    except Exception: title = "?"
    try: url = driver.current_url[:110]
    except Exception: url = "?"
    # Seul le texte visible compte : « captcha » ou « robot » apparaissent dans les scripts de toute page normale.
    visible = re.sub(r"<(script|style)\b.*?</\1>|<[^>]+>", " ", html or "", flags=re.S | re.I).lower()
    head = (title.lower() + " " + visible[:1500])
    hints = sorted({v for k, v in _BLOCK_MARKERS.items() if k in head})
    n_cards = low.count("<app-product-card")
    parts = [f"titre « {title} »", f"URL {url}", f"{len(html or '')//1000} ko", f"{n_cards} <app-product-card>"]
    if hints:
        parts.append("🚫 blocage probable : " + ", ".join(hints))
    elif n_cards:
        parts.append("cartes présentes mais illisibles : le format de la page a peut-être changé")
    else:
        parts.append("aucune carte : page vide ou chargement trop lent")
    try:
        logs = [e.get("message", "")[:160] for e in driver.get_log("browser") if e.get("level") == "SEVERE"][-4:]
        if logs:
            parts.append("console : " + " | ".join(logs))
    except Exception:
        pass
    try:
        parts.append("navigateur " + str(driver.capabilities.get("browserVersion", "?")))
    except Exception:
        pass
    try:
        (CACHE_DIR / "debug_leclerc.html").write_text(html or "", "utf-8")
    except Exception:
        pass
    return " · ".join(parts)


STORE_SEARCH_TERMS = ("31700", "Blagnac")      # code postal puis ville du magasin


def _dump_debug(name: str, text: str) -> None:
    try:
        (CACHE_DIR / name).write_text(text or "", "utf-8")
    except Exception:
        pass


def _browser_state(driver) -> str:
    """Cookies, clés de stockage et appels réseau récents : de quoi comprendre comment le site retient le magasin."""
    out = {}
    try: out["cookies"] = sorted(c["name"] for c in driver.get_cookies())
    except Exception: pass
    for k in ("localStorage", "sessionStorage"):
        try: out[k] = driver.execute_script(f"return Object.keys(window.{k})")
        except Exception: pass
    try:
        out["reseau"] = driver.execute_script(
            "return performance.getEntriesByType('resource').map(e=>e.name)"
            ".filter(n=>/e\\.leclerc\\/(api|cat|search|recherche)|live-api|offer|product-?search|signCode|store/i.test(n)"
            "&&!/_assets|media\\.e\\.leclerc/i.test(n)).slice(-30)")
    except Exception: pass
    import json as _json
    return _json.dumps(out, ensure_ascii=False)


def _panel_summary(driver) -> str:
    """Champs, boutons et cadres visibles après ouverture du sélecteur : sert à ajuster les sélecteurs CSS."""
    try:
        info = driver.execute_script("""
          const vis = e => !!(e.offsetWidth || e.offsetHeight || e.getClientRects().length);
          const d = (e) => (e.tagName + (e.id ? '#' + e.id : '') + (e.getAttribute('type') ? '[' + e.getAttribute('type') + ']' : '')
                            + (e.getAttribute('placeholder') ? ' ph=' + e.getAttribute('placeholder') : '')
                            + (e.getAttribute('aria-label') ? ' al=' + e.getAttribute('aria-label') : '')
                            + (e.innerText ? ' « ' + e.innerText.trim().slice(0, 30) + ' »' : ''));
          const sr = [...document.querySelectorAll('*')].filter(e => e.shadowRoot).length;
          return {iframes: document.querySelectorAll('iframe').length, shadow: sr,
                  dialogs: [...document.querySelectorAll('dialog, [role=dialog]')].filter(vis).map(d).slice(0, 4),
                  inputs: [...document.querySelectorAll('input')].filter(vis).map(d).slice(0, 8),
                  buttons: [...document.querySelectorAll('[id*=store] button, [role=dialog] button')].filter(vis).map(d).slice(0, 8)};""")
        import json as _json
        return _json.dumps(info, ensure_ascii=False)[:1200]
    except Exception as e:
        return f"illisible ({type(e).__name__})"


def _select_store(driver, log=None) -> bool:
    """Le site actuel n'affiche des vins qu'une fois un magasin choisi (« Choisir mon magasin »).
    On pilote le sélecteur de magasin comme un humain : ouvrir, taper le code postal, valider le magasin."""
    from selenium.webdriver.common.by import By
    from selenium.webdriver.common.keys import Keys
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC

    def say(m):
        if log: log(f"  🏬 {m}")

    try:
        btn = WebDriverWait(driver, 10).until(EC.presence_of_element_located((By.ID, "header-store-locator-btn")))
        driver.execute_script("arguments[0].click()", btn)
        say("Sélecteur de magasin ouvert")
        time.sleep(2)
        say("Éléments du panneau : " + _panel_summary(driver))
        field = WebDriverWait(driver, 12).until(lambda d: next(
            (e for e in d.find_elements(By.CSS_SELECTOR,
                "#header-store-locator input, [id*='store-locator'] input, [role=dialog] input")
             if e.is_displayed() and (e.get_attribute("type") or "text") in ("text", "search", "")), None))
        for term in STORE_SEARCH_TERMS:
            field.clear(); field.send_keys(term)
            time.sleep(1.5); field.send_keys(Keys.ENTER); time.sleep(3)
            clicked = driver.execute_script("""
                const want = arguments[0].toLowerCase();
                const cands = [...document.querySelectorAll('li, article, [role=listitem], [data-store], div')]
                    .filter(e => e.innerText && e.innerText.toLowerCase().includes(want) && e.innerText.length < 400
                                 && /leclerc/i.test(e.innerText));
                for (const c of cands.reverse()) {
                    const b = [...c.querySelectorAll('button, a')].find(x => /choisir|sélectionner|selectionner|ce magasin/i.test(x.innerText || ''));
                    if (b) { b.click(); return c.innerText.slice(0, 120).replace(/\n/g, ' '); }
                }
                return '';""", "blagnac")
            if clicked:
                say(f"Magasin choisi : {clicked}")
                time.sleep(3)
                return True
        say("Aucun magasin « Blagnac » cliquable dans la liste")
        try: _dump_debug("debug_leclerc_panel.html", driver.page_source)
        except Exception: pass
    except Exception as e:
        say(f"Sélection du magasin impossible : {type(e).__name__}: {str(e)[:120]}")
        try: _dump_debug("debug_leclerc_panel.html", driver.page_source)
        except Exception: pass
    return False


_HTTP_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0.0.0 Safari/537.36")


# Le HTML « navigateur » de Leclerc ne contient plus les vins (îlots JS) ; certains sites servent pourtant une
# version complète aux robots d'indexation / agents. On essaie donc plusieurs identités et on garde la première qui marche.
_BROWSER_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
    "Accept-Encoding": "gzip, deflate", "Cache-Control": "no-cache", "Pragma": "no-cache",
    "Sec-Fetch-Dest": "document", "Sec-Fetch-Mode": "navigate", "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-User": "?1", "Upgrade-Insecure-Requests": "1",
    "sec-ch-ua": '"Chromium";v="124", "Not.A/Brand";v="24", "Google Chrome";v="124"',
    "sec-ch-ua-mobile": "?0", "sec-ch-ua-platform": '"Windows"',
}
_HTTP_VARIANTS = [
    ("Chrome", {"User-Agent": _HTTP_UA, **_BROWSER_HEADERS}),
    ("Googlebot", {"User-Agent": "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"}),
    ("Bingbot", {"User-Agent": "Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)"}),
    ("Chrome mobile", {**{k: v for k, v in _BROWSER_HEADERS.items() if k != "sec-ch-ua-platform"}, "User-Agent": "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) "
                                      "Chrome/124.0.0.0 Mobile Safari/537.36"}),
    ("Sans cookies", {"User-Agent": _HTTP_UA, **_BROWSER_HEADERS, "_no_cookies": "1"}),
]


def _fix_mojibake(text: str) -> str:
    """Répare « ChÃ¢teau » → « Château » (UTF-8 lu à tort en latin-1) ; ne touche pas un texte déjà correct."""
    if not text or ("Ã" not in text and "â€" not in text):
        return text
    try:
        fixed = text.encode("latin-1").decode("utf-8")
        return fixed if "Ã" not in fixed else text
    except Exception:
        return text


def _scrape_leclerc_http(slug: str, log=None) -> list:
    """Lecture du rayon SANS navigateur, en essayant plusieurs identités HTTP (voir _HTTP_VARIANTS).
    Retourne [] si aucune ne renvoie de vins : on retombe alors sur Selenium."""
    try:
        import requests
    except Exception:
        return []
    if log: log("🌐 Lecture directe du rayon Leclerc (sans navigateur)…")
    from urllib.parse import quote
    for label, extra in _HTTP_VARIANTS:
        sess = requests.Session()
        if "_no_cookies" not in extra:
            for _n, _v in store_cookies().items():
                sess.cookies.set(_n, quote(_v, safe="") if _n in ("store", "selected_pickup", "default_pickup") else _v,
                                 domain=".e.leclerc", path="/")
        sess.headers.update({"Accept-Language": "fr-FR,fr;q=0.9,en-US;q=0.8,en;q=0.7"})
        sess.headers.update({k: v for k, v in extra.items() if k != "_no_cookies"})
        cards = _http_pages(sess, slug, label, log)
        if cards:
            if log: log(f"  ✅ Lecture directe réussie avec l'identité « {label} » : {len(cards)} vins")
            return cards
    return []


_NOPRICE_DUMPED: list = []      # une seule page de diagnostic par lancement


def _http_pages(sess, slug: str, label: str, log=None) -> list:
    cards, seen = [], set()
    _NOPRICE_DUMPED.clear()
    for p in range(1, MAX_PAGES + 1):
        url = leclerc_url(slug, p).split("#")[0]
        try:
            r = sess.get(url, timeout=30)
        except Exception as e:
            if log: log(f"  ⚠️ [{label}] requête impossible ({type(e).__name__}: {str(e)[:100]})")
            return cards
        if r.status_code != 200:
            if log: log(f"  ⚠️ [{label}] page {p} : HTTP {r.status_code} ({len(r.content)//1000} ko)")
            if p == 1: _dump_debug(f"debug_leclerc_http_{label.lower().replace(' ', '_')}.html", r.text)
            return cards
        html = r.content.decode("utf-8", "replace")      # le serveur n'indique pas le charset : ne pas laisser requests deviner
        page_cards, nb = parse_page(html)
        if p == 1 and page_cards:
            _dump_debug("debug_leclerc_http_ok.html", html)
        new = []
        for c in page_cards:
            k = c.get("ean") or c.get("name")
            if k and k not in seen:
                seen.add(k); new.append(c)
        if not new:
            if p == 1:
                _dump_debug(f"debug_leclerc_http_{label.lower().replace(' ', '_')}.html", r.text)
                if log: log(f"  ⚠️ [{label}] aucun vin dans le HTML : " + _diagnose_text(r.text))
            return cards
        no_price = sum(1 for c in new if not c.get("price"))
        if no_price and not _NOPRICE_DUMPED:
            _NOPRICE_DUMPED.append(p)
            _dump_debug("debug_leclerc_http_noprice.html", html)      # 1re page contenant des vins sans prix
        if log: log(f"  📄 [{label}] page {p} : +{len(new)} vins (total {len(cards) + len(new)})"
                    + (f" · ⚠️ {no_price} sans prix" if no_price else ""))
        cards.extend(new)
        if p >= nb and nb > 1:
            break
        time.sleep(1.0)
    return cards


def _diagnose_text(html: str) -> str:
    low = html.lower()
    title = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
    visible = re.sub(r"<(script|style)\b.*?</\1>|<[^>]+>", " ", html, flags=re.S | re.I).lower()
    hints = sorted({v for k, v in _BLOCK_MARKERS.items() if k in (title.group(1).lower() if title else "") + visible[:1500]})
    return (f"titre « {(title.group(1).strip() if title else '?')[:70]} » · {len(html)//1000} ko · "
            f"{low.count('/fp/')} liens produit" + (f" · 🚫 {', '.join(hints)}" if hints else ""))


def _scrape_all_leclerc_pages(driver, slug: str, log=None, use_http: bool = True) -> list:
    """
    Itère toutes les pages Leclerc et retourne la liste brute de toutes les cartes.
    Facteur commun de scrape_leclerc_full, check_availability, repair_zero_prices.

    Gestion du timing :
    - WebDriverWait jusqu'à ce que les cartes soient présentes (rapide si le site charge vite)
    - sleep court (0.8s) après wait réussi, sleep plus long (2.5s) si wait échoué
    """
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC
    if use_http:
        cards_http = _scrape_leclerc_http(slug, log)
        if cards_http:
            return cards_http
        if log: log("  ↪️ Lecture directe sans résultat : bascule sur le navigateur…")
    _CARD_CSS = "app-product-card, a[href*='/fp/']"
    all_cards, seen_keys = [], set()
    store_tried = False
    nb_pages = 1
    for p in range(1, MAX_PAGES + 1):
        if log: log(f"  📄 Page {p}/{nb_pages}…")
        cards, nb = [], nb_pages
        for attempt in range(1, 4 if p == 1 else 2):
            if attempt == 2:      # 2e essai « propre » : sans cookies
                try: driver.delete_all_cookies()
                except Exception: pass
                if log: log("  🧼 Nouvel essai sans cookies")
            driver.get(leclerc_url(slug, p))
            waited = False
            try:
                WebDriverWait(driver, 18 if attempt == 1 else 30).until(
                    EC.presence_of_element_located((By.CSS_SELECTOR, _CARD_CSS)))
                waited = True
            except Exception:
                pass
            time.sleep(0.8 if waited else 2.5)   # court si déjà chargé, long sinon
            try:   # défilement : certains blocs ne se chargent qu'au scroll
                driver.execute_script("window.scrollTo(0, document.body.scrollHeight/2)")
                time.sleep(0.5)
            except Exception:
                pass
            html = driver.page_source
            if p == 1:
                cards, nb = parse_page(html)
            else:
                cards = parse_cards(html)
            if cards:
                break
            if log:
                log(f"  ⚠️ Page {p} : aucune carte lue (essai {attempt}). {_diagnose_page(driver, html)}")
            if p == 1 and not store_tried and ("Choisir mon magasin" in html or "Aucun résultat" in html):
                store_tried = True
                if log: log("  🏬 Aucun magasin sélectionné sur le site : tentative de sélection (Blagnac)…")
                if _select_store(driver, log):
                    driver.get(leclerc_url(slug, p))
                    time.sleep(3)
                    continue
                if log: log(f"  🧪 État du navigateur : {_browser_state(driver)}")
            if attempt < (3 if p == 1 else 1):
                time.sleep(4 * attempt)
        if p == 1:
            nb_pages = min(nb, MAX_PAGES)
        if not cards:
            if log: log(f"  ⚠️ Page {p} vide — arrêt")
            break
        new = []
        for c in cards:
            k = c.get("ean") or c.get("name")
            if k and k not in seen_keys:
                seen_keys.add(k)
                new.append(c)
        all_cards.extend(new)
        if log: log(f"  ✅ Page {p} : +{len(new)} cartes (total {len(all_cards)})")
        if p >= nb_pages:
            break
    return all_cards

def fetch_catalogue_cards(slug: str, log=None) -> list:
    """Cartes brutes du rayon. Lecture directe d'abord (aucun navigateur : léger en mémoire) ;
    Chromium n'est lancé qu'en dernier recours, car il consomme l'essentiel de la mémoire de l'hébergeur."""
    cards = _scrape_leclerc_http(slug, log)
    if cards:
        return cards
    if log: log("  ↪️ Lecture directe sans résultat : bascule sur le navigateur…")
    driver = None
    try:
        driver = make_driver()
        _set_store_cookie(driver)
        return _scrape_all_leclerc_pages(driver, slug, log, use_http=False)
    finally:
        if driver is not None:
            try: driver.quit()
            except Exception: pass


def scrape_leclerc_full(slug: str, log=None) -> list:
    """Scrape complet Leclerc via _scrape_all_leclerc_pages."""
    if log: log(f"🌐 Scrape complet Leclerc ({slug})…")
    wines = fetch_catalogue_cards(slug, log)
    if log: log(f"✅ {len(wines)} vins récupérés")
    update_price_history(wines)
    return wines


def _eur(x) -> str:
    return f"{x:.2f} €".replace(".", ",") if isinstance(x, (int, float)) else "—"


def check_availability(slug: str, cached_wines: list, log=None, report: dict | None = None) -> list:
    """
    Relit le catalogue du magasin et met à jour le cache :
    - disponibilité (vin encore en rayon ou non) et prix des vins connus ;
    - **ajout des nouveaux vins** apparus au rayon (marqués `first_seen`).
    Les notes Vivino ne sont pas touchées. Si `report` est fourni, il reçoit le détail des
    changements (new, removed, back, price_changes) pour l'affichage.
    """
    fresh_cards: list[dict] = []
    try:
        if log: log(f"🌐 Lecture du rayon Leclerc ({slug})…")
        fresh_cards = fetch_catalogue_cards(slug, log)
    except Exception as e:
        if log: log(f"❌ Lecture du catalogue échouée : {e}")

    current_eans: set[str]        = {c["ean"] for c in fresh_cards if c.get("ean")}
    fresh_by_ean: dict[str, dict] = {c["ean"]: c for c in fresh_cards if c.get("ean")}
    fresh_by_name: dict[str, dict]= {c["name"]: c for c in fresh_cards}
    if log: log(f"📦 {len(fresh_cards)} fiches lues sur le site ({len(current_eans)} avec code-barres)")

    if not current_eans:
        if log: log("⚠️ Aucun code-barres récupéré : site inaccessible ou bloqué ? Catalogue laissé tel quel.")
        if report is not None:
            report.update(ok=False, new=[], removed=[], back=[], price_changes=[])
        return cached_wines

    now = time.time()
    result, new, removed, back, price_changes = [], [], [], [], []
    known_eans, known_names = set(), set()
    for w in cached_wines:
        w2 = dict(w)
        w2["name"] = _fix_mojibake(w2["name"])     # noms abîmés par un ancien décodage (« ChÃ¢teau »)
        was_available = w2.get("available", True)
        if w2.get("ean"):
            known_eans.add(w2["ean"])
            w2["available"] = w2["ean"] in current_eans
            fresh = fresh_by_ean.get(w2["ean"]) or fresh_by_name.get(w2["name"])
        else:
            fresh = fresh_by_name.get(w2["name"])
            if fresh is not None:
                w2["available"] = True
        known_names.add(w2["name"])
        if was_available and not w2["available"]:
            removed.append({"name": w2["name"], "price": w2.get("price")})
        elif not was_available and w2["available"]:
            back.append({"name": w2["name"], "price": w2.get("price")})
        if fresh and fresh.get("price") and fresh["price"] > 0 and fresh["price"] != w2.get("price"):
            price_changes.append({"name": w2["name"], "old": w2.get("price"), "new": fresh["price"]})
            w2["price"] = fresh["price"]
        result.append(w2)

    # Nouveaux vins : présents sur le site, inconnus du cache
    for c in fresh_cards:
        if (c.get("ean") and c["ean"] in known_eans) or (not c.get("ean") and c["name"] in known_names):
            continue
        if c.get("ean") is None and c["name"] in known_names:
            continue
        c2 = dict(c)
        c2["available"] = True
        c2["first_seen"] = now
        result.append(c2)
        known_names.add(c2["name"])
        if c2.get("ean"):
            known_eans.add(c2["ean"])
        new.append({"name": c2["name"], "price": c2.get("price")})

    update_price_history(result)
    for n in new:
        if log: log(f"➕ Nouveau : {n['name'][:48]} — {_eur(n['price'])}")
    for r in removed:
        if log: log(f"➖ Plus en rayon : {r['name'][:48]}")
    for b in back:
        if log: log(f"🔄 De retour en rayon : {b['name'][:48]}")
    for pc in price_changes:
        arrow = "📉" if (pc["new"] or 0) < (pc["old"] or 0) else "📈"
        if log: log(f"{arrow} Prix : {pc['name'][:40]} {_eur(pc['old'])} → {_eur(pc['new'])}")
    nok = sum(1 for w in result if w.get("available"))
    if log:
        log(f"✅ Catalogue à jour : {nok} en rayon · {len(result) - nok} indisponibles · "
            f"{len(new)} nouveaux · {len(removed)} retirés · {len(back)} revenus · "
            f"{len(price_changes)} prix modifiés")
    if report is not None:
        report.update(ok=True, total=len(result), available=nok, new=new, removed=removed,
                      back=back, price_changes=price_changes, fetched=len(fresh_cards))
    return result
