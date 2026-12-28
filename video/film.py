"""Monte video/demo.mp4 a partir des preuves reelles, des etats enregistres pendant le direct et de la narration.
   Besoin : pip install playwright ; ffmpeg ; un navigateur Chrome."""
import html, json, pathlib, re, subprocess, sys, tempfile, wave
from playwright.sync_api import sync_playwright

R = pathlib.Path(__file__).resolve().parents[1]
T = pathlib.Path(next((a for a in sys.argv[1:] if a[0] != "-"), None) or f"{tempfile.gettempdir()}/film"); T.mkdir(exist_ok=True)
APERCU = "--apercu" in sys.argv
NARR = json.loads((R / "video/narration.json").read_text(encoding="utf-8"))
MARGE = 0.7
lire = lambda f: (R / "preuves" / f).read_text(encoding="utf-8")
svg = lambda n: re.sub(r'width="[\d.]+pt" height="[\d.]+pt"', "", (s := (R / f"docs/schemas/{n}.svg").read_text(encoding="utf-8"))[s.index("<svg"):], count=1)


def prendre(f, *motifs, n=1):
    L = lire(f).split("\n"); out = []
    for m in motifs:
        i = next(i for i, l in enumerate(L) if re.search(m, l)); out += L[i:i + n]
    return "\n".join(l.replace("\t", "  ")[:104] for l in out)


def term(titre, texte):
    return f"<div class=term><h3>{titre}</h3><pre>{html.escape(texte)}</pre></div>"


CSS = """*{box-sizing:border-box}body{margin:0;width:1920px;height:1080px;overflow:hidden;background:#f5f6f8;font-family:Inter,sans-serif;color:#191919}
#s{position:absolute;inset:0 0 130px;padding:60px 90px;display:flex;flex-direction:column;justify-content:center;gap:30px}
#c{position:absolute;left:0;right:0;bottom:0;height:130px;background:#17212e;color:#fff;font-size:33px;line-height:1.3;display:flex;align-items:center;justify-content:center;text-align:center;padding:0 130px}
h1{font-size:76px;line-height:1.15;margin:0;color:#17406d}h2{font-size:52px;margin:0;color:#17406d}h3{font-size:27px;margin:0 0 8px}p{font-size:36px;margin:0;line-height:1.45}
.term pre{margin:0;background:#17212e;color:#e8eef5;border-radius:10px;padding:18px 24px;font:24px/1.42 'DejaVu Sans Mono',monospace;overflow:hidden}
.g{display:grid;grid-template-columns:1fr 1fr;gap:28px}.trois{display:grid;grid-template-columns:repeat(3,1fr);gap:28px}
.b{background:#fff;border:2px solid #dde1e6;border-radius:14px;padding:34px}.b b{display:block;font-size:92px;color:#257de0;line-height:1.1}.b p{font-size:31px}
table{border-collapse:collapse;font-size:35px;width:100%;background:#fff}td,th{border:2px solid #dde1e6;padding:15px 24px;text-align:left}th{background:#eef3f8}.cache{visibility:hidden}svg{width:100%;height:auto;max-height:720px}"""
v = lambda i, k: "" if i >= k else "cache"


def scene(nom, i):
    if nom == "titre":
        return "<p>ENIT, module Big Data, 2026-2027</p><h1>Qui attaque en ce moment,<br>et est-ce inhabituel ?</h1><p>Plateforme Lakehouse et Lambda temps réel</p><p style='margin-top:40px'>Mohamed Aziz Ncir, Ahmed Ben Chaaben, Amine Sridi<br>Encadrante : Mariem Zaouali</p>"
    if nom == "idee":
        return f"<h2>Une action de football est une ligne de données</h2><table><tr><th>Dans les TPs</th><th>Dans ce projet</th></tr><tr><td>Une commande</td><td>Une action : passe, tir…</td></tr><tr><td>Un restaurant</td><td>Un match</td></tr><tr><td>Le chiffre d'affaires</td><td>Les points d'attaque</td></tr></table><div class='trois {v(i,2)}'><div class=b><b>1</b><p>ballon joué près du but adverse</p></div><div class=b><b>5</b><p>tir vers le but</p></div><div class=b><b>10</b><p>but</p></div></div>"
    if nom == "architecture":
        return "<h2>Architecture Lambda</h2>" + svg("1-architecture")
    if nom == "batch":
        return "<h2>Le batch : HDFS, MapReduce, Sqoop, Hive</h2>" + f"<div class='{v(i,1)}'>" + term("HDFS : fichiers stockés et sains", prendre("04_hdfs.txt", r"^Status:", n=3)) + f"</div><div class='{v(i,2)}'>" + term("MapReduce sur YARN", prendre("05_mapreduce.txt", r"MAXIMUM : Passe", r"MAXIMUM : Argentine")) + f"</div><div class='{v(i,3)}'>" + term("Sqoop : PostgreSQL vers HDFS", re.sub(r"^\S+ \S+ INFO ", "", prendre("07_sqoop.txt", r"Retrieved 64"))) + f"</div><div class='{v(i,4)}'>" + term("Hive : les mêmes données en texte, Parquet, ORC", prendre("08_hive.txt", r"^15\.3 M", n=3)) + "</div>"
    if nom == "lakehouse":
        return "<h2>Le lakehouse Iceberg : Bronze, Silver, Gold</h2>" + svg("2-medaillon") + f"<div class='{v(i,4)}'>" + term("Partitionnement caché : un seul jour demandé", prendre("10_silver.txt", r"fichiers de la table")) + "</div>"
    if nom == "kafka":
        L = lire("13_kafka.txt").split("\n"); P = [i for i, l in enumerate(L) if "Partition: 0" in l]
        bloc = lambda k: "\n".join(re.sub(r"\s+Elr.*", "", l).replace("\tTopic: actions-foot\t", "").replace("\t", "   ") for l in L[P[k]:P[k] + 3])
        return "<h2>Kafka : 3 nœuds, 3 copies de chaque message</h2>" + term("Avant : 3 copies à jour (Isr)", bloc(0)) + f"<div class='{v(i,1)}'>" + term("kafka-3 arrêté : 2 copies, chaque partition garde un chef", bloc(1)) + f"</div><div class='{v(i,2)}'>" + term("kafka-3 revenu : 3 copies de nouveau", bloc(2)) + "</div>"
    if nom == "verification":
        return "<h2>Le direct est-il exact ?</h2>" + f"<div class='{v(i,1)}'>" + term("Réconciliation après les matchs", prendre("17_reconciliation.txt", r"^actions dans", n=4)) + f"</div><div class='trois {v(i,2)}'><div class=b><b>0</b><p>action perdue sur 7 158</p></div><div class='b {v(i,3)}'><b>0</b><p>différence sur 86 tranches</p></div><div class='b {v(i,3)}'><b>1 = 1</b><p>vue directe et vue batch identiques</p></div></div>"
    if nom == "fin":
        return "<h2>18 étapes sur 18 réussies</h2>" + term("Rejouer le direct", "python demo.py direct") + "<p>Code, rapport et preuves dans le dépôt foot-lakehouse.</p><p>Données : StatsBomb Open Data. Matchs réels de 2022, rejoués en accéléré.</p>"


def phrases(t):
    return re.findall(r"[^.?!]+[.?!]", t)


def duree(nom):
    with wave.open(str(R / f"video/audio/{nom}.wav")) as w:
        return w.getnframes() / w.getframerate()


def lisible(s):
    for a, b in ((" H D F S", " HDFS"), ("O R C", "ORC"), ("Yarn", "YARN"), ("TP deux", "TP2"), ("trente novembre deux mille vingt-deux", "30 novembre 2022"), ("soixante-deux", "62"), ("Sept mille cent cinquante-huit", "7 158"), ("Quatre-vingt-six", "86"), ("trente-deux", "32"), ("dix-huit", "18"), ("cinquante-huitième", "58e"), ("deux cents mégaoctets", "200 Mo"), ("quinze mégaoctets", "15 Mo"), ("un fichier sur quarante-cinq", "1 fichier sur 45")):
        s = s.replace(a, b)
    return s.strip()


def main():
    plan, cles = [], []
    etats = [json.loads(l) for l in lire("etats_du_direct.jsonl").split("\n") if l]
    minute = lambda e: min(m["minute"] for m in e["etat"]["matchs"])
    with sync_playwright() as pw:
        nav = pw.chromium.launch(channel="chrome"); page = nav.new_page(viewport={"width": 1920, "height": 1080})
        tab = nav.new_page(viewport={"width": 1670, "height": 826}, device_scale_factor=1920 / 1670)
        def photo(p, nom, **k):
            f = T / f"{nom}.jpg"; p.screenshot(path=str(f), type="jpeg", quality=93, **k); return f
        page.set_content(f"<style>{CSS}</style><div id=s></div><div id=c></div>")
        stats = lire("stats_equipes.json")
        tab.route("**/*", lambda r: r.fulfill(body=stats, content_type="application/json") if r.request.url.endswith("/stats") else r.fulfill(path=str(R / "dashboard/static/drapeaux" / r.request.url.split("/")[-1])) if "/drapeaux/" in r.request.url else r.fulfill(path=str(R / "dashboard/static" / ("equipes.html" if r.request.url.endswith("/equipes") else "index.html"))) if r.request.resource_type == "document" else r.abort())
        for nom, texte in NARR:
            P, D = phrases(texte), duree(nom); tot = sum(map(len, P)); t = 0; debut = sum(d for _, d in plan)
            bornes = []
            for p in P:
                d = D * len(p) / tot; bornes.append((t, t + d, lisible(p))); t += d
            if nom in ("direct", "equipes"):
                tab.goto("http://film.local/" + ("equipes" if nom == "equipes" else ""))
                if nom == "direct":
                    tab.add_style_tag(content="h1,.sous,main>p,footer{display:none!important}main{max-width:1640px!important;padding:14px!important}.carte{padding:14px 20px!important}#badge{position:fixed;right:20px;bottom:8px;background:#17212e;color:#fff;padding:5px 14px;border-radius:8px;font-size:17px}")
                    tab.evaluate("()=>{const b=document.createElement('div');b.id='badge';b.textContent='Enregistrement réel, affiché en accéléré';document.body.append(b)}")
                    m0 = lambda a: next(e["t"] for e in etats if minute(e) >= a or e is etats[-1])
                    # phrase -> minute de match affichee a la fin de cette phrase
                    cibles = [12, 25, 38, 50, 58, 76, 77, 200]
                    cibles = (cibles + [200] * 9)[:len(P)]
                    pts = [(0, etats[0]["t"])] + [(b[1], m0(c)) for b, c in zip(bornes, cibles)]
                    pts[-1] = (D * .97, etats[-1]["t"])
                    def vers(tr):
                        for (a, x), (b, y) in zip(pts, pts[1:]):
                            if tr <= y: return a + (b - a) * (tr - x) / max(y - x, 1e-6) if y > x else a
                        return D
                    evts = [(max(0, vers(e["t"])), "e", e["etat"]) for e in etats]
                else:
                    tab.wait_for_selector(".tete"); tab.add_style_tag(content="main{max-width:1640px!important;padding:14px 20px!important}h1{font-size:26px!important}.choix{grid-template-columns:repeat(16,1fr)!important;gap:5px!important;margin-bottom:12px!important}.choix button{padding:4px!important;font-size:0!important;justify-content:center}.choix img{width:44px}.sous,main>a,.note{display:none}.carte{padding:12px 20px!important}.tete img{width:56px}.phrase{margin:6px 0!important}h3{margin:8px 0 2px!important}svg{max-height:138px}dl{gap:4px!important}")
                    evts = []
                evts += [(a, "p", s) for a, _, s in bornes]; evts.sort(key=lambda x: (x[0], x[1] == "e"))
                img, cap, k = None, "", 0
                for j, (a, typ, val) in enumerate(evts):
                    fin = evts[j + 1][0] if j + 1 < len(evts) else D + MARGE
                    if typ == "e": tab.evaluate("e=>afficher(e)", val)
                    else: cap = val
                    if fin - a < 1 / 30: continue
                    if APERCU and j % 25 and j != len(evts) - 1: plan.append((None, fin - a)); continue
                    tab.wait_for_timeout(30)
                    haut = photo(tab, "h"); data = "data:image/jpeg;base64," + __import__("base64").b64encode(haut.read_bytes()).decode()
                    page.evaluate("([d,c])=>{const s=document.getElementById('s');s.style.padding=0;s.innerHTML=`<img style='width:1920px;height:950px' src='${d}'>`;document.getElementById('c').textContent=c;return s.firstChild.decode()}", [data, cap])
                    plan.append((photo(page, f"{nom}_{j:03d}"), fin - a))
            else:
                for i, (a, b, s) in enumerate(bornes):
                    page.evaluate("([h,c])=>{const s=document.getElementById('s');s.style.padding='';s.innerHTML=h;document.getElementById('c').textContent=c}", [scene(nom, i), s])
                    page.wait_for_timeout(60)
                    plan.append((photo(page, f"{nom}_{i}"), b - a + (MARGE if i == len(bornes) - 1 else 0)))
        nav.close()
    print("images", len(plan), "duree", round(sum(d for _, d in plan), 1))
    if APERCU: return
    # images placees sur une grille de 30 images/s, sans derive
    f, t, liste = 0, 0.0, []
    for img, d in plan:
        t += d; n = round(t * 30) - f; f += n
        if n > 0: liste += [f"file '{img}'", f"duration {n / 30:.6f}"]
    liste.append(f"file '{plan[-1][0]}'"); (T / "images.txt").write_text("\n".join(liste))
    son = []
    for nom, _ in NARR: son += ["-i", str(R / f"video/audio/{nom}.wav")]
    n = len(NARR); filt = "".join(f"[{i}:a]aresample=48000,apad=pad_dur={MARGE}[a{i}];" for i in range(n)) + "".join(f"[a{i}]" for i in range(n)) + f"concat=n={n}:v=0:a=1,loudnorm=I=-16:TP=-1.5[o]"
    subprocess.run(["ffmpeg", "-y", "-v", "error", *son, "-filter_complex", filt, "-map", "[o]", "-ar", "48000", "-c:a", "aac", "-b:a", "128k", str(T / "son.m4a")], check=True)
    tmp = T / "demo.tmp.mp4"
    subprocess.run(["ffmpeg", "-y", "-v", "error", "-f", "concat", "-safe", "0", "-i", str(T / "images.txt"), "-i", str(T / "son.m4a"), "-map", "0:v", "-map", "1:a", "-vf", "scale=out_range=tv,format=yuv420p", "-r", "30", "-c:v", "libx264", "-preset", "slow", "-tune", "animation", "-crf", "25", "-c:a", "aac", "-b:a", "80k", "-ac", "1", "-movflags", "+faststart", "-t", f"{f / 30:.3f}", str(tmp)], check=True)
    tmp.rename(R / "video/demo.mp4"); print("video/demo.mp4")


if __name__ == "__main__":
    main()
