"""Tests du bloc « Vos stations » joint aux messages de l'agent SAV (fil /chat) :
_etat_donnees_client, _etat_constats, _etat_capteurs_invalides, _etat_bloc_client,
_etat_bloc_securise, _chat_agent_message(client_id=...), POST /chat/{client_id}/agent.

A lancer UNIQUEMENT contre une base Postgres jetable locale : le script SUPPRIME puis
recrée les tables automate, mesures, mesures_aggregate, donnees_annees, pannes, messages,
sav_fiches, chat_agent_conv, chat_fils et client_contacts.

    export ETAT_TEST_PGHOST=/chemin/du/socket   # ou 127.0.0.1
    export ETAT_TEST_PGPORT=55441
    python tests/test_etat_stations.py

Données 100 % synthétiques. Un client « rival » (station R1, lieu « Secretville », valeurs
reconnaissables) sert de piège : rien de lui ne doit apparaître dans le bloc d'un autre
client. Authentification simulée, faux Wardian (httpx.MockTransport) : AUCUN appel réseau.
"""
import datetime as dt
import json
import os
import sys
import time

import httpx
import psycopg

ICI = os.path.dirname(os.path.abspath(__file__))
DEPOT = os.path.dirname(ICI)

HOST = os.environ.get("ETAT_TEST_PGHOST", "")
PORT = os.environ.get("ETAT_TEST_PGPORT", "")
if not HOST or not PORT or not (HOST.startswith("/") or HOST in ("localhost", "127.0.0.1")):
    sys.exit("ETAT_TEST_PGHOST (socket local ou localhost) et ETAT_TEST_PGPORT sont obligatoires : "
             "base jetable locale uniquement.")

os.environ.update({
    "DB_NAME": "postgres", "DB_USER": "postgres", "DB_HOST": HOST, "DB_PASSWORD": "x",
    "PGPORT": PORT, "AUTH_SECRET": "test",
    "WARDIAN_API_KEY": "wsk_test", "WARDIAN_AGENT_ID": "agent_test",
})
for k in ("SMTP_HOST", "SMTP_USER", "SMTP_PASSWORD", "EMAIL_ENTRANT_SECRET"):
    os.environ.pop(k, None)
DSN = f"host={HOST} port={PORT} user=postgres dbname=postgres"

with psycopg.connect(DSN, autocommit=True) as c:
    c.execute("""
      DROP TABLE IF EXISTS messages, chat_agent_conv, chat_fils, client_contacts, automate, sav_fiches,
                           pannes, mesures, mesures_aggregate, donnees_annees;
      DO $$ BEGIN CREATE ROLE app_backend; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
      CREATE TABLE pannes (id serial PRIMARY KEY, client text, lieu text, nom_automate text, panne text,
        probleme text, date_debut timestamp, date_fin timestamp, created_by text, updated_at timestamp,
        cause text, action_realisee text, pieces_changees text, deplacement boolean, intervenant text,
        partage_sav boolean DEFAULT true);
      CREATE TABLE messages (id serial PRIMARY KEY, client_id text, sender_id int, content text,
                             file_url text, created_at timestamp DEFAULT now(), is_read boolean DEFAULT false);
      CREATE TABLE automate (nom_automate text PRIMARY KEY, client text, lieu text,
                             email text, email2 text, email3 text);
      CREATE TABLE mesures (horodatage timestamp, nom_automate varchar, pression1_mbar real,
        pression4_mbar real, pression5_mbar real, hauteur_cuve_traitement_pc real,
        hauteur_cuve_disconnection_pc real, chlore_mv real, ph real, temperature_deg real,
        conductivite_traitement real, conductivite_renvoi real);
      CREATE TABLE mesures_aggregate (rounded_timestamp timestamp, nom_automate varchar,
        avg_pression1 int, avg_pression2 int, avg_pression3 int, avg_pression4 int, avg_pression5 int,
        avg_hauteur_cuve_traitement int, avg_hauteur_cuve_disconnection int, avg_chlore int, avg_ph int,
        avg_temperature int, compteur_eau_renvoi int, compteur_eau_adoucie int, compteur_eau_relevage int,
        avg_hauteur_bidon1 int, avg_hauteur_bidon2 int, compteur_electrique int, avg_dilution int);
      CREATE TABLE donnees_annees (mois_debut date, nom_automate text, vol_renvoi_m3 numeric,
        vol_adoucie_m3 numeric, taux_recyclage numeric, conso_kwh numeric);
      INSERT INTO automate (nom_automate, client, lieu) VALUES
        ('S1', 'solo', 'Toulon'),
        ('M1', 'multi', 'Marseille Nord'),
        ('M2', 'multi', 'Marseille'),
        ('M3', 'multi', 'Aix'),
        ('M4', ' Multi ', 'Nîmes'),
        ('M5', 'multi', 'Avignon'),
        ('R1', 'rival', 'Secretville'),
        ('A1', 'ancien', 'Lyon');
    """)
    for nom in ("008_sav_fiches.sql", "009_chat_agent.sql", "012_chat_boite_reception.sql", "013_canaux.sql",
                "014_agent_pannes_fiches.sql"):
        chemin = os.path.join(DEPOT, "migrations", nom)
        if os.path.exists(chemin):
            c.execute(open(chemin).read())

sys.path.insert(0, DEPOT)
import backend  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

MAINTENANT = backend._rapport_maintenant().replace(second=0, microsecond=0)
HEURE = MAINTENANT.replace(minute=0)

# --- Données synthétiques ----------------------------------------------------------
# Toutes les stations sauf M2 envoient encore ; M2 est muette depuis 2 jours.
# S1 : P4 stable à 1 200 mbar pendant 30 j puis 1 900 sur les dernières 48 h (colmatage).
# M3 : sonde pH hors plage (1 500 brut = pH 15) et redox absent (0).
# R1 (rival) : valeurs reconnaissables (P4 7 777, pH 9,99).
VALEURS = {
    "S1": dict(p4=1200, p4_48h=1900, ph=720, cl=450),
    "M1": dict(p4=1300, p4_48h=1300, ph=710, cl=420),
    "M2": dict(p4=1250, p4_48h=1250, ph=705, cl=410),
    "M3": dict(p4=1100, p4_48h=1100, ph=1500, cl=0),
    "M4": dict(p4=1150, p4_48h=1150, ph=730, cl=430),
    "M5": dict(p4=1180, p4_48h=1180, ph=715, cl=440),
    "R1": dict(p4=7777, p4_48h=7777, ph=999, cl=777),
}
agg, mes = [], []
for nom, v in VALEURS.items():
    fin = HEURE - dt.timedelta(days=2) if nom == "M2" else HEURE
    h = HEURE - dt.timedelta(days=30)
    while h <= fin:
        recent = h > HEURE - dt.timedelta(hours=48)
        p4 = v["p4_48h"] if recent else v["p4"]
        agg.append((h, nom, 30, p4, p4 + 100, 80, 60, v["cl"], v["ph"], 150, 2, 1, 10))
        h += dt.timedelta(hours=1)
    t = MAINTENANT - (dt.timedelta(days=2) if nom == "M2" else dt.timedelta(minutes=10))
    mes.append((t, nom, 30, v["p4_48h"], v["p4_48h"] + 100, 80, 60, v["cl"], v["ph"], 150, 760, 820))
with psycopg.connect(DSN, autocommit=True) as c:
    with c.cursor() as cur:
        cur.executemany(
            "INSERT INTO mesures_aggregate (rounded_timestamp, nom_automate, avg_pression1, avg_pression4,"
            " avg_pression5, avg_hauteur_cuve_traitement, avg_hauteur_cuve_disconnection, avg_chlore, avg_ph,"
            " avg_temperature, compteur_eau_renvoi, compteur_eau_adoucie, compteur_electrique)"
            " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", agg)
        cur.executemany(
            "INSERT INTO mesures (horodatage, nom_automate, pression1_mbar, pression4_mbar, pression5_mbar,"
            " hauteur_cuve_traitement_pc, hauteur_cuve_disconnection_pc, chlore_mv, ph, temperature_deg,"
            " conductivite_traitement, conductivite_renvoi) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", mes)
        mois = MAINTENANT.date().replace(day=1)
        for i in range(3):
            m = (mois - dt.timedelta(days=28 * i)).replace(day=1)
            cur.execute("INSERT INTO donnees_annees VALUES (%s,'S1',%s,%s,%s,%s)", (m, 400 + i, 100, 0.75, 2800))
            cur.execute("INSERT INTO donnees_annees VALUES (%s,'R1',%s,%s,%s,%s)", (m, 9999, 1, 0.99, 77777))
        cur.execute("INSERT INTO donnees_annees VALUES (%s,'A1',100,20,0.8,500)",
                    ((MAINTENANT - dt.timedelta(days=70)).date().replace(day=1),))
        cur.execute("INSERT INTO pannes (client, lieu, nom_automate, panne, probleme, date_debut) VALUES "
                    "('solo','Toulon','S1','Pompe renvoi','Débit faible', now() - interval '3 days'),"
                    "('rival','Secretville','R1','Fuite secrète','Zorglub', now() - interval '1 day')")

USERS = {
    "solo": {"id": 7, "email": "s@x", "roles": ["client"], "client_id": "solo",
             "_automates": {"S1"}, "_clients": {"solo"}},
    "multi": {"id": 8, "email": "m@x", "roles": ["client"], "client_id": "multi",
              "_automates": {"M1", "M2", "M3", "M4", "M5"}, "_clients": {"multi"}},
    "vide": {"id": 9, "email": "v@x", "roles": ["client"], "client_id": "vide",
             "_automates": set(), "_clients": {"vide"}},
}


def fake_auth(request):
    tok = (request.headers.get("authorization") or "").split(" ")[-1]
    if tok not in USERS:
        raise backend.HTTPException(status_code=401, detail="no")
    return dict(USERS[tok])


backend._require_auth = fake_auth

# --- Faux Wardian ------------------------------------------------------------------
CALLS = []


def sse(ev, data):
    return f"event: {ev}\ndata: {json.dumps(data)}\n\n"


def handler(req):
    body = json.loads(req.content)
    CALLS.append(body)
    chunks = [sse("conversation", {"conversation_id": "conv-" + body["external_user_id"]}),
              sse("token", {"delta": "Réponse de test."}),
              sse("done", {"conversation_id": "conv-" + body["external_user_id"]})]
    return httpx.Response(200, content="".join(chunks).encode(), headers={"content-type": "text/event-stream"})


_RealAsync = httpx.AsyncClient
httpx.AsyncClient = lambda **kw: _RealAsync(transport=httpx.MockTransport(handler), **kw)

api = TestClient(backend.app)


def chat(who, text):
    r = api.post(f"/chat/{who}/agent", json={"content": text}, headers={"Authorization": f"Bearer {who}"})
    return r.status_code, r.text


ok = 0


def check(cond, label):
    global ok
    assert cond, label
    ok += 1
    print("  ok -", label)


def station(donnees, nom):
    return next(s for s in donnees if s["nom"] == nom)


RIVAL = ("R1", "Secretville", "rival", "7777", "7 777", "9,99", "9.99", "Fuite secrète", "Zorglub", "77777", "9999")

print("Task 1 — état des stations d'un client")
d_solo = backend._etat_donnees_client("solo")
check([s["nom"] for s in d_solo] == ["S1"], "solo : uniquement S1")
s1 = station(d_solo, "S1")
check(s1["maintenant"] is not None and s1["muette_depuis"] is None, "S1 : mesure récente, pas muette")
constats = backend._etat_constats(s1)
check(any("P4" in c and "hausse" in c for c in constats), f"test_constat_derive_p4 : {constats}")
check(any("Pompe renvoi" in p["panne"] for p in s1["pannes"]), "S1 : panne ouverte remontée")

d_multi = backend._etat_donnees_client("multi")
check(sorted(s["nom"] for s in d_multi) == ["M1", "M2", "M3", "M4", "M5"], "test_client_graphies : ' Multi ' compté, 5 stations")
m2 = station(d_multi, "M2")
check(m2["maintenant"] is None and m2["muette_depuis"] is not None
      and any("muette" in c for c in backend._etat_constats(m2)), "test_station_muette")
m3 = station(d_multi, "M3")
inval = backend._etat_capteurs_invalides(m3)
check("pH" in inval and m3["maintenant"].get("ph") is None, f"test_capteurs_invalides : pH masqué ({inval})")
check(not any(c.startswith("pH hors plage") for c in backend._etat_constats(m3)),
      "pH invalide : pas de constat « hors plage » tiré d'une sonde HS")
a1 = backend._etat_donnees_client("ancien")[0]
mois_a1 = (MAINTENANT - dt.timedelta(days=70)).strftime("%m/%Y")
check(a1["maintenant"] is None and any("plus de 30 jours" in c and mois_a1 in c for c in backend._etat_constats(a1)),
      "station muette depuis plus de 30 jours : dernier mois avec des données indiqué")
d_vide = backend._etat_donnees_client("vide")
check(d_vide == [], "client sans station : liste vide")

parc = backend._etat_reperes_parc()
check(parc["kwh_m3_median"] == 5.0 and parc["taux_recyclage_median"] == 50.0, f"repères parc : 5 kWh/m³, 50 % ({parc})")

print("Task 2 — bloc texte et chat")
bloc = backend._etat_bloc_client("solo", "et la station R1 à Secretville ?")
check(bloc.startswith("[VOS STATIONS") and "S1" in bloc and "[FIN DE VOS STATIONS]" in bloc, "bloc solo : S1 présente")
check(not any(x in bloc for x in RIVAL), "test_isolation_question_autre_client : rien du rival dans le bloc")

bloc_m = backend._etat_bloc_client("multi", "bonjour")
check(len(bloc_m) <= 6000, f"test_multi_stations_detail : bloc ≤ 6 000 car. ({len(bloc_m)})")
check(bloc_m.count("Maintenant") <= 3 and all(n in bloc_m for n in ("M1", "M2", "M3", "M4", "M5")),
      "test_multi_stations_detail : ≤ 3 détaillées, toutes citées")
bloc_m5 = backend._etat_bloc_client("multi", "problème à Avignon sur M5")
detail_m5 = bloc_m5.split("Station M5", 1)[1].split("Station ", 1)[0] if "Station M5" in bloc_m5 else ""
check("Maintenant" in detail_m5, "test_station_citee_detaillee : M5 détaillée quand citée")
check(backend._etat_bloc_client("vide", "bonjour") == "", "test_client_sans_station : pas de bloc")

n = len(CALLS)
code, _ = chat("solo", "l'eau est trouble, et la station R1 à Secretville ?")
msg = CALLS[-1]["message"] if len(CALLS) > n else ""
check(code == 200 and "[VOS STATIONS —" in msg and "S1" in msg, "test_bloc_via_chat : bloc envoyé à l'agent")
bloc_envoye = msg[msg.index("[VOS STATIONS —"):msg.index("[FIN DE VOS STATIONS]")]
# (La consigne contient aussi la liste des types de pannes, commune à tous les clients : hors de ce test.)
check(not any(x in bloc_envoye for x in RIVAL), "via chat : rien du rival dans le bloc envoyé")
check("Vos stations" in msg and "n'invente" in msg.lower(), "consigne d'usage du bloc présente")

orig = backend._etat_donnees_client


def panne(*a, **k):
    raise RuntimeError("base indisponible")


backend._etat_donnees_client = panne
backend._ETAT_CACHE.clear()
n = len(CALLS)
code, texte = chat("solo", "bonjour")
check(code == 200 and len(CALLS) == n + 1 and "[VOS STATIONS —" not in CALLS[-1]["message"]
      and "ponse de test." in texte, "test_echec_calcul_chat_continue : agent appelé sans bloc")


def lent(*a, **k):
    time.sleep(5)
    return orig(*a, **k)


backend._etat_donnees_client = lent
t0 = time.monotonic()
check(backend._etat_bloc_securise("solo", "bonjour") == "" and time.monotonic() - t0 < 4.5,
      "calcul trop lent (> 3 s) : pas de bloc, pas d'attente")
backend._etat_donnees_client = orig

print(f"\n{ok} vérifications OK")
