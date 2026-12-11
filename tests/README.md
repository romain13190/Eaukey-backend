# Tests

Scripts de test autonomes, à lancer **uniquement contre une base Postgres jetable locale** :
ils suppriment et recréent les tables dont ils ont besoin, avec des données synthétiques.
Ne jamais les pointer vers la base de production.

## Lancer

```bash
# 1. Base jetable (exemple)
initdb -D /tmp/pg_test -U postgres -A trust
pg_ctl -D /tmp/pg_test -o "-p 55434 -k /tmp -c listen_addresses=''" start

# 2. Dépendances du backend (pip install -r requirements.txt) + httpx pour TestClient
export RAPPORT_TEST_PGHOST=/tmp RAPPORT_TEST_PGPORT=55434
python tests/test_rapport_mensuel.py

# 3. Arrêt
pg_ctl -D /tmp/pg_test stop
```

| Script | Ce qu'il vérifie |
|---|---|
| `test_rapport_mensuel.py` | Rapport mensuel par client (`/rapport/mensuel`, `/html`, `/clients`) : calculs, remise à zéro de compteur, trou de données, M-1, cumul annuel, pannes, isolation entre clients, droits |
| `test_canal_email.py` (PR canal e-mail) | Canal e-mail de la messagerie (`/canaux/email/entrant`, relais des réponses de l'équipe, `/clients/{client_id}/contacts`) : secret, formats générique et Brevo, anti-boucle, idempotence, expéditeur inconnu / ambigu, escalade, droits. Variables `CANAL_TEST_PGHOST` / `CANAL_TEST_PGPORT`. Faux Wardian, SMTP intercepté |
| `test_email_relais.py` | Envoi des e-mails par le relais Google Apps Script (`_mail_envoyer`) : relais, redirection, refus, repli SMTP. Sans base ni réseau, aucun e-mail envoyé |
| `test_problemes_frequents.py` (PR problèmes fréquents) | Rapport des problèmes fréquents pour l'équipe (`/rapport/problemes`) |
| `test_photos_a_verifier.py` | File « photos à vérifier » (`/eau/a_verifier`, `/stats`) : motifs alerte / incertain / échantillon, une photo par station et par heure, heures déjà relues exclues, ordre, période, erreur du modèle sur l'échantillon noté à l'aveugle, droits (super admin). Variables `PHOTOS_TEST_PGHOST` / `PHOTOS_TEST_PGPORT` |
| `test_etat_stations.py` | Bloc « Vos stations » joint aux messages de l'agent SAV (`_etat_*`, `/chat/{client_id}/agent`) : uniquement les stations du client (piège : client rival cité dans la question), graphies du client, station muette, capteurs invalides masqués, dérive de pression, repères du parc, ≤ 3 stations détaillées, échec ou lenteur du calcul → l'agent répond sans bloc. Variables `ETAT_TEST_PGHOST` / `ETAT_TEST_PGPORT`. Faux Wardian |
