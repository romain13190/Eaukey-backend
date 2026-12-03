# etl_donnees_semaine_safe.py
# Python 3.10+ | SQLAlchemy + pg8000 | Connexion directe
# Lance:  python /root/etl_donnees_semaine_safe.py

import os
import argparse
import sqlalchemy
from sqlalchemy import text
from sqlalchemy.engine import URL
import logging
import json
from datetime import datetime, timezone
import sys

DDL_CREATE = """
CREATE TABLE IF NOT EXISTS donnees_semaine (
  jour                  date      NOT NULL,
  nom_automate          text      NOT NULL,

  -- Volumes/jour (deltas positives)
  vol_renvoi_m3         numeric   DEFAULT 0,
  vol_adoucie_m3        numeric   DEFAULT 0,
  vol_relevage_m3       numeric   DEFAULT 0,

  -- Taux recyclage (0..1)
  taux_recyclage        numeric,

  -- Désinfection (moyenne: chlore_mv/3.0)
  taux_desinfection     numeric,

  -- Pressions moyennes/jour
  p1_mbar               integer,
  p2_mbar               integer,
  p3_mbar               integer,
  p4_mbar               integer,
  p5_mbar               integer,

  -- Température moyenne/jour (°C)
  temp_moy_c            numeric,

  -- Chlore moyen/jour (mg/L)
  chlore_moy_mg_l       numeric,

  -- pH moyen/jour
  ph_moyen              numeric,

  -- Électricité: somme des deltas kWh/jour
  conso_kwh             numeric,

  -- Conductivites (moy + med)
  cond_traitement_moy                numeric,
  cond_traitement_med                numeric,
  cond_renvoi_moy                    numeric,
  cond_renvoi_med                    numeric,

  -- Hauteurs cuves (moy + med, en %)
  hauteur_cuve_traitement_moy_pc     numeric,
  hauteur_cuve_traitement_med_pc     numeric,
  hauteur_cuve_disconnection_moy_pc  numeric,
  hauteur_cuve_disconnection_med_pc  numeric,

  created_at            timestamptz DEFAULT now(),
  updated_at            timestamptz DEFAULT now(),

  PRIMARY KEY (jour, nom_automate)
);

CREATE INDEX IF NOT EXISTS donnees_semaine_idx_automate_jour
  ON donnees_semaine (nom_automate, jour);
"""

UPSERT = """
WITH
today AS (
  SELECT date_trunc('day', now())::date AS d
),
jours AS (
  SELECT generate_series((SELECT d FROM today) - INTERVAL '7 days',
                         (SELECT d FROM today) - INTERVAL '1 day',
                         '1 day')::date AS jour
),
autos AS (
  SELECT DISTINCT nom_automate FROM mesures_aggregate
  UNION
  SELECT DISTINCT nom_automate FROM mesures
),
grid AS (
  SELECT a.nom_automate, j.jour
  FROM autos a CROSS JOIN jours j
),

-- ===== MESURES : volumes & indicateurs (RESTE sur mesures) =====
w_mesures AS (
  SELECT
    horodatage,
    nom_automate,
    compteur_eau_renvoi_m3,
    compteur_eau_adoucie_m3,
    compteur_eau_relevage_m3,
    CASE WHEN ph BETWEEN 200 AND 1200 THEN ph / 100.0 END AS ph_val,          -- pH 2..12, sinon sonde absente/HS
    CASE WHEN chlore_mv > 0 AND chlore_mv <= 2000 THEN chlore_mv / 3.0 END AS taux_desinf  -- redox 0..2000 mV
  FROM mesures
  WHERE horodatage >= (SELECT d FROM today) - INTERVAL '7 days'
    AND horodatage <  (SELECT d FROM today)
),

-- ===== Volumes & électricité : incréments horaires de mesures_aggregate =====
-- Même règle que le rapport mensuel (backend.py /rapport/mensuel) : une heure
-- dont l'incrément dépasse 50 m3 (ou 200 kWh) est une remise à zéro ou un
-- compteur défaillant -> écartée. Avant : deltas bruts des index de compteurs,
-- qui comptaient les sauts de compteur (ex. 2022123.0 : 224 M m3 en 7 jours).
agg_h AS (
  SELECT
    rounded_timestamp::date AS jour,
    nom_automate,
    compteur_eau_renvoi   AS r,
    compteur_eau_adoucie  AS a,
    compteur_eau_relevage AS rl,
    compteur_electrique   AS e
  FROM mesures_aggregate
  WHERE rounded_timestamp >= (SELECT d FROM today) - INTERVAL '7 days'
    AND rounded_timestamp <  (SELECT d FROM today)
),
vols AS (
  SELECT
    jour, nom_automate,
    ROUND(COALESCE(SUM(r)  FILTER (WHERE r BETWEEN 0 AND 50 AND a BETWEEN 0 AND 50), 0)::numeric, 2) AS vol_renvoi_m3,
    ROUND(COALESCE(SUM(a)  FILTER (WHERE r BETWEEN 0 AND 50 AND a BETWEEN 0 AND 50), 0)::numeric, 2) AS vol_adoucie_m3,
    ROUND(COALESCE(SUM(rl) FILTER (WHERE rl BETWEEN 0 AND 50), 0)::numeric, 2)                     AS vol_relevage_m3,
    ROUND(COALESCE(SUM(e)  FILTER (WHERE e BETWEEN 0 AND 200), 0)::numeric, 2)                     AS conso_kwh
  FROM agg_h
  GROUP BY 1,2
),

ph_jour AS (
  SELECT
    date_trunc('day', horodatage)::date AS jour,
    nom_automate,
    ROUND(AVG(ph_val)::numeric, 2) AS ph_moyen
  FROM w_mesures
  GROUP BY 1,2
),

desinf_jour AS (
  SELECT
    date_trunc('day', horodatage)::date AS jour,
    nom_automate,
    ROUND(AVG(taux_desinf)::numeric, 2) AS taux_desinfection
  FROM w_mesures
  GROUP BY 1,2
),

-- ===== MESURES : pressions / temp / chlore / élec (depuis mesures) =====
w_moy AS (
  SELECT
    horodatage,
    nom_automate,
    pression1_mbar, pression2_mbar, pression3_mbar, pression4_mbar, pression5_mbar,
    CASE WHEN temperature_deg > 0 AND temperature_deg <= 600 THEN temperature_deg END AS temperature_deg,  -- 0..60 C
    CASE WHEN chlore_mv > 0 AND chlore_mv <= 2000 THEN chlore_mv END AS chlore_mv
  FROM mesures
  WHERE horodatage >= (SELECT d FROM today) - INTERVAL '7 days'
    AND horodatage <  (SELECT d FROM today)
),

press_jour AS (
  SELECT
    date_trunc('day', horodatage)::date AS jour,
    nom_automate,
    ROUND(AVG(pression1_mbar)) AS p1_mbar,
    ROUND(AVG(pression2_mbar)) AS p2_mbar,
    ROUND(AVG(pression3_mbar)) AS p3_mbar,
    ROUND(AVG(pression4_mbar)) AS p4_mbar,
    ROUND(AVG(pression5_mbar)) AS p5_mbar
  FROM w_moy
  GROUP BY 1,2
),

temp_jour AS (
  SELECT
    date_trunc('day', horodatage)::date AS jour,
    nom_automate,
    ROUND((AVG(temperature_deg) / 10.0)::numeric, 1) AS temp_moy_c
  FROM w_moy
  GROUP BY 1,2
),

chlore_moy_jour AS (
  SELECT
    date_trunc('day', horodatage)::date AS jour,
    nom_automate,
    ROUND(AVG(chlore_mv)::numeric, 2) AS chlore_moy_mg_l
  FROM w_moy
  GROUP BY 1,2
),

-- ===== Conductivites & hauteurs cuves (depuis mesures) =====
cond_cuve_jour AS (
  SELECT
    date_trunc('day', horodatage)::date AS jour,
    nom_automate,
    ROUND(AVG(CASE WHEN conductivite_traitement > 0 THEN conductivite_traitement END)::numeric, 2) AS cond_traitement_moy,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY CASE WHEN conductivite_traitement > 0 THEN conductivite_traitement END))::numeric, 2) AS cond_traitement_med,
    ROUND(AVG(CASE WHEN conductivite_renvoi > 0 THEN conductivite_renvoi END)::numeric, 2) AS cond_renvoi_moy,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY CASE WHEN conductivite_renvoi > 0 THEN conductivite_renvoi END))::numeric, 2) AS cond_renvoi_med,
    ROUND(AVG(hauteur_cuve_traitement_pc)::numeric, 2)                                       AS hauteur_cuve_traitement_moy_pc,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY hauteur_cuve_traitement_pc))::numeric, 2) AS hauteur_cuve_traitement_med_pc,
    ROUND(AVG(hauteur_cuve_disconnection_pc)::numeric, 2)                                    AS hauteur_cuve_disconnection_moy_pc,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY hauteur_cuve_disconnection_pc))::numeric, 2) AS hauteur_cuve_disconnection_med_pc
  FROM mesures
  WHERE horodatage >= (SELECT d FROM today) - INTERVAL '7 days'
    AND horodatage <  (SELECT d FROM today)
  GROUP BY 1,2
),

final AS (
  SELECT
    g.jour,
    g.nom_automate,

    GREATEST(COALESCE(v.vol_renvoi_m3, 0), 0)   AS vol_renvoi_m3,
    GREATEST(COALESCE(v.vol_adoucie_m3, 0), 0)  AS vol_adoucie_m3,
    GREATEST(COALESCE(v.vol_relevage_m3, 0), 0) AS vol_relevage_m3,

    COALESCE(
      LEAST(
        GREATEST(
          (v.vol_renvoi_m3 - v.vol_adoucie_m3)
            / NULLIF(v.vol_renvoi_m3, 0),
          0
        ),
        1
      ),
      0
    ) AS taux_recyclage,

    GREATEST(d.taux_desinfection, 0) AS taux_desinfection,

    p.p1_mbar, p.p2_mbar, p.p3_mbar, p.p4_mbar, p.p5_mbar,

    t.temp_moy_c,

    GREATEST(c.chlore_moy_mg_l, 0) AS chlore_moy_mg_l,

    ph.ph_moyen,

    GREATEST(COALESCE(v.conso_kwh, 0), 0) AS conso_kwh,

    cc.cond_traitement_moy,
    cc.cond_traitement_med,
    cc.cond_renvoi_moy,
    cc.cond_renvoi_med,
    cc.hauteur_cuve_traitement_moy_pc,
    cc.hauteur_cuve_traitement_med_pc,
    cc.hauteur_cuve_disconnection_moy_pc,
    cc.hauteur_cuve_disconnection_med_pc
  FROM grid g
  LEFT JOIN vols            v  ON (v.jour,  v.nom_automate)  = (g.jour, g.nom_automate)
  LEFT JOIN desinf_jour     d  ON (d.jour,  d.nom_automate)  = (g.jour, g.nom_automate)
  LEFT JOIN press_jour      p  ON (p.jour,  p.nom_automate)  = (g.jour, g.nom_automate)
  LEFT JOIN temp_jour       t  ON (t.jour,  t.nom_automate)  = (g.jour, g.nom_automate)
  LEFT JOIN chlore_moy_jour c  ON (c.jour,  c.nom_automate)  = (g.jour, g.nom_automate)
  LEFT JOIN ph_jour         ph ON (ph.jour, ph.nom_automate) = (g.jour, g.nom_automate)
  LEFT JOIN cond_cuve_jour  cc ON (cc.jour, cc.nom_automate) = (g.jour, g.nom_automate)
)

INSERT INTO donnees_semaine AS ds (
  jour, nom_automate,
  vol_renvoi_m3, vol_adoucie_m3, vol_relevage_m3,
  taux_recyclage,
  taux_desinfection,
  p1_mbar, p2_mbar, p3_mbar, p4_mbar, p5_mbar,
  temp_moy_c,
  chlore_moy_mg_l,
  ph_moyen,
  conso_kwh,
  cond_traitement_moy, cond_traitement_med,
  cond_renvoi_moy, cond_renvoi_med,
  hauteur_cuve_traitement_moy_pc, hauteur_cuve_traitement_med_pc,
  hauteur_cuve_disconnection_moy_pc, hauteur_cuve_disconnection_med_pc,
  updated_at
)
SELECT
  jour, nom_automate,
  vol_renvoi_m3, vol_adoucie_m3, vol_relevage_m3,
  taux_recyclage,
  taux_desinfection,
  p1_mbar, p2_mbar, p3_mbar, p4_mbar, p5_mbar,
  temp_moy_c,
  chlore_moy_mg_l,
  ph_moyen,
  conso_kwh,
  cond_traitement_moy, cond_traitement_med,
  cond_renvoi_moy, cond_renvoi_med,
  hauteur_cuve_traitement_moy_pc, hauteur_cuve_traitement_med_pc,
  hauteur_cuve_disconnection_moy_pc, hauteur_cuve_disconnection_med_pc,
  now()
FROM final
ON CONFLICT (jour, nom_automate) DO UPDATE SET
  vol_renvoi_m3   = EXCLUDED.vol_renvoi_m3,
  vol_adoucie_m3  = EXCLUDED.vol_adoucie_m3,
  vol_relevage_m3 = EXCLUDED.vol_relevage_m3,
  taux_recyclage  = EXCLUDED.taux_recyclage,
  taux_desinfection = EXCLUDED.taux_desinfection,
  p1_mbar         = EXCLUDED.p1_mbar,
  p2_mbar         = EXCLUDED.p2_mbar,
  p3_mbar         = EXCLUDED.p3_mbar,
  p4_mbar         = EXCLUDED.p4_mbar,
  p5_mbar         = EXCLUDED.p5_mbar,
  temp_moy_c      = EXCLUDED.temp_moy_c,
  chlore_moy_mg_l = EXCLUDED.chlore_moy_mg_l,
  ph_moyen        = EXCLUDED.ph_moyen,
  conso_kwh       = EXCLUDED.conso_kwh,
  cond_traitement_moy               = EXCLUDED.cond_traitement_moy,
  cond_traitement_med               = EXCLUDED.cond_traitement_med,
  cond_renvoi_moy                   = EXCLUDED.cond_renvoi_moy,
  cond_renvoi_med                   = EXCLUDED.cond_renvoi_med,
  hauteur_cuve_traitement_moy_pc    = EXCLUDED.hauteur_cuve_traitement_moy_pc,
  hauteur_cuve_traitement_med_pc    = EXCLUDED.hauteur_cuve_traitement_med_pc,
  hauteur_cuve_disconnection_moy_pc = EXCLUDED.hauteur_cuve_disconnection_moy_pc,
  hauteur_cuve_disconnection_med_pc = EXCLUDED.hauteur_cuve_disconnection_med_pc,
  updated_at      = now();
"""

# Supprimer la ligne du jour courant pour ne conserver que jusqu'à J-1
DELETE_TODAY_ROW = """
WITH today AS (SELECT date_trunc('day', now())::date AS d)
DELETE FROM donnees_semaine ds
USING today
WHERE ds.jour = today.d;
"""

# --- Cleanup: ne conserver que [J-7 .. J] ---
CLEANUP_KEEP_LAST_8_DAYS = """
DELETE FROM donnees_semaine ds
USING (SELECT (date_trunc('day', now()) - INTERVAL '7 days')::date AS cutoff) t
WHERE ds.jour < t.cutoff;
"""

# --- Verrou transactionnel anti-collision (clé dédiée à l'ETL "semaine") ---
LOCK_SQL = "SELECT pg_try_advisory_xact_lock(1, 2001) AS ok"

class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "func": record.funcName,
            "line": record.lineno,
        }
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)

def _setup_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    fh = logging.FileHandler(os.environ.get("ETL_LOG_FILE", "/logs/etl_logs.jsonl"), encoding="utf-8")
    fh.setFormatter(JsonFormatter())
    logger.addHandler(fh)
    return logger

logger = _setup_logger("etl.semaines")

def connect_with_connector() -> sqlalchemy.engine.base.Engine:
    """Connexion directe à Cloud SQL via IP publique (IP déjà autorisée)."""
    db_user = os.environ["DB_USER"]
    db_pass = os.environ["DB_PASSWORD"]
    db_name = os.environ.get("DB_NAME", "EaukeyCloudSQLv1")
    db_host = os.environ["DB_HOST"]

    url = URL.create(
        drivername="postgresql+pg8000",
        username=db_user,
        password=db_pass,
        host=db_host,
        port=5432,
        database=db_name,
    )
    return sqlalchemy.create_engine(url)

def run(engine: sqlalchemy.engine.base.Engine, rebuild: bool = False):
    with engine.begin() as conn:
        # Petit timeout de verrou pour éviter d'attendre indéfiniment
        conn.execute(text("SET LOCAL lock_timeout = '5s'"))
        # Troncatures en Europe/Paris pour alignement métier
        conn.execute(text("SET LOCAL TIME ZONE 'Europe/Paris'"))

        # Un seul ETL "semaine" à la fois
        got = conn.execute(text(LOCK_SQL)).scalar()
        if not got:
            logger.info("Skip: un autre ETL donnees_semaine est déjà en cours (advisory lock).")
            return

        conn.execute(text(DDL_CREATE))
        if rebuild:
            logger.info("REBUILD: truncating donnees_semaine")
            conn.execute(text("TRUNCATE donnees_semaine"))
        # S'assurer qu'aucune ligne 'jour = aujourd'hui' n'est conservée
        conn.execute(text(DELETE_TODAY_ROW))
        conn.execute(text(UPSERT))
        conn.execute(text(CLEANUP_KEEP_LAST_8_DAYS))
    logger.info("OK: donnees_semaine mise à jour (fenêtre [J-7 .. J] conservée).")

def main(rebuild=False):
    """Point d'entrée du script ETL."""
    engine = connect_with_connector()
    run(engine, rebuild=rebuild)
    return "OK", 200

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild", action="store_true",
                        help="Truncate destination table and recalculate from scratch")
    args = parser.parse_args()
    try:
        logger.info("ETL semaines: start")
        result = main(rebuild=args.rebuild)
        logger.info("ETL semaines: done")
        print(result)
    except Exception:
        logger.exception("ETL semaines: failed")
        sys.exit(1)
