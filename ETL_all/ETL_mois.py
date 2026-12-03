# etl_donnees_mois.py
# Python 3.10+ | SQLAlchemy + pg8000
# Connexion directe à la DB (IP publique)

import os
import argparse
import pg8000
import sqlalchemy
from sqlalchemy import text
from sqlalchemy.engine import URL
import logging
import json
from datetime import datetime, timezone
import sys

DDL_CREATE = """
CREATE TABLE IF NOT EXISTS donnees_mois (
  semaine_debut          date      NOT NULL,
  nom_automate           text      NOT NULL,

  -- Volumes hebdo (deltas de compteurs)
  vol_renvoi_m3          numeric   DEFAULT 0,
  vol_adoucie_m3         numeric   DEFAULT 0,
  vol_relevage_m3        numeric   DEFAULT 0,

  taux_recyclage         numeric,

-- Désinfection (depuis mesures.chlore_mv/3.0)
  taux_desinfection_avg  numeric,
  taux_desinfection_med  numeric,

  -- Pressions hebdo (moyennes)
  p1_mbar                integer,
  p2_mbar                integer,
  p3_mbar                integer,
  p4_mbar                integer,
  p5_mbar                integer,

  -- Température & chlore (moyenne + médiane)
  temp_moy_c             numeric,
  temp_med_c             numeric,
  chlore_moy_mg_l        numeric,
  chlore_med_mg_l        numeric,

  -- pH (moyenne + médiane)
  ph_moyen               numeric,
  ph_med                 numeric,

  -- Électricité (kWh) : delta hebdo
  conso_kwh              numeric,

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

  created_at             timestamptz DEFAULT now(),
  updated_at             timestamptz DEFAULT now(),

  PRIMARY KEY (semaine_debut, nom_automate)
);

CREATE INDEX IF NOT EXISTS donnees_mois_idx_automate_semaine
  ON donnees_mois (nom_automate, semaine_debut);
"""

UPSERT = """
WITH
w0 AS (SELECT date_trunc('week', now())::date AS w),
weeks AS (
  SELECT generate_series(
           (SELECT w FROM w0) - INTERVAL '3 weeks',
           (SELECT w FROM w0),
           '1 week'
         )::date AS semaine_debut
),
autos AS (
  SELECT DISTINCT nom_automate FROM mesures_aggregate
  UNION
  SELECT DISTINCT nom_automate FROM mesures
),
grid AS (
  SELECT a.nom_automate, weeks.semaine_debut
  FROM autos a CROSS JOIN weeks
),

-- Fenêtre utilisée partout (S-3 début → S fin-exclusive)
bounds AS (
  SELECT
    (SELECT semaine_debut FROM weeks ORDER BY semaine_debut LIMIT 1)                             AS t_min,
    (SELECT (semaine_debut + INTERVAL '1 week') FROM weeks ORDER BY semaine_debut DESC LIMIT 1) AS t_max_plus
),

-- ===== Volumes & électricité : incréments horaires de mesures_aggregate =====
-- Même règle que le rapport mensuel (backend.py /rapport/mensuel) : une heure
-- dont l'incrément dépasse 50 m3 (ou 200 kWh) est une remise à zéro ou un
-- compteur défaillant -> écartée. Avant : deltas bruts des index de compteurs,
-- qui comptaient les sauts de compteur (ex. 2022123.0 : 224 M m3 en 7 jours).
agg_h AS (
  SELECT
    date_trunc('week', rounded_timestamp)::date AS semaine_debut,
    nom_automate,
    compteur_eau_renvoi   AS r,
    compteur_eau_adoucie  AS a,
    compteur_eau_relevage AS rl,
    compteur_electrique   AS e
  FROM mesures_aggregate
  WHERE rounded_timestamp >= (SELECT t_min FROM bounds)
    AND rounded_timestamp <  (SELECT t_max_plus FROM bounds)
),
vols AS (
  SELECT
    semaine_debut, nom_automate,
    ROUND(COALESCE(SUM(r)  FILTER (WHERE r BETWEEN 0 AND 50 AND a BETWEEN 0 AND 50), 0)::numeric, 2) AS vol_renvoi_m3,
    ROUND(COALESCE(SUM(a)  FILTER (WHERE r BETWEEN 0 AND 50 AND a BETWEEN 0 AND 50), 0)::numeric, 2) AS vol_adoucie_m3,
    ROUND(COALESCE(SUM(rl) FILTER (WHERE rl BETWEEN 0 AND 50), 0)::numeric, 2)                     AS vol_relevage_m3,
    ROUND(COALESCE(SUM(e)  FILTER (WHERE e BETWEEN 0 AND 200), 0)::numeric, 2)                     AS conso_kwh
  FROM agg_h
  GROUP BY 1,2
),

-- ===== Désinfection & pH (RESTE sur mesures) =====
w_mes AS (
  SELECT
    date_trunc('week', horodatage)::date AS semaine_debut,
    nom_automate,
    (CASE WHEN chlore_mv > 0 AND chlore_mv <= 2000 THEN chlore_mv / 3.0 END)::numeric AS desinf,
    (CASE WHEN ph BETWEEN 200 AND 1200 THEN ph / 100.0 END)::numeric AS ph_val
  FROM mesures, bounds
  WHERE horodatage >= bounds.t_min
    AND horodatage <  bounds.t_max_plus
),
desinf_ph AS (
  SELECT
    semaine_debut, nom_automate,
    ROUND(AVG(desinf)::numeric, 2)                                                    AS taux_desinfection_avg,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY desinf))::numeric, 2)         AS taux_desinfection_med,
    ROUND(AVG(ph_val)::numeric, 2)                                                   AS ph_moyen,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY ph_val))::numeric, 2)         AS ph_med
  FROM w_mes
  GROUP BY 1,2
),

-- ===== Pressions / Température / Chlore (depuis mesures) =====
w_mesures_ptc AS (
  SELECT
    date_trunc('week', horodatage)::date AS semaine_debut,
    nom_automate,
    pression1_mbar, pression2_mbar, pression3_mbar, pression4_mbar, pression5_mbar,
    CASE WHEN temperature_deg > 0 AND temperature_deg <= 600 THEN temperature_deg END AS temperature_deg,  -- dixièmes °C, 0..60 C
    CASE WHEN chlore_mv > 0 AND chlore_mv <= 2000 THEN chlore_mv END AS chlore_mv  -- potentiel redox en mV (PAS des mg/L)
  FROM mesures, bounds
  WHERE horodatage >= bounds.t_min
    AND horodatage <  bounds.t_max_plus
),
press AS (
  SELECT
    semaine_debut, nom_automate,
    (ROUND(AVG(pression1_mbar)::numeric))::int AS p1_mbar,
    (ROUND(AVG(pression2_mbar)::numeric))::int AS p2_mbar,
    (ROUND(AVG(pression3_mbar)::numeric))::int AS p3_mbar,
    (ROUND(AVG(pression4_mbar)::numeric))::int AS p4_mbar,
    (ROUND(AVG(pression5_mbar)::numeric))::int AS p5_mbar
  FROM w_mesures_ptc
  GROUP BY 1,2
),
temp_chlore AS (
  SELECT
    semaine_debut, nom_automate,
    ROUND((AVG(temperature_deg)::numeric / 10.0), 1)                                             AS temp_moy_c,
    ROUND(((percentile_cont(0.5) WITHIN GROUP (ORDER BY temperature_deg))::numeric / 10.0), 1)   AS temp_med_c,
    ROUND(AVG(chlore_mv)::numeric, 2)                                                            AS chlore_moy_mg_l,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY chlore_mv))::numeric, 2)                  AS chlore_med_mg_l
  FROM w_mesures_ptc
  GROUP BY 1,2
),

-- ===== Conductivites & hauteurs cuves (depuis mesures) =====
cond_cuve AS (
  SELECT
    date_trunc('week', horodatage)::date AS semaine_debut,
    nom_automate,
    ROUND(AVG(CASE WHEN conductivite_traitement > 0 THEN conductivite_traitement END)::numeric, 2) AS cond_traitement_moy,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY CASE WHEN conductivite_traitement > 0 THEN conductivite_traitement END))::numeric, 2) AS cond_traitement_med,
    ROUND(AVG(CASE WHEN conductivite_renvoi > 0 THEN conductivite_renvoi END)::numeric, 2) AS cond_renvoi_moy,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY CASE WHEN conductivite_renvoi > 0 THEN conductivite_renvoi END))::numeric, 2) AS cond_renvoi_med,
    ROUND(AVG(hauteur_cuve_traitement_pc)::numeric, 2)                                       AS hauteur_cuve_traitement_moy_pc,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY hauteur_cuve_traitement_pc))::numeric, 2) AS hauteur_cuve_traitement_med_pc,
    ROUND(AVG(hauteur_cuve_disconnection_pc)::numeric, 2)                                    AS hauteur_cuve_disconnection_moy_pc,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY hauteur_cuve_disconnection_pc))::numeric, 2) AS hauteur_cuve_disconnection_med_pc
  FROM mesures, bounds
  WHERE horodatage >= bounds.t_min
    AND horodatage <  bounds.t_max_plus
  GROUP BY 1,2
),

final AS (
  SELECT
    g.semaine_debut,
    g.nom_automate,

    GREATEST(COALESCE(v.vol_renvoi_m3, 0), 0)   AS vol_renvoi_m3,
    GREATEST(COALESCE(v.vol_adoucie_m3, 0), 0)  AS vol_adoucie_m3,
    GREATEST(COALESCE(v.vol_relevage_m3, 0), 0) AS vol_relevage_m3,
    GREATEST(COALESCE(v.conso_kwh, 0), 0)       AS conso_kwh,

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

    d.taux_desinfection_avg,
    d.taux_desinfection_med,

    p.p1_mbar, p.p2_mbar, p.p3_mbar, p.p4_mbar, p.p5_mbar,

    t.temp_moy_c, t.temp_med_c,
    t.chlore_moy_mg_l, t.chlore_med_mg_l,

    d.ph_moyen, d.ph_med,

    cc.cond_traitement_moy, cc.cond_traitement_med,
    cc.cond_renvoi_moy, cc.cond_renvoi_med,
    cc.hauteur_cuve_traitement_moy_pc, cc.hauteur_cuve_traitement_med_pc,
    cc.hauteur_cuve_disconnection_moy_pc, cc.hauteur_cuve_disconnection_med_pc
  FROM grid g
  LEFT JOIN vols        v  ON (v.semaine_debut,  v.nom_automate)  = (g.semaine_debut, g.nom_automate)
  LEFT JOIN desinf_ph   d  ON (d.semaine_debut,  d.nom_automate)  = (g.semaine_debut, g.nom_automate)
  LEFT JOIN press       p  ON (p.semaine_debut,  p.nom_automate)  = (g.semaine_debut, g.nom_automate)
  LEFT JOIN temp_chlore t  ON (t.semaine_debut,  t.nom_automate)  = (g.semaine_debut, g.nom_automate)
  LEFT JOIN cond_cuve   cc ON (cc.semaine_debut, cc.nom_automate) = (g.semaine_debut, g.nom_automate)
)

INSERT INTO donnees_mois AS dm (
  semaine_debut, nom_automate,
  vol_renvoi_m3, vol_adoucie_m3, vol_relevage_m3,
  taux_recyclage,
  taux_desinfection_avg, taux_desinfection_med,
  p1_mbar, p2_mbar, p3_mbar, p4_mbar, p5_mbar,
  temp_moy_c, temp_med_c,
  chlore_moy_mg_l, chlore_med_mg_l,
  ph_moyen, ph_med,
  conso_kwh,
  cond_traitement_moy, cond_traitement_med,
  cond_renvoi_moy, cond_renvoi_med,
  hauteur_cuve_traitement_moy_pc, hauteur_cuve_traitement_med_pc,
  hauteur_cuve_disconnection_moy_pc, hauteur_cuve_disconnection_med_pc,
  updated_at
)
SELECT
  semaine_debut, nom_automate,
  vol_renvoi_m3, vol_adoucie_m3, vol_relevage_m3,
  taux_recyclage,
  taux_desinfection_avg, taux_desinfection_med,
  p1_mbar, p2_mbar, p3_mbar, p4_mbar, p5_mbar,
  temp_moy_c, temp_med_c,
  chlore_moy_mg_l, chlore_med_mg_l,
  ph_moyen, ph_med,
  conso_kwh,
  cond_traitement_moy, cond_traitement_med,
  cond_renvoi_moy, cond_renvoi_med,
  hauteur_cuve_traitement_moy_pc, hauteur_cuve_traitement_med_pc,
  hauteur_cuve_disconnection_moy_pc, hauteur_cuve_disconnection_med_pc,
  now()
FROM final
ON CONFLICT (semaine_debut, nom_automate) DO UPDATE SET
  vol_renvoi_m3         = EXCLUDED.vol_renvoi_m3,
  vol_adoucie_m3        = EXCLUDED.vol_adoucie_m3,
  vol_relevage_m3       = EXCLUDED.vol_relevage_m3,
  taux_recyclage        = EXCLUDED.taux_recyclage,
  taux_desinfection_avg = EXCLUDED.taux_desinfection_avg,
  taux_desinfection_med = EXCLUDED.taux_desinfection_med,
  p1_mbar               = EXCLUDED.p1_mbar,
  p2_mbar               = EXCLUDED.p2_mbar,
  p3_mbar               = EXCLUDED.p3_mbar,
  p4_mbar               = EXCLUDED.p4_mbar,
  p5_mbar               = EXCLUDED.p5_mbar,
  temp_moy_c            = EXCLUDED.temp_moy_c,
  temp_med_c            = EXCLUDED.temp_med_c,
  chlore_moy_mg_l       = EXCLUDED.chlore_moy_mg_l,
  chlore_med_mg_l       = EXCLUDED.chlore_med_mg_l,
  ph_moyen              = EXCLUDED.ph_moyen,
  ph_med                = EXCLUDED.ph_med,
  conso_kwh             = EXCLUDED.conso_kwh,
  cond_traitement_moy               = EXCLUDED.cond_traitement_moy,
  cond_traitement_med               = EXCLUDED.cond_traitement_med,
  cond_renvoi_moy                   = EXCLUDED.cond_renvoi_moy,
  cond_renvoi_med                   = EXCLUDED.cond_renvoi_med,
  hauteur_cuve_traitement_moy_pc    = EXCLUDED.hauteur_cuve_traitement_moy_pc,
  hauteur_cuve_traitement_med_pc    = EXCLUDED.hauteur_cuve_traitement_med_pc,
  hauteur_cuve_disconnection_moy_pc = EXCLUDED.hauteur_cuve_disconnection_moy_pc,
  hauteur_cuve_disconnection_med_pc = EXCLUDED.hauteur_cuve_disconnection_med_pc,
  updated_at            = now();
"""

# <-- Nettoyage : conserver uniquement 4 semaines (semaine courante incluse) -->
CLEANUP_KEEP_4 = """
DELETE FROM donnees_mois dm
USING (SELECT (date_trunc('week', now()) - INTERVAL '3 weeks')::date AS cutoff) t
WHERE dm.semaine_debut < t.cutoff;
"""

# <-- Verrou transactionnel pour éviter les deadlocks -->
LOCK_SQL = "SELECT pg_try_advisory_xact_lock(1, 2002) AS ok"  # clé dédiée à l’ETL donnees_mois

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

logger = _setup_logger("etl.mois")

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
        # Évite les blocages longs sur d'autres verrous
        conn.execute(text("SET LOCAL lock_timeout = '5s'"))
        # Alignement métier sur le fuseau Europe/Paris
        conn.execute(text("SET LOCAL TIME ZONE 'Europe/Paris'"))

        # Un seul ETL 'mois' à la fois
        got = conn.execute(text(LOCK_SQL)).scalar()
        if not got:
            logger.info("Skip: un autre ETL donnees_mois est déjà en cours (advisory lock).")
            return

        # Ordre inchangé
        conn.execute(text(DDL_CREATE))
        if rebuild:
            logger.info("REBUILD: truncating donnees_mois")
            conn.execute(text("TRUNCATE donnees_mois"))
        conn.execute(text(UPSERT))
        conn.execute(text(CLEANUP_KEEP_4))
    logger.info("OK: donnees_mois mis à jour (4 semaines conservées).")

def main(rebuild=False):
    """Point d'entrée du script ETL."""
    engine = connect_with_connector()
    run(engine, rebuild=rebuild)
    return 'OK'

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild", action="store_true",
                        help="Truncate destination table and recalculate from scratch")
    args = parser.parse_args()
    try:
        logger.info("ETL mois: start")
        result = main(rebuild=args.rebuild)
        logger.info("ETL mois: done")
        print(result)
    except Exception:
        logger.exception("ETL mois: failed")
        sys.exit(1)
