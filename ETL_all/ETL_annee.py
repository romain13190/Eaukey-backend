# etl_donnees_annees_incremental.py
# Python 3.10+ | SQLAlchemy + pg8000 | Connexion directe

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
CREATE TABLE IF NOT EXISTS donnees_annees (
  mois_debut             date      NOT NULL,   -- début de mois (date_trunc('month', ...))
  nom_automate           text      NOT NULL,

  -- Volumes mensuels (deltas de compteurs)
  vol_renvoi_m3          numeric   DEFAULT 0,
  vol_adoucie_m3         numeric   DEFAULT 0,
  vol_relevage_m3        numeric   DEFAULT 0,

  -- Taux de recyclage (0..1)
  taux_recyclage         numeric,

  -- Désinfection (depuis mesures.chlore_mv/3.0)
  taux_desinfection_avg  numeric,
  taux_desinfection_med  numeric,

  -- Pressions mensuelles (moyennes)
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

  -- Électricité (kWh) : delta mensuel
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

  PRIMARY KEY (mois_debut, nom_automate)
);

CREATE INDEX IF NOT EXISTS donnees_annees_idx_automate_mois
  ON donnees_annees (nom_automate, mois_debut);
"""

# --- Verrou transactionnel anti-collision (clé dédiée à l'ETL "années") ---
LOCK_SQL = "SELECT pg_try_advisory_xact_lock(1, 2003) AS ok"  # clé dédiée à l'ETL donnees_annees

# 1) INSERT pour {M-5 .. M} basé uniquement sur "mesures" (recalcule et insère)
INSERT_LAST_SIX_FROM_MESURES = """
WITH
m AS (
  SELECT (date_trunc('month', now()) - INTERVAL '__DECALAGE__ months')::date AS m0
),
bounds AS (
  SELECT
    (SELECT (SELECT m0 FROM m) - INTERVAL '__FENETRE_MOINS_UN__ months') AS t_min,
    (SELECT (SELECT m0 FROM m) + INTERVAL '1 month')  AS t_max_plus,
    (SELECT (SELECT m0 FROM m) - INTERVAL '__FENETRE_MOINS_UN__ months') AS win_start
),
-- ===== Volumes & électricité : incréments horaires de mesures_aggregate =====
-- Même règle que le rapport mensuel (backend.py /rapport/mensuel) : une heure
-- dont l'incrément dépasse 50 m3 (ou 200 kWh) est une remise à zéro ou un
-- compteur défaillant -> écartée. Avant : deltas bruts des index de compteurs,
-- qui comptaient les sauts de compteur (ex. 2022123.0 : 224 M m3 en 7 jours).
agg_h AS (
  SELECT
    date_trunc('month', rounded_timestamp)::date AS mois_debut,
    nom_automate,
    compteur_eau_renvoi   AS r,
    compteur_eau_adoucie  AS a,
    compteur_eau_relevage AS rl,
    compteur_electrique   AS e
  FROM mesures_aggregate
  WHERE rounded_timestamp >= (SELECT win_start FROM bounds)
    AND rounded_timestamp <  (SELECT t_max_plus FROM bounds)
),
vols AS (
  SELECT
    mois_debut, nom_automate,
    ROUND(COALESCE(SUM(r)  FILTER (WHERE r BETWEEN 0 AND 50 AND a BETWEEN 0 AND 50), 0)::numeric, 2) AS vol_renvoi_m3,
    ROUND(COALESCE(SUM(a)  FILTER (WHERE r BETWEEN 0 AND 50 AND a BETWEEN 0 AND 50), 0)::numeric, 2) AS vol_adoucie_m3,
    ROUND(COALESCE(SUM(rl) FILTER (WHERE rl BETWEEN 0 AND 50), 0)::numeric, 2)                     AS vol_relevage_m3,
    ROUND(COALESCE(SUM(e)  FILTER (WHERE e BETWEEN 0 AND 200), 0)::numeric, 2)                     AS conso_kwh
  FROM agg_h
  GROUP BY 1,2
),
-- Désinfection & pH (Europe/Paris)
desinf_ph AS (
  SELECT
    date_trunc('month', horodatage)::date AS mois_debut,
    nom_automate,
    ROUND(AVG((CASE WHEN chlore_mv > 0 AND chlore_mv <= 2000 THEN chlore_mv / 3.0 END)::numeric), 2) AS taux_desinfection_avg,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY (CASE WHEN chlore_mv > 0 AND chlore_mv <= 2000 THEN chlore_mv / 3.0 END)))::numeric, 2) AS taux_desinfection_med,
    ROUND(AVG((CASE WHEN ph BETWEEN 200 AND 1200 THEN ph / 100.0 END)::numeric), 2) AS ph_moyen,
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY (CASE WHEN ph BETWEEN 200 AND 1200 THEN ph / 100.0 END)))::numeric, 2) AS ph_med
  FROM mesures, bounds
  WHERE horodatage >= bounds.t_min
    AND horodatage <  bounds.t_max_plus
  GROUP BY 1,2
),
-- Pressions / Température / Chlore (Europe/Paris)
press AS (
  SELECT
    date_trunc('month', horodatage)::date AS mois_debut,
    nom_automate,
    (ROUND(AVG(pression1_mbar)::numeric))::int AS p1_mbar,
    (ROUND(AVG(pression2_mbar)::numeric))::int AS p2_mbar,
    (ROUND(AVG(pression3_mbar)::numeric))::int AS p3_mbar,
    (ROUND(AVG(pression4_mbar)::numeric))::int AS p4_mbar,
    (ROUND(AVG(pression5_mbar)::numeric))::int AS p5_mbar
  FROM mesures, bounds
  WHERE horodatage >= bounds.t_min
    AND horodatage <  bounds.t_max_plus
  GROUP BY 1,2
),
temp_chlore AS (
  SELECT
    date_trunc('month', horodatage)::date AS mois_debut,
    nom_automate,
    ROUND((AVG(CASE WHEN temperature_deg > 0 AND temperature_deg <= 600 THEN temperature_deg END)::numeric / 10.0), 1) AS temp_moy_c,
    ROUND(((percentile_cont(0.5) WITHIN GROUP (ORDER BY CASE WHEN temperature_deg > 0 AND temperature_deg <= 600 THEN temperature_deg END))::numeric / 10.0), 1) AS temp_med_c,
    ROUND(AVG(CASE WHEN chlore_mv > 0 AND chlore_mv <= 2000 THEN chlore_mv END)::numeric, 2) AS chlore_moy_mg_l,  -- redox mV (nom historique)
    ROUND((percentile_cont(0.5) WITHIN GROUP (ORDER BY CASE WHEN chlore_mv > 0 AND chlore_mv <= 2000 THEN chlore_mv END))::numeric, 2) AS chlore_med_mg_l
  FROM mesures, bounds
  WHERE horodatage >= bounds.t_min
    AND horodatage <  bounds.t_max_plus
  GROUP BY 1,2
),
-- Conductivites & hauteurs cuves (Europe/Paris)
cond_cuve AS (
  SELECT
    date_trunc('month', horodatage)::date AS mois_debut,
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
    v.mois_debut,
    v.nom_automate,
    v.vol_renvoi_m3,
    v.vol_adoucie_m3,
    v.vol_relevage_m3,
    v.conso_kwh,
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
  FROM vols v
  LEFT JOIN desinf_ph   d  ON (d.mois_debut,  d.nom_automate)  = (v.mois_debut, v.nom_automate)
  LEFT JOIN press       p  ON (p.mois_debut,  p.nom_automate)  = (v.mois_debut, v.nom_automate)
  LEFT JOIN temp_chlore t  ON (t.mois_debut,  t.nom_automate)  = (v.mois_debut, v.nom_automate)
  LEFT JOIN cond_cuve   cc ON (cc.mois_debut, cc.nom_automate) = (v.mois_debut, v.nom_automate)
  WHERE v.mois_debut >= (SELECT win_start FROM bounds)
)
INSERT INTO donnees_annees AS da (
  mois_debut, nom_automate,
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
  mois_debut, nom_automate,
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
FROM final;
"""

# 2) Purge : conserver 12 mois glissants (M-11 .. M)
DELETE_KEEP_LAST12 = """
DELETE FROM donnees_annees da
USING (SELECT (date_trunc('month', now()) - INTERVAL '11 months')::date AS cutoff) t
WHERE da.mois_debut < t.cutoff;
"""

# 3) Effacer la fenêtre {M-5 .. M} avant réinsertion
DELETE_WINDOW_LAST_SIX = """
WITH
m AS (SELECT (date_trunc('month', now()) - INTERVAL '__DECALAGE__ months')::date AS m0),
months AS (
  SELECT generate_series((SELECT m0 FROM m) - INTERVAL '__FENETRE_MOINS_UN__ months',
                         (SELECT m0 FROM m),
                         '1 month')::date AS mois_debut
)
DELETE FROM donnees_annees d
USING months
WHERE d.mois_debut = months.mois_debut;
"""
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
    sh = logging.StreamHandler(sys.stdout)
    fmt = JsonFormatter()
    fh.setFormatter(fmt)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    logger.propagate = False
    return logger

logger = _setup_logger("etl.annee")

# Nombre de mois recalculés (M-(n-1) .. M), 6 au plus (voir ANNEE_DECALAGE_MOIS).
FENETRE_MOIS = max(1, min(6, int(os.environ.get("ANNEE_FENETRE_MOIS", "6"))))
# Décale la fenêtre dans le passé (0 = se termine au mois courant). Au-delà de ~6 mois
# d'un coup, les médianes sur `mesures` dépassent temp_file_limit de Cloud SQL (11 Go) :
# pour recalculer 12 mois, lancer ANNEE_DECALAGE_MOIS=6 puis le passage normal.
DECALAGE_MOIS = max(0, min(11, int(os.environ.get("ANNEE_DECALAGE_MOIS", "0"))))


def _fenetre(sql: str) -> str:
    return (sql.replace("__FENETRE_MOINS_UN__", str(FENETRE_MOIS - 1))
               .replace("__DECALAGE__", str(DECALAGE_MOIS)))


def run(engine: sqlalchemy.engine.base.Engine, rebuild: bool = False):
    logger.info(f"run: start (fenetre {FENETRE_MOIS} mois, decalage {DECALAGE_MOIS})")
    try:
        with engine.begin() as conn:
            # Timeout court pour éviter l'attente bloquante + TZ cohérente
            conn.execute(text("SET LOCAL lock_timeout = '5s'"))
            conn.execute(text("SET LOCAL TIME ZONE 'Europe/Paris'"))

            # Un seul ETL "années" à la fois
            got = conn.execute(text(LOCK_SQL)).scalar()
            logger.info(f"advisory_lock_got={bool(got)}")
            if not got:
                logger.info("Skip: un autre ETL donnees_annees est déjà en cours (advisory lock).")
                return

            conn.execute(text(DDL_CREATE))
            if rebuild:
                logger.info("REBUILD: truncating donnees_annees")
                conn.execute(text("TRUNCATE donnees_annees"))
            else:
                # 1) Efface {M-5 .. M} puis insère les calculs depuis mesures
                res = conn.execute(text(_fenetre(DELETE_WINDOW_LAST_SIX)))
                logger.info(f"delete_window_last_six.rowcount={res.rowcount}")
            res = conn.execute(text(_fenetre(INSERT_LAST_SIX_FROM_MESURES)))
            logger.info(f"insert_last_six_from_mesures.rowcount={res.rowcount}")
            # 2) Purge au-delà de 12 mois glissants
            res = conn.execute(text(DELETE_KEEP_LAST12))
            logger.info(f"delete_keep_last12.rowcount={res.rowcount}")
    except Exception:
        logger.exception("run: failed")
        raise
    logger.info("run: success")

# --- Entrées "Cloud job" & exécution CLI ---
def main(request=None, rebuild=False):
    engine = connect_with_connector()
    run(engine, rebuild=rebuild)
    return "done"

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild", action="store_true",
                        help="Truncate destination table and recalculate from scratch")
    args = parser.parse_args()
    try:
        logger.info("ETL annee: start")
        result = main(rebuild=args.rebuild)
        logger.info("ETL annee: done")
        print(result)
    except Exception:
        logger.exception("ETL annee: failed")
        sys.exit(1)
