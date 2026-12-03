# etl_mesures_aggregate.py
# Agrégation horaire robuste (fenêtres) + datetimes UTC-aware

import os
from datetime import timedelta, timezone

import pandas as pd
import pg8000  # driver utilisé par SQLAlchemy via "postgresql+pg8000://"
import sqlalchemy
from sqlalchemy import text
from sqlalchemy.engine import URL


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


# --------- Helpers TZ ---------
def _to_utc(ts) -> pd.Timestamp:
    """Force ts en Timestamp UTC-aware (localize si naive, convert si tz déjà présente)."""
    t = pd.Timestamp(ts)
    return t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")


def _floor_hour_utc(ts) -> pd.Timestamp:
    return _to_utc(ts).floor("H")


def _now_prev_hour_utc() -> pd.Timestamp:
    # Heure pleine précédente en UTC (aware)
    return pd.Timestamp.now(tz="UTC").floor("H")


# --------- Lecture bornes ---------
def _get_last_aggregated_timestamp(engine):
    with engine.connect() as conn:
        last_ts = conn.execute(text("SELECT MAX(rounded_timestamp) FROM mesures_aggregate")).scalar()
    return _to_utc(last_ts) if last_ts else None


def _get_min_mesure_timestamp(engine):
    with engine.connect() as conn:
        min_ts = conn.execute(text("SELECT MIN(horodatage) FROM mesures")).scalar()
    return _to_utc(min_ts) if min_ts else None


# --------- Aggregation utils ---------
def _custom_diff(series: pd.Series) -> float:
    non_zero = series[series.fillna(0) != 0]
    if non_zero.empty:
        return 0.0
    d = float(non_zero.max() - non_zero.min())
    return d if d > 0 else 0.0


def migrate_mesures_to_moyenne(engine, window_hours: int = 24, overlap_hours: int = 1):
    # Point de départ
    start_from = _get_last_aggregated_timestamp(engine)
    if start_from is None:
        min_ts = _get_min_mesure_timestamp(engine)
        if min_ts is None:
            print("Aucune donnée dans mesures.")
            return
        start_from = _floor_hour_utc(min_ts)
    else:
        start_from = _floor_hour_utc(start_from) + pd.Timedelta(hours=1)

    hard_stop = _now_prev_hour_utc()
    if start_from >= hard_stop:
        print("Rien de nouveau à agréger.")
        return

    insert_sql = """
        INSERT INTO mesures_aggregate (
            rounded_timestamp, nom_automate,
            avg_pression1, avg_pression2, avg_pression3, avg_pression4, avg_pression5,
            avg_hauteur_cuve_traitement, avg_hauteur_cuve_disconnection,
            avg_chlore, avg_ph, avg_temperature,
            compteur_eau_renvoi, compteur_eau_adoucie, compteur_eau_relevage,
            avg_hauteur_bidon1, avg_hauteur_bidon2,
            compteur_electrique,
            avg_dilution
        ) VALUES (
            :rounded_timestamp, :nom_automate,
            :avg_pression1, :avg_pression2, :avg_pression3, :avg_pression4, :avg_pression5,
            :avg_hauteur_cuve_traitement, :avg_hauteur_cuve_disconnection,
            :avg_chlore, :avg_ph, :avg_temperature,
            :compteur_eau_renvoi, :compteur_eau_adoucie, :compteur_eau_relevage,
            :avg_hauteur_bidon1, :avg_hauteur_bidon2,
            :compteur_electrique,
            :avg_dilution
        )
        ON CONFLICT (rounded_timestamp, nom_automate) DO UPDATE SET
            avg_pression1 = EXCLUDED.avg_pression1,
            avg_pression2 = EXCLUDED.avg_pression2,
            avg_pression3 = EXCLUDED.avg_pression3,
            avg_pression4 = EXCLUDED.avg_pression4,
            avg_pression5 = EXCLUDED.avg_pression5,
            avg_hauteur_cuve_traitement = EXCLUDED.avg_hauteur_cuve_traitement,
            avg_hauteur_cuve_disconnection = EXCLUDED.avg_hauteur_cuve_disconnection,
            avg_chlore = EXCLUDED.avg_chlore,
            avg_ph = EXCLUDED.avg_ph,
            avg_temperature = EXCLUDED.avg_temperature,
            compteur_eau_renvoi = EXCLUDED.compteur_eau_renvoi,
            compteur_eau_adoucie = EXCLUDED.compteur_eau_adoucie,
            compteur_eau_relevage = EXCLUDED.compteur_eau_relevage,
            avg_hauteur_bidon1 = EXCLUDED.avg_hauteur_bidon1,
            avg_hauteur_bidon2 = EXCLUDED.avg_hauteur_bidon2,
            compteur_electrique = EXCLUDED.compteur_electrique,
            avg_dilution = EXCLUDED.avg_dilution
    """

    # 🔁 VERSION CORRIGÉE
    def as_int(x) -> int:
        """
        Convertit une valeur en entier en gérant proprement les NaN / chaînes.
        """
        if pd.isna(x):
            return 0
        v = pd.to_numeric(x, errors="coerce")
        if pd.isna(v):
            return 0
        return int(round(float(v)))

    cursor = start_from
    total = 0
    # Rattrapage progressif : MAX_WINDOWS fenêtres (de WINDOW_HOURS h) max par exécution (0 = illimité)
    max_windows = int(os.environ.get("MAX_WINDOWS", "0"))
    windows = 0

    while cursor < hard_stop:
        if max_windows and windows >= max_windows:
            print(f"Limite de {max_windows} fenêtres atteinte, reprise au prochain passage (curseur {cursor}).")
            break
        windows += 1
        window_end = min(cursor + pd.Timedelta(hours=window_hours), hard_stop)
        fetch_end = window_end + pd.Timedelta(hours=overlap_hours)

        # lecture données + TZ côté SQL pour cohérence
        with engine.connect() as conn:
            conn.execute(text("SET TIME ZONE 'UTC'"))
            res = conn.execute(
                text("""
                    SELECT *
                    FROM mesures
                    WHERE horodatage >= :t0 AND horodatage < :t1
                    ORDER BY horodatage
                """),
                {"t0": cursor.to_pydatetime(), "t1": fetch_end.to_pydatetime()},
            )
            rows = res.fetchall()
            cols = res.keys()

        if not rows:
            cursor = window_end
            continue

        df = pd.DataFrame(rows, columns=cols)

        # cast numériques (évite '21.0' -> int)
        num_cols = [
            "pression1_mbar","pression2_mbar","pression3_mbar","pression4_mbar","pression5_mbar",
            "hauteur_cuve_traitement_pc","hauteur_cuve_disconnection_pc",
            "chlore_mv","ph","temperature_deg",
            "compteur_eau_renvoi_m3","compteur_eau_adoucie_m3","compteur_eau_relevage_m3",
            "hauteur_bidon1","hauteur_bidon2",
            "compteur_electrique_kwh","dilution"
        ]
        for c in num_cols:
            if c in df.columns:
                df[c] = pd.to_numeric(df[c], errors="coerce")

        # horodatage -> UTC-aware + arrondi à l'heure
        df["horodatage"] = pd.to_datetime(df["horodatage"], utc=True)
        df["rounded_timestamp"] = df["horodatage"].dt.floor("H")

        aggregations = {
            "pression1_mbar": "median",
            "pression2_mbar": "median",
            "pression3_mbar": "median",
            "pression4_mbar": "median",
            "pression5_mbar": "median",
            "hauteur_cuve_traitement_pc": "max",
            "hauteur_cuve_disconnection_pc": "max",
            "chlore_mv": "median",
            "ph": "median",
            "temperature_deg": "median",
            "compteur_eau_renvoi_m3": _custom_diff,
            "compteur_eau_adoucie_m3": _custom_diff,
            "compteur_eau_relevage_m3": _custom_diff,
            "hauteur_bidon1": "median",
            "hauteur_bidon2": "median",
            "compteur_electrique_kwh": _custom_diff,
            "dilution": "median",
        }

        g = (
            df.groupby(["rounded_timestamp","nom_automate"], dropna=False)
              .agg(aggregations)
              .reset_index()
              .sort_values(["rounded_timestamp","nom_automate"])
        )

        # on n’insère pas l’heure de fin potentiellement incomplète
        to_insert = g[g["rounded_timestamp"] < window_end].copy()
        if to_insert.empty:
            cursor = window_end
            continue

        # clip des deltas à >= 0
        for dcol in ("compteur_eau_renvoi_m3","compteur_eau_adoucie_m3","compteur_eau_relevage_m3","compteur_electrique_kwh"):
            if dcol in to_insert.columns:
                to_insert[dcol] = to_insert[dcol].fillna(0).clip(lower=0)

        # remplissage des NA après agrégations
        to_insert = to_insert.fillna(0)

        payload = []
        for _, r in to_insert.iterrows():
            payload.append({
                "rounded_timestamp":        r["rounded_timestamp"].to_pydatetime().replace(tzinfo=timezone.utc),
                "nom_automate":             r["nom_automate"],

                "avg_pression1":            as_int(r["pression1_mbar"]),
                "avg_pression2":            as_int(r["pression2_mbar"]),
                "avg_pression3":            as_int(r["pression3_mbar"]),
                "avg_pression4":            as_int(r["pression4_mbar"]),
                "avg_pression5":            as_int(r["pression5_mbar"]),

                "avg_hauteur_cuve_traitement":   as_int(r["hauteur_cuve_traitement_pc"]),
                "avg_hauteur_cuve_disconnection":as_int(r["hauteur_cuve_disconnection_pc"]),

                "avg_chlore":               as_int(r["chlore_mv"]),
                "avg_ph":                   as_int(r["ph"]),
                "avg_temperature":          as_int(r["temperature_deg"]),

                "compteur_eau_renvoi":      as_int(r["compteur_eau_renvoi_m3"]),
                "compteur_eau_adoucie":     as_int(r["compteur_eau_adoucie_m3"]),
                "compteur_eau_relevage":    as_int(r["compteur_eau_relevage_m3"]),

                "avg_hauteur_bidon1":       as_int(r["hauteur_bidon1"]),
                "avg_hauteur_bidon2":       as_int(r["hauteur_bidon2"]),

                "compteur_electrique":      as_int(r["compteur_electrique_kwh"]),
                "avg_dilution":             as_int(r["dilution"]),
            })

        with engine.connect() as conn:
            conn.execute(text("SET TIME ZONE 'UTC'"))
            conn.execute(text(insert_sql), payload)
            conn.commit()

        total += len(payload)
        print(f"[{cursor} → {window_end}) insérées: {len(payload)}")
        cursor = window_end

    print(f"Terminé. Total upserts: {total}")


def main(*args):
    engine = connect_with_connector()
    last_ts = _get_last_aggregated_timestamp(engine)
    if last_ts is None:
        print("Dernier timestamp agrégé: aucun (démarrage depuis les premières mesures).")
    else:
        print(f"Dernier timestamp agrégé: {last_ts}")
    migrate_mesures_to_moyenne(engine, window_hours=int(os.environ.get("WINDOW_HOURS", "24")), overlap_hours=1)
    return "OK"


if __name__ == "__main__":
    print(main())
