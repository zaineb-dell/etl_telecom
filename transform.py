"""
transform.py — Transformations MMG (7 étapes) et OCC (8 étapes).

MMG :
  1. Drop colonnes 100% vides
  2. Sentinelles → NULL
  3. Déduplication sur CDR_SEARCH_DETAIL_ID
  4. Parsing ORIG_START_TIME[:14] → START_DATE + START_HOUR
  5. Colonnes dérivées : year/month/day/hour/is_weekend + direction MO/MT
  6. Filtrage métier : TEST_FLAG IN (1,2) exclus
  7. Préparation DataFrame pour DETAIL_MMG

OCC :
  1. Drop colonnes 100% vides (EVENT_DURATION=0 NON filtré — normal pour DATA)
  2. Sentinelles → NULL
  3. Déduplication sur CDR_SEARCH_DETAIL_ID
  4. Parsing ORIG_START_TIME avec strip timezone +0100
  5. DATA_VOLUME octets → Mo (÷ 1 048 576)
  6. Reconstitution sessions partielles GROUP BY CALL_REFERENCE
  7. Colonnes dérivées : bearer_label, session_duration
  8. Filtrage TEST_FLAG IN (1,2) exclus
"""

import pandas as pd

from config import NULL_STR, BEARER_LABELS, log
from db import to_date


def transform_mmg(df: pd.DataFrame, fname: str) -> pd.DataFrame:
    """Applique les 7 étapes de transformation MMG."""
    df = df.copy()

    # Étape 1 : drop colonnes 100% vides
    before_cols = len(df.columns)
    df.dropna(axis=1, how="all", inplace=True)
    log.info(f"  [MMG-1] Drop colonnes vides : {before_cols} → {len(df.columns)} col")

    # Étape 2 : sentinelles → NULL
    for c in df.columns:
        if df[c].dtype == object:
            df[c] = df[c].where(~df[c].isin(NULL_STR), None)

    # Étape 3 : déduplication
    if "CDR_SEARCH_DETAIL_ID" in df.columns:
        before = len(df)
        df.drop_duplicates(subset=["CDR_SEARCH_DETAIL_ID"], keep="first", inplace=True)
        log.info(f"  [MMG-3] Doublons supprimés : {before - len(df):,}")

    # Filtre NE = MMG
    if "NE" in df.columns:
        df = df[df["NE"].astype(str).str.upper() == "MMG"].copy()

    # Étape 4 : parsing dates
    src_col = (
        "ORIG_START_TIME" if "ORIG_START_TIME" in df.columns
        else ("PROC_DATE" if "PROC_DATE" in df.columns else None)
    )
    if src_col:
        df["_dt"]        = df[src_col].apply(to_date)
        df["START_DATE"] = df["_dt"].apply(lambda d: d.date() if d else None)
        df["START_HOUR"] = df["_dt"].apply(lambda d: d.hour  if d else None)
    else:
        df["_dt"] = None
        df["START_DATE"] = None
        df["START_HOUR"] = None

    # Étape 5 : colonnes dérivées
    df["YEAR"]       = df["_dt"].apply(lambda d: d.year      if d else None)
    df["MONTH"]      = df["_dt"].apply(lambda d: d.month     if d else None)
    df["DAY"]        = df["_dt"].apply(lambda d: d.day       if d else None)
    df["IS_WEEKEND"] = df["_dt"].apply(
        lambda d: "O" if d and d.weekday() >= 5 else ("N" if d else None)
    )

    # Direction MO / MT depuis EVENT_TYPE_ORIG
    if "EVENT_TYPE_ORIG" in df.columns:
        et = df["EVENT_TYPE_ORIG"].astype(str).str.upper()
        df["DIRECTION"] = et.apply(
            lambda v: "MO" if "MO" in v else ("MT" if "MT" in v else None)
        )
    else:
        df["DIRECTION"] = None

    # Numériques
    if "CHARGE_AMOUNT_ORIG" in df.columns:
        df["CHARGE_AMOUNT_ORIG"] = pd.to_numeric(
            df["CHARGE_AMOUNT_ORIG"], errors="coerce"
        ).fillna(0)

    # Étape 6 : filtrage TEST_FLAG
    if "TEST_FLAG" in df.columns:
        before = len(df)
        df = df[~df["TEST_FLAG"].astype(str).isin(["1", "2"])].copy()
        log.info(f"  [MMG-6] TEST_FLAG exclus : {before - len(df):,} lignes retirées")

    log.info(f"  [MMG] Après transformation : {len(df):,} lignes")
    return df


def transform_occ(df: pd.DataFrame, fname: str) -> pd.DataFrame:
    """Applique les 8 étapes de transformation OCC."""
    df = df.copy()

    # Étape 1 : drop colonnes 100% vides
    # NOTE : EVENT_DURATION=0 est NORMAL pour les CDR DATA OCC — NE PAS filtrer
    before_cols = len(df.columns)
    df.dropna(axis=1, how="all", inplace=True)
    log.info(f"  [OCC-1] Drop colonnes vides : {before_cols} → {len(df.columns)} col")

    # Étape 2 : sentinelles → NULL
    for c in df.columns:
        if df[c].dtype == object:
            df[c] = df[c].where(~df[c].isin(NULL_STR), None)

    # Étape 3 : déduplication
    if "CDR_SEARCH_DETAIL_ID" in df.columns:
        before = len(df)
        df.drop_duplicates(subset=["CDR_SEARCH_DETAIL_ID"], keep="first", inplace=True)
        log.info(f"  [OCC-3] Doublons : {before - len(df):,} retirés")

    # Filtre RECORD_TYPE
    if "RECORD_TYPE" in df.columns:
        df = df[df["RECORD_TYPE"].astype(str).str.upper().isin(["OCCR", "OCC"])].copy()

    # Étape 4 : parsing dates (to_date() strip déjà le +0100)
    src_col = "ORIG_START_TIME" if "ORIG_START_TIME" in df.columns else "START_TIME"
    if src_col in df.columns:
        df["_dt"]        = df[src_col].apply(to_date)
        df["START_DATE"] = df["_dt"].apply(lambda d: d.date() if d else None)
        df["START_HOUR"] = df["_dt"].apply(lambda d: d.hour  if d else None)
    else:
        df["_dt"] = None
        df["START_DATE"] = None
        df["START_HOUR"] = None

    df["YEAR"]       = df["_dt"].apply(lambda d: d.year      if d else None)
    df["MONTH"]      = df["_dt"].apply(lambda d: d.month     if d else None)
    df["DAY"]        = df["_dt"].apply(lambda d: d.day       if d else None)
    df["IS_WEEKEND"] = df["_dt"].apply(
        lambda d: "O" if d and d.weekday() >= 5 else ("N" if d else None)
    )

    # Étape 5 : DATA_VOLUME octets → Mo (÷ 1 048 576)
    for vol_col, mo_col in [
        ("DATA_VOLUME",      "DATA_VOLUME_MO"),
        ("DATA_VOLUME_UP",   "DATA_VOLUME_UP_MO"),
        ("DATA_VOLUME_DOWN", "DATA_VOLUME_DOWN_MO"),
    ]:
        if vol_col in df.columns:
            df[mo_col] = (
                pd.to_numeric(df[vol_col], errors="coerce").fillna(0) / 1_048_576
            )
        else:
            df[mo_col] = 0.0

    if "CHARGE_AMOUNT_ORIG" in df.columns:
        df["CHARGE_AMOUNT_ORIG"] = pd.to_numeric(
            df["CHARGE_AMOUNT_ORIG"], errors="coerce"
        ).fillna(0)

    if "EVENT_DURATION" in df.columns:
        df["SESSION_DURATION_SEC"] = pd.to_numeric(
            df["EVENT_DURATION"], errors="coerce"
        ).fillna(0)
    else:
        df["SESSION_DURATION_SEC"] = 0

    if "PARTIAL_SEQ_ID" in df.columns:
        df["PARTIAL_SEQ_ID"] = pd.to_numeric(df["PARTIAL_SEQ_ID"], errors="coerce")

    # Étape 6 : reconstitution sessions partielles (GROUP BY CALL_REFERENCE)
    if "CALL_REFERENCE" in df.columns:
        before = len(df)
        agg_cols = {
            "DATA_VOLUME_MO":      "sum",
            "DATA_VOLUME_UP_MO":   "sum",
            "DATA_VOLUME_DOWN_MO": "sum",
            "SESSION_DURATION_SEC":"sum",
            "CHARGE_AMOUNT_ORIG":  "sum",
        }
        first_cols = [
            c for c in df.columns
            if c not in list(agg_cols.keys())
            + ["CALL_REFERENCE", "PARTIAL_SEQ_ID", "CDR_SEARCH_DETAIL_ID"]
        ]
        df["CALL_REFERENCE"] = df["CALL_REFERENCE"].fillna("_NO_REF_")
        df = (
            df.groupby("CALL_REFERENCE", sort=False)
            .agg({**{c: "first" for c in first_cols}, **agg_cols})
            .reset_index()
        )
        log.info(f"  [OCC-6] Sessions reconstituées : {before:,} CDR → {len(df):,} sessions")

    # Étape 7 : libellé technologie depuis BEARER_SERVICE
    df["BEARER_LABEL"] = (
        df["BEARER_SERVICE"].astype(str).map(BEARER_LABELS).fillna("AUTRE")
        if "BEARER_SERVICE" in df.columns
        else "INCONNU"
    )

    # Étape 8 : filtrage TEST_FLAG
    if "TEST_FLAG" in df.columns:
        before = len(df)
        df = df[~df["TEST_FLAG"].astype(str).isin(["1", "2"])].copy()
        log.info(f"  [OCC-8] TEST_FLAG exclus : {before - len(df):,} retirées")

    log.info(f"  [OCC] Après transformation : {len(df):,} lignes")
    return df
