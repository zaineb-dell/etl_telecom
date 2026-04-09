"""
load.py — Chargement des niveaux 1, 2 et 3 (RAW, DETAIL, AGG).

  insert_raw()                  → Niveau 1 : copie brute du fichier
  insert_detail()               → Niveau 2 : données transformées
  aggregate_and_insert_mmg()    → Niveau 3 : agrégation SMS par abonné
  aggregate_and_insert_occ()    → Niveau 3 : agrégation DATA par abonné
"""

from datetime import datetime

import pandas as pd

from config import NULL_STR, log
from db import tbl, batch_execute, to_none
from extract import RAW_MMG_COLS, RAW_OCC_COLS


# ── Niveau 1 : RAW ─────────────────────────────────────────────

def insert_raw(df_raw: pd.DataFrame, dtype: str, fname: str, conn) -> int:
    """Insère une copie exacte des colonnes brutes dans RAW_MMG ou RAW_OCC."""
    raw_table = tbl(f"RAW_{dtype}")
    cols_wanted = RAW_MMG_COLS if dtype == "MMG" else RAW_OCC_COLS
    cols_present = [c for c in cols_wanted if c in df_raw.columns]

    sub = df_raw[cols_present].copy()
    sub.insert(0, "fichier_source", fname)

    col_list = ["fichier_source"] + cols_present
    placeholders = ",".join(f":{i+1}" for i in range(len(col_list)))
    sql = f"INSERT INTO {raw_table} ({','.join(col_list)}) VALUES ({placeholders})"

    # Vectorisé — zip() au lieu de iterrows()
    rows = list(zip(*[
        sub[c].apply(lambda v: str(v) if v is not None and str(v) not in NULL_STR else None)
        for c in col_list
    ]))

    cur = conn.cursor()
    n = batch_execute(cur, conn, sql, rows)
    cur.close()
    log.info(f"  RAW_{dtype} : {n:,} lignes insérées")
    return n


# ── Niveau 2 : DETAIL ──────────────────────────────────────────

def insert_detail(df: pd.DataFrame, dtype: str, fname: str, conn) -> int:
    """Insère les données transformées dans DETAIL_MMG ou DETAIL_OCC."""
    now = datetime.now()
    cur = conn.cursor()

    if dtype == "MMG":
        rows = []
        for _, r in df.iterrows():
            rows.append((
                fname, now,
                to_none(r.get("CDR_SEARCH_DETAIL_ID")), to_none(r.get("NE")),
                to_none(r.get("A_MSISDN")),   to_none(r.get("B_MSISDN")),
                to_none(r.get("SUBSCRIBER_TYPE")), to_none(r.get("IMEI")),
                r.get("START_DATE"),           r.get("START_HOUR"),
                r.get("YEAR"), r.get("MONTH"), r.get("DAY"), r.get("IS_WEEKEND"),
                to_none(r.get("SERVICE_TYPE")), to_none(r.get("PARTNER_CODE")),
                to_none(r.get("PARTNER")),      to_none(r.get("DIRECTION")),
                r.get("CHARGE_AMOUNT_ORIG", 0), to_none(r.get("EVENT_STATUS")),
                to_none(r.get("FILTER_CODE")),  to_none(r.get("PORTABILITY_FLAG")),
            ))
        sql = f"""INSERT INTO {tbl('DETAIL_MMG')}
            (fichier_source,etl_chargement,CDR_SEARCH_DETAIL_ID,NE,A_MSISDN,B_MSISDN,
             SUBSCRIBER_TYPE,IMEI,START_DATE,START_HOUR,YEAR,MONTH,DAY,IS_WEEKEND,
             SERVICE_TYPE,PARTNER_CODE,PARTNER,DIRECTION,CHARGE_AMOUNT_ORIG,
             EVENT_STATUS,FILTER_CODE,PORTABILITY_FLAG)
            VALUES (:1,:2,:3,:4,:5,:6,:7,:8,:9,:10,:11,:12,:13,:14,:15,:16,:17,:18,:19,:20,:21,:22)"""

    else:  # OCC
        rows = []
        for _, r in df.iterrows():
            rows.append((
                fname, now,
                to_none(r.get("CDR_SEARCH_DETAIL_ID")), to_none(r.get("RECORD_TYPE")),
                to_none(r.get("NE")),           to_none(r.get("CALL_REFERENCE")),
                r.get("PARTIAL_SEQ_ID"),
                to_none(r.get("A_MSISDN")),     to_none(r.get("B_MSISDN")),
                to_none(r.get("SUBSCRIBER_TYPE")), to_none(r.get("IMEI")),
                r.get("START_DATE"),             r.get("START_HOUR"),
                r.get("YEAR"), r.get("MONTH"),   r.get("DAY"), r.get("IS_WEEKEND"),
                to_none(r.get("SERVICE_TYPE")),  to_none(r.get("SERVICE_ID")),
                to_none(r.get("PARTNER_CODE")),  to_none(r.get("PARTNER")),
                round(float(r.get("DATA_VOLUME_MO")      or 0), 4),
                round(float(r.get("DATA_VOLUME_UP_MO")   or 0), 4),
                round(float(r.get("DATA_VOLUME_DOWN_MO") or 0), 4),
                int(r.get("SESSION_DURATION_SEC")         or 0),
                round(float(r.get("CHARGE_AMOUNT_ORIG")  or 0), 6),
                to_none(r.get("BEARER_SERVICE")), to_none(r.get("BEARER_LABEL")),
                to_none(r.get("FILTER_CODE")),    to_none(r.get("CAUSE_FOR_CLOSING")),
            ))
        sql = f"""INSERT INTO {tbl('DETAIL_OCC')}
            (fichier_source,etl_chargement,CDR_SEARCH_DETAIL_ID,RECORD_TYPE,NE,
             CALL_REFERENCE,PARTIAL_SEQ_ID,A_MSISDN,B_MSISDN,SUBSCRIBER_TYPE,IMEI,
             START_DATE,START_HOUR,YEAR,MONTH,DAY,IS_WEEKEND,
             SERVICE_TYPE,SERVICE_ID,PARTNER_CODE,PARTNER,
             DATA_VOLUME_MO,DATA_VOLUME_UP_MO,DATA_VOLUME_DOWN_MO,
             SESSION_DURATION_SEC,CHARGE_AMOUNT_ORIG,BEARER_SERVICE,BEARER_LABEL,
             FILTER_CODE,CAUSE_FOR_CLOSING)
            VALUES (:1,:2,:3,:4,:5,:6,:7,:8,:9,:10,:11,:12,:13,:14,:15,:16,:17,:18,:19,:20,:21,:22,:23,:24,:25,:26,:27,:28,:29,:30)"""

    n = batch_execute(cur, conn, sql, rows)
    cur.close()
    log.info(f"  DETAIL_{dtype} : {n:,} lignes insérées")
    return n


# ── Niveau 3 : AGG ─────────────────────────────────────────────

def aggregate_and_insert_mmg(df: pd.DataFrame, fname: str, conn) -> int:
    """Agrège les SMS MMG et MERGE dans AGG_MMG."""
    now = datetime.now()
    if df.empty or "A_MSISDN" not in df.columns:
        return 0

    df = df.copy()
    df["A_MSISDN"] = df["A_MSISDN"].astype(str).str.strip()
    df = df[df["A_MSISDN"].notna() & ~df["A_MSISDN"].isin(NULL_STR)]

    df["CHARGE_AMOUNT_ORIG"] = pd.to_numeric(
        df["CHARGE_AMOUNT_ORIG"] if "CHARGE_AMOUNT_ORIG" in df.columns
        else pd.Series([0] * len(df), dtype=float),
        errors="coerce",
    ).fillna(0)

    df["is_success"] = (
        (df["EVENT_STATUS"].astype(str).str.upper() == "SUCCESS").astype(int)
        if "EVENT_STATUS" in df.columns else 0
    )
    df["is_mo"] = (
        (df["DIRECTION"].astype(str).str.upper() == "MO").astype(int)
        if "DIRECTION" in df.columns else 0
    )
    df["is_mt"] = (
        (df["DIRECTION"].astype(str).str.upper() == "MT").astype(int)
        if "DIRECTION" in df.columns else 0
    )

    gk = [k for k in ["A_MSISDN","START_DATE","START_HOUR","SERVICE_TYPE","PARTNER_CODE","NE","SUBSCRIBER_TYPE"]
          if k in df.columns]
    agg = (
        df.groupby(gk, dropna=False)
        .agg(
            SMS_COUNT=("A_MSISDN", "count"),
            SMS_SUCCESS=("is_success", "sum"),
            SMS_MO=("is_mo", "sum"),
            SMS_MT=("is_mt", "sum"),
            CHARGE_TOTAL=("CHARGE_AMOUNT_ORIG", "sum"),
        )
        .reset_index()
    )
    agg["SMS_FAILED"] = agg["SMS_COUNT"] - agg["SMS_SUCCESS"]

    sql = f"""
        MERGE INTO {tbl('AGG_MMG')} dst
        USING (SELECT :1 AS A_MSISDN,:2 AS START_DATE,:3 AS START_HOUR,
                      :4 AS SERVICE_TYPE,:5 AS PARTNER_CODE FROM DUAL) src
        ON (dst.A_MSISDN=src.A_MSISDN AND dst.START_DATE=src.START_DATE
            AND dst.START_HOUR=src.START_HOUR
            AND NVL(dst.SERVICE_TYPE,'__')=NVL(src.SERVICE_TYPE,'__')
            AND NVL(dst.PARTNER_CODE,'__')=NVL(src.PARTNER_CODE,'__'))
        WHEN MATCHED THEN UPDATE SET
            dst.SMS_COUNT=dst.SMS_COUNT+:6, dst.SMS_SUCCESS=dst.SMS_SUCCESS+:7,
            dst.SMS_FAILED=dst.SMS_FAILED+:8, dst.SMS_MO=dst.SMS_MO+:9,
            dst.SMS_MT=dst.SMS_MT+:10, dst.CHARGE_TOTAL=dst.CHARGE_TOTAL+:11,
            dst.etl_chargement=:12
        WHEN NOT MATCHED THEN INSERT
            (fichier_source,etl_chargement,A_MSISDN,START_DATE,START_HOUR,
             SERVICE_TYPE,PARTNER_CODE,NE,SUBSCRIBER_TYPE,
             SMS_COUNT,SMS_SUCCESS,SMS_FAILED,SMS_MO,SMS_MT,CHARGE_TOTAL)
        VALUES (:13,:14,:15,:16,:17,:18,:19,:20,:21,:22,:23,:24,:25,:26,:27)
    """
    rows = []
    for r in agg.itertuples(index=False):
        m   = getattr(r, "A_MSISDN", None)
        sd  = getattr(r, "START_DATE", None)
        sh  = getattr(r, "START_HOUR", None)
        sh_i = int(sh) if sh is not None else None
        st  = to_none(getattr(r, "SERVICE_TYPE", None))
        pc  = to_none(getattr(r, "PARTNER_CODE", None))
        ne  = to_none(getattr(r, "NE", None))
        sub = to_none(getattr(r, "SUBSCRIBER_TYPE", None))
        sc  = int(r.SMS_COUNT);   ss = int(r.SMS_SUCCESS)
        sf  = int(r.SMS_FAILED);  smo = int(r.SMS_MO); smt = int(r.SMS_MT)
        ch  = round(float(r.CHARGE_TOTAL), 6)
        rows.append((
            m, sd, sh_i, st, pc,          # :1-:5   clé USING
            sc, ss, sf, smo, smt, ch, now, # :6-:12  UPDATE
            fname, now,                    # :13-:14 INSERT fichier/ts
            m, sd, sh_i, st, pc, ne, sub,  # :15-:21 INSERT clés
            sc, ss, sf, smo, smt, ch,      # :22-:27 INSERT métriques
        ))

    cur = conn.cursor()
    n = batch_execute(cur, conn, sql, rows)
    cur.close()
    log.info(f"  AGG_MMG : {n:,} lignes MERGE")
    return n


def aggregate_and_insert_occ(df: pd.DataFrame, fname: str, conn) -> int:
    """Agrège les sessions DATA OCC et MERGE dans AGG_OCC."""
    now = datetime.now()
    if df.empty or "A_MSISDN" not in df.columns:
        return 0

    df = df.copy()
    df["A_MSISDN"] = df["A_MSISDN"].astype(str).str.strip()
    df = df[df["A_MSISDN"].notna() & ~df["A_MSISDN"].isin(NULL_STR)]

    for col in ["DATA_VOLUME_MO","DATA_VOLUME_UP_MO","DATA_VOLUME_DOWN_MO","SESSION_DURATION_SEC","CHARGE_AMOUNT_ORIG"]:
        df[col] = pd.to_numeric(
            df[col] if col in df.columns else pd.Series([0] * len(df), dtype=float),
            errors="coerce",
        ).fillna(0)

    gk = [k for k in ["A_MSISDN","START_DATE","START_HOUR","SERVICE_TYPE","PARTNER_CODE","NE","SUBSCRIBER_TYPE","BEARER_LABEL"]
          if k in df.columns]
    agg = (
        df.groupby(gk, dropna=False)
        .agg(
            SESSION_COUNT=("A_MSISDN", "count"),
            DATA_VOLUME_MO=("DATA_VOLUME_MO", "sum"),
            DATA_VOLUME_UP_MO=("DATA_VOLUME_UP_MO", "sum"),
            DATA_VOLUME_DOWN_MO=("DATA_VOLUME_DOWN_MO", "sum"),
            SESSION_DURATION_SEC=("SESSION_DURATION_SEC", "sum"),
            CHARGE_TOTAL=("CHARGE_AMOUNT_ORIG", "sum"),
        )
        .reset_index()
    )

    sql = f"""
        MERGE INTO {tbl('AGG_OCC')} dst
        USING (SELECT :1 AS A_MSISDN,:2 AS START_DATE,:3 AS START_HOUR,
                      :4 AS SERVICE_TYPE,:5 AS PARTNER_CODE,:6 AS NE FROM DUAL) src
        ON (dst.A_MSISDN=src.A_MSISDN AND dst.START_DATE=src.START_DATE
            AND dst.START_HOUR=src.START_HOUR
            AND NVL(dst.SERVICE_TYPE,'__')=NVL(src.SERVICE_TYPE,'__')
            AND NVL(dst.PARTNER_CODE,'__')=NVL(src.PARTNER_CODE,'__')
            AND NVL(dst.NE,'__')=NVL(src.NE,'__'))
        WHEN MATCHED THEN UPDATE SET
            dst.SESSION_COUNT=dst.SESSION_COUNT+:7,
            dst.DATA_VOLUME_MO=dst.DATA_VOLUME_MO+:8,
            dst.DATA_VOLUME_UP_MO=dst.DATA_VOLUME_UP_MO+:9,
            dst.DATA_VOLUME_DOWN_MO=dst.DATA_VOLUME_DOWN_MO+:10,
            dst.SESSION_DURATION_SEC=dst.SESSION_DURATION_SEC+:11,
            dst.CHARGE_TOTAL=dst.CHARGE_TOTAL+:12,
            dst.etl_chargement=:13
        WHEN NOT MATCHED THEN INSERT
            (fichier_source,etl_chargement,A_MSISDN,START_DATE,START_HOUR,
             SERVICE_TYPE,PARTNER_CODE,NE,SUBSCRIBER_TYPE,BEARER_LABEL,
             SESSION_COUNT,DATA_VOLUME_MO,DATA_VOLUME_UP_MO,DATA_VOLUME_DOWN_MO,
             SESSION_DURATION_SEC,CHARGE_TOTAL)
        VALUES (:14,:15,:16,:17,:18,:19,:20,:21,:22,:23,:24,:25,:26,:27,:28,:29)
    """
    rows = []
    for r in agg.itertuples(index=False):
        m   = getattr(r, "A_MSISDN", None)
        sd  = getattr(r, "START_DATE", None)
        sh  = getattr(r, "START_HOUR", None)
        sh_i = int(sh) if sh is not None else None
        st  = to_none(getattr(r, "SERVICE_TYPE", None))
        pc  = to_none(getattr(r, "PARTNER_CODE", None))
        ne  = to_none(getattr(r, "NE", None))
        sub = to_none(getattr(r, "SUBSCRIBER_TYPE", None))
        bl  = to_none(getattr(r, "BEARER_LABEL", None))
        sc  = int(r.SESSION_COUNT)
        vol = round(float(r.DATA_VOLUME_MO), 4)
        vup = round(float(r.DATA_VOLUME_UP_MO), 4)
        vdn = round(float(r.DATA_VOLUME_DOWN_MO), 4)
        dur = int(r.SESSION_DURATION_SEC)
        ch  = round(float(r.CHARGE_TOTAL), 6)
        rows.append((
            m, sd, sh_i, st, pc, ne,              # :1-:6   clé USING
            sc, vol, vup, vdn, dur, ch, now,       # :7-:13  UPDATE
            fname, now,                            # :14-:15 INSERT fichier/ts
            m, sd, sh_i, st, pc, ne, sub, bl,      # :16-:23 INSERT clés
            sc, vol, vup, vdn, dur, ch,            # :24-:29 INSERT métriques
        ))

    cur = conn.cursor()
    n = batch_execute(cur, conn, sql, rows)
    cur.close()
    log.info(f"  AGG_OCC : {n:,} lignes MERGE")
    return n
