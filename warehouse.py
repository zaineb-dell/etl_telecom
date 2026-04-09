"""
warehouse.py — Niveau 4 : alimentation du Data Warehouse étoile.

  upsert_dim_temps()          → DIM_TEMPS    (clés tronquées à l'heure)
  upsert_dim_abonne()         → DIM_ABONNE   (bind nommé, return mapping)
  upsert_dim_service()        → DIM_SERVICE  (sentinel _UNKNOWN_ pour NULL)
  upsert_dim_fournisseur()    → DIM_FOURNISSEUR
  load_fact_revenus_from_agg()→ FACT_REVENUS (depuis AGG_MMG / AGG_OCC)
"""

from datetime import datetime

import pandas as pd

from config import MONTH_FR, DAY_FR, SVC_UNKNOWN, NULL_STR, log
from db import tbl, batch_execute, to_none, trunc_hour


# ── DIM_TEMPS ──────────────────────────────────────────────────

def upsert_dim_temps(datetimes: list, conn) -> dict:
    """
    Insère les entrées temporelles dans DIM_TEMPS.
    Les clés sont tronquées à l'heure pour garantir la cohérence
    avec la reconstruction depuis AGG_OCC/AGG_MMG (START_DATE + START_HOUR).
    """
    cur = conn.cursor()
    unique_dts = {trunc_hour(dt) for dt in datetimes if dt and isinstance(dt, datetime)}
    unique_dts.discard(None)

    if not unique_dts:
        cur.close()
        return {}

    rows = []
    for dt in unique_dts:
        wd = dt.weekday()
        rows.append({
            "date_id":    int(dt.strftime("%Y%m%d%H")),
            "full_date":  dt,
            "year":       dt.year,
            "month":      dt.month,
            "month_name": MONTH_FR.get(dt.month, ""),
            "day":        dt.day,
            "day_name":   DAY_FR.get(wd, ""),
            "hour":       dt.hour,
            "week":       int(dt.strftime("%W")),
            "quarter":    (dt.month - 1) // 3 + 1,
            "is_weekend": "O" if wd >= 5 else "N",
        })

    sql = f"""
        MERGE INTO {tbl('DIM_TEMPS')} dst
        USING (SELECT :date_id AS date_id FROM DUAL) src
        ON (dst.date_id = src.date_id)
        WHEN NOT MATCHED THEN INSERT
            (date_id,full_date,year,month,month_name,day,day_name,hour,week,quarter,is_weekend)
        VALUES
            (:date_id,:full_date,:year,:month,:month_name,:day,:day_name,:hour,:week,:quarter,:is_weekend)
    """
    batch_execute(cur, conn, sql, rows)
    mapping = {dt: int(dt.strftime("%Y%m%d%H")) for dt in unique_dts}
    cur.close()
    log.info(f"  DIM_TEMPS : {len(mapping):,} entrées")
    return mapping


# ── DIM_ABONNE ─────────────────────────────────────────────────

def upsert_dim_abonne(df: pd.DataFrame, conn) -> dict:
    """
    MERGE dans DIM_ABONNE + retourne le mapping msisdn → abonne_id.
    Utilise des bind nommés pour éviter ORA-01008.
    """
    cur = conn.cursor()
    now = datetime.now()

    msisdn_col = (
        "A_MSISDN" if "A_MSISDN" in df.columns
        else ("MSISDN" if "MSISDN" in df.columns else None)
    )
    if msisdn_col is None:
        cur.close()
        log.warning("  DIM_ABONNE : colonne MSISDN introuvable")
        return {}

    stype_col = df["SUBSCRIBER_TYPE"] if "SUBSCRIBER_TYPE" in df.columns else pd.Series([None] * len(df), index=df.index)
    imei_col  = df["IMEI"]            if "IMEI"            in df.columns else pd.Series([None] * len(df), index=df.index)

    sub = pd.DataFrame({
        "msisdn": df[msisdn_col].astype(str).str.strip(),
        "stype":  stype_col,
        "imei":   imei_col,
    })
    sub = sub[~sub["msisdn"].isin(NULL_STR) & sub["msisdn"].notna()]
    sub = sub.drop_duplicates(subset=["msisdn"])

    if sub.empty:
        cur.close()
        return {}

    rows = [
        {"msisdn": m, "stype": to_none(s), "imei": to_none(i), "now": now}
        for m, s, i in zip(sub["msisdn"], sub["stype"], sub["imei"])
    ]

    sql = f"""
        MERGE INTO {tbl('DIM_ABONNE')} dst
        USING (SELECT :msisdn AS msisdn FROM DUAL) src
        ON (dst.msisdn = src.msisdn)
        WHEN MATCHED THEN UPDATE SET
            dst.last_seen       = :now,
            dst.subscriber_type = NVL(:stype, dst.subscriber_type),
            dst.imei            = NVL(:imei,  dst.imei)
        WHEN NOT MATCHED THEN INSERT
            (msisdn, subscriber_type, imei, first_seen, last_seen,
             total_volume_mo, total_sms, total_revenue)
        VALUES (:msisdn, :stype, :imei, :now, :now, 0, 0, 0)
    """
    batch_execute(cur, conn, sql, rows)

    # Construire et retourner le mapping msisdn → abonne_id
    msisdns = [r["msisdn"] for r in rows]
    mapping = {}
    for i in range(0, len(msisdns), 900):
        chunk = msisdns[i:i + 900]
        placeholders = ",".join(f":{j+1}" for j in range(len(chunk)))
        cur.execute(
            f"SELECT msisdn, abonne_id FROM {tbl('DIM_ABONNE')} "
            f"WHERE msisdn IN ({placeholders})",
            chunk,
        )
        mapping.update({row[0]: row[1] for row in cur.fetchall()})

    cur.close()
    log.info(f"  DIM_ABONNE  : {len(mapping):,} abonnés")
    return mapping


# ── DIM_SERVICE ────────────────────────────────────────────────

def upsert_dim_service(df: pd.DataFrame, dtype: str, conn) -> dict:
    """
    MERGE dans DIM_SERVICE.
    Utilise le sentinel _UNKNOWN_ pour les NULL car Oracle UNIQUE index
    traite NULL != NULL (plusieurs (NULL, TUNTT) seraient autorisés sans sentinel).
    """
    cur = conn.cursor()
    category = "DATA" if dtype == "OCC" else "SMS"

    stype = df["SERVICE_TYPE"] if "SERVICE_TYPE" in df.columns else pd.Series([None] * len(df), index=df.index)
    pcode = df["PARTNER_CODE"] if "PARTNER_CODE" in df.columns else pd.Series([None] * len(df), index=df.index)
    pname = df["PARTNER"]      if "PARTNER"      in df.columns else pd.Series([None] * len(df), index=df.index)

    def safe(v):
        v2 = to_none(v)
        return v2 if v2 is not None else SVC_UNKNOWN

    combos = (
        pd.DataFrame({"s": stype, "p": pcode, "n": pname})
        .assign(s=lambda d: d["s"].apply(safe), p=lambda d: d["p"].apply(safe))
        .drop_duplicates(subset=["s", "p"])
    )
    rows = [
        {"stype": r.s, "category": category, "pcode": r.p, "pname": to_none(r.n)}
        for r in combos.itertuples(index=False)
    ]

    sql = f"""
        MERGE INTO {tbl('DIM_SERVICE')} dst
        USING (SELECT :stype AS service_type, :pcode AS partner_code FROM DUAL) src
        ON (dst.service_type = src.service_type AND dst.partner_code = src.partner_code)
        WHEN NOT MATCHED THEN INSERT
            (service_type, service_category, partner_code, partner_name)
        VALUES (:stype, :category, :pcode, :pname)
    """
    batch_execute(cur, conn, sql, rows)

    # Mapping avec reconversion sentinel → None
    cur.execute(f"SELECT service_type, partner_code, service_id FROM {tbl('DIM_SERVICE')}")
    mapping = {}
    for r in cur.fetchall():
        k_st = None if r[0] == SVC_UNKNOWN else to_none(r[0])
        k_pc = None if r[1] == SVC_UNKNOWN else to_none(r[1])
        mapping[(k_st, k_pc)] = r[2]

    cur.close()
    log.info(f"  DIM_SERVICE : {len(mapping):,}")
    return mapping


# ── DIM_FOURNISSEUR ────────────────────────────────────────────

def upsert_dim_fournisseur(df: pd.DataFrame, conn) -> None:
    """MERGE dans DIM_FOURNISSEUR (partenaires/opérateurs)."""
    if "PARTNER_CODE" not in df.columns:
        return

    cur = conn.cursor()
    sub = df[["PARTNER_CODE"] + (["PARTNER"] if "PARTNER" in df.columns else [])].copy()
    sub.rename(columns={"PARTNER_CODE": "pc", "PARTNER": "pn"}, inplace=True)
    sub = sub.dropna(subset=["pc"]).drop_duplicates("pc")
    sub["pc"] = sub["pc"].astype(str).str.strip()
    sub = sub[~sub["pc"].isin(NULL_STR)]

    pname = sub["pn"].apply(to_none) if "pn" in sub.columns else pd.Series([None] * len(sub))
    rows = [{"pc": p, "pn": n} for p, n in zip(sub["pc"], pname)]

    sql = f"""
        MERGE INTO {tbl('DIM_FOURNISSEUR')} dst
        USING (SELECT :pc AS partner_code FROM DUAL) src
        ON (dst.partner_code = src.partner_code)
        WHEN MATCHED THEN UPDATE SET
            dst.partner_name   = NVL(:pn, dst.partner_name),
            dst.etl_chargement = SYSTIMESTAMP
        WHEN NOT MATCHED THEN INSERT (partner_code, partner_name)
        VALUES (:pc, :pn)
    """
    batch_execute(cur, conn, sql, rows)
    cur.close()


# ── FACT_REVENUS ───────────────────────────────────────────────

def load_fact_revenus_from_agg(
    dtype: str, fname: str,
    dt_map: dict, ab_map: dict, svc_map: dict,
    conn,
) -> int:
    """
    Alimente FACT_REVENUS depuis AGG_MMG ou AGG_OCC.
    La reconstruction datetime(y,m,d,h,0,0) garantit le match avec les
    clés dt_map tronquées à l'heure.
    """
    cur = conn.cursor()
    now = datetime.now()

    if dtype == "MMG":
        cur.execute(f"""
            SELECT A_MSISDN, START_DATE, START_HOUR, SERVICE_TYPE, PARTNER_CODE,
                   SMS_COUNT, SMS_SUCCESS, SMS_FAILED, SMS_MO, SMS_MT, CHARGE_TOTAL
            FROM {tbl('AGG_MMG')} WHERE fichier_source = :1
        """, [fname])
        rows_db = cur.fetchall()

        fact_rows = []
        skip_dt = skip_ab = skip_svc = 0
        for r in rows_db:
            msisdn, sd, sh, stype, pcode = r[0], r[1], r[2], r[3], r[4]
            dt = datetime(sd.year, sd.month, sd.day, int(sh or 0), 0, 0) if sd else None
            date_id   = dt_map.get(dt)
            abonne_id = ab_map.get(str(msisdn))
            svc_id    = svc_map.get((to_none(stype), to_none(pcode)))
            if date_id   is None: skip_dt  += 1; continue
            if abonne_id is None: skip_ab  += 1; continue
            if svc_id    is None: skip_svc += 1; continue
            di, ai, si = int(date_id), int(abonne_id), int(svc_id)
            sc  = int(r[5]);  ss = int(r[6]);   sf  = int(r[7])
            smo = int(r[8]);  smt = int(r[9]);  rev = round(float(r[10]), 6)
            fact_rows.append((
                di, ai, si,  0.0, 0.0, 0, 0,  sc, ss, sf, smo, smt, rev, rev,  fname, now,
                di, ai, si,  0.0, 0.0, 0, 0,  sc, ss, sf, smo, smt, rev, rev,  fname, now,
            ))
        if skip_dt or skip_ab or skip_svc:
            log.warning(f"  [MMG FACT] Ignorés — sans date:{skip_dt} sans abonné:{skip_ab} sans service:{skip_svc}")

    else:  # OCC
        cur.execute(f"""
            SELECT A_MSISDN, START_DATE, START_HOUR, SERVICE_TYPE, PARTNER_CODE,
                   SESSION_COUNT, DATA_VOLUME_MO, SESSION_DURATION_SEC, CHARGE_TOTAL
            FROM {tbl('AGG_OCC')} WHERE fichier_source = :1
        """, [fname])
        rows_db = cur.fetchall()

        fact_rows = []
        skip_dt = skip_ab = skip_svc = 0
        for r in rows_db:
            msisdn, sd, sh, stype, pcode = r[0], r[1], r[2], r[3], r[4]
            dt = datetime(sd.year, sd.month, sd.day, int(sh or 0), 0, 0) if sd else None
            date_id   = dt_map.get(dt)
            abonne_id = ab_map.get(str(msisdn))
            svc_id    = svc_map.get((to_none(stype), to_none(pcode)))
            if date_id   is None: skip_dt  += 1; continue
            if abonne_id is None: skip_ab  += 1; continue
            if svc_id    is None: skip_svc += 1; continue
            di, ai, si = int(date_id), int(abonne_id), int(svc_id)
            vol = round(float(r[6]), 4)
            rev = round(float(r[8]), 6)
            sc  = int(r[5]);  dur = int(r[7])
            fact_rows.append((
                di, ai, si,  vol, rev, sc, dur,  0, 0, 0, 0, 0, 0.0, rev,  fname, now,
                di, ai, si,  vol, rev, sc, dur,  0, 0, 0, 0, 0, 0.0, rev,  fname, now,
            ))
        if skip_dt or skip_ab or skip_svc:
            log.warning(f"  [OCC FACT] Ignorés — sans date:{skip_dt} sans abonné:{skip_ab} sans service:{skip_svc}")

    sql = f"""
        MERGE INTO {tbl('FACT_REVENUS')} fr
        USING (SELECT :1 AS date_id, :2 AS abonne_id, :3 AS service_id FROM DUAL) src
        ON (fr.date_id=src.date_id AND fr.abonne_id=src.abonne_id AND fr.service_id=src.service_id)
        WHEN MATCHED THEN UPDATE SET
            fr.data_volume_mo  = fr.data_volume_mo  + :4,
            fr.data_revenue    = fr.data_revenue    + :5,
            fr.session_count   = fr.session_count   + :6,
            fr.session_dur_sec = fr.session_dur_sec + :7,
            fr.sms_count       = fr.sms_count       + :8,
            fr.sms_success     = fr.sms_success     + :9,
            fr.sms_failed      = fr.sms_failed      + :10,
            fr.sms_mo          = fr.sms_mo          + :11,
            fr.sms_mt          = fr.sms_mt          + :12,
            fr.sms_revenue     = fr.sms_revenue     + :13,
            fr.total_revenue   = fr.total_revenue   + :14,
            fr.etl_source      = :15,
            fr.etl_chargement  = :16
        WHEN NOT MATCHED THEN INSERT
            (date_id,abonne_id,service_id,data_volume_mo,data_revenue,
             session_count,session_dur_sec,sms_count,sms_success,sms_failed,
             sms_mo,sms_mt,sms_revenue,total_revenue,etl_source,etl_chargement)
        VALUES (:17,:18,:19,:20,:21,:22,:23,:24,:25,:26,:27,:28,:29,:30,:31,:32)
    """
    n = batch_execute(cur, conn, sql, fact_rows)
    cur.close()
    log.info(f"  FACT_REVENUS [{dtype}] : {n:,} lignes MERGE")
    return n
