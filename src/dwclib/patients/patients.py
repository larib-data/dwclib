from datetime import datetime
from typing import List, Optional

import pandas as pd
import sqlalchemy.exc
from sqlalchemy import asc, func, or_, select
from sqlalchemy.engine import URL

from dwclib.common import db, fetch
from dwclib.common.timing import phase


def read_patient(*args, **kwargs) -> Optional[pd.Series]:
    """Reads a single patient from DWCmeta database.

    Retrieves a pandas series consisting of the patient which matches the search criteria.

    Args:
        patientid: A DWC patient identifier
        name: A patient name
        firstname: A patient first name
        ipp: A patient lifetime identifier (IPP)
        nda: A patient encounter identifier (NDA, ``encounterid`` column)
        dtbegin: The beginning of available data samples
        dtend: The end of available data samples
        clinicalunit: The clinical unit the patient belongs to
        bedlabel: The bed / room in which the patient stays
        wavelabels: A list of waveform labels
        numericlabels: A list of numerics labels
        uri: Optional sqlalchemy URI for the database if not provided in the config file

    Returns:
        A pandas series corresponding to a patient stay.
    """  # noqa: DAR101,DAR102

    res = read_patients(*args, **kwargs, limit=1)
    if len(res):
        return res.iloc[0]


def read_patients(
    patientid: str | None = None,
    name: str | None = None,
    firstname: str | None = None,
    ipp: str | None = None,
    nda: str | None = None,
    dtbegin: datetime | None = None,
    dtend: datetime | None = None,
    clinicalunit: str | None = None,
    bedlabel: str | None = None,
    wavelabels: Optional[List[str]] = None,
    numericlabels: Optional[List[str]] = None,
    numericsublabels: Optional[List[str]] = None,
    uri: str | URL | None = None,
    limit: Optional[int] = None,
) -> pd.DataFrame:
    """Reads patients from DWCmeta database.

    Retrieves a pandas dataframe consisting of individual patients which match the search criteria.

    Args:
        patientid: A DWC patient identifier
        name: A patient name
        firstname: A patient first name
        ipp: A patient lifetime identifier (IPP)
        nda: A patient encounter identifier (NDA, ``encounterid`` column)
        dtbegin: The beginning of available data samples
        dtend: The end of available data samples
        clinicalunit: The clinical unit the patient belongs to
        bedlabel: The bed / room in which the patient stays
        wavelabels: A list of waveform labels
        numericlabels: A list of numerics labels
        numericsublabels: A list of numerics sublabels
        uri: Optional sqlalchemy URI for the database if not provided in the config file
        limit: Maximum number of returned results

    Returns:
        A pandas dataframe with each row corresponding to an individual patient stay,
        indexed by unique DWC patient identifiers. The columns include ``lifetimeid``
        (the IPP) and ``encounterid`` (the NDA).
    """
    if not uri:
        uri = db.get_pguri()
    if wavelabels is None:
        wavelabels = []
    if numericlabels is None:
        numericlabels = []
    if numericsublabels is None:
        numericsublabels = []
    with phase("patients.reflect"):
        q = build_query(
            uri,
            patientid,
            name,
            firstname,
            ipp,
            nda,
            dtbegin,
            dtend,
            clinicalunit,
            bedlabel,
            wavelabels,
            numericlabels,
            numericsublabels,
        )
    if limit:
        q = q.limit(limit)
    engine = db.get_engine(uri)
    with phase("patients.read_sql") as info:
        info["driver"] = fetch.driver_for(engine)
        try:
            df = fetch.read_frame(q, engine, index_col="patientid")
        except sqlalchemy.exc.DataError:
            df = pd.DataFrame([])
        info["rows"] = len(df)
    return df


def read_patient_dwc_native(*args, **kwargs) -> Optional[pd.Series]:
    """Reads a single patient from DWC database with the need of dwcmeta.

    Retrieves a pandas series consisting of the patient which matches the search criteria.

    Args:
        patientid: A DWC patient identifier
        dtbegin: The beginning of available data samples
        dtend: The end of available data samples
        clinicalunit: The clinical unit the patient belongs to
        bedlabel: The bed / room in which the patient stays
        uri: Optional sqlalchemy URI for the database if not provided in the config file

    Returns:
        A pandas series corresponding to a patient stay.
    """  # noqa: DAR101,DAR102
    res = read_patients_dwc_native(*args, **kwargs, limit=1)
    if len(res):
        return res.iloc[0]


def read_patients_dwc_native(
    patientid: str | None = None,
    dtbegin: datetime | None = None,
    dtend: datetime | None = None,
    clinicalunit: str | None = None,
    bedlabel: str | None = None,
    uri: str | URL | None = None,
    limit: Optional[int] = None,
) -> pd.DataFrame:
    """Reads patients from DWC database with the need of dwcmeta.

    Retrieves a pandas dataframe consisting of individual patients which match the search criteria.

    Args:
        patientid: A DWC patient identifier
        dtbegin: The beginning of available data samples
        dtend: The end of available data samples
        clinicalunit: The clinical unit the patient belongs to
        bedlabel: The bed / room in which the patient stays
        uri: Optional sqlalchemy URI for the database if not provided in the config file
        limit: Maximum number of returned results

    Returns:
        A pandas dataframe with each row corresponding to an individual patient stay,
        indexed by unique DWC patient identifiers (lower case strings), with
        ``data_begin`` and ``data_end`` in UTC.
    """
    if not uri:
        uri = db.get_dwcuri()

    with phase("patients_native.reflect"):
        q = build_query_dwc_native(
            uri,
            patientid,
            dtbegin,
            dtend,
            clinicalunit,
            bedlabel,
        )

    if limit:
        q = q.limit(limit)
    engine = db.get_engine(uri)
    with phase("patients_native.read_sql") as info:
        info["driver"] = fetch.driver_for(engine)
        df = fetch.read_frame(q, engine, index_col="patientid")
        info["rows"] = len(df)
    # The same dtypes whatever the driver: pymssql gives the uniqueidentifier
    # as uuid.UUID and each datetimeoffset with its own offset (object dtype
    # if they mix), mssql-python a lower case string and UTC.
    df.index = df.index.astype(str).str.lower()
    for col in ("data_begin", "data_end"):
        df[col] = pd.to_datetime(df[col], utc=True)
    return df


def build_query(
    uri,
    patientid,
    name,
    firstname,
    ipp,
    nda,
    dtbegin,
    dtend,
    clinicalunit,
    bedlabel,
    wavelabels,
    numericlabels,
    numericsublabels,
):
    pgdb = db.get_engine(uri)
    t_patients = db.reflect_table(pgdb, "patients")
    p = t_patients.c
    t_patientlabels = db.reflect_table(pgdb, "patientlabels")
    pl = t_patientlabels.c

    if name or firstname:
        # Build a subquery to allow approximate name search
        fields = [t_patients]
        if name:
            fields.append(
                func.levenshtein(func.lower(p.lastname), func.lower(name)).label(
                    "d_name"
                )
            )
        if firstname:
            fields.append(
                func.levenshtein(func.lower(p.firstname), func.lower(firstname)).label(
                    "d_firstname"
                )
            )
        t_patients = select(*fields).cte()  # Replace Patients table with CTE
        p = t_patients.c

    q = select(t_patients, pl.numericlabels, pl.numericsublabels, pl.wavelabels)
    q = q.select_from(
        t_patients.join(t_patientlabels, pl.patientid == p.patientid, isouter=True)
    )
    if patientid:
        q = q.where(p.patientid == patientid)
    if name:
        q = q.where(p.d_name < 3)
        q = q.order_by(asc(p.d_name))
    if firstname:
        q = q.where(p.d_firstname < 3)
        q = q.order_by(asc(p.d_firstname))
    if ipp:
        q = q.where(p.lifetimeid == ipp)
    if nda:
        q = q.where(p.encounterid == nda)
    if bedlabel:
        q = q.where(p.bedlabel == bedlabel)
    if clinicalunit:
        q = q.where(p.clinicalunit == clinicalunit)
    if dtbegin:
        q = q.where(or_(p.data_begin >= dtbegin, p.data_end >= dtbegin))
    if dtend:
        q = q.where(or_(p.data_begin <= dtend, p.data_end <= dtend))
    if numericlabels:
        q = q.where(pl.numericlabels.contains(numericlabels))
    if numericsublabels:
        q = q.where(pl.numericsublabels.contains(numericsublabels))
    if wavelabels:
        q = q.where(pl.wavelabels.contains(wavelabels))
    return q


def build_query_dwc_native(
    uri,
    patientid,
    dtbegin,
    dtend,
    clinicalunit,
    bedlabel,
):
    dwcdb = db.get_engine(uri)
    t_patients = db.reflect_table(dwcdb, "Patient_", "_Export")
    p = t_patients.c

    q = select(
        p.Id.label("patientid"),
        func.min(p.Timestamp).label("data_begin"),
        func.max(p.Timestamp).label("data_end"),
        func.max(p.BedLabel).label("bedlabel"),
        func.max(p.AdmitState).label("admitstate"),
        func.max(p.ClinicalUnit).label("clinicalunit"),
        func.max(p.Gender).label("gender"),
    )
    q = q.group_by(p.Id)

    if patientid:
        q = q.where(p.Id == patientid)
    if bedlabel:
        q = q.where(p.BedLabel == bedlabel)
    if clinicalunit:
        q = q.where(p.ClinicalUnit == clinicalunit)
    if dtbegin:
        q = q.where(p.Timestamp >= db.naive_utc(dtbegin))
    if dtend:
        q = q.where(p.Timestamp <= db.naive_utc(dtend))
    return q
