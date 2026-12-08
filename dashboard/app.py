
"""Fisheries Landings analytics and governance dashboard.

Reads only aggregated Gold Parquet datasets from HDFS through WebHDFS.
It never reads the raw landing CSV or the full fact table.

Authentication is configured through environment variables.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import datetime, timezone
from io import BytesIO
from typing import Any

import pandas as pd
import plotly.express as px
import requests
import streamlit as st


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="Fisheries Landings | Project 16",
    page_icon="F",
    layout="wide",
    initial_sidebar_state="expanded",
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)

WEBHDFS_URL = os.getenv(
    "WEBHDFS_URL", "http://namenode:9870"
).rstrip("/")

GOLD_ROOT = os.getenv(
    "FISHERIES_GOLD_PATH", "/fisheries/gold"
).rstrip("/")

LANDINGS_DATASET = os.getenv(
    "LANDINGS_GOLD_DATASET", "landings_monthly"
)

QUALITY_DATASET = os.getenv(
    "QUALITY_GOLD_DATASET", "data_quality_summary"
)

RECON_DATASET = os.getenv(
    "RECON_GOLD_DATASET", "spark_mapreduce_reconciliation"
)

REQUEST_TIMEOUT = int(
    os.getenv("WEBHDFS_TIMEOUT_SECONDS", "30")
)

REQUIRED_COLUMNS = {
    "year", "month", "port_id", "port_name", "coast",
    "species_id", "species_name", "species_group",
    "catch_t", "value_eur", "fishing_days",
    "juvenile_catch_t", "landing_count",
}


# ---------------------------------------------------------------------------
# Authentication and role-based access
# ---------------------------------------------------------------------------

def _password_hash(value: str) -> str:
    return hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()


def _configured_accounts() -> dict[str, dict[str, str]]:
    """Load dashboard accounts from environment variables."""

    accounts: dict[str, dict[str, str]] = {}

    admin_user = os.getenv("DASHBOARD_ADMIN_USER", "")
    admin_password = os.getenv("DASHBOARD_ADMIN_PASSWORD", "")

    if admin_user and admin_password:
        accounts[admin_user] = {
            "password_hash": _password_hash(admin_password),
            "role": "admin",
            "port_name": "",
        }

    port_user = os.getenv("DASHBOARD_PORT_USER", "")
    port_password = os.getenv("DASHBOARD_PORT_PASSWORD", "")
    port_name = os.getenv("DASHBOARD_PORT_NAME", "")

    if port_user and port_password and port_name:
        accounts[port_user] = {
            "password_hash": _password_hash(port_password),
            "role": "port_authority",
            "port_name": port_name,
        }

    return accounts


def _audit_event(
    event: str,
    username: str,
    role: str,
) -> None:
    logging.info(
        "ACCESS_AUDIT event=%s username=%s role=%s timestamp=%s",
        event,
        username,
        role,
        datetime.now(timezone.utc).isoformat(),
    )


def login_gate() -> dict[str, str]:
    accounts = _configured_accounts()

    if not accounts:
        st.error(
            "Dashboard authentication is not configured. "
            "Set the required credentials in the Compose environment."
        )
        st.stop()

    if "authenticated_user" not in st.session_state:

        st.title("Fisheries Landings Dashboard")
        st.caption(
            "Project 16 | Big Data and Cloud Computing"
        )

        with st.form("login_form"):
            username = st.text_input("Username")
            password = st.text_input(
                "Password",
                type="password",
            )

            submitted = st.form_submit_button(
                "Sign in",
                use_container_width=True,
            )

        if submitted:
            account = accounts.get(username)

            if (
                account
                and _password_hash(password)
                == account["password_hash"]
            ):
                st.session_state["authenticated_user"] = username
                st.session_state["user_role"] = account["role"]
                st.session_state["user_port"] = account["port_name"]

                _audit_event(
                    "login_success",
                    username,
                    account["role"],
                )

                st.rerun()

            st.error("Incorrect username or password.")

        st.stop()

    username = st.session_state["authenticated_user"]
    account = accounts.get(username)

    if not account:
        st.session_state.clear()
        st.rerun()

    return {
        "username": username,
        "role": account["role"],
        "port_name": account["port_name"],
    }


# ---------------------------------------------------------------------------
# WebHDFS access
# ---------------------------------------------------------------------------

def _webhdfs_request(
    path: str,
    operation: str,
) -> requests.Response:

    url = f"{WEBHDFS_URL}/webhdfs/v1{path}"

    response = requests.get(
        url,
        params={
            "op": operation,
            "user.name": "fisheries-dashboard",
        },
        timeout=REQUEST_TIMEOUT,
        allow_redirects=True,
    )

    response.raise_for_status()
    return response


def _read_parquet_directory(
    dataset_name: str,
) -> pd.DataFrame:
    """Read aggregated Parquet part files from an HDFS directory."""

    dataset_path = f"{GOLD_ROOT}/{dataset_name}"

    listing_response = _webhdfs_request(
        dataset_path,
        "LISTSTATUS",
    )

    listing = (
        listing_response.json()
        .get("FileStatuses", {})
        .get("FileStatus", [])
    )

    parquet_files = [
        item["pathSuffix"]
        for item in listing
        if (
            item.get("type") == "FILE"
            and item.get("pathSuffix", "").endswith(".parquet")
        )
    ]

    if not parquet_files:
        raise FileNotFoundError(
            f"No Parquet files found in {dataset_path}"
        )

    frames = []

    for filename in parquet_files:
        file_path = f"{dataset_path}/{filename}"

        file_response = _webhdfs_request(
            file_path,
            "OPEN",
        )

        frames.append(
            pd.read_parquet(
                BytesIO(file_response.content)
            )
        )

    return pd.concat(
        frames,
        ignore_index=True,
    )


@st.cache_data(ttl=300, show_spinner="Loading Gold data from HDFS...")
def load_landings() -> pd.DataFrame:

    df = _read_parquet_directory(LANDINGS_DATASET)

    missing = REQUIRED_COLUMNS - set(df.columns)

    if missing:
        raise ValueError(
            "Missing required Gold columns: "
            + ", ".join(sorted(missing))
        )

    numeric_columns = [
        "year",
        "month",
        "catch_t",
        "value_eur",
        "fishing_days",
        "juvenile_catch_t",
        "landing_count",
    ]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce",
        ).fillna(0)

    for column in [
        "port_name",
        "coast",
        "species_name",
        "species_group",
    ]:
        df[column] = (
            df[column]
            .fillna("Unknown")
            .astype(str)
        )

    df["year"] = df["year"].astype(int)
    df["month"] = df["month"].astype(int)

    df["month_date"] = pd.to_datetime(
        df["year"].astype(str)
        + "-"
        + df["month"].astype(str).str.zfill(2)
        + "-01",
        errors="coerce",
    )

    return df


@st.cache_data(ttl=300, show_spinner=False)
def load_optional_gold(
    dataset_name: str,
) -> pd.DataFrame:

    try:
        return _read_parquet_directory(dataset_name)

    except (
        requests.RequestException,
        FileNotFoundError,
        ValueError,
    ):
        return pd.DataFrame()


def get_hdfs_health() -> dict[str, Any]:
    """Retrieve a small NameNode health summary through JMX."""

    url = f"{WEBHDFS_URL}/jmx"

    response = requests.get(
        url,
        params={
            "qry": "Hadoop:service=NameNode,name=NameNodeInfo"
        },
        timeout=REQUEST_TIMEOUT,
    )

    response.raise_for_status()

    beans = response.json().get("beans", [])

    return beans[0] if beans else {}


# ---------------------------------------------------------------------------
# Calculations and helpers
# ---------------------------------------------------------------------------

def weighted_price_per_kg(
    df: pd.DataFrame,
) -> float:

    total_catch_t = df["catch_t"].sum()

    if total_catch_t <= 0:
        return 0.0

    return float(
        df["value_eur"].sum()
        / (total_catch_t * 1000)
    )


def catch_per_fishing_day(
    df: pd.DataFrame,
) -> float:

    days = df["fishing_days"].sum()

    if days <= 0:
        return 0.0

    return float(
        df["catch_t"].sum() / days
    )


def juvenile_share_pct(
    df: pd.DataFrame,
) -> float:

    catch = df["catch_t"].sum()

    if catch <= 0:
        return 0.0

    return float(
        df["juvenile_catch_t"].sum()
        / catch
        * 100
    )


def format_number(
    value: float,
    suffix: str = "",
) -> str:

    return f"{value:,.2f}{suffix}"


def apply_role_scope(
    df: pd.DataFrame,
    user: dict[str, str],
) -> pd.DataFrame:
    """Enforce port-level authorization before filtering and analysis."""

    if user["role"] == "port_authority":

        permitted_port = (
            user["port_name"].strip().casefold()
        )

        scoped = df[
            df["port_name"]
            .str.strip()
            .str.casefold()
            == permitted_port
        ].copy()

        if scoped.empty:
            st.error(
                "Your account is restricted to its assigned port, "
                "but no matching port was found."
            )
            st.stop()

        return scoped

    return df.copy()


# ---------------------------------------------------------------------------
# Main application
# ---------------------------------------------------------------------------

def main() -> None:

    user = login_gate()

    st.sidebar.title("Fisheries Landings")
    st.sidebar.caption(
        "Project 16 | Analytics & Governance"
    )

    st.sidebar.write(
        f"Signed in: **{user['username']}**"
    )

    st.sidebar.write(
        f"Role: **{user['role'].replace('_', ' ').title()}**"
    )

    if user["role"] == "port_authority":
        st.sidebar.info(
            f"Restricted port: {user['port_name']}"
        )

    if st.sidebar.button(
        "Sign out",
        use_container_width=True,
    ):
        _audit_event(
            "logout",
            user["username"],
            user["role"],
        )

        for key in [
            "authenticated_user",
            "user_role",
            "user_port",
        ]:
            st.session_state.pop(key, None)

        st.rerun()

    st.title("Fisheries Landings Dashboard")

    st.caption(
        "Synthetic fisheries landing records | "
        "2022-2025 | Tunisia"
    )

    st.info(
        "All records in this academic project are synthetically "
        "generated. They do not represent official or observed "
        "fisheries statistics."
    )

    try:
        all_landings = load_landings()

    except Exception as exc:

        st.error(
            "Could not load the Gold dashboard dataset from HDFS."
        )

        st.warning(
            "Expected dataset: "
            f"{GOLD_ROOT}/{LANDINGS_DATASET}"
        )

        with st.expander("Technical details"):
            st.code(
                f"WebHDFS endpoint: {WEBHDFS_URL}\n"
                f"Error: {exc}"
            )

        st.stop()

    # Apply security scope before any filters or calculations.
    scoped_landings = apply_role_scope(
        all_landings,
        user,
    )

    st.sidebar.divider()
    st.sidebar.subheader("Filters")

    available_ports = sorted(
        scoped_landings["port_name"].dropna().unique().tolist()
    )

    available_years = sorted(
        scoped_landings["year"].unique().tolist()
    )

    available_species = sorted(
        scoped_landings["species_name"].dropna().unique().tolist()
    )

    selected_ports = st.sidebar.multiselect(
        "Port",
        available_ports,
        default=available_ports,
        disabled=user["role"] == "port_authority",
    )

    selected_years = st.sidebar.multiselect(
        "Year",
        available_years,
        default=available_years,
    )

    selected_species = st.sidebar.multiselect(
        "Species",
        available_species,
        default=available_species,
    )

    filtered = scoped_landings[
        scoped_landings["port_name"].isin(selected_ports)
        & scoped_landings["year"].isin(selected_years)
        & scoped_landings["species_name"].isin(selected_species)
    ].copy()

    page = st.sidebar.radio(
        "Navigate",
        [
            "Analytics",
            "Q19 Analysis",
            "Governance",
        ],
    )

    st.sidebar.caption(
        "Gold Parquet data is cached for 5 minutes."
    )

    if filtered.empty:
        st.warning(
            "No records match the selected filters. "
            "Adjust the filters to continue."
        )
        st.stop()

    if page == "Analytics":
        render_analytics(filtered)

    elif page == "Q19 Analysis":
        render_q19(filtered)

    else:
        render_governance(user)


# ---------------------------------------------------------------------------
# Analytics dashboard
# ---------------------------------------------------------------------------

def render_analytics(
    df: pd.DataFrame,
) -> None:

    st.header("Analytics overview")

    total_catch = float(df["catch_t"].sum())
    total_value = float(df["value_eur"].sum())

    price = weighted_price_per_kg(df)
    per_day = catch_per_fishing_day(df)
    juvenile = juvenile_share_pct(df)

    kpis = st.columns(5)

    kpis[0].metric(
        "Total catch",
        format_number(total_catch, " t"),
    )

    kpis[1].metric(
        "Total value",
        format_number(total_value, " EUR"),
    )

    kpis[2].metric(
        "Weighted price / kg",
        format_number(price, " EUR/kg"),
    )

    kpis[3].metric(
        "Catch / fishing day",
        format_number(per_day, " t/day"),
    )

    kpis[4].metric(
        "Juvenile share",
        format_number(juvenile, "%"),
    )

    st.divider()

    monthly = (
        df.groupby("month_date", as_index=False)["catch_t"]
        .sum()
        .sort_values("month_date")
    )

    species = (
        df.groupby("species_group", as_index=False)["catch_t"]
        .sum()
        .sort_values("catch_t", ascending=False)
    )

    port = (
        df.groupby(
            ["coast", "port_name"],
            as_index=False,
        )["catch_t"]
        .sum()
        .sort_values("catch_t", ascending=False)
    )

    left, right = st.columns(2)

    with left:

        st.subheader("Monthly catch")

        fig = px.line(
            monthly,
            x="month_date",
            y="catch_t",
            markers=True,
            labels={
                "month_date": "Month",
                "catch_t": "Catch (tonnes)",
            },
        )

        fig.update_layout(
            margin=dict(l=10, r=10, t=25, b=10)
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
        )

    with right:

        st.subheader("Catch share by species group")

        fig = px.pie(
            species,
            names="species_group",
            values="catch_t",
            hole=0.45,
            labels={
                "species_group": "Species group",
                "catch_t": "Catch (tonnes)",
            },
        )

        fig.update_layout(
            margin=dict(l=10, r=10, t=25, b=10)
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
        )

    st.subheader("Catch by coast and port")

    fig = px.bar(
        port,
        x="port_name",
        y="catch_t",
        color="coast",
        barmode="stack",
        labels={
            "port_name": "Port",
            "catch_t": "Catch (tonnes)",
            "coast": "Coast",
        },
    )

    fig.update_layout(
        xaxis_tickangle=-35,
        margin=dict(l=10, r=10, t=25, b=10),
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
    )

    st.subheader("Landing quantity distribution")

    fig = px.histogram(
        df,
        x="catch_t",
        nbins=30,
        labels={
            "catch_t": "Aggregated catch (tonnes)"
        },
    )

    fig.update_layout(
        margin=dict(l=10, r=10, t=25, b=10)
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
    )

    with st.expander("Filtered Gold data summary"):
        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True,
        )


# ---------------------------------------------------------------------------
# Q19 fisheries performance indicators
# ---------------------------------------------------------------------------

def render_q19(
    df: pd.DataFrame,
) -> None:

    st.header(
        "Q19 | Fisheries performance indicators"
    )

    st.caption(
        "Ratios are calculated from aggregated sums, "
        "not by averaging row-level ratios."
    )

    # Catch per fishing day by port.
    port = (
        df.groupby(
            ["port_name", "coast"],
            as_index=False,
        )
        .agg(
            catch_t=("catch_t", "sum"),
            fishing_days=("fishing_days", "sum"),
        )
    )

    port["catch_per_fishing_day"] = (
        port["catch_t"]
        / port["fishing_days"].replace(0, float("nan"))
    ).fillna(0)

    port = port.sort_values(
        "catch_per_fishing_day",
        ascending=False,
    )

    # Juvenile share by species.
    species = (
        df.groupby(
            ["species_name", "species_group"],
            as_index=False,
        )
        .agg(
            catch_t=("catch_t", "sum"),
            juvenile_catch_t=("juvenile_catch_t", "sum"),
        )
    )

    species["juvenile_share_pct"] = (
        species["juvenile_catch_t"]
        / species["catch_t"].replace(0, float("nan"))
        * 100
    ).fillna(0)

    species = species.sort_values(
        "juvenile_share_pct",
        ascending=False,
    )

    if not port.empty:

        best = port.iloc[0]

        st.metric(
            "Highest catch per fishing day",
            (
                f"{best['port_name']} | "
                f"{best['catch_per_fishing_day']:.3f} t/day"
            ),
        )

    left, right = st.columns(2)

    with left:

        st.subheader("Catch per fishing day by port")

        fig = px.bar(
            port,
            x="port_name",
            y="catch_per_fishing_day",
            color="coast",
            labels={
                "port_name": "Port",
                "catch_per_fishing_day": "Tonnes / fishing day",
            },
        )

        fig.update_layout(
            xaxis_tickangle=-35,
            margin=dict(l=10, r=10, t=20, b=10),
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
        )

        st.dataframe(
            port[
                [
                    "port_name",
                    "coast",
                    "catch_t",
                    "fishing_days",
                    "catch_per_fishing_day",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

    with right:

        st.subheader("Juvenile share by species")

        fig = px.bar(
            species,
            x="species_name",
            y="juvenile_share_pct",
            color="species_group",
            labels={
                "species_name": "Species",
                "juvenile_share_pct": "Juvenile share (%)",
            },
        )

        fig.update_layout(
            xaxis_tickangle=-35,
            margin=dict(l=10, r=10, t=20, b=10),
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
        )

        st.dataframe(
            species[
                [
                    "species_name",
                    "catch_t",
                    "juvenile_catch_t",
                    "juvenile_share_pct",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )


# ---------------------------------------------------------------------------
# Data governance and platform health
# ---------------------------------------------------------------------------

def render_governance(
    user: dict[str, str],
) -> None:

    st.header("Data governance and platform health")

    st.caption(
        "Operational summaries only; no raw landing records are loaded here."
    )

    # DATA QUALITY
    quality = load_optional_gold(QUALITY_DATASET)

    if quality.empty:

        st.warning(
            f"Quality summary not available at "
            f"{GOLD_ROOT}/{QUALITY_DATASET}."
        )

    else:

        st.subheader("Data quality")

        staged = int(
            pd.to_numeric(
                quality.get(
                    "staged_records",
                    pd.Series([0]),
                ),
                errors="coerce",
            ).fillna(0).max()
        )

        loaded = int(
            pd.to_numeric(
                quality.get(
                    "loaded_records",
                    pd.Series([0]),
                ),
                errors="coerce",
            ).fillna(0).max()
        )

        rejected = int(
            pd.to_numeric(
                quality.get(
                    "rejected_records",
                    pd.Series([0]),
                ),
                errors="coerce",
            ).fillna(0).max()
        )

        a, b, c, d = st.columns(4)

        a.metric(
            "Staged records",
            f"{staged:,}",
        )

        b.metric(
            "Loaded records",
            f"{loaded:,}",
        )

        c.metric(
            "Rejected records",
            f"{rejected:,}",
        )

        d.metric(
            "Reconciliation",
            "PASS" if staged == loaded + rejected else "CHECK",
        )

        if {
            "rejection_reason",
            "rejection_count",
        }.issubset(quality.columns):

            reasons = quality[
                [
                    "rejection_reason",
                    "rejection_count",
                ]
            ].copy()

            reasons["rejection_count"] = pd.to_numeric(
                reasons["rejection_count"],
                errors="coerce",
            ).fillna(0).astype(int)

            reasons.columns = [
                "Rejection reason",
                "Records",
            ]

            reasons = reasons.sort_values(
                "Records",
                ascending=False,
            )

        elif "rejection_reason" in quality.columns:

            reasons = (
                quality["rejection_reason"]
                .fillna("Unspecified")
                .astype(str)
                .value_counts()
                .reset_index()
            )

            reasons.columns = [
                "Rejection reason",
                "Records",
            ]

        else:
            reasons = pd.DataFrame(
                columns=[
                    "Rejection reason",
                    "Records",
                ]
            )

        st.subheader("Rejection breakdown")

        st.dataframe(
            reasons,
            use_container_width=True,
            hide_index=True,
        )

        if "processing_timestamp" in quality.columns:

            st.caption(
                "Processing timestamp: "
                f"{quality['processing_timestamp'].max()}"
            )

    # HDFS HEALTH
    st.divider()
    st.subheader("HDFS health")

    try:

        health = get_hdfs_health()

        live_nodes = health.get("LiveNodes")
        dead_nodes = health.get("DeadNodes")

        if isinstance(live_nodes, str):
            live_nodes = json.loads(live_nodes or "{}")

        if isinstance(dead_nodes, str):
            dead_nodes = json.loads(dead_nodes or "{}")

        live_count = (
            len(live_nodes)
            if isinstance(live_nodes, dict)
            else "N/A"
        )

        dead_count = (
            len(dead_nodes)
            if isinstance(dead_nodes, dict)
            else "N/A"
        )

        h1, h2, h3 = st.columns(3)

        h1.metric(
            "Live DataNodes",
            live_count,
        )

        h2.metric(
            "Dead DataNodes",
            dead_count,
        )

        h3.metric(
            "HDFS status",
            "Connected",
        )

        used = health.get("Used")
        capacity = health.get("Total")

        if used is not None and capacity:

            st.progress(
                min(
                    max(
                        float(used) / float(capacity),
                        0.0,
                    ),
                    1.0,
                ),
                text="HDFS capacity used",
            )

    except Exception as exc:

        st.warning(
            f"HDFS health information unavailable: {exc}"
        )

    # SPARK / MAPREDUCE RECONCILIATION
    st.divider()

    st.subheader(
        "Spark / MapReduce reconciliation"
    )

    reconciliation = load_optional_gold(
        RECON_DATASET
    )

    if reconciliation.empty:

        st.info(
            "Results will appear after the Spark and YARN "
            "MapReduce comparison is generated."
        )

    elif {
        "metric",
        "spark_total",
        "mapreduce_total",
    }.issubset(reconciliation.columns):

        reconciliation = reconciliation.copy()

        reconciliation["difference"] = (
            pd.to_numeric(
                reconciliation["spark_total"],
                errors="coerce",
            ).fillna(0)
            -
            pd.to_numeric(
                reconciliation["mapreduce_total"],
                errors="coerce",
            ).fillna(0)
        )

        reconciliation["status"] = (
            reconciliation["difference"]
            .abs()
            .lt(1e-9)
            .map({
                True: "MATCH",
                False: "CHECK",
            })
        )

        st.dataframe(
            reconciliation,
            use_container_width=True,
            hide_index=True,
        )

    else:

        st.warning(
            "The reconciliation Gold dataset has unexpected columns."
        )

    # ACCESS CONTROL
    st.divider()

    st.subheader("Access and security")

    st.write(
        f"Current session role: "
        f"**{user['role'].replace('_', ' ').title()}**"
    )

    if user["role"] == "port_authority":

        st.write(
            f"Data access is restricted to "
            f"**{user['port_name']}** in the data access layer."
        )

    else:

        st.write(
            "Administrator access is enabled across all ports."
        )

    st.caption(
        "Login and logout events are recorded in the dashboard "
        "container logs. A persistent audit trail would require "
        "a durable log storage service."
    )


# ---------------------------------------------------------------------------
# Application entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    main()
