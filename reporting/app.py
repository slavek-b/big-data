"""Streamlit Reporting Layer for the CorpTech Enterprise Lakehouse.

Reads ONLY Gold marts, `dq_audit_results` and quarantine row counts through DuckDB `delta_scan`
(`reporting.db`). Query results are cached per Delta table version, so a new pipeline run shows
up automatically without restarting the app.

Views: 1. Finance & Project Profitability, 2. HR, Attrition & eNPS Pulse,
3. CRM Client Engagement, 4. Pipeline & Data Quality Health.
"""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting.db import (
    delta_version,
    get_lakehouse_root,
    get_table_row_count,
    query_tables,
    read_refresh_marker,
    table_exists,
)

TABLES = {
    "profitability": "gold/gold_project_profitability",
    "profitability_summary": "gold/gold_project_profitability_summary",
    "department_finance": "gold/gold_department_finance",
    "client_engagement": "gold/gold_client_engagement",
    "hr_enps": "gold/gold_hr_enps_analytics",
    "hr_comments": "gold/gold_hr_survey_comments",
    "churn_features": "gold/gold_employee_churn_features",
    "dq_audit": "dq/dq_audit_results",
    "ml_metrics": "gold/ml_churn_model_metrics",
    "ml_importance": "gold/ml_churn_feature_importance",
}
QUARANTINE_TABLES = {
    "timesheets": "silver_quarantine/timesheets",
    "invoices": "silver_quarantine/invoices",
    "expenses": "silver_quarantine/expenses",
    "crm_events": "silver_quarantine/crm_events",
}
DRIVERS = {
    "avg_q02_work_life_balance": "Q02 Work-life balance",
    "avg_q03_compensation_fairness": "Q03 Compensation fairness",
    "avg_q04_manager_support": "Q04 Manager support",
    "avg_q05_career_growth": "Q05 Career growth",
    "avg_q06_role_clarity": "Q06 Role clarity",
    "avg_q07_team_collaboration": "Q07 Team collaboration",
    "avg_q08_tools_and_processes": "Q08 Tools & processes",
    "avg_q09_leadership_vision": "Q09 Leadership vision",
    "avg_q10_recognition": "Q10 Recognition",
}
STATUS_COLORS = {"PASS": "#2e7d32", "WARN": "#f9a825", "FAIL": "#c62828"}
WIDE = {"width": "stretch"}


@st.cache_data(show_spinner=False)
def _cached_query(sql: str, tables: tuple[tuple[str, str], ...], versions: tuple) -> pd.DataFrame:
    return query_tables(sql, dict(tables))


def load(sql: str, **tables: str) -> pd.DataFrame | None:
    """Cached DuckDB query; the cache key contains the Delta version of every table."""
    if not all(table_exists(path) for path in tables.values()):
        return None
    versions = tuple(delta_version(path) for path in tables.values())
    return _cached_query(sql, tuple(tables.items()), versions)


def load_table(key: str) -> pd.DataFrame | None:
    return load("SELECT * FROM {t}", t=TABLES[key])


def missing(*keys: str) -> None:
    st.info("Not built yet: " + ", ".join(f"`{TABLES[k]}`" for k in keys) + " - run the pipeline.")


def eur(value: float) -> str:
    """Compact EUR amount for KPI tiles (full values are in the tables and chart tooltips)."""
    for limit, suffix in ((1e9, "bn"), (1e6, "M"), (1e3, "k")):
        if abs(value) >= limit:
            return f"€ {value / limit:,.1f} {suffix}"
    return f"€ {value:,.0f}"


def pct(numerator: float, denominator: float) -> float | None:
    return None if not denominator else round(numerator / denominator * 100, 1)


def fmt_pct(value: float | None) -> str:
    return "n/a" if value is None or pd.isna(value) else f"{value:.1f} %"


# --------------------------------------------------------------------------- 1. Finance
def render_finance() -> None:
    monthly = load_table("profitability")
    expenses = load_table("department_finance")
    if monthly is None or expenses is None:
        missing("profitability", "department_finance")
        return

    months = sorted(monthly["year_month"].unique())
    left, right = st.columns([3, 2])
    start, end = left.select_slider("Months", options=months, value=(months[0], months[-1]))
    statuses = sorted(monthly["project_status"].dropna().unique())
    chosen = right.multiselect("Project status", statuses, default=statuses)
    in_range = monthly["year_month"].between(start, end) & monthly["project_status"].isin(chosen)
    pm = monthly[in_range]

    net, labor = pm["net_revenue_eur"].sum(), pm["labor_cost_eur"].sum()
    cols = st.columns(5)
    cols[0].metric("Invoiced revenue", eur(pm["invoiced_revenue_eur"].sum()))
    cols[1].metric("Credit notes", eur(pm["credit_notes_eur"].sum()))
    cols[2].metric("Net revenue", eur(net))
    cols[3].metric("Labor cost (point-in-time)", eur(labor))
    cols[4].metric("Gross margin", fmt_pct(pct(net - labor, net)))

    trend = (
        pm.groupby("year_month", as_index=False)[
            ["net_revenue_eur", "credit_notes_eur", "labor_cost_eur"]
        ]
        .sum()
        .melt(id_vars="year_month", var_name="metric", value_name="eur")
    )
    st.plotly_chart(
        px.bar(
            trend,
            x="year_month",
            y="eur",
            color="metric",
            barmode="group",
            title="Net revenue vs. credit notes vs. labor cost (EUR)",
        ),
        **WIDE,
    )

    projects = pm.groupby("project_id", as_index=False).agg(
        client_id=("client_id", "first"),
        status=("project_status", "first"),
        budget_eur=("budget_eur", "first"),
        net_revenue_eur=("net_revenue_eur", "sum"),
        labor_cost_eur=("labor_cost_eur", "sum"),
    )
    projects["gross_margin_eur"] = projects["net_revenue_eur"] - projects["labor_cost_eur"]
    revenue = projects["net_revenue_eur"].where(projects["net_revenue_eur"] != 0)
    budget = projects["budget_eur"].where(projects["budget_eur"] != 0)
    projects["gross_margin_pct"] = (projects["gross_margin_eur"] / revenue * 100).round(1)
    projects["budget_utilization_pct"] = (projects["labor_cost_eur"] / budget * 100).round(1)

    shown = [
        "project_id",
        "client_id",
        "status",
        "net_revenue_eur",
        "labor_cost_eur",
        "gross_margin_pct",
        "budget_utilization_pct",
    ]
    top, bottom = st.columns(2)
    top.markdown("**Top 10 projects by gross margin %**")
    top.dataframe(projects.nlargest(10, "gross_margin_pct")[shown], hide_index=True, **WIDE)
    bottom.markdown("**Bottom 10 projects by gross margin %**")
    bottom.dataframe(projects.nsmallest(10, "gross_margin_pct")[shown], hide_index=True, **WIDE)

    over = int((projects["budget_utilization_pct"] > 100).sum())
    st.markdown(
        f"**Budget burn** - {over} of {len(projects)} projects are over budget "
        "(labor cost / budget in the selected months)"
    )
    burn = projects.nlargest(15, "budget_utilization_pct")
    fig = px.bar(
        burn,
        x="project_id",
        y="budget_utilization_pct",
        color="status",
        title="Top 15 budget utilization (%)",
    )
    fig.add_hline(y=100, line_dash="dash")
    st.plotly_chart(fig, **WIDE)

    dept = expenses[expenses["year_month"].between(start, end)]
    left, right = st.columns(2)
    by_category = dept.groupby(["department", "category"], as_index=False)[
        "total_expense_eur"
    ].sum()
    left.plotly_chart(
        px.bar(
            by_category,
            x="department",
            y="total_expense_eur",
            color="category",
            title="Departmental expense breakdown (EUR)",
        ),
        **WIDE,
    )
    utilization = dept.drop_duplicates(["department", "year_month"])
    right.plotly_chart(
        px.line(
            utilization,
            x="year_month",
            y="billable_utilization_pct",
            color="department",
            markers=True,
            title="Billable utilization by department (%)",
        ),
        **WIDE,
    )


# --------------------------------------------------------------------------- 2. HR
def render_hr() -> None:
    hr = load_table("hr_enps")
    if hr is None:
        missing("hr_enps")
        return

    waves = hr.drop_duplicates("survey_wave").sort_values("wave_number")
    labels = {
        row.survey_wave: f"{row.survey_wave} ({row.wave_start:%d.%m.} - {row.wave_end:%d.%m.%Y})"
        for row in waves.itertuples()
    }
    wave = st.radio("Survey wave", list(labels), format_func=labels.get, horizontal=True)
    current = hr[hr["survey_wave"] == wave]

    def enps(df: pd.DataFrame) -> float | None:
        promoters, detractors = df["promoter_count"].sum(), df["detractor_count"].sum()
        return pct(promoters - detractors, df["enps_respondent_count"].sum())

    previous = waves[waves["wave_number"] < current["wave_number"].iloc[0]]["survey_wave"]
    prev_enps = enps(hr[hr["survey_wave"] == previous.iloc[-1]]) if len(previous) else None
    company_enps = enps(current)
    cols = st.columns(4)
    cols[0].metric(
        "Company eNPS",
        "n/a" if company_enps is None else f"{company_enps:+.1f}",
        None if prev_enps is None or company_enps is None else f"{company_enps - prev_enps:+.1f}",
    )
    cols[1].metric("Respondents", f"{current['respondent_count'].sum():,}")
    cols[2].metric(
        "Response rate",
        fmt_pct(pct(current["respondent_count"].sum(), current["headcount"].sum())),
    )
    cols[3].metric(
        "Voluntary attrition (90 days)",
        fmt_pct(pct(current["voluntary_leavers"].sum(), current["headcount"].sum())),
    )

    left, right = st.columns(2)
    by_dept = pd.DataFrame(
        [{"department": d, "enps": enps(g)} for d, g in current.groupby("department")]
    ).sort_values("enps")
    left.plotly_chart(
        px.bar(
            by_dept,
            x="enps",
            y="department",
            orientation="h",
            title="eNPS by department (Q01, -100..+100)",
        ),
        **WIDE,
    )
    weights = current["respondent_count"]
    drivers = pd.DataFrame(
        [
            {
                "driver": label,
                "avg_score": (current[col] * weights).sum() / weights[current[col].notna()].sum(),
            }
            for col, label in DRIVERS.items()
        ]
    ).sort_values("avg_score")
    right.plotly_chart(
        px.bar(
            drivers,
            x="avg_score",
            y="driver",
            orientation="h",
            range_x=[1, 5],
            title="Driver breakdown Q02-Q10 (average score, 1-5)",
        ),
        **WIDE,
    )

    st.markdown("**Attrition within 90 days after the wave start**")
    left, middle, right = st.columns(3)
    for column, dimension in ((left, "department"), (middle, "work_mode")):
        grouped = current.groupby(dimension, as_index=False)[
            ["headcount", "voluntary_leavers", "involuntary_leavers"]
        ].sum()
        grouped["voluntary"] = grouped["voluntary_leavers"] / grouped["headcount"] * 100
        grouped["involuntary"] = grouped["involuntary_leavers"] / grouped["headcount"] * 100
        column.plotly_chart(
            px.bar(
                grouped,
                x=dimension,
                y=["voluntary", "involuntary"],
                title=f"Attrition rate by {dimension} (%)",
            ),
            **WIDE,
        )
    features = load_table("churn_features")
    if features is None:
        right.info(f"`{TABLES['churn_features']}` not built yet.")
    else:
        buckets = pd.cut(
            features["compa_ratio"],
            bins=[0, 0.9, 0.95, 1.05, 1.1, 10],
            labels=["< 0.90", "0.90-0.95", "0.95-1.05", "1.05-1.10", "> 1.10"],
        )
        by_bucket = (
            features.groupby(buckets, observed=True)
            .agg(employees=("emp_id", "count"), churn_rate=("churned_within_quarter", "mean"))
            .reset_index()
        )
        by_bucket["churn_rate"] = by_bucket["churn_rate"] * 100
        right.plotly_chart(
            px.bar(
                by_bucket,
                x="compa_ratio",
                y="churn_rate",
                hover_data=["employees"],
                title="Churn within a quarter by compa_ratio bucket (%, Wave 1 cut)",
            ),
            **WIDE,
        )

    render_churn_model()

    st.markdown("**Written employee comments** (aggregated - no employee ids)")
    comments = load_table("hr_comments")
    if comments is None:
        missing("hr_comments")
        return
    comments = comments[comments["survey_wave"] == wave]
    left, middle, right = st.columns(3)
    departments = sorted(comments["department"].unique())
    chosen_departments = left.multiselect("Department", departments, default=departments)
    topics = ["(all)", *sorted(comments["dimension"].unique())]
    topic = middle.selectbox("Question / topic", topics)
    search = right.text_input("Search text")
    view = comments[comments["department"].isin(chosen_departments)]
    if topic != "(all)":
        view = view[view["dimension"] == topic]
    if search:
        view = view[view["comment_text"].str.contains(search, case=False, regex=False)]
    view = (
        view.groupby(["question_id", "dimension", "comment_text"], as_index=False)
        .agg(mentions=("comment_count", "sum"), avg_score=("avg_numeric_score", "mean"))
        .sort_values("mentions", ascending=False)
    )
    st.dataframe(view.round({"avg_score": 2}), hide_index=True, **WIDE)


def render_churn_model() -> None:
    """Bonus: cross-validated Spark MLlib churn model (`spark_jobs/ml/train_churn_model.py`)."""
    metrics, ranked = load_table("ml_metrics"), load_table("ml_importance")
    if metrics is None or ranked is None:
        return  # optional offline job not run yet
    with st.expander("Churn model - Spark MLlib (bonus)", expanded=True):
        first = metrics.iloc[0]
        st.caption(
            f"Label `{first['label']}` on the Wave 1 snapshot, {first['rows']:,} employees, "
            f"{first['positives']} leavers. {first['cv_folds']}-fold stratified cross-validation, "
            "metrics on pooled out-of-fold predictions; a random model has ROC-AUC 0.5 and "
            "PR-AUC = positive rate."
        )
        cols = st.columns(len(metrics) + 1)
        cols[0].metric("Positive rate (random PR-AUC)", fmt_pct(first["positive_rate"] * 100))
        for col, row in zip(cols[1:], metrics.itertuples()):
            col.metric(
                row.model.replace("_", " ").title(),
                f"ROC-AUC {row.roc_auc:.3f}",
                f"PR-AUC {row.pr_auc:.3f}",
                delta_color="off",
            )
        model = st.radio("Model", list(metrics["model"]), horizontal=True, key="churn_model")
        top = ranked[(ranked["model"] == model) & (ranked["rank"] <= 10)].copy()
        effects = {1: "raises churn risk", -1: "lowers churn risk"}
        top["effect"] = top["direction"].map(effects).fillna("not signed (forest)")
        st.plotly_chart(
            px.bar(
                top.sort_values("importance"),
                x="importance",
                y="feature",
                color="effect",
                orientation="h",
                title=f"Top 10 feature importances - {model}",
            ),
            **WIDE,
        )


# --------------------------------------------------------------------------- 3. CRM
def render_crm() -> None:
    events = load_table("client_engagement")
    if events is None:
        missing("client_engagement")
        return

    events["event_date"] = pd.to_datetime(events["event_date"])
    first, last = events["event_date"].min().date(), events["event_date"].max().date()
    left, right = st.columns([3, 2])
    start, end = left.slider("Event dates", min_value=first, max_value=last, value=(first, last))
    tiers = sorted(events["client_tier"].unique())
    chosen = right.multiselect("Client tier", tiers, default=tiers)
    ev = events[
        events["event_date"].dt.date.between(start, end) & events["client_tier"].isin(chosen)
    ].copy()
    ev["week"] = ev["event_date"].dt.to_period("W").dt.start_time

    total = ev["event_count"].sum()
    vip = ev.loc[ev["client_id"] == "VIP_CORP_001", "event_count"].sum()
    api = ev[ev["event_type"] == "api_call"]
    latency = (api["avg_api_latency_ms"] * api["event_count"]).sum() / max(
        api["event_count"].sum(), 1
    )
    cols = st.columns(5)
    cols[0].metric("Events", f"{total:,}")
    cols[1].metric("VIP_CORP_001 share", fmt_pct(pct(vip, total)))
    cols[2].metric("Avg API latency", f"{latency:,.0f} ms")
    cols[3].metric("Critical tickets", f"{ev['critical_ticket_count'].sum():,}")
    cols[4].metric("Pipeline ARR delta", eur(ev["pipeline_arr_delta_eur"].sum()))

    left, right = st.columns(2)
    volume = ev.groupby(["client_tier", "event_type"], as_index=False)["event_count"].sum()
    left.plotly_chart(
        px.bar(
            volume,
            x="client_tier",
            y="event_count",
            color="event_type",
            title="Event volume by client tier and event type",
        ),
        **WIDE,
    )
    daily = (
        ev.groupby("event_date")
        .apply(
            lambda g: pct(
                g.loc[g["client_id"] == "VIP_CORP_001", "event_count"].sum(), g["event_count"].sum()
            ),
            include_groups=False,
        )
        .rename("vip_share_pct")
        .reset_index()
    )
    right.plotly_chart(
        px.line(
            daily, x="event_date", y="vip_share_pct", title="VIP_CORP_001 share of daily events (%)"
        ),
        **WIDE,
    )

    left, right = st.columns(2)
    api = api.assign(latency_x_calls=api["avg_api_latency_ms"] * api["event_count"])
    weekly_latency = api.groupby(["week", "client_tier"], as_index=False)[
        ["latency_x_calls", "event_count"]
    ].sum()
    weekly_latency["avg_latency_ms"] = (
        weekly_latency["latency_x_calls"] / weekly_latency["event_count"]
    )
    left.plotly_chart(
        px.line(
            weekly_latency,
            x="week",
            y="avg_latency_ms",
            color="client_tier",
            title="Weekly average API latency (ms)",
        ),
        **WIDE,
    )
    tickets = ev.groupby(["week", "client_tier"], as_index=False)["critical_ticket_count"].sum()
    right.plotly_chart(
        px.line(
            tickets,
            x="week",
            y="critical_ticket_count",
            color="client_tier",
            title="Weekly critical support tickets",
        ),
        **WIDE,
    )


# --------------------------------------------------------------------------- 4. DQ
def render_dq() -> None:
    audit = load_table("dq_audit")
    if audit is None:
        missing("dq_audit")
        return

    audit["batch_date"] = pd.to_datetime(audit["batch_date"])
    layers = sorted(audit["layer"].unique())
    chosen = st.multiselect("Layer", layers, default=layers)
    dq = audit[audit["layer"].isin(chosen)]

    counts = dq["status"].value_counts()
    cols = st.columns(5)
    cols[0].metric("Check executions", f"{len(dq):,}")
    for col, status in zip(cols[1:4], ("PASS", "WARN", "FAIL")):
        col.metric(status, f"{counts.get(status, 0):,}")
    cols[4].metric("Last check", f"{pd.to_datetime(dq['checked_at']).max():%d.%m. %H:%M}")

    history = dq.groupby(["batch_date", "status"], as_index=False).size()
    st.plotly_chart(
        px.bar(
            history,
            x="batch_date",
            y="size",
            color="status",
            color_discrete_map=STATUS_COLORS,
            title="PASS / WARN / FAIL run history",
        ),
        **WIDE,
    )

    issues = dq[dq["status"] != "PASS"]
    breakdown = issues.groupby(["table_name", "check_name", "status"], as_index=False).size()
    breakdown["rule"] = breakdown["table_name"] + " :: " + breakdown["check_name"]
    st.plotly_chart(
        px.bar(
            breakdown.sort_values("size"),
            x="size",
            y="rule",
            color="status",
            orientation="h",
            color_discrete_map=STATUS_COLORS,
            title="Non-passing checks by rule & table (number of batch dates)",
        ),
        **WIDE,
    )

    st.markdown("**Daily rows ingested vs. quarantined**")
    table = st.selectbox("Table", list(QUARANTINE_TABLES))
    ingested = audit[
        (audit["layer"] == "bronze")
        & (audit["table_name"] == table)
        & (audit["check_name"] == "non_empty_partition")
    ][["batch_date", "total_count"]].rename(columns={"total_count": "ingested"})
    quarantined = load(
        "SELECT _batch_date AS batch_date, count(*) AS quarantined FROM {q} GROUP BY 1",
        q=QUARANTINE_TABLES[table],
    )
    if quarantined is not None:
        quarantined["batch_date"] = pd.to_datetime(quarantined["batch_date"])
        daily = ingested.merge(quarantined, on="batch_date", how="left").fillna(0)
        daily["quarantine_pct"] = daily["quarantined"] / daily["ingested"] * 100
        left, right = st.columns([3, 2])
        left.plotly_chart(
            px.line(
                daily.sort_values("batch_date"),
                x="batch_date",
                y=["ingested", "quarantined"],
                title=f"{table}: Bronze rows vs. quarantined",
            ),
            **WIDE,
        )
        reasons = load(
            "SELECT reason, count(*) AS row_count FROM "
            "(SELECT unnest(dq_reasons) AS reason FROM {q}) GROUP BY 1 ORDER BY 2 DESC",
            q=QUARANTINE_TABLES[table],
        )
        right.plotly_chart(
            px.bar(
                reasons,
                x="row_count",
                y="reason",
                orientation="h",
                title=f"{table}: quarantine reasons",
            ),
            **WIDE,
        )

    with st.expander("Raw `dq_audit_results`"):
        only_issues = st.checkbox("Only WARN / FAIL", value=True)
        raw = issues if only_issues else dq
        st.dataframe(raw.sort_values("checked_at", ascending=False), hide_index=True, **WIDE)


# --------------------------------------------------------------------------- Overview
def render_overview() -> None:
    st.subheader("Lakehouse Table Availability")
    st.caption(f"Reading Delta Lake tables from `{get_lakehouse_root().resolve()}`")
    rows = [
        {
            "Table": path,
            "Status": "Ready" if table_exists(path) else "Not built yet",
            "Rows": get_table_row_count(path) or 0,
            "Delta version": delta_version(path),
        }
        for path in TABLES.values()
    ]
    st.dataframe(pd.DataFrame(rows), hide_index=True, **WIDE)


def main() -> None:
    st.set_page_config(
        page_title="CorpTech Lakehouse Analytics", page_icon=":bar_chart:", layout="wide"
    )
    st.title("CorpTech Consulting - Enterprise Lakehouse")
    st.caption("Streamlit + DuckDB `delta_scan` over Gold marts and `dq_audit_results`.")

    with st.sidebar:
        st.header("Pipeline refresh")
        marker = read_refresh_marker()
        if marker:
            st.write(f"Batch date: **{marker['batch_date']}**")
            st.write(f"Refreshed: {marker['refreshed_at']}")
            st.caption(f"Airflow run: {marker['run_id']}")
        else:
            st.caption("No `refresh_reporting_layer` run yet.")
        if st.button("Reload data"):
            st.cache_data.clear()
            st.rerun()

    tabs = st.tabs(
        [
            "Overview",
            "1. Finance & Profitability",
            "2. HR, Attrition & eNPS",
            "3. CRM Engagement",
            "4. Pipeline & DQ Health",
        ]
    )
    renderers = (render_overview, render_finance, render_hr, render_crm, render_dq)
    for tab, render in zip(tabs, renderers):
        with tab:
            render()


if __name__ == "__main__":
    main()
