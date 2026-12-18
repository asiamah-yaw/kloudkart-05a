"""Nana's promotion page: pick a promotion, see what it did against ordinary weeks, with and without the large account.

Read only. It shows the promotion-performance table as the pipeline last
exported it (work/reports/figures_spark_history.csv, written by
jobs/export_reference_figures.py from lake.kk.promotion_performance) and takes
each promotion's name, category and window from the promotion calendar the
generator wrote. Nothing is computed here that the pipeline did not compute:
the page only arranges the stored figures.

Run (pandas container, port bound to this machine only; Streamlit pinned in work/.deps):
    docker compose --profile baseline run --rm -p 127.0.0.1:8501:8501 \
        -e PYTHONPATH=/home/jovyan/work/.deps/streamlit-1.68.0 --entrypoint python pandas \
        -m streamlit run /home/jovyan/work/app/promotion_page.py --global.developmentMode false \
        --server.address 0.0.0.0 --server.headless true --server.fileWatcherType none \
        --browser.gatherUsageStats false --client.toolbarMode viewer \
        --theme.base light --theme.primaryColor "#257de0" --theme.backgroundColor "#f5f8fc" \
        --theme.secondaryBackgroundColor "#eaf1f9" --theme.borderColor "#dfe6ee" --theme.baseRadius large
then open http://localhost:8501. Streamlit treats a copy installed outside site-packages
(as in work/.deps) as its own source code and starts in development mode, where it
serves no page; --global.developmentMode false turns that off.
"""
from datetime import datetime
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

FIGURES = Path("/home/jovyan/work/reports/figures_spark_history.csv")
CALENDAR = Path("/home/jovyan/data/history/reference/promotions.csv")
EXPORT_REPORT = Path("/home/jovyan/work/reports/export_reference_figures_history.txt")
CALENDAR_COLUMNS = ["promo_code", "promo_name", "category", "discount_pct", "starts_at_local", "ends_at_local"]
MEASURES = [("views", "Views"), ("cart_adds", "Cart adds"), ("purchases", "Purchases"),
            ("orders", "Orders"), ("revenue_primary_ghs", "Revenue (GHS)")]
ACCENT, NAVY = "#257de0", "#163a6b"
ACTIVITY = ("views", "cart_adds", "purchases")
SHADES = ["#eaf3fd", "#d3e6fb", "#b7d6f7", "#97c3f2"]  # revenue uplift, by quarter of all promotions

STYLE = """
<style>
.block-container {padding-top: 2.6rem; max-width: 1180px;}
.hero {background: linear-gradient(135deg, #dcebfc 0%, #eef5fd 55%, #ffffff 100%);
       border: 1px solid #d4e4f6; border-radius: 18px; padding: 1.6rem 1.9rem 1.1rem; margin-bottom: 1.4rem;}
.eyebrow {color: #257de0; font-size: 0.8rem; font-weight: 600; letter-spacing: 0.08em;
          text-transform: uppercase;}
h1 {font-weight: 650; letter-spacing: -0.02em; margin-bottom: 0.1rem;}
.subtitle {color: #5f6b76; font-size: 1.02rem; margin-bottom: 1.4rem;}
.promo-card {border: 1px solid #e6e9ee; border-radius: 14px; padding: 1.1rem 1.3rem;
             background: #ffffff; margin-bottom: 1.2rem;}
.tag {display: inline-block; padding: 0.12rem 0.65rem; border-radius: 999px; font-size: 0.8rem;
      font-weight: 600; margin: 0.55rem 0.35rem 0 0;}
.tag.flash {background: #fff0dc; color: #8a4500;} .tag.store {background: #dcebfc; color: #174f96;}
.tag.cat {background: #eef1f4; color: #3e4c59;} .tag.ok {background: #e0f4e7; color: #1b6338;}
.tag.none {background: #eef1f4; color: #5f6b76;}
.promo-card .name {font-size: 1.25rem; font-weight: 600; color: #1f2933;}
.promo-card .facts {color: #5f6b76; margin-top: 0.25rem;}
.note {color: #5f6b76; font-size: 0.9rem; border-left: 3px solid #e6e9ee; padding-left: 0.8rem;}
div[data-testid="stMetric"] {background: #ffffff;}
</style>
"""


def export_time():
    """When the figures were exported, from the export report's '# started ...' line, as '17 Dec 2026 12:14 UTC'.

    A file's date on disk changes with every clone or checkout, so it cannot say when the export ran;
    the export report records that time. Returns "unknown" if the line is missing or not in the expected form.
    """
    for line in EXPORT_REPORT.read_text(encoding="utf-8").splitlines():
        if line.startswith("# started "):
            try:
                started = datetime.strptime(line[len("# started "):].strip(), "%Y-%m-%d %H:%M:%S UTC")
            except ValueError:
                return "unknown"
            return f"{started:%d %b %Y %H:%M} UTC"
    return "unknown"


@st.cache_data
def load():
    """Promotion figures as one row per (promotion, large account included), plus the calendar."""
    raw = pd.read_csv(FIGURES, dtype=str)
    rows = raw[raw["section"] == "promotion"].pivot(index="key", columns="measure", values="value")
    rows.index = rows.index.str.split("|", expand=True).set_names(["promo_code", "bulk"])
    numeric = [c for c in rows.columns if c != "baseline_weeks_used"]
    # The export writes a missing value as the text "null"; any other value that is not a number stops the page.
    rows[numeric] = rows[numeric].mask(rows[numeric] == "null").apply(pd.to_numeric, errors="raise")
    calendar = pd.read_csv(CALENDAR, dtype=str).set_index("promo_code")
    exported = export_time()
    return rows.reset_index(), calendar, exported


def lift_text(value):
    return "no comparison" if pd.isna(value) else f"{value:+,.1f} %"


def number(value, money=False):
    if pd.isna(value):
        return "n/a"
    return f"{value:,.2f} GHS" if money else f"{value:,.0f}"


def weeks_text(row):
    """Which ordinary weeks the comparison rests on, in words."""
    if not row["baseline_windows_used"]:
        return "no ordinary week to compare with"
    used = str(row["baseline_weeks_used"]).split(",")
    weeks = used[0] if len(used) == 1 else ", ".join(used[:-1]) + " and " + used[-1]
    return f"compared with the same hours {weeks} {'week' if used == ['1'] else 'weeks'} before"


def tags(promo, row):
    """Coloured labels for the card: kind of promotion, category, and what the comparison rests on."""
    kind = ("flash", "Flash sale") if promo["promo_name"].startswith("Flash sale") else (
        ("store", "Whole store") if promo["category"] == "ALL" else ("cat", "Category promotion"))
    used = 0 if pd.isna(row["baseline_windows_used"]) else int(row["baseline_windows_used"])
    labels = [kind] + ([] if promo["category"] == "ALL" else [("cat", promo["category"])])
    labels.append(("ok", f"{used} ordinary {'week' if used == 1 else 'weeks'} compared") if used
                  else ("none", "no ordinary week to compare"))
    return "".join(f'<span class="tag {style}">{text}</span>' for style, text in labels)


def compact(value):
    """Money for a tile: millions as '13.25 m', smaller sums in full."""
    if pd.isna(value):
        return "n/a"
    return f"{value / 1e6:,.2f} m" if abs(value) >= 1e6 else f"{value:,.0f}"


def lift_chart(row):
    data = pd.DataFrame({"measure": [label for _, label in MEASURES],
                         "group": ["Shopper activity" if m in ACTIVITY else "Orders and revenue" for m, _ in MEASURES],
                         "lift": [row[f"lift_{m}_pct"] for m, _ in MEASURES],
                         "during": [number(row[m], m.endswith("ghs")) for m, _ in MEASURES],
                         "ordinary": [number(row[f"baseline_{m}"], m.endswith("ghs")) for m, _ in MEASURES]})
    order = [label for _, label in MEASURES]
    bars = alt.Chart(data).mark_bar(cornerRadiusEnd=4, height={"band": 0.7}).encode(
        color=alt.Color("group:N", title=None, legend=alt.Legend(orient="top", labelFontSize=12),
                        scale=alt.Scale(domain=["Shopper activity", "Orders and revenue"], range=[ACCENT, NAVY])),
        y=alt.Y("measure:N", sort=order, title=None, axis=alt.Axis(labelFontSize=13, ticks=False, domain=False)),
        x=alt.X("lift:Q", title="Uplift against ordinary weeks (%)",
                axis=alt.Axis(grid=True, gridColor="#eef1f4", domain=False, tickCount=5)),
        tooltip=[alt.Tooltip("measure:N", title="Measure"),
                 alt.Tooltip("during:N", title="During the promotion"),
                 alt.Tooltip("ordinary:N", title="Ordinary weeks, average"),
                 alt.Tooltip("lift:Q", title="Uplift %", format="+,.1f")])
    labels = bars.transform_calculate(label="format(datum.lift, '+,.0f') + ' %'").mark_text(
        align="left", dx=6, fontSize=12).encode(text="label:N", color=alt.value("#1f2933"))
    return (bars + labels).properties(height=280).configure_view(strokeWidth=0)


def overview(rows, calendar, bulk):
    table = rows[rows["bulk"] == bulk].set_index("promo_code").join(calendar).sort_values("starts_at_local")
    table = table.assign(starts=pd.to_datetime(table["starts_at_local"]).dt.strftime("%d %b %Y %H:%M"))
    as_text = lambda v: "no comparison" if pd.isna(v) else f"{v:+,.0f} %"
    table = table.assign(order_lift=table["lift_orders_pct"].map(as_text),
                         revenue_lift=table["lift_revenue_primary_ghs_pct"].map(as_text))
    shown = table.reset_index()[["promo_code", "promo_name", "starts", "orders", "order_lift",
                                 "revenue_primary_ghs", "revenue_lift", "baseline_windows_used"]]
    strength = table["lift_revenue_primary_ghs_pct"].rank(pct=True).to_numpy()
    shading = ["" if pd.isna(p) else f"background-color: {SHADES[min(int(p * 4), 3)]}" for p in strength]
    styled = shown.style.apply(lambda column: shading, subset=["revenue_lift"])
    st.dataframe(styled, width="stretch", height=420, hide_index=True, column_config={
        "promo_code": "Code", "promo_name": "Promotion", "starts": "Starts",
        "orders": st.column_config.NumberColumn("Orders", format="%,.0f", width="small"),
        "order_lift": st.column_config.TextColumn("Order uplift"),
        "revenue_primary_ghs": st.column_config.NumberColumn("Revenue (GHS)", format="%,.0f"),
        "revenue_lift": st.column_config.TextColumn(
            "Revenue uplift", help="Shade: darker means a larger uplift, by quarter of all promotions"),
        "baseline_windows_used": st.column_config.NumberColumn(
            "Weeks", format="%d", width="small", help="Ordinary weeks the comparison rests on (0 to 4)")})


def main():
    st.set_page_config(page_title="Kloud Kart promotions", layout="wide")
    st.markdown(STYLE, unsafe_allow_html=True)
    missing = [str(path) for path in (FIGURES, CALENDAR, EXPORT_REPORT) if not path.is_file()]
    if missing:
        st.error("The page cannot start because these files are missing:\n\n"
                 + "\n".join(f"- `{path}`" for path in missing)
                 + "\n\nGenerate the history first (README setup step 5), then export the figures "
                   "(README step B8, `export_reference_figures.py --dataset history`).")
        st.stop()
    absent = [c for c in CALENDAR_COLUMNS if c not in pd.read_csv(CALENDAR, dtype=str, nrows=0).columns]
    if absent:
        st.error(f"The promotion calendar `{CALENDAR}` has no column " + ", ".join(f"`{c}`" for c in absent)
                 + ". The page reads these columns and cannot start without them.")
        st.stop()
    try:
        rows, calendar, exported = load()
    except ValueError as error:
        st.error(f"`{FIGURES}` holds a figure that is not a number: {error}. "
                 "Export the figures again (README step B8).")
        st.stop()
    st.markdown('<div class="hero"><div class="eyebrow">Kloud Kart · promotions, October 2024 to September 2026'
                '</div><h1>What each promotion did</h1><div class="subtitle">Each promotion against the same '
                'hours on the same weekday in the four weeks before, using only weeks with no other promotion '
                'and no closed days. Revenue is net of discount, in Ghana cedis, delivered plus pending '
                'orders.</div></div>',
                unsafe_allow_html=True)

    codes = sorted(calendar.index, key=lambda c: calendar.loc[c, "starts_at_local"])
    left, right = st.columns([3, 2])
    with left:
        code = st.selectbox("Promotion", codes, index=codes.index("BLACKFRI25") if "BLACKFRI25" in codes else 0,
                            format_func=lambda c: f"{calendar.loc[c, 'promo_name']}  ·  "
                                                  f"{calendar.loc[c, 'starts_at_local'][:10]}  ·  {c}")
    with right:
        bulk = st.segmented_control("Large account (customer 100001)", ["Left out", "Included"], default="Left out")
    flag = "true" if bulk == "Included" else "false"
    promo = calendar.loc[code]
    row = rows[(rows["promo_code"] == code) & (rows["bulk"] == flag)].iloc[0]
    other = rows[(rows["promo_code"] == code) & (rows["bulk"] != flag)].iloc[0]

    st.markdown(f'<div class="promo-card"><div class="name">{promo["promo_name"]}</div>'
                f'<div class="facts">{promo["discount_pct"]} % off · '
                f'{promo["starts_at_local"]} to {promo["ends_at_local"]} · {weeks_text(row)}'
                f'</div>{tags(promo, row)}</div>', unsafe_allow_html=True)

    tiles = st.columns(len(MEASURES))
    for tile, (measure, label) in zip(tiles, MEASURES):
        money = measure.endswith("ghs")
        tile.metric(label, compact(row[measure]) if money else number(row[measure]),
                    delta=None if pd.isna(row[f"lift_{measure}_pct"]) else lift_text(row[f"lift_{measure}_pct"]),
                    help=f"Ordinary weeks, average: {number(row[f'baseline_{measure}'], money)}", border=True)

    chart, side = st.columns([3, 2])
    with chart:
        if pd.isna(row["lift_orders_pct"]):
            st.info("No ordinary week could be compared: this promotion ran in the first weeks of the history.")
        else:
            st.altair_chart(lift_chart(row), width="stretch")
    with side:
        st.markdown("**Revenue, by what happened to the orders**")
        st.markdown(f"Delivered: **{number(row['revenue_delivered_ghs'], True)}**  \n"
                    f"Pending, provisional: **{number(row['revenue_pending_ghs'], True)}**  \n"
                    f"Cancelled or returned: {number(row['revenue_cancelled_returned_ghs'], True)}")
        st.markdown(f"**With the large account {'left out' if flag == 'true' else 'included'}**, revenue uplift "
                    f"would be **{lift_text(other['lift_revenue_primary_ghs_pct'])}** "
                    f"(here {lift_text(row['lift_revenue_primary_ghs_pct'])}).")

    st.subheader("Every promotion", divider="gray")
    overview(rows, calendar, flag)
    st.markdown(f'<div class="note">Uplift compares with past weeks; it shows what changed during a promotion, '
                f'not proof that the promotion caused it (paydays and holidays are not adjusted for). '
                f'Figures as last exported by the pipeline, {exported}.</div>',
                unsafe_allow_html=True)


main()
