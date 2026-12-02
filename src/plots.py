# /// script
# requires-python = ">=3.13"
# dependencies = ["duckdb==2.0.1", "matplotlib"]
# ///
"""Report figures from the gold tables: licence categories by creation year and by task.

Reads gold_license_by_year and gold_license_by_task (local data/ folder or S3) with
DuckDB and writes two PNG files to data/figures/ (not committed), each with a CSV of
the plotted shares for the report's text. Both figures use the same colour and the
same order for each licence category.

Run from the repository root:
    uv run src/plots.py --target onyxia   # gold on S3 (bucket = namespace)
    uv run src/plots.py                   # local data/ folder
"""

import argparse
import csv
import os
import sys
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")  # no screen on Onyxia: write files only
import matplotlib.pyplot as plt

OUT = Path("data/figures")
MIN_TASK_MODELS = 40  # below this, a share rests on too few models to be compared

# From the most open to the least clear; one colour per category, in both figures.
# The palette passes the colour-blindness and contrast checks for adjacent segments;
# light colours get direct percentage labels and a legend, never colour alone.
CATEGORIES = {
    "permissive": ("Permissive", "#2a78d6"),
    "copyleft": ("Copyleft", "#1baf7a"),
    "use_restricted": ("Usage restreint", "#eda100"),
    "non_commercial": ("Non commercial", "#e34948"),
    "custom": ("Personnalisée (other)", "#6250d6"),
    "missing": ("Absente", "#e87ba4"),
}
SURFACE, INK, MUTED = "#ffffff", "#0b0b0b", "#52514e"


def gold_location(target):
    """Folder or S3 prefix holding the gold Parquet files, as in the dbt macros."""
    if target == "local":
        return "data"
    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
    if not bucket:
        sys.exit("Missing bucket: run on Onyxia, or set LAB_BUCKET_NAME.")
    return f"s3://{bucket}/hf-models/gold"


def duckdb_connection(target):
    """Same S3 access as the dbt profile (see duckdb_connection() in benchmark.py).

    Copied rather than imported: benchmark.py also loads Spark, boto3 and a Unix-only module.
    """
    con = duckdb.connect()
    if target == "local":
        return con
    con.execute("install httpfs; load httpfs")
    settings = {
        "key_id": os.environ["AWS_ACCESS_KEY_ID"],
        "secret": os.environ["AWS_SECRET_ACCESS_KEY"],
        "session_token": os.environ.get("AWS_SESSION_TOKEN", ""),
        "endpoint": os.environ["AWS_S3_ENDPOINT"],
        "region": "us-east-1",
        "url_style": "path",
    }
    options = ", ".join(f"{k} '{v.replace(chr(39), chr(39) * 2)}'" for k, v in settings.items())
    con.execute(f"create secret (type s3, {options})")
    return con


def shares(con, query):
    """Rows of (group, group size, {category: share}) from a gold query, in query order."""
    groups = {}
    for group, size, category, share in con.execute(query).fetchall():
        if category not in CATEGORIES:
            sys.exit(f"Unknown licence category in gold: {category}")
        groups.setdefault(group, (int(size), {}))[1][category] = share
    return [(group, size, by_cat) for group, (size, by_cat) in groups.items()]


def stacked(ax, rows, horizontal):
    """100 % stacked bars, a thin white gap between segments, % written on large segments."""
    labels = [group for group, _, _ in rows]
    positions = range(len(rows))
    start = [0.0] * len(rows)
    for category, (name, colour) in CATEGORIES.items():
        values = [by_cat.get(category, 0.0) for _, _, by_cat in rows]
        draw = ax.barh if horizontal else ax.bar
        bars = draw(positions, values, 0.72, start, color=colour, label=name,
                    edgecolor=SURFACE, linewidth=1)
        for bar, value in zip(bars, values):
            if value >= 0.06:  # smaller segments stay unlabelled to avoid overlaps
                x, y = bar.get_x() + bar.get_width() / 2, bar.get_y() + bar.get_height() / 2
                ax.text(x, y, f"{value:.0%}".replace("%", " %"), ha="center", va="center",
                        fontsize=7.5, color=SURFACE if category != "use_restricted" else INK)
        start = [s + v for s, v in zip(start, values)]

    sizes = [f"n = {size:,}".replace(",", " ") for _, size, _ in rows]
    if horizontal:
        ax.set_yticks(list(positions), labels)
        ax.invert_yaxis()  # first row at the top
        ax.set_xlim(0, 1)
        ax.xaxis.set_major_formatter(lambda v, _: f"{v:.0%}".replace("%", " %"))
        for pos, text in zip(positions, sizes):
            ax.text(1.01, pos, text, va="center", fontsize=7.5, color=MUTED, transform=ax.get_yaxis_transform())
    else:
        ax.set_xticks(list(positions), labels)
        ax.set_ylim(0, 1)
        ax.yaxis.set_major_formatter(lambda v, _: f"{v:.0%}".replace("%", " %"))
        for pos, text in zip(positions, sizes):
            ax.text(pos, 1.01, text, ha="center", va="bottom", fontsize=7.5, color=MUTED,
                    transform=ax.get_xaxis_transform())
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.spines[["left", "bottom"]].set_color(MUTED)
    ax.tick_params(colors=MUTED, labelcolor=INK, labelsize=8)


def legend(fig):
    fig.legend(*fig.axes[0].get_legend_handles_labels(), loc="lower center", ncol=3,
               frameon=False, fontsize=8, bbox_to_anchor=(0.5, 0.0))


def by_year(con, gold, snapshot):
    rows = shares(con, f"""
        select created_period, period_models, license_category, share_in_period
        from '{gold}/gold_license_by_year.parquet'
        order by created_period = '<=2022' desc, created_period
    """)
    rows = [("≤ 2022" if group == "<=2022" else group, size, by_cat) for group, size, by_cat in rows]
    fig, ax = plt.subplots(figsize=(6.3, 3.6), facecolor=SURFACE)
    stacked(ax, rows, horizontal=False)
    ax.set_xlabel("Année de création sur le Hub (« ≤ 2022 » : dates antérieures au 2 mars 2022 regroupées)",
                  fontsize=7.5, color=MUTED)
    ax.set_title(f"Catégorie de licence par année de création (instantané du {snapshot})",
                 fontsize=9.5, color=INK, loc="left", pad=16)
    fig.subplots_adjust(left=0.09, right=0.98, top=0.86, bottom=0.27)
    legend(fig)
    return fig, rows


def by_task(con, gold, snapshot):
    rows = shares(con, f"""
        with t as (select * from '{gold}/gold_license_by_task.parquet' where task_models >= {MIN_TASK_MODELS})
        select task, task_models, license_category, share_in_task
        from t
        order by sum(share_in_task) filter (license_category = 'permissive') over (partition by task) desc nulls last,
                 task
    """)
    fig, ax = plt.subplots(figsize=(6.3, 0.27 * len(rows) + 1.6), facecolor=SURFACE)
    stacked(ax, rows, horizontal=True)
    fig.suptitle(f"Catégorie de licence par tâche (tâches d'au moins {MIN_TASK_MODELS} modèles, "
                 f"instantané du {snapshot})", fontsize=9.5, color=INK, x=0.02, ha="left")
    fig.subplots_adjust(left=0.30, right=0.90, top=0.92, bottom=0.17)
    legend(fig)
    return fig, rows


def write_table(path, rows, group_name):
    """The plotted numbers: one row per bar, the group size, then each share in percent."""
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([group_name, "models", *CATEGORIES])
        for group, size, by_cat in rows:
            writer.writerow([group, size, *(f"{100 * by_cat.get(c, 0.0):.1f}" for c in CATEGORIES)])


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", choices=["local", "onyxia"], default="local")
    args = parser.parse_args()

    gold = gold_location(args.target)
    con = duckdb_connection(args.target)
    dates = con.execute(f"select distinct ingest_date from '{gold}/gold_license_by_year.parquet'").fetchall()
    if len(dates) != 1:
        sys.exit(f"Expected one snapshot in gold, found {dates}")
    snapshot = dates[0][0].strftime("%d/%m/%Y")
    print(f"gold: {gold} (snapshot {snapshot})")

    OUT.mkdir(parents=True, exist_ok=True)
    for name, make, group_name in (("license_by_year", by_year, "created_period"),
                                   ("license_by_task", by_task, "task")):
        fig, rows = make(con, gold, snapshot)
        path = OUT / f"{name}.png"
        fig.savefig(path, dpi=200)
        plt.close(fig)
        write_table(path.with_suffix(".csv"), rows, group_name)
        print(f"wrote {path} and {path.with_suffix('.csv').name}")


if __name__ == "__main__":
    main()
