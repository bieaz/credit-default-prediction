#!/usr/bin/env python3
"""Render auditable S2 evidence cards from saved logs.

The execution environment is headless, so these are not window-manager
screenshots. Each card visibly says that it is rendered from a saved evidence
file, displays the source path, and uses the actual command output. The four
EDA charts are composed from the generated PNG files instead of being redrawn.
"""

from __future__ import annotations

import argparse
import json
import textwrap
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[1]
TRUTH_NOTE = "LOG-RENDERED EVIDENCE CARD - not a live terminal screenshot"
MONO_FONT = "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc"
BOLD_FONT = "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def _selected_lines(path: Path, patterns: tuple[str, ...], *, limit: int = 80) -> list[str]:
    lines = _read(path).splitlines()
    selected = [line for line in lines if any(pattern in line for pattern in patterns)]
    if not selected:
        selected = lines[:limit]
    return selected[:limit]


def _wrap_lines(lines: list[str], width: int = 118) -> list[str]:
    wrapped: list[str] = []
    for line in lines:
        if not line:
            wrapped.append("")
            continue
        pieces = textwrap.wrap(
            line,
            width=width,
            replace_whitespace=False,
            drop_whitespace=True,
            break_long_words=True,
            break_on_hyphens=False,
        )
        wrapped.extend(pieces or [""])
    return wrapped


def _card(
    output: Path,
    title: str,
    source: Path,
    body: str,
    *,
    subtitle: str = "",
) -> None:
    width, height = 1800, 1200
    image = Image.new("RGB", (width, height), "#f7f8fa")
    draw = ImageDraw.Draw(image)
    title_font = ImageFont.truetype(BOLD_FONT, 34)
    note_font = ImageFont.truetype(BOLD_FONT, 20)
    source_font = ImageFont.truetype(MONO_FONT, 18)
    body_font = ImageFont.truetype(MONO_FONT, 21)

    draw.rectangle((0, 0, width, 112), fill="#17212b")
    draw.text((42, 28), title, font=title_font, fill="white")
    draw.text((42, 80), TRUTH_NOTE, font=note_font, fill="#ffd166")
    draw.text((42, 135), f"Source: {source.relative_to(ROOT)}", font=source_font, fill="#46515d")
    if subtitle:
        draw.text((42, 166), subtitle, font=source_font, fill="#46515d")

    body_lines = _wrap_lines(body.splitlines())
    y = 215
    max_y = height - 42
    for line in body_lines:
        if y + 28 > max_y:
            draw.text((42, max_y - 24), "... output truncated in card; see source log ...", font=body_font, fill="#a33")
            break
        color = "#26323d" if not line.startswith("$") else "#0b5d8a"
        draw.text((42, y), line, font=body_font, fill=color)
        y += 28

    output.parent.mkdir(parents=True, exist_ok=True)
    image.save(output, format="PNG", optimize=True)


def _summary_body(summary_path: Path) -> str:
    summary = json.loads(_read(summary_path))
    lines = ["$ reports/s2/eda_summary.json", "", "Key EDA aggregates (train split only):"]
    for table_name in (
        "default_rate_by_utilization",
        "default_rate_by_age",
        "default_rate_by_delinquency",
        "missing_income_analysis",
    ):
        lines.append("")
        lines.append(f"[{table_name}]")
        for row in summary["tables"][table_name]:
            rate = "NULL" if row["default_rate"] is None else f'{row["default_rate"]:.4f}'
            lines.append(
                f'{row["bucket"]:<20} rows={row["row_count"]:<7} defaults={row["default_count"]:<6} rate={rate}'
            )
    return "\n".join(lines)


def _compose_figures(output: Path, figure_dir: Path) -> None:
    names = [
        "default_rate_by_utilization.png",
        "default_rate_by_age.png",
        "default_rate_by_delinquency.png",
        "missing_income_analysis.png",
    ]
    canvas = Image.new("RGB", (1800, 1200), "#f7f8fa")
    draw = ImageDraw.Draw(canvas)
    title_font = ImageFont.truetype(BOLD_FONT, 34)
    note_font = ImageFont.truetype(BOLD_FONT, 20)
    label_font = ImageFont.truetype(MONO_FONT, 20)
    draw.rectangle((0, 0, 1800, 112), fill="#17212b")
    draw.text((42, 28), "S2 EDA Figures", font=title_font, fill="white")
    draw.text((42, 80), TRUTH_NOTE + " - charts are native generated PNGs", font=note_font, fill="#ffd166")

    cell_w, cell_h = 850, 500
    for index, name in enumerate(names):
        column, row = index % 2, index // 2
        x0 = 25 + column * 875
        y0 = 145 + row * 525
        draw.text((x0, y0), f"reports/figures/s2/{name}", font=label_font, fill="#46515d")
        chart = Image.open(figure_dir / name).convert("RGB")
        chart.thumbnail((cell_w - 20, cell_h - 55), Image.Resampling.LANCZOS)
        x = x0 + (cell_w - chart.width) // 2
        y = y0 + 34
        canvas.paste(chart, (x, y))

    output.parent.mkdir(parents=True, exist_ok=True)
    canvas.save(output, format="PNG", optimize=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-dir", type=Path, default=ROOT / "reports" / "s2" / "evidence")
    parser.add_argument("--figure-dir", type=Path, default=ROOT / "reports" / "figures" / "s2")
    parser.add_argument("--summary-path", type=Path, default=ROOT / "reports" / "s2" / "eda_summary.json")
    args = parser.parse_args()

    evidence = args.evidence_dir.resolve()
    output = evidence / "screenshots"
    output.mkdir(parents=True, exist_ok=True)

    _card(output / "01-cluster-status.png", "S2 Cluster Health", evidence / "01-cluster-status.txt", _read(evidence / "01-cluster-status.txt"))
    _card(
        output / "02-cleaning-counts.png",
        "S2 Cleaning Counts",
        evidence / "03-local-batch.log",
        "\n".join(_selected_lines(
            evidence / "03-local-batch.log",
            ("raw_row_count=", "cleaned_row_count=", "removed_duplicate_count=", "age_out_of_range_count=", "invalid_monthly_income_count=", "invalid_revolving_utilization_count=", "special_past_due_code_row_count=", "parquet_row_count=", "figure_count=", "mysql_readback_counts=", "eda_table_row_counts="),
        )),
    )
    _card(output / "03-eda-summary.png", "S2 EDA Summary", args.summary_path, _summary_body(args.summary_path))
    _compose_figures(output / "04-eda-figures.png", args.figure_dir.resolve())
    _card(output / "05-mysql-tables.png", "S2 MySQL Tables", evidence / "04-mysql-tables.txt", _read(evidence / "04-mysql-tables.txt"))
    _card(output / "06-jdbc-readback.png", "S2 Spark JDBC Readback", evidence / "05-jdbc-readback.log", _read(evidence / "05-jdbc-readback.log"))
    _card(
        output / "07-yarn-application.png",
        "S2 YARN Application",
        evidence / "06-yarn-batch.log",
        "\n".join(_selected_lines(
            evidence / "06-yarn-batch.log",
            ("Application-Id", "Application-Name", "State :", "Final-State", "YARN_APPLICATION_ID", "raw_row_count=", "cleaned_row_count=", "removed_duplicate_count=", "parquet_row_count=", "figure_count=", "mysql_readback_counts=", "EXIT_CODE=", "YARN_STATUS_EXIT_CODE="),
        )),
    )
    hdfs_lines = _read(evidence / "07-hdfs-cleaned-files.txt").splitlines()
    hdfs_body = "\n".join(hdfs_lines[:24] + (["..."] if len(hdfs_lines) > 24 else []) + hdfs_lines[-3:])
    _card(output / "08-hdfs-output.png", "S2 HDFS Cleaned Output", evidence / "07-hdfs-cleaned-files.txt", hdfs_body)
    _card(output / "09-test-result.png", "S2 Automated Tests", evidence / "02-tests.log", "\n".join(_read(evidence / "02-tests.log").splitlines()[-18:]))
    _card(
        output / "10-environment.png",
        "S2 Environment and Reproducibility",
        evidence / "00-environment.txt",
        "\n".join(_selected_lines(evidence / "00-environment.txt", ("captured_at=", "worktree=", "branch=", "base_commit=", "Python ", "pyspark=", "pandas=", "matplotlib=", "Hadoop ", "OpenJDK", "local master:", "yarn master:", "data/raw/", "sha256", "training_symlink_target="), limit=60)),
    )
    print(f"rendered 10 evidence images in {output}")


if __name__ == "__main__":
    main()
