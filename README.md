<p align="center"><img src="docs/assets/banner.svg" alt="pp-pipe-dt: early warning of bus bunching from live GTFS-RT" width="100%"></p>

<p align="center">
  <a href="https://doi.org/10.5281/zenodo.19673621"><img src="https://zenodo.org/badge/1204948585.svg" alt="Code DOI"></a>
  <a href="https://doi.org/10.5281/zenodo.19673388"><img src="https://img.shields.io/badge/Dataset-10.5281%2Fzenodo.19673388-blue" alt="Dataset DOI"></a>
  <img src="https://img.shields.io/badge/PeerJ%20Computer%20Science-submitted-orange" alt="PeerJ Computer Science: submitted">
  <img src="https://img.shields.io/badge/python-3.11%2B-3D7CC9" alt="Python 3.11+">
  <img src="https://img.shields.io/badge/license-MIT-lightgrey" alt="License: MIT">
</p>

# Bus Bunching Prediction via Early Warning Signals in a Transit Digital Twin

Code for a transit digital twin that predicts bus bunching before it happens. It ingests live GTFS-RT feeds from San Francisco Muni (511.org), keeps the fleet state in DuckDB, and runs a LightGBM state-transition model with conformal prediction that warns when a bus is about to bunch within the next 3 stops. Under a strict temporal hold-out it reaches **precision 0.92** and **F1 0.56** at **2.15 ms per record**.

The paper is submitted to **PeerJ Computer Science** as an AI Application article. The manuscript source is in [`manuscript/`](manuscript/).

<p align="center">
  <img src="docs/assets/architecture.png" alt="Early Warning Signal architecture: the 511.org API feeds an ingestion layer, a digital twin state manager, a predictive pipeline and operational diagnostics, all backed by an in-process DuckDB engine, with a proactive intervention loop back to the transit fleet" width="85%">
  <br><sub><b>Figure 1.</b> Early Warning Signal (EWS) architecture. DuckDB holds the twin state and the <i>n</i>&minus;3 features; the predictive layer runs state-transition modeling and conformal prediction.</sub>
</p>

## Overview

Bunching spreads as a cascade: a delayed bus slows down further and the one behind catches up. This project treats it as a state transition and tries to catch the onset, not the bunch that is already visible.

- **Live digital twin.** VehiclePositions and TripUpdates from the 511.org API every 130 seconds, parsed, validated and stored in DuckDB.
- **Dynamic bunching definition.** A bus is bunched when its observed headway falls below a quarter of the scheduled one ($h_{obs} < 0.25 \cdot h_{sch}$), not when a fixed 120 s gap is crossed.
- **Onset-only model.** LightGBM is trained only on observations that were not bunched at the previous stop ($B_{n-1}=0$), so it learns transitions, not persistence.
- **Calibrated alerts.** Split conformal prediction turns scores into prediction sets with a coverage guarantee.
- **Leakage-free evaluation.** Chronological hold-out (no random splits) and spatial cross-validation on routes the model never saw.

## How it works

```mermaid
flowchart LR
    A["511.org API<br/>GTFS-RT feeds<br/>every 130 s"] --> B["Collector<br/>fetch · parse protobuf<br/>· validate"]
    B --> C[("DuckDB<br/>snapshots +<br/>longitudinal view")]
    C --> D["Features<br/>window functions<br/>n−3 stops · 24 features"]
    D --> E["Transition filter<br/>B(n−1) = 0"]
    E --> F["LightGBM<br/>class weighting<br/>threshold τ"]
    F --> G["Conformal<br/>prediction<br/>α = 0.10"]
    G --> H(["Early warning<br/>bunching within<br/>next 3 stops"])
```

1. **Ingestion.** `src/pipeline/collector/` fetches the two GTFS-RT endpoints for agency `SF`, deserializes the Protocol Buffers and validates the records. A systemd user timer runs one cycle every 130 s, which keeps the collector under the 511.org limit of 60 requests per hour (2 requests per cycle).
2. **Preprocessing.** Records are deduplicated (same vehicle, trip, stop and timestamp), ordered by route, service date, stop sequence and departure time, and filtered for lag validity: the first vehicle of the day at a stop and gaps above 7,200 s between consecutive vehicles are dropped.
3. **Feature engineering.** DuckDB window functions (`LAG`, `LEAD`) compute headways, delays and their differences over the three preceding stops, plus physics-informed ratios: headway ratio $h_{obs}/h_{sch}$, delay ratio and the leader bus's relative delay. The result is a 24-feature vector per observation.
4. **State-transition model.** LightGBM with `scale_pos_weight` predicts whether bunching occurs within the next 3 stops. The decision threshold is tuned for F1 on a separate calibration set.
5. **Conformal prediction.** A split conformal layer returns a prediction set per observation. A singleton set is an actionable alert; a two-label set tells the operator the model is unsure.

## Results

All numbers come from the manuscript and from [`professor_metrics.txt`](professor_metrics.txt), written by `scripts/analyze_longitudinal.py`. The primary model is trained on Route 14 from February 1–16, 2026, calibrated on February 17–21 and tested on February 22–28.

**Primary model, Route 14, temporal hold-out** (122,097 test observations, 23,667 positive transitions)

| Metric | Value |
|---|---|
| Precision | 0.9177 (95% CI [0.9126, 0.9233]) |
| F1 | 0.5555 (95% CI [0.5489, 0.5621]) |
| Recall | 0.3983 |
| PR-AUC | 0.6535 |
| Decision threshold τ | 0.6796 |
| Inference latency | 2.15 ms/record |

**Spatial cross-validation** (Route 14 model applied without retraining)

| Route | N | F1 | Precision | Recall | PR-AUC |
|---|---:|---:|---:|---:|---:|
| 38 (Geary) | 729,200 | 0.555 | 0.877 | 0.406 | 0.650 |
| 49 (Van Ness) | 1,046,040 | 0.568 | 0.879 | 0.419 | 0.698 |

<p align="center">
  <img src="docs/assets/pr-curves.png" alt="Precision-recall curves for Routes 14, 38 and 49 with AUC 0.653, 0.650 and 0.698; precision stays near 1.0 up to about 0.4 recall" width="60%">
  <br><sub><b>Figure 2.</b> Precision-recall curves on the three SF Muni routes. The high-precision plateau holds on every corridor.</sub>
</p>

- **Model comparison** (unfiltered hold-out): LightGBM and XGBoost tie on PR-AUC (0.682) and beat logistic regression (0.566). Random forest reaches 0.996 precision but only 0.386 recall. LightGBM was kept for its balance of accuracy, native imbalance handling and latency.
- **Window ablation:** F1 rises from 0.5516 at $n-1$ to 0.5584 at $n-5$. The $n-3$ window keeps 24 features instead of 34, and its gap to $n-5$ (0.0029) falls inside its confidence interval.
- **Conformal layer:** at $\alpha = 0.10$, empirical coverage is 99.66% on 88,511 calibration samples, with an average set size of 1.83.
- **Stability:** the monthly bunching index of Route 14 keeps a stable central tendency from January to March 2026 (Figure 3).

<p align="center">
  <img src="docs/assets/bunching-index-route14.png" alt="Monthly bunching index for Route 14 from January to March 2026, around 0.02 with a bounded band" width="80%">
  <br><sub><b>Figure 3.</b> Longitudinal bunching index for Route 14, January–March 2026.</sub>
</p>

The main limitation is recall (about 0.40): roughly 60% of bunching transitions go undetected. The conservative threshold favors precision on purpose, so that alerts stay credible for operators.

## Data

[![Dataset DOI](https://img.shields.io/badge/DOI-10.5281%2Fzenodo.19673388-blue)](https://doi.org/10.5281/zenodo.19673388)

| | |
|---|---|
| Source | SF Muni GTFS-RT feeds via the [511.org Open Data API](https://511.org/open-data/transit), operated by the Metropolitan Transportation Commission (MTC) |
| Endpoints | `VehiclePositions` and `TripUpdates`, agency `SF` |
| Period | January–March 2026 |
| Raw volume | ~100,000,000 AVL updates |
| Processed | 3,709,358 valid stop-level observations; 3,365,543 lag-valid records for sequential modeling |
| Routes | 14 (Mission St), 38 (Geary Blvd), 49 (Van Ness Ave) |
| Format | DuckDB database files, generated from Protocol Buffer feeds |
| Archive | [Zenodo, DOI 10.5281/zenodo.19673388](https://doi.org/10.5281/zenodo.19673388) |

`data/` is git-ignored and filled locally: `data/raw/` for live snapshots and historical bundles, `data/processed/` for the DuckDB databases and Hive-partitioned Parquet, `data/outputs/` for figures.

## Reproduce

Requires Python 3.11+ and [uv](https://github.com/astral-sh/uv). A free [511.org API key](https://511.org/developers) is needed for live collection and for downloading the historical bundles.

```bash
uv sync --all-extras
cp env.example .env        # then set API_KEY in .env
```

**Paper results**

```bash
# 1. Monthly historical GTFS bundles from the 511.org datafeeds API -> data/raw/historical/
uv run python scripts/download_longitudinal.py --start-month 2026-01 --end-month 2026-03

# 2. Hive-partitioned Parquet + DuckDB longitudinal view -> data/processed/
uv run python scripts/ingest_longitudinal.py

# 3. Training, evaluation and every paper metric -> professor_metrics.txt, data/outputs/longitudinal/
uv run python scripts/analyze_longitudinal.py

# 4. Precision-recall curves -> data/outputs/longitudinal/ and manuscript/
uv run python scripts/generate_pr_curve.py
```

Training and inference run on one CPU thread (`n_jobs=1`) for deterministic results. The paper used DuckDB 1.5.1, LightGBM 4.6.0, XGBoost 3.2.0, scikit-learn 1.8.0, pandas 3.0.2, NumPy 2.4.4 and Matplotlib 3.10.8; dependencies are declared in `pyproject.toml` and locked in `uv.lock`.

**Live collection**

```bash
uv run python scripts/collect.py      # one snapshot
bash scripts/install-timer.sh         # systemd user timer, one cycle every 130 s
```

**Tests and lint**

```bash
uv run pytest
uv run ruff check src/ tests/
```

## Repository structure

```
src/pipeline/
  collector/       GTFS-RT fetcher, protobuf parser, validator, runner
  storage/         DuckDB store and snapshots
  analysis/        headway deviation, delay drift, bunching index
  visualization/   publication figures (matplotlib, seaborn)
  config/          settings (pydantic-settings, .env)
scripts/
  collect.py                one GTFS-RT snapshot
  download_longitudinal.py  monthly historical bundles from 511.org
  ingest_longitudinal.py    Parquet + DuckDB longitudinal view
  analyze_longitudinal.py   training, evaluation, all paper metrics
  generate_pr_curve.py      precision-recall figure
  install-timer.sh          installs the systemd user timer
systemd/           collector service and 130 s timer
manuscript/
  english/         PeerJ submission (LaTeX, figures, PDF)
  spanish/         Spanish version
references files/  cited literature
tests/             parser and storage tests
docs/assets/       README banner and figures
```

## Citation

If you use this code or dataset, please cite:

```bibtex
@article{morahoyos2026bunching,
  author  = {Mora Hoyos, Carlos Stiven and Rodr{\'i}guez Galindo, Juan Felipe and Salcedo Parra, Octavio Jos{\'e}},
  title   = {Bus Bunching Prediction via Early Warning Signals in a Transit Digital Twin},
  journal = {PeerJ Computer Science},
  year    = {2026},
  note    = {Submitted}
}

@misc{morahoyos2026bunching_code,
  author    = {Mora Hoyos, Carlos Stiven and Rodr{\'i}guez Galindo, Juan Felipe and Salcedo Parra, Octavio Jos{\'e}},
  title     = {Bus Bunching Prediction via Early Warning Signals in a Transit Digital Twin: Source Code},
  year      = {2026},
  publisher = {Zenodo},
  doi       = {10.5281/zenodo.19673620}
}

@misc{morahoyos2026bunching_data,
  author    = {Mora Hoyos, Carlos Stiven and Rodr{\'i}guez Galindo, Juan Felipe and Salcedo Parra, Octavio Jos{\'e}},
  title     = {{SF Muni GTFS-RT} Processed Dataset for Bus Bunching Prediction},
  year      = {2026},
  publisher = {Zenodo},
  doi       = {10.5281/zenodo.19673388}
}
```

## License

MIT. Raw GTFS-RT data comes from the 511.org open data API.
