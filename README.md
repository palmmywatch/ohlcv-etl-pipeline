# 📈 OHLCV ETL Pipeline

> Production-ready ETL pipeline for financial market data — ingest, validate, enrich, and resample OHLCV bars from any source.

---

## 🔍 Problem

Raw market data from exchanges and data providers is rarely clean:

- **Missing bars** (exchange downtime, API gaps)
- **Zero-volume candles** (illiquid periods, bad ticks)
- **Price spikes** (fat-finger trades, bad data)
- **Inverted OHLC** (high < low due to feed errors)
- **No features** — just raw OHLCV, no returns or volatility

Feeding dirty data into backtests or models produces unreliable results.

---

## ✅ Solution

A modular ETL pipeline that:

1. **Ingests** any OHLCV CSV (Yahoo Finance, Binance, custom broker export)
2. **Validates** data integrity with 5 configurable checks
3. **Cleans** spikes, gaps, and OHLC violations automatically
4. **Enriches** with 6 derived features: returns, volatility, VWAP, ATR
5. **Resamples** to multiple timeframes in a single pass
6. **Exports** compressed Parquet files per timeframe

---

## 📦 Output Example

```
output/
├── BTCUSDT_1H_20240326.parquet     ← 4,305 bars
├── BTCUSDT_4H_20240326.parquet     ← 1,080 bars
└── BTCUSDT_Daily_20240326.parquet  ←   180 bars
```

Each file includes enriched columns:

| Column | Description |
|---|---|
| `log_return` | Log return per bar |
| `pct_return` | Percentage return per bar |
| `volatility_24h` | Rolling 24-bar realized volatility |
| `vwap_24h` | Rolling 24-bar VWAP approximation |
| `atr_14` | 14-period Average True Range (EMA) |
| `bar_range_pct` | Bar high-low range as % of close |

---

## 🛠 Tech Stack

| Tool | Purpose |
|---|---|
| `pandas` | Time-series manipulation, resampling |
| `numpy` | Vectorized feature computation |
| `pyarrow` | Parquet I/O (columnar, compressed) |
| Python 3.10+ | Core language |

---

## 🚀 Usage

```bash
# Install dependencies
pip install pandas numpy pyarrow

# Run with your own CSV
python ohlcv_etl_pipeline.py your_data.csv BTCUSDT

# Run with built-in demo data (180 days, 1H)
python ohlcv_etl_pipeline.py
```

**Required CSV columns:** `timestamp, open, high, low, close, volume`

---

## 📋 Sample Output

```
============================================================
  OHLCV ETL PIPELINE
============================================================

[1/5] Generated 4,305 bars (BTCUSDT)
[2/5] Validation Issues
  ⚠  zero_volume_bars: 5
  ⚠  time_gaps: 15

[3/5] Cleaning
  ✓ Clipped 14 price spike bars
  ✓ Forward-filled 5 zero-volume bars

[4/5] Feature Engineering
  ✓ Added: log_return, pct_return, volatility_24h, vwap_24h, atr_14, bar_range_pct

[5/5] Resampling & Export
  ✓ 4H → 1,080 bars
  ✓ Daily → 180 bars

── DATASET SUMMARY ────────────────────────────────
  Total Bars               : 4,305
  Date Range               : 2024-01-01 → 2024-06-28
  Price Range              : $21,192 – $63,849
  Annualized Volatility    : 112.19%
============================================================
```

---

## 🔧 Extensibility

- **Add symbols** — loop `run()` across a ticker list
- **Live feed** — swap CSV ingest for WebSocket stream
- **Database sink** — replace Parquet export with `to_sql()` or TimescaleDB
- **Custom indicators** — add functions in `enrich()` and they flow through all timeframes

---

## 💼 About

Built by a Python developer with hands-on experience in quantitative trading systems and financial data pipelines. Available for similar data engineering projects on [Upwork](https://upwork.com).
