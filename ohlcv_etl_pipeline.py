"""
OHLCV ETL Pipeline
==================
Production-ready pipeline for financial market data:
- Ingests raw OHLCV CSV (any source: Yahoo Finance, Binance, custom)
- Validates data integrity (gaps, outliers, zero-volume bars)
- Enriches with technical features: returns, volatility, VWAP, ATR
- Resamples to multiple timeframes (1H → 4H → Daily)
- Exports clean Parquet + summary stats

Author  : Python & Data Automation Freelancer
Stack   : Python 3.10+, pandas, numpy
"""

import pandas as pd
import numpy as np
from pathlib import Path
from datetime import datetime
import warnings

warnings.filterwarnings("ignore")

OUTPUT_DIR = Path("output")


# ─── DATA GENERATION ──────────────────────────────────────────────────────────

def generate_ohlcv(symbol: str = "BTCUSDT", days: int = 180, freq: str = "1h") -> pd.DataFrame:
    """Simulate realistic 1-hour OHLCV data with noise and gaps."""
    rng   = np.random.default_rng(0)
    index = pd.date_range("2024-01-01", periods=days * 24, freq=freq)
    n     = len(index)

    # Geometric Brownian Motion price
    mu, sigma = 0.0002, 0.012
    log_returns = rng.normal(mu, sigma, n)
    price = 45_000 * np.exp(np.cumsum(log_returns))

    noise = rng.uniform(0.001, 0.008, n)
    high  = price * (1 + noise)
    low   = price * (1 - noise)
    open_ = np.roll(price, 1); open_[0] = price[0]
    vol   = rng.integers(100, 3000, n).astype(float)

    df = pd.DataFrame({
        "timestamp": index,
        "symbol":    symbol,
        "open":      np.round(open_, 2),
        "high":      np.round(high,  2),
        "low":       np.round(low,   2),
        "close":     np.round(price, 2),
        "volume":    vol,
    })

    # Inject issues
    gap_idx  = rng.choice(n, size=15, replace=False)
    df       = df.drop(index=gap_idx).reset_index(drop=True)     # time gaps
    zero_idx = rng.choice(len(df), size=5, replace=False)
    df.loc[zero_idx, "volume"] = 0                               # zero-volume bars
    spike_idx = rng.choice(len(df), size=3, replace=False)
    df.loc[spike_idx, "high"] *= rng.uniform(1.15, 1.25, 3)     # price spikes

    return df


# ─── VALIDATION ───────────────────────────────────────────────────────────────

def validate_ohlcv(df: pd.DataFrame) -> dict:
    """Run integrity checks; return issue summary."""
    issues = {}

    # OHLC sanity
    bad_hl = (df["high"] < df["low"]).sum()
    bad_ch = (df["close"] > df["high"]).sum()
    bad_cl = (df["close"] < df["low"]).sum()
    if bad_hl or bad_ch or bad_cl:
        issues["ohlc_violations"] = bad_hl + bad_ch + bad_cl

    # Zero / negative volume
    zero_vol = (df["volume"] <= 0).sum()
    if zero_vol:
        issues["zero_volume_bars"] = int(zero_vol)

    # Price spikes  (>10% single-bar move)
    pct_change = df["close"].pct_change().abs()
    spikes = (pct_change > 0.10).sum()
    if spikes:
        issues["price_spikes_gt10pct"] = int(spikes)

    # Time gaps (expected 1H cadence)
    diffs = df["timestamp"].diff().dt.total_seconds() / 3600
    gaps  = (diffs > 1.5).sum()
    if gaps:
        issues["time_gaps"] = int(gaps)

    # Duplicate timestamps
    dups = df["timestamp"].duplicated().sum()
    if dups:
        issues["duplicate_timestamps"] = int(dups)

    return issues


# ─── CLEANING ─────────────────────────────────────────────────────────────────

def clean_ohlcv(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy().sort_values("timestamp").reset_index(drop=True)

    # Remove duplicate timestamps
    before = len(df)
    df = df.drop_duplicates("timestamp")
    removed = before - len(df)
    if removed:
        print(f"  ✓ Removed {removed} duplicate timestamps")

    # Fix OHLC violations (swap high/low if inverted)
    mask = df["high"] < df["low"]
    df.loc[mask, ["high", "low"]] = df.loc[mask, ["low", "high"]].values
    if mask.sum():
        print(f"  ✓ Fixed {mask.sum()} inverted high/low rows")

    # Cap extreme spikes using rolling 3-sigma
    roll_mean = df["close"].rolling(24, min_periods=1).mean()
    roll_std  = df["close"].rolling(24, min_periods=1).std().fillna(0)
    upper = roll_mean + 3 * roll_std
    lower = roll_mean - 3 * roll_std
    spikes = ((df["close"] > upper) | (df["close"] < lower)).sum()
    df["close"] = df["close"].clip(lower, upper)
    if spikes:
        print(f"  ✓ Clipped {spikes} price spike bars")

    # Fill zero-volume with forward fill
    zero_v = (df["volume"] <= 0).sum()
    df["volume"] = df["volume"].replace(0, np.nan).ffill()
    if zero_v:
        print(f"  ✓ Forward-filled {zero_v} zero-volume bars")

    return df


# ─── FEATURE ENGINEERING ──────────────────────────────────────────────────────

def enrich(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    # Returns
    df["log_return"]     = np.log(df["close"] / df["close"].shift(1))
    df["pct_return"]     = df["close"].pct_change()

    # Volatility (rolling 24-bar)
    df["volatility_24h"] = df["log_return"].rolling(24).std() * np.sqrt(24)

    # VWAP (session-level approximation: rolling 24 bars)
    tp = (df["high"] + df["low"] + df["close"]) / 3
    df["vwap_24h"] = (tp * df["volume"]).rolling(24).sum() / df["volume"].rolling(24).sum()

    # ATR-14
    prev_close  = df["close"].shift(1)
    true_range  = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev_close).abs(),
        (df["low"]  - prev_close).abs(),
    ], axis=1).max(axis=1)
    df["atr_14"] = true_range.ewm(span=14, adjust=False).mean()

    # Bar range %
    df["bar_range_pct"] = (df["high"] - df["low"]) / df["close"] * 100

    return df.round(4)


# ─── RESAMPLING ───────────────────────────────────────────────────────────────

RESAMPLE_RULES = {"4H": "4h", "Daily": "D"}

OHLCV_AGG = {
    "open":   "first",
    "high":   "max",
    "low":    "min",
    "close":  "last",
    "volume": "sum",
}


def resample_all(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    df_ts = df.set_index("timestamp")
    out   = {"1H": df.copy()}
    for label, rule in RESAMPLE_RULES.items():
        resampled = df_ts.resample(rule).agg(OHLCV_AGG).dropna()
        resampled = resampled.reset_index()
        resampled["symbol"] = df["symbol"].iloc[0]
        out[label] = resampled
        print(f"  ✓ Resampled to {label}: {len(resampled):,} bars")
    return out


# ─── EXPORT ───────────────────────────────────────────────────────────────────

def export_parquet(frames: dict[str, pd.DataFrame], symbol: str) -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    for tf, df in frames.items():
        out = OUTPUT_DIR / f"{symbol}_{tf}_{ts}.parquet"
        df.to_parquet(out, index=False)
        print(f"  ✓ Saved {tf} → {out}  ({len(df):,} rows)")


def summary_stats(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "metric": [
            "Total Bars",
            "Date Range Start",
            "Date Range End",
            "Price Min",
            "Price Max",
            "Avg Daily Volume",
            "Mean Log Return",
            "Annualized Volatility",
        ],
        "value": [
            f"{len(df):,}",
            str(df['timestamp'].min().date()),
            str(df['timestamp'].max().date()),
            f"${df['close'].min():,.2f}",
            f"${df['close'].max():,.2f}",
            f"{df['volume'].mean():,.0f}",
            f"{df['log_return'].mean():.6f}",
            f"{df['log_return'].std() * np.sqrt(8760):.2%}",
        ]
    })


# ─── MAIN ─────────────────────────────────────────────────────────────────────

def run(csv_path: str | None = None, symbol: str = "BTCUSDT") -> None:
    print("\n" + "=" * 60)
    print("  OHLCV ETL PIPELINE")
    print("=" * 60)

    # Ingest
    if csv_path:
        raw = pd.read_csv(csv_path, parse_dates=["timestamp"])
        print(f"\n[1/5] Loaded {len(raw):,} bars from {csv_path}")
    else:
        raw = generate_ohlcv(symbol)
        print(f"\n[1/5] Generated {len(raw):,} bars ({symbol} demo data)")

    # Validate
    issues = validate_ohlcv(raw)
    print(f"\n[2/5] Validation Issues Found: {len(issues)}")
    for k, v in issues.items():
        print(f"  ⚠  {k}: {v}")

    # Clean
    print(f"\n[3/5] Cleaning")
    df = clean_ohlcv(raw)

    # Enrich
    print(f"\n[4/5] Feature Engineering")
    df = enrich(df)
    new_cols = ["log_return", "pct_return", "volatility_24h", "vwap_24h", "atr_14", "bar_range_pct"]
    print(f"  ✓ Added features: {', '.join(new_cols)}")

    # Resample + Export
    print(f"\n[5/5] Resampling & Export")
    frames = resample_all(df)
    export_parquet(frames, symbol)

    # Stats
    stats = summary_stats(df)
    print("\n── DATASET SUMMARY ──────────────────────────────────")
    for _, row in stats.iterrows():
        print(f"  {row['metric']:<25}: {row['value']}")
    print("=" * 60 + "\n")


if __name__ == "__main__":
    import sys
    csv_input = sys.argv[1] if len(sys.argv) > 1 else None
    sym       = sys.argv[2] if len(sys.argv) > 2 else "BTCUSDT"
    run(csv_input, sym)
