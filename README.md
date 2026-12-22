# OpenPrice API

A Proof of Concept API that exposes historical crypto-asset prices from CSV files: no database required.

```
CSV files → FastAPI → DuckDB (direct CSV reads) → JSON responses
```

The API never imports data into a database. Every request triggers a direct DuckDB query against the CSV files on disk. There is no setup step beyond installing Python dependencies and pointing the config at your dataset directory.

This describes `/v1` and `/v2`. `/v3` serves the same methodology from a derived, indexed copy of the CSV files, one
to three orders of magnitude faster ([API V3](#api-v3-performance-engine)).

**Try it:** the public explorer, **https://openprice-explorer.deepmining.ch/**, queries the API through the Deep
Mining gateway (an API key is needed; see [Public explorer](#public-explorer-github-pages)). The same page is served
by the API itself at `/ui`.

## Supported assets

`ETH`, `LINK`, `UNI`, `AAVE`, `COMP`

## Source hierarchy

The API selects the best available price source by trying levels in order until one succeeds:

| Level | Label | Description |
|-------|-------|-------------|
| `0a` | `direct_stable` | TOKEN/USDC or TOKEN/USDT Uniswap V3 pool: highest-TVL non-zombie pool wins |
| `0b` | `cross_rate` | TOKEN/WETH × WETH/USD cross-rate, Uniswap V3: both legs matched as-of timestamp |
| `1` | `alternative_pool` | Same pair on Uniswap V2: direct stable (ETH) or cross-rate (others); same endogenous auditability, older protocol version |
| `2` | `alternative_amm` | Curve (ETH via crvUSD/WETH, inverted) or SushiSwap TOKEN/ETH cross-rate for other assets |
| `3` | `chainlink_fallback` | Chainlink oracle: latest observation at or before `T` |
| `4` | `unavailable` | Explicit NULL: no reliable source found |

### Zombie pool rules

A pool is excluded from selection when any of the following conditions is true (if the relevant column exists):

- `TVL < seuil_TVL_min_usd` (default: 100 000 USD)
- `volume_24h < seuil_vol_min_usd_24h` (default: 10 000 USD)
- No observation in the last `fenetre_inactivite_jours` days (default: 30)

When a required column is absent, the check is skipped and a warning is added to the response: the API never invents liquidity data.

**Historically low TVL pools**: early-date observations of newer DEX
pools may show very low TVL (e.g., a Uniswap V3 LINK/WETH pool with
$3 791 TVL in February 2022, versus a $100 000 threshold). These pools
are correctly classified as zombie and the pipeline falls to the next
level: typically a Uniswap V2 pool whose TVL column is absent, which
allows it to pass the check (with a `missing_tvl_column` warning). This
behaviour is expected: during the early months of Uniswap V3 adoption,
liquidity was concentrated on V2, and the zombie filter reflects that.

### Cross-rate lag

For level `0b`, both the TOKEN/WETH leg and the WETH/USD leg are matched using an as-of strategy (latest observation ≤ T). If the two legs are more than `cross_rate_max_lag_seconds` apart (default: 3600 s), the cross-rate is rejected and the API falls to the next level.

The WETH/USD leg trades every few seconds, so for raw point reads this rule in practice requires the
token pool to have traded within the hour before T, however liquid it is. For example, AAVE at
2024-06-01T00:00Z falls back to Chainlink (level 3): the AAVE/WETH pool (TVL 1.35 M USD) last traded
7 032 s before the ETH/USD leg. V3 responses name the rule and the values that rejected each candidate
(see [V3 diagnostics](#diagnostics-added-by-v3)).

## Granularity and VWMP

The API supports four price-calculation modes controlled by the `granularity` parameter.

| Granularity | Initial window | Symmetric window around T |
|-------------|---------------|--------------------------|
| `raw` | n/a | Latest single observation ≤ T (no aggregation) |
| `minute` | 60 s | T ± 30 s |
| `hour` | 3 600 s | T ± 30 min |
| `day` | 86 400 s | T ± 12 h |

Sub-minute granularity is intentionally excluded: Ethereum blocks are ~12 s apart, which makes a stable per-block price definition unreliable.

### Price formula (minute / hour / day)

For each `(asset, T, granularity)`, the pipeline:

1. Selects the best non-zombie pool (same pool-selection logic as the source hierarchy).
2. Queries all swaps in `[T − Δ/2, T + Δ/2)`: the start is included, the end excluded (`window_bound_policy` =
   `left_closed_right_open` in the provenance).
3. Applies the MAD outlier filter with `sigma_mad` from config. The filter removes isolated outliers when the window
   holds at least three swaps and a majority of organic ones. It does not protect a window dominated by a sandwich
   attack: see the case of 2 May 2022 (COMP, block 14696909), where the three swaps of the window are those of the
   attack, the filter keeps the two manipulated ones and discards the only one at the market price, and the price is
   published with C = 0 and flagged as fragile.
4. Computes the **VWMP** (Volume-Weighted Median Price):

```
P(asset, T, g) = VWMP({ p_i, v_i }_{i=1..N})
```

where `p_i` is the implicit price of swap `i` and `v_i` its volume.  The VWMP is the price at which cumulative sorted volume first reaches ≥ 50 % of total volume.

For level `0b`, only the TOKEN/WETH leg uses VWMP; the ETH/USD reference is always a point read from the WETH/USDC 0.05 % pool.

### Window expansion (rule R1)

If no swap is found in the initial window, the pipeline expands progressively:

| Granularity | Expansion steps |
|-------------|----------------|
| `minute` | 60 s → 2 min → 5 min → 15 min |
| `hour` | 1 h → 2 h → 4 h → 8 h |
| `day` | no expansion: falls directly to the next source level |

After all expansion steps are exhausted, the pipeline falls to the next branch level (`0a → 0b → 1 → 2 → 3 → 4`).

### Response fields (windowed granularities)

```json
{
  "granularity": "hour",
  "swap_count": 12,
  "window_seconds": 3600
}
```

- `swap_count`: number of clean swaps used for the VWMP (after MAD filtering).
- `window_seconds`: actual window size used (may be larger than the initial window if R1 fired).
- `provenance.excluded_swaps`: number of swaps removed by the MAD filter.

## Temporal provenance & reference block

To make every price fully replayable by a third party (mémoire §6.8.1, §6.2.6),
the `provenance` block carries the temporal-reconstruction metadata below. All
fields are present on both `/v1/...` and `/v2/...` responses (additive; the V1
contract is otherwise unchanged). Window fields are populated for windowed
granularities only; `raw` point reads leave them `null`.

| Field | When populated | Meaning |
|-------|----------------|---------|
| `initial_window_seconds` | windowed | Width of the initial window Δ₀ before any R1 expansion |
| `window_seconds` | windowed | Effective window width after R1 (also at top level) |
| `window_start_utc` / `window_end_utc` | windowed | UTC bounds of the effective window |
| `window_bound_policy` | windowed | Inclusion convention: always `left_closed_right_open` (`>= start AND < end`), so a swap on a boundary is never counted in two adjacent windows |
| `expansion_step` | always | R1 step that produced the result: `0` = initial window (or raw point read), `1+` = an expanded window |
| `n_raw` | windowed | Raw swap count in the window **before** MAD filtering (`raw_swap_count`) |
| `swap_count` | windowed | Swaps **retained** after filtering (`valid_swap_count`) |
| `excluded_swaps` | windowed | Swaps **removed** by the MAD/volume filter (`filtered_swap_count`) |
| `reference_block_number` | raw, DEX source | Ethereum block `b_ref(T)` of the winning observation |
| `reference_block_timestamp` | raw, DEX source | UTC timestamp of that block |

**Reference block availability.** `reference_block_*` is read from the winning
source row when the source CSV carries a `block_number` column (all DEX files).
It is `null` with a structured warning otherwise: Chainlink feeds have no block
column (`block_metadata_unavailable`), and windowed VWMP aggregates span many
blocks so no single reference exists (`block_metadata_aggregated`). The API never
fabricates a block number.

### Price data status

The `data_status` field distinguishes a directly-observed price from a
reconstructed, fallback, or rejected one: a distinction the methodology
requires for evidentiary use (mémoire §6.2.5):

| `data_status` | Meaning |
|---------------|---------|
| `observed` | Price found directly in the initial target window (or raw point read) |
| `reconstructed` | Price obtained only after the window had to expand (R1, `expansion_step ≥ 1`) |
| `oracle_fallback` | Chainlink oracle (level 3): no viable DEX source |
| `unavailable` | No reliable source (level 4); `price_usd` is `null` |

## Confidence index

Each price response may include a confidence index C(asset, T) ∈ [0, 1],
computed from three bounded sub-scores:

```
C = S_stat^w_stat × S_liq^w_liq × S_coh^w_coh
```

with:

```
w_stat + w_liq + w_coh = 1
```

Default initial calibration:

```
w_stat = 1/3
w_liq  = 1/3
w_coh  = 1/3
```

These weights are the initial equal-weight calibration and are intended
to be validated empirically.

### S_stat: Statistical hygiene

S_stat measures the statistical coherence of the published VWMP against
the median of price observations available in the reference CSV over the
prior 7-day window `[T − 7 days, T)`.

**Reference file selection:**
- Cross-rate branches (0b, 1 cross-rate, 2): the asset's Chainlink CSV is
  used: it is the only independent USD series available for TOKEN/WETH pools.
- Direct stable branch (0a): the source pool CSV is used directly.

```
M_7j   = median of all price observations in the reference CSV over [T−7d, T)
MAD_7j = median(|p_j − M_7j|)
z_MAD  = 0.6745 × |VWMP(T) − M_7j| / MAD_7j

S_stat = exp(−z_MAD² / (2 × sigma_mad²))
```

Default:

```
sigma_mad = 3.5
```

The threshold z_MAD = 3.5 is used as a calibration point for continuous
penalization, not as a hard rejection rule inside the confidence index.
Hard outlier rejection is handled upstream by the curation pipeline.

**Edge case (MAD_7j = 0):** when all reference observations in the 7-day
window are identical, MAD_7j = 0 and z_MAD is undefined. `S_stat` is set
to `1.0` (perfect consistency of the reference series).

If fewer than `min_swaps_for_stat_score` observations exist in the 7-day
reference window (default: 3), S_stat is capped at:

```
s_stat_floor = 0.2
```

This floor reflects insufficient historical data for a robust median; it is
independent of the number of swaps used to compute the current VWMP. The
price is unavailable only when the current window yields zero clean swaps.

### S_liq: Deep liquidity

S_liq combines a TVL score and a slippage score through a geometric mean.

```
S_TVL = max(
  0,
  min(
    1,
    log10(TVL(T) / TVL_min) / log10(TVL_ref / TVL_min)
  )
)
```

with:

```
TVL_min = 10,000 USD
TVL_ref = 1,000,000 USD
```

```
S_slip = exp(−|slip(T)| / slip_max)
```

with:

```
slip_max = 0.005
```

`slip(T)` is the simulated execution cost of the extraction's reference order, read in the `slip_1k` column of
the row: `1 − received / expected`, where "received" is what the pool returns for the order (QuoterV2
`quoteExactInputSingle` with the pool's fee tier on Uniswap V3, the constant-product formula with its 997/1000 fee
factor on Uniswap V2 and SushiSwap V2, `get_dy` on Curve) and "expected" is the order converted at the block's
reference price. The order is fixed by the extraction script: 1 000 units of the quote stablecoin (USDC, USDT, or
crvUSD on Curve) on a pool quoted in a stablecoin, 1 WETH on a TOKEN/WETH or TOKEN/ETH pool. **The cost includes the
pool fee**, and the API uses the value as it is (it does not remove the fee). On a Uniswap V3 pool the reference
price is the pool's price after the block's last swap, so the fee is a floor: S_slip cannot exceed
`exp(−0.0005 / 0.005)` = 0.905 on the ETH/USDC 0.05 % pool and `exp(−0.003 / 0.005)` = 0.549 on a 0.3 % pool. On a
Uniswap V2 or SushiSwap V2 pool the reference price is the execution price of the block's last swap, which already
includes the fee in that swap's direction, so the cost can fall below the fee. The column is chosen
per file, from its header: `slip_1k`, or `slip_10k` for a file without `slip_1k`; an empty `slip_1k` value (before
QuoterV2, deployed in December 2021) is not replaced by `slip_10k`, and the leg's S_liq is then S_TVL alone. The
absolute value is applied defensively; slippage values are stored as decimals in the CSV files.

```
S_liq = sqrt(S_TVL × S_slip)
```

For the cross-rate branch via WETH:

```
S_liq_cross = sqrt(S_liq(TOKEN/WETH) × S_liq(WETH/USDC))
```

If the TOKEN/WETH leg CSV has no TVL or slippage columns (common for
Uniswap V2 and SushiSwap files), `S_liq_cross` falls back to the
WETH/USDC leg alone and the warning `s_liq_cross_rate_token_leg_missing`
is added. If neither leg provides liquidity data, `S_liq` is `null`.

For direct stable branches (0a), the same degradation applies within a
single leg: when only TVL or only slippage is available, the single
available sub-score is used; `S_liq` is `null` only when both are absent.

### S_coh: Inter-source coherence

For DEX branches (`0a`, `0b`, `1`, `2`), S_coh measures the relative deviation
between the DEX-derived price and the Chainlink reference feed.

```
δ(T) = |P_DEX(T) − P_CL(T)| / P_CL(T)

S_coh = exp(−(δ(T) / δ_tol(asset))²)
```

`δ_tol(asset)` is the native deviation threshold of the relevant Chainlink
feed, configured in `config/openprice.yaml` under
`chainlink.deviation_threshold_by_asset` (fallback:
`chainlink.default_deviation_threshold`). The effective value for each asset
is visible at `GET /v1/config`.

Configured values:

- 0.5% for ETH/USD
- 1% for COMP/USD

### Confidence scores by branch type

The three sub-scores are only meaningful when an independent reference
exists. The table below summarises what is computed for each branch:

| Branch | S_stat | S_liq | S_coh | Overall score |
|--------|--------|-------|-------|---------------|
| `0a` direct stable | computed | computed | DEX vs CL | computed |
| `0b` cross-rate (V3) | from CL history¹ | geometric mean of both legs² | DEX vs CL | computed |
| `1` alternative pool | from CL history¹ | geometric mean of both legs² (cross-rate) or direct | DEX vs CL | computed |
| `2` alternative AMM | from CL history¹ | geometric mean of both legs² (cross-rate) or direct | DEX vs CL | computed |
| `3` chainlink_fallback | **N/A** | **N/A** | **N/A** | **null** |
| `4` unavailable | **N/A** | **N/A** | **N/A** | **null** |

**Note 1 (S_stat for cross-rate branches):** TOKEN/WETH files do not
contain a USD price series. S_stat is therefore computed by comparing the
final USD cross-rate price against the raw price observations in the asset's
Chainlink CSV over `[T − 7 days, T)`, which is the only available
independent USD reference.

**Note 2 (S_liq for cross-rate branches):** `S_liq_cross` is the geometric
mean of both legs when both carry TVL/slippage data. If the TOKEN/WETH leg
CSV lacks both columns (common for Uniswap V2 and SushiSwap files), the
WETH/USDC leg score is used alone and `s_liq_cross_rate_token_leg_missing`
is added. If only the TOKEN/WETH leg has data, it is used alone with no
warning. If neither leg has data, `S_liq` is `null`.

**Level 3 (all scores are N/A):** when Chainlink is the primary source,
there is no independent reference against which to measure statistical
coherence, liquidity, or inter-source deviation. All three sub-scores
are `null` and the overall confidence is `null`. In V3, the `fallback_explained` warning says which
higher-priority sources were rejected and why.

### Qualitative confidence level

The research methodology defines a four-band qualitative classification
derived from the score:

| Score C | Level | Usage recommendation |
|---------|-------|----------------------|
| C ≥ 0.80 | **High** | Legally opposable without reservation |
| 0.50 ≤ C < 0.80 | **Medium** | Opposable with explicit disclosure of limits |
| C < 0.50 | **Low** | Informational only, not opposable |
| `null` | **N/A** | Chainlink fallback (level 3) or unavailable (level 4) |

> **Implementation note:** the current API (`/v1/confidence/{asset}/at`)
> returns the raw `score` and sub-scores only. The `qualitative_level`
> field is not yet exposed. Callers can derive it from the `score` field
> using the table above.

## Structured warnings

Every response may carry structured warnings at three levels:

- **top-level `warnings`**: deduplicated union of all warnings from every
  source; convenient for a single scan.
- **`provenance.warnings`**: warnings tied to the data source (pool
  viability checks, volume type, swap count).
- **`confidence.warnings`**: warnings tied to confidence score computation.

Each warning has the shape:

```json
{"code": "string_code", "message": "human-readable text", "severity": "info|warning|error"}
```

### Warning catalogue

| Code | Severity | Where | Meaning |
|------|----------|-------|---------|
| `volume_not_usd` | warning | provenance | Volume column is token-denominated (ETH/WETH/crvUSD). The 24 h USD volume zombie check cannot be evaluated and is skipped. Common for all TOKEN/WETH cross-rate files. |
| `low_swap_count` | info | provenance | Fewer than `min_swaps_for_stat_score` clean swaps in the window (default: 3). The VWMP is based on very few trades; reliability is reduced. |
| `mad_outliers_excluded` | info | provenance | One or more swaps were removed by the MAD outlier filter before VWMP computation. |
| `missing_tvl_column` | warning | confidence | TVL column not found in the source file. S_TVL cannot be computed; S_liq degrades to S_slip alone, or to `null` if slippage is also absent. |
| `missing_slippage_column` | warning | confidence | Slippage column not found. S_slip cannot be computed; S_liq degrades to S_TVL alone. |
| `liquidity_score_unavailable` | warning | confidence | Neither TVL nor slippage columns exist in the source file. S_liq is `null` and the overall confidence score is `null`. |
| `s_liq_cross_rate_token_leg_missing` | info | confidence | For a cross-rate branch, the TOKEN/WETH leg has no TVL or slippage data. S_liq is estimated from the ETH/USD leg only instead of the geometric mean of both legs. |
| `s_stat_insufficient_data` | warning | confidence | Fewer than `min_swaps_for_stat_score` observations in the 7-day window. S_stat is capped at `s_stat_floor` (default: 0.2). |
| `s_coh_no_chainlink_observation` | warning | confidence | No Chainlink observation found at or before the requested timestamp. S_coh is `null`. |
| `block_metadata_unavailable` | info | provenance | The source CSV has no `block_number` column (e.g. Chainlink feeds). `reference_block_number` / `reference_block_timestamp` are `null`. |
| `block_metadata_aggregated` | info | provenance | A windowed VWMP aggregates swaps from several blocks, so there is no single reference block. `reference_block_*` are `null`. |

## API V2: peg neutralization & S_peg

V2 is an **additive** evolution of the confidence index driven by the expert
review. The V1 routes (`/v1/...`) are **frozen and unchanged**:
they reproduce the original mémoire model exactly (a non-regression test
guarantees it). V2 lives under the `/v2/` prefix, reuses the same source
hierarchy / DuckDB reads / VWMP, and only changes how confidence is computed.

### What changes in V2

1. **Peg neutralization upstream of S_coh.** A stablecoin-quoted DEX price is
   not a USD price when the stablecoin itself depegs. Before measuring
   coherence, the price is neutralized by the effective quote-currency peg:

   ```
   price_neutralized_usd = price_raw_in_quote × peg(T)
   ```

   `peg(T)` is read as-of `T` from the Chainlink **USDC/USD** or **USDT/USD**
   feed (whichever matches the source pool's quote token; for cross-rate
   branches the peg of the ETH/USD reference leg is used). The neutralized
   price becomes the headline `price_usd`. S_coh is then computed on the
   neutralized price, decoupling a genuine DEX/oracle divergence from a
   stablecoin depeg.

2. **New separate sub-score S_peg.** The depeg signal is reported on its own,
   not folded into the price coherence:

   ```
   S_peg = exp(−(|peg(T) − 1| / peg_tol)²)        peg_tol default = 0.0025 (0.25 %)
   ```

   `S_peg` is published **outside** `subscores` (mode `3sub`). It is `null`
   (`s_peg_not_applicable`) when the source has no stablecoin quotation:
   Chainlink fallback (level 3) or the Curve crvUSD/WETH ETH pool.

3. **Weighted composition (same form as V1), two modes:**

   ```
   3sub (default):  C = S_stat^w_stat · S_liq^w_liq · S_coh^w_coh     (S_peg excluded)
   4sub (optional): C = ∏ S_i^(w_i / Σw)   including S_peg            (weights renormalized)
   ```

   Mode is set by `confidence_v2.composite.mode`.

4. **Fragility flag.** `fragility_flag = (C < c_threshold)`, exposed separately
   from `C`. The threshold is **uncalibrated by default** (`c_threshold: null`);
   while null, `fragility_flag` is `null` and a `fragility_threshold_uncalibrated`
   warning is added: the API imposes no qualitative verdict until the threshold
   is set empirically.

5. **Optional volatility-normalized S_stat** (`confidence_v2.s_stat.normalize_by_volatility`,
   off by default) and a configurable S_stat window (a *local anomaly* score,
   not a direct volatility measure).

### Validation case: USDC depeg, 2023-03-11 (SVB)

At `T = 2023-03-11T12:00:00Z`, USDC traded at **$0.9097** while the Chainlink
AAVE/USD feed read **$65.23**. AAVE resolves to a `0b` cross-rate quoted in USDC:

| | V1 | V2 |
|---|---|---|
| Price | 71.67 (USDC-denominated) | **65.19** (neutralized: 71.67 × 0.9097 ≈ Chainlink) |
| `S_coh` | `6e-170` (collapses, false alarm) | **0.987** (coherent) |
| `S_peg` | n/a | **0.0** (depeg reported separately) |
| `C` | `3.7e-57` | **0.93** |

V2 stops penalizing a real, well-priced DEX observation for a stablecoin event,
while still surfacing that event through `S_peg`.

### V2 endpoints

```bash
# Price at a timestamp (peg-neutralized + V2 confidence)
curl "http://127.0.0.1:8000/v2/prices/AAVE/at?timestamp=2023-03-11T12:00:00Z"

# Confidence only (V2)
curl "http://127.0.0.1:8000/v2/confidence/AAVE/at?timestamp=2023-03-11T12:00:00Z"

# Effective V2 configuration (the confidence_v2 block + peg feeds)
curl "http://127.0.0.1:8000/v2/config"
```

Example `/v2/prices/{asset}/at` response (abridged):

```json
{
  "asset": "AAVE",
  "timestamp": "2023-03-11T12:00:00Z",
  "granularity": "raw",
  "price_usd": 65.19,
  "price_raw_in_quote": 71.67,
  "price_neutralized_usd": 65.19,
  "quote_currency": "USDC",
  "quote_currency_peg": 0.90965689,
  "branch_level": "0b",
  "branch_label": "cross_rate",
  "data_status": "observed",
  "confidence": {
    "C": 0.93,
    "composition_mode": "3sub",
    "fragility_flag": null,
    "subscores": {"S_stat": 0.98, "S_liq": 0.83, "S_coh": 0.987},
    "S_peg": 0.0,
    "qualitative_level": "high",
    "weights": {"w_stat": 0.3333, "w_liq": 0.3333, "w_coh": 0.3334},
    "warnings": [
      {"code": "coh_neutralized_peg", "severity": "info", "message": "..."},
      {"code": "fragility_threshold_uncalibrated", "severity": "info", "message": "..."}
    ]
  },
  "provenance": { "...": "files used, calculation path, peg source" },
  "warnings": []
}
```

### V2 configuration

The V2 parameters live in a **separate** `confidence_v2:` block in
`config/openprice.yaml` (it never overrides the V1 keys). The effective values
are visible at `GET /v2/config`.

```yaml
confidence_v2:
  composite:
    mode: "3sub"            # 3sub (default) | 4sub
  weights:
    w_stat: 0.3333333333
    w_liq:  0.3333333333
    w_coh:  0.3333333334
    w_peg:  0.25            # used only in 4sub mode (weights renormalized)
  coh:
    default_delta_tol: 0.005
    delta_tol_by_asset: {}  # δ_tol decoupled from the feed's native threshold
  peg:
    tol: 0.0025             # 0.25 % for USDC/USDT
  s_stat:
    window_seconds: 604800  # 7 days; shorten for sensitivity tests
    volatility_estimator: "MAD"   # MAD | realized_vol
    normalize_by_volatility: false
  fragility:
    c_threshold: null       # null → fragility_flag = null + warning
```

The peg feeds are registered (not under the V1 dataset registry, V2 only):

```
stablecoins/chainlink_usdc_usd.csv
stablecoins/chainlink_usdt_usd.csv
```

### V2 warning catalogue

| Code | Severity | Meaning |
|------|----------|---------|
| `coh_neutralized_peg` | info | `S_coh` was computed on the peg-neutralized DEX price (V2 behaviour). |
| `s_peg_not_applicable` | info | Source has no stablecoin quotation (level 3 / Curve) or the peg feed is unavailable; `S_peg = null`. |
| `fragility_threshold_uncalibrated` | info | `confidence_v2.fragility.c_threshold` is not set; `fragility_flag = null`. |

## API V3: performance engine

V3 serves the **same methodology and response schema as V2** (source hierarchy, VWMP, peg
neutralization, S_stat / S_liq / S_coh / S_peg, fragility flag) from an indexed Parquet copy of the
CSV files instead of scanning the CSVs on every request. `/v1` and `/v2` are untouched and keep reading
the CSV files, so results published with them stay reproducible.

| Measured on the production host | V1/V2 (CSV) | V3 |
|---|---|---|
| ETH point price, confidence + provenance | 23 to 40 s | 0.05 to 0.25 s |
| COMP point price (cross-rate) | ~14 s | ~0.08 s |
| LINK / AAVE point price | 3 to 4 s | ~0.05 s |
| ETH before pool creation (unavailable) | ~45 s | ~0.14 s |
| `/compare` COMP, 37 points | 290 s | 0.6 s |
| repeated request (LRU cache) | n/a | ~2 ms |
| `/prices` ETH `hour`, 25 points | n/a | ~0.3 s |
| `/prices` ETH `raw`, 1 000 points (one page) | n/a | ~5 s (~60 ms from the cache) |

The point figures are per request. A range costs about 5 ms per point (uncached, `v3.range_workers: 8`
on the 12-core host), so a 1 000-point page takes seconds, not 0.1 s. The cache is emptied at every
sync that adds data (every 30 min with `deploy/`).

### What differs from V2 (on purpose)

1. **The S_stat reference window is complete.** V1/V2 read `[T-7d, T)` with `LIMIT api.max_limit`
   (10 000), i.e. only the *oldest* rows: for the ETH/USDC pool this happened on ~99.6 % of dates
   (e.g. S_stat = 0.000 instead of 0.84 on 2022-05-12). V3 reads the whole window.
2. **The windowed VWMP read is not truncated either** (it hit the same limit on ~6 % of ETH `day` windows).
3. **110 duplicated swap events** of `eth_usdc_uniswap_v3_005` (same `tx_hash` + `log_index`, only the
   extraction metadata differs) are ignored. The CSV is never modified. Chainlink rounds are de-duplicated the
   same way on `(phase, aggregator_round)` (no duplicate there today).
4. **Chainlink is read from the aggregator phase its proxy served at T** (`v3.chainlink_active_phase_only`,
   see [Chainlink aggregator phases](#chainlink-aggregator-phases)). V1/V2 take the latest round of the file,
   whatever its phase. This moves S_coh, the level-3 fallback, the S_stat reference of a cross-rate, and the
   peg used to neutralize a stablecoin-quoted price, hence `price_usd` itself (by at most 0.057 % on the
   245 golden requests).
5. **Four corrections of the source hierarchy** (2026-09-25), each with its `v3` key:
   * `strict_source_filter: true`: `source=dex` stays on the DEX levels (0a, 0b, 1, 2) and returns an explicit
     NULL when none answers. V1/V2 fell back to Chainlink, so `/compare` compared Chainlink with itself
     (deviation 0) whenever no DEX source answered: 287 of 2 000 COMP rows in Jan–Feb 2024. Pairs that no source
     can satisfy (`source=dex&branch=3`, `source=chainlink&branch=0a|0b|1|2`) and `branch=4` return 422.
   * `raw_max_age_seconds: 3600`: a `raw` DEX price is never built from an observation more than 1 h before T,
     whether it is the pool of a direct read or either leg of a cross-rate (rule `stale_observation`). V1/V2 only
     required a swap in the last 30 days for a direct read, so a level `0a` "observed" price could be days old
     (up to 4.7 days for LINK on a random sample, 18 % of the LINK `0a` answers older than 1 h), while a
     cross-rate was bounded by the 1 h lag between its legs.
   * `windowed_lag_check: "eth_leg"`: an `hour`/`day` cross-rate bounds the distance between the ETH/USD point read
     and T by `cross_rate_max_lag_seconds`. V1/V2 compared the ETH/USD read with the token pool's last swap
     *before* T, which rejected pools that had swaps in the window (82 of 85 such rejections for COMP on 120
     random days), and the answer then fell to a lower level or to Chainlink.
   * `no_swap_is_zero_volume: true`: a pool without any swap in the 24 h before T fails the 24 h volume rule
     (0 USD < `seuil_vol_min_usd_24h`). V1/V2 skipped the check in that case, so a pool with no swap passed while
     a pool with one small swap was a zombie.
6. **Three smaller corrections** (2026-09-25):
   * `windowed_eth_leg: "vwmp"`: an `hour`/`day` (and `minute`) cross-rate multiplies the TOKEN/ETH VWMP by the
     ETH/USD VWMP of the same window (MAD-filtered, from the ETH/USD reference file of the point read), not by a
     single ETH/USD swap at T. Both legs then aggregate the same window: `cross_rate_lag_seconds` is 0,
     `eth_usd_leg_timestamp` is T and `eth_usd_leg_event` is null. An empty ETH/USD window falls back to the point
     read. A `day` cross-rate is now a daily VWMP like a direct `day` price; it moves by 0.4–0.6 % at the median
     (p90 about 2 %, up to 8 % on volatile days) and, as for a direct `day` price, S_coh compares this daily VWMP
     with the Chainlink round at T (12:00), so `day` C values of cross-rates are lower on average (`hour`: no
     material change).
   * `/v3/compare` reports the price `/v3/prices` returns: `dex_price_usd` is peg-neutralized like the price S_coh
     compares with Chainlink, with `dex_price_raw_in_quote`, `quote_currency` and `quote_currency_peg` next to it
     (V1/V2 compared the raw price in the quote currency).
   * `v2_oracle_coherence_label: false`: a level-3 confidence block has `coherence_mode: null`. V2 labels it
     `oracle_only_staleness` although it computes no S_coh there. An oracle price has no confidence index.
7. **The confidence index is calibrated on V3 prices** (2026-10-29), after the re-evaluation of thesis chapter 9
   on V3: 6 300 points (five assets, eight market windows 2021–2025, `day`/`hour`/`minute`) compared with Kraken
   and Binance. V2's S_coh tolerances are the p90 of |neutralized price − CEX| / CEX measured on V1 prices, and
   its single `c_threshold` (0.57) was calibrated on an index computed with a 0.5 % tolerance for every asset:
   on V3, `fragility_flag` caught 17 % of the fragile `hour` points (error above the p80 of the granularity).
   * `coh_delta_tol_by_asset`: the same p90 rule on the V3 prices, ETH 1.25 %, LINK 1.77 %, UNI 1.90 %,
     AAVE 1.84 %, COMP 2.27 % (V2: 1.3 / 1.9 / 2.0 / 2.6 / 3.1 %).
   * `fragility_c_threshold_by_granularity`: one threshold per granularity (ROC/Youden on the same points),
     `day` 0.57, `hour` 0.81, `minute` 0.85; `raw`, not evaluated, keeps `confidence_v2.fragility.c_threshold`.
     A single threshold cannot fit: the distance between a VWMP and the Chainlink round at T grows with the
     window (p90 about 3.2 % for `day`, 1.2 % for `hour`, 0.55 % for `minute`).

   On those points: AUC of C for the fragile points 0.639 / 0.752 / 0.635 (`day` / `hour` / `minute`; `hour`
   0.734 with the V2 tolerances); `fragility_flag` flags 25 / 31 / 45 % of the points, with a true-positive rate
   of 0.42 / 0.65 / 0.72 and a false-positive rate of 0.21 / 0.23 / 0.39. S_coh, C and `fragility_flag` move; no
   price or source level does.

No other number is meant to differ; V3 only adds the [diagnostics](#diagnostics-added-by-v3) and the
[range pagination](#ranges-pagination-and-latency) below. `v3.legacy_truncation: true` replays V1/V2 exactly
((1), (2), (5), (6), (7), CSV-order ties, rounds of every phase and `missing_source` instead of `pre_genesis`), which lets
`tests/golden/compare_v3.py --legacy` prove
that V3 reproduces V2 (the only remaining differences are the windows containing the 110 duplicates).

Two optimisations change no number: the viability checks of a candidate (as-of row, rows sharing its timestamp,
24 h volume) are read in one query, and on windows expected to hold 2 000 swaps or more the MAD filter and the VWMP
run inside DuckDB instead of materialising the swaps in Python (the Python formulas of V1/V2 remain the reference
and the fallback when a cumulative volume is within 1e-9 of half the total). Measured against the previous V3 on
the same host: ETH `raw` 66 → 49 ms, ETH `day` 119 → 74 ms, a year of ETH `day` points 13.4 → 4.1 s, a month of
LINK `/compare` 8.3 → 6.5 s. Two more changes of the same kind: the transaction hash (a text column that costs a third of a
lookup) is read only for the row that answers, when the provenance is built, and a file of at most 50 000 rows is
read with one unbounded as-of query instead of the 1-day / 30-day / unbounded ladder. Measured over HTTP against
the previous version: −8 to −25 % on LINK/AAVE/COMP point requests, −17 % on a series, −28 % on `/compare`; an
ETH `raw` request with provenance (one candidate) is ~3 ms slower (it pays the extra read of its hash). An
in-memory index of the timestamps was measured and not kept: knowing the as-of timestamp in advance does not make
reading the row cheaper (the cost is decompressing its row group), so it only helps quiet pools.

**Same-timestamp ties** return the first swap of the block, by on-chain order `(block_number, log_index)`. V1/V2
reached the same swap through the CSV order: on the data of 2026-09-24 both rules pick the same row in each of the
6.2 million shared timestamps, and a timestamp never spans two blocks. The choice is methodological and has a
measurable effect: on an hourly grid, 37 % of the ETH/USDC as-of prices fall in a block with several swaps, where
the first and the last swap differ by 0.11 bp at the median and 27 bp at p99 (on the 0.3 % Uniswap V2 pools,
about 61 bp at p95: a swap's own price includes the fee in its direction). Each raw price names its swap in
`provenance.source_event`.

### Validation on the real data

`tests/golden/` captures real V2 responses (`capture_v2.py`) and V3 responses (`capture_v3.py`) and replays
them through V3 (`compare_v3.py`). On a 245-request sample spanning the five assets, every granularity, and
several market-stress dates (LUNA, the Aug-2024 flash crash, the Mar-2023 USDC depeg):

* in `legacy_truncation` mode, **242/245 are byte-identical** to V2; the 3 remaining differences are
  entirely explained by the 110 removed duplicates;
* without the phase filter, the truncation fixes change only ETH (S_stat/C/`fragility_flag` and four
  `day`-granularity prices); **LINK, UNI, AAVE and COMP are unaffected**;
* the validity fixes of 2026-09-24 (quality counters, explicit ties, versions, diagnostics) change **no
  number**: without the phase filter, 245/245 responses equal the capture taken before them
  (`v3_golden_base.jsonl`);
* the phase filter changes 68 of the 245 responses: 42 prices through the peg (at most 0.057 %), 45 C values
  (at most 0.014), 15 warning messages only; no source level, no `fragility_flag` and no null C changes;
* the hierarchy corrections of 2026-09-25 change 17 of the 245 responses: 4 `raw` LINK/UNI prices that were
  stale level `0a` observations (UNI on 2022-05-12: a 4.4 h old 3.9648 with C = 0.000 becomes a 0b 4.5371 with
  C = 0.902) and 13 AAVE/COMP `hour`/`day` prices that now come from their level `0b` pool instead of level 1, 2
  or Chainlink. The smaller corrections (6) then change 66 more: 60 windowed cross-rate prices through the ETH/USD
  VWMP (0.68 % at the median, 3.4 % at most; no source level changes) and 6 level-3 `coherence_mode` labels.
  The confidence calibration of 2026-10-29 then changes 230: 224 S_coh and C values and 28 `fragility_flag`
  values (and the threshold reported in 74 `hour`/`minute`/`day` responses); no price, source level or warning.
  `v3_golden.jsonl` pins V3 as configured;
* `v3_golden_provenance.jsonl` holds the same 245 responses with their provenance record, as `capture_v3.py`
  captured them on `v3.1.0` (commit `36eea1b`, data version `5e73d650a7a4a2aa`). `tests/test_v3_golden_provenance.py`
  runs the published verifier on them without the data: `tools/verify_confidence.py --strict` recomputes the 233
  indices exactly (the 12 others have no index: 6 Chainlink prices, level `3`, and 6 typed nulls, level `4`);
* `tests/test_v3_oracle.py` recomputes S_stat and the day VWMP in plain Python from the stored rows on the dates
  of the validity audit (S_stat 0.840, 0.872 and 0.944 on 2022-05-12, 2024-08-05 and 2025-06-01, where V1/V2
  gave 0.000, 0.000 and 0.837), and `tests/test_v3_docs.py` checks that this README states the parameters of
  `config/openprice.yaml`.

`tests/test_v3_golden.py` and `tests/test_v3_oracle.py` run all of this as permanent guards whenever the Parquet
store and the golden files are present (`OPENPRICE_CONFIG` selects another store).

### Build and run

```bash
export OPENPRICE_RPC_URL=<Ethereum node that serves historical state>   # for the Chainlink phase switches
.venv/bin/python -m app.v3.sync --strict  # ~2 min the first time; then incremental
.venv/bin/uvicorn app.main:app         # /v3/... is served next to /v1 and /v2
curl "http://127.0.0.1:8000/v3/prices/LINK/at?timestamp=2025-06-01T12:00:00Z"
curl  http://127.0.0.1:8000/v3/ready
```

`--strict` makes the sync exit with status 2 when the Chainlink phase switches of a feed could not be read (no
node, or a node that refuses the calls): without them the API flags its Chainlink reads `chainlink_phase_unverified`
and can serve rounds of a phase the proxy did not serve (see [Chainlink aggregator phases](#chainlink-aggregator-phases)).
A free public provider is enough: the sync sends a `User-Agent` and retries a call refused for its rate. Without any
node, give the phase table published with a data version (`--phase-table`, below).

| Endpoint | Description |
|---|---|
| `GET /v3/prices/{asset}/at` | point price (V2 schema plus the V3 diagnostics) |
| `GET /v3/prices/{asset}` | time series (`raw` = one point per distinct swap timestamp of the winning source, or `minute|hour|day`) |
| `GET /v3/confidence/{asset}/at` | V2 confidence breakdown: the confidence block of the default `/at` response |
| `GET /v3/compare/{asset}` | DEX vs Chainlink over a range (`/v1/compare`, with the rounds the proxy served; the DEX price comes from levels 0a–2 only, null when none answers, and is peg-neutralized like `/v3/prices`) |
| `GET /v3/datasets` | per CSV file: rows, dates, version, quality counters, Chainlink phase switches |
| `GET /v3/datasets/versions/{version}` | the manifest published under a dataset version (every version is kept) |
| `GET /v3/config`, `GET /v3/ready` | every parameter V3 uses, with `config_sha256`; readiness (503 until the store is built), with the code commit |

Paths are case-sensitive (`/V3/...` returns 404); asset symbols are not (`eth` = `ETH`).

#### Response headers

| Header | `/prices/{asset}/at`, `/confidence/{asset}/at` | `/prices/{asset}` | `/compare/{asset}` |
|---|---|---|---|
| `X-Dataset-Version` | yes | yes | yes |
| `Server-Timing` (`total;dur=<ms>`) | yes | yes | yes |
| `X-Cache` | `HIT` or `MISS` | `HIT`, `MISS` or `PARTIAL` (per point) | no (not cached) |
| `X-Truncated` | no | `true` or `false` | `true` or `false` |
| `X-Next-Start`, `Link: <?…>; rel="next"` | no | only when truncated | only when truncated |

`/confidence/{asset}/at` shares the cache entry of the default `/prices/{asset}/at` request (confidence
and provenance included).

### Diagnostics added by V3

They are additive: they never change a price, a score or a branch.

| Code | Severity | When |
|---|---|---|
| `future_timestamp` | warning | `timestamp` is after the server time. The response is an explicit NULL: level `4`, `unavailable_reason: "future_timestamp"`, no confidence, never cached. Before this rule, a future date returned the last known price, even as a level `0a` "observed" price with a confidence score when it fell within 30 days of the last swap. |
| `pre_genesis` | info | `timestamp` is before the first observation of every source file of the asset: its Chainlink feed and every pool the hierarchy reads for it (the ETH/USD reference legs of a cross-rate price ETH and do not count). The response is level `4` with `unavailable_reason: "pre_genesis"`, the reason the specification gives for this case, and the message names that first observation (UNI: 2020-09-17T00:21:13Z, `uni/uni_weth_uniswap_v2_03.csv`). V1/V2 answer `missing_source` (`no_observation_in_window` for a forced `branch`); legacy mode or `v3.pre_genesis_reason: false` restores that. The genesis is the start of the data, not the creation of the token: LINK traded before 2019-12-12, its first observation here (a Chainlink round). |
| `beyond_data_coverage` | warning | The requested time (or, for `minute`/`hour`/`day`, the end of the VWMP window) is after the last synced data of a folder the price depends on (source files and peg feed). The price is still returned (as-of rule) but is provisional: it can change after the next extraction. A folder's coverage is how far its last synced extraction scanned the chain: the latest `extraction_head_utc` of its files (`GET /v3/datasets`), read by the sync from the `extraction_timestamp_utc` / `node_head_block_at_extraction` columns of the last CSV rows (for a swap, lowered to `block_timestamp_utc + (head block - block) x 12 s`). Before 2026-09-25 it was the folder's latest event, which trails the extraction by up to an hour for an asset folder and up to a day for the peg feeds (`stablecoins/`, 24 h heartbeat), and flagged prices that nothing could change. Only the rows of the last extraction run count (same `extraction_run_id` as the last row), so a backfill of older rounds does not move it. A Chainlink file (asset oracle or peg feed) can be covered further: on every run, the sync compares the latest round of the file with the proxy's latest round at the chain head (`oracle_complete_until_utc` in `GET /v3/datasets`). When the file holds that round, the feed is complete up to the head; when the proxy has published newer rounds of the same phase, up to one second before the first one the file lacks. Since 2026-09-26 a price that uses the peg is therefore no longer flagged merely because the stablecoin extraction runs once a day. |
| `fallback_explained` | info | The answer does not come from the first level of the hierarchy (or is level `4`). The message lists each rejected higher-priority candidate with the rule and the measured value. |
| `oracle_stale` | warning | The price comes from Chainlink (level `3`, which has no confidence index: `C` and the sub-scores are null) and its round was published more than `heartbeat × (1 + v3.oracle_stale_tolerance)` before T, i.e. more than 3 960 s for the five asset feeds (heartbeat 3 600 s as declared by the extraction, `v3.oracle_heartbeat_seconds`; the V1 key `chainlink.heartbeat_seconds_by_asset` = 86 400 is kept for V1/V2 only). A feed publishes at least once per heartbeat, so a newer round should exist: the typical case is a request after the last synced data, before the day's extraction. Since 2022 consecutive rounds were more than 3 960 s apart only 2 to 4 times per feed (congestion of 2022-05-01). |
| `chainlink_phase_unverified` | warning | A Chainlink feed read for this answer (S_coh, level 3, peg) had its phase switches last checked on-chain before `T` (a switch after that check would be missed), or has no switch table yet (then the rounds of every phase are read, as V2 does). |

`provenance.rejected_candidates` lists every candidate file evaluated and not used, in evaluation order,
including siblings of the winning level (for example a zombie `0a` pool next to the one that answered):

```json
{"level": "0b", "file": "aave/aave_weth_uniswap_v3_03.csv", "rule": "cross_rate_lag",
 "message": "token leg 2024-05-31T22:02:35Z is 7,032 s from the ETH/USD leg 2024-05-31T23:59:47Z (limit 3,600 s)",
 "value": 7032.0, "threshold": 3600.0, "last_observation_utc": "2024-05-31T22:02:35Z"}
```

Rules: `zombie_tvl`, `zombie_volume_24h` (also "no swap in the 24 h before T"), `inactive` (no observation for
`fenetre_inactivite_jours`), `stale_observation` (a `raw` read older than `v3.raw_max_age_seconds`),
`cross_rate_lag` (for `hour`/`day`, recorded on the ETH/USD reference file), `eth_leg_unavailable`, `no_observation` (nothing at or before T; for Chainlink, nothing in the
phase the proxy served), `no_swaps_in_window` (windowed granularities, after R1 expansion), `missing_columns`,
`dataset_missing`, `dataset_empty` (the CSV has a header and no data row: `eth/crvusd_weth_curve.csv` today, so
the ETH level 2 cannot answer). The diagnostics go to the top-level `warnings` and, when there is a confidence
block, to its `warnings` too (they explain a provisional score or a `C = null` after a fallback to Chainlink).

The provenance of a V3 response also carries:

* `source_event` (raw point reads): the on-chain event behind the price, `tx_hash`, `log_index`,
  `block_number` for a swap, `phase` and `aggregator_round` for a Chainlink answer, with
  `rows_at_same_timestamp` and the `tie_break_rule` applied (`first_swap_of_block`, `latest_round_of_active_phase`,
  or `first_csv_row` in legacy mode); `eth_usd_leg_event` is the ETH/USD point read of a cross-rate;
* `dataset_version` (as `X-Dataset-Version`) and `dataset_files`, the version of each file read for the answer;
  `GET /v3/datasets/versions/{version}` resolves it later;
* `confidence_inputs`: the inputs of every confidence score, enough to recompute the index from the record alone
  (next section);
* `config_sha256`: the fingerprint of every parameter V3 read, the one `GET /v3/config` publishes;
* `code_commit` and `code_dirty`: the Git commit of the API code checked out when the service started, and whether
  `app/` or `config/` then had uncommitted changes (`true`: the commit does not describe the running code exactly;
  commit before restarting the service). `GET /v3/ready` shows both.

`confidence.parameters` adds the parameters V2 did not list: `coh_delta_tol_used` (the tolerance of the asset),
`seuil_TVL_min_usd`, `tvl_score_mode`, `tvl_log_min_usd`, `tvl_log_ref_usd`, `min_swaps_for_stat_score`,
`s_stat_floor`. The parity tools remove all these additions with `strip_v3_diagnostics` before comparing.

#### Recomputing the confidence index from the provenance

Since 2026-11-14, `provenance.confidence_inputs` records, for each sub-score, the values it was computed from, the
parameters it used and the rule it applied, so that a third party can recompute S_stat, S_liq, S_coh, S_peg, C and
`fragility_flag` from the record alone. Before, the response gave the sub-scores and the parameters but not their
inputs: the median and MAD of S_stat, the Chainlink round of S_coh and the TVL and slippage of S_liq could only be
found again by re-running the selection on the data. The block is `null` when there is no confidence index (level 3
or 4, or `include_confidence=false`). Column names are those of the source CSV files.

| Block | What it records |
|---|---|
| `s_stat` | reference file (the pool itself for a direct price, the Chainlink feed for a cross-rate) and its columns; window `[T − 7 d, T)` and, for a Chainlink reference, the phases the proxy served in it (`served_phases`); `n_observations`, `median` (`sorted(prices)[n // 2]`), `mad`; the price tested (`price_raw_in_quote`), `z_score`, `sigma_mad`; `rule`: `mad_z_score`, `insufficient_data_floor` (fewer than `min_observations`: the `floor`) or `mad_zero` (value 1) |
| `s_liq` | one entry per leg (`pool`, or `token_leg` and `eth_usd_leg` for a cross-rate): the row scored, identified by block number and log index (the latest swap at or before T, also for `minute`/`hour`/`day` prices), its TVL as read (`tvl_raw`, `tvl_unit`), the ETH/USD price that converts a TVL in ETH (`eth_usd_price_for_tvl`, the ETH/USD leg's as-of row, not its VWMP), the TVL scored, the slippage and its column, S_TVL, S_slip, the leg value; `rule`: `single_leg`, `geometric_mean_of_legs`, `token_leg_only`, `eth_usd_leg_only` or `unavailable`; the TVL score parameters and `slip_max` |
| `s_coh` | the Chainlink round (`phase`, `aggregator_round`, `global_round_id`, publication time, `answer`, proxy address), the price compared (`price_neutralized_usd`), `delta`, `delta_tol` |
| `s_peg` | the round of the quote currency's USD feed, the peg, `peg_tol` |
| `composition` | `mode`, `weights`, `C`, `fragility_c_threshold`, `fragility_flag` |

The OpenAPI description of the service (`GET /openapi.json`, rendered at `/docs`) documents every field of the
provenance record with its type, its unit, its possible values and an example: schemas `ProvenanceV3`,
`ConfidenceInputsV3`, `SStatInputsV3`, `SLiqInputsV3`, `SLiqLegV3`, `SCohInputsV3`, `SPegInputsV3`, `CompositionV3`,
`ChainlinkRoundV3`, `RowRefV3`, `ServedPhaseV3`, `SourceEventV3` and `RejectedCandidate`. Without a running service:
`python -c "import json; from app.main import app; print(json.dumps(app.openapi()))"`.

`global_round_id` is `phase << 64 | aggregator_round` (a decimal string: 80 bits exceed what JavaScript reads
exactly), the round id the feed's proxy uses: `getRoundData(global_round_id)` on `proxy_address` returns the round
on-chain, without the OpenPrice data. The S_coh block of ETH `hour` at 2024-08-05T12:00Z (abridged):

```json
"s_coh": {"rule": "deviation", "phase_rule": "active_phase_at_t",
  "chainlink_round": {"file": "eth/chainlink_eth_usd.csv", "proxy_address": "0x5f4ec3df9cbd43714fe2740f5e3616155c5b8419",
                      "phase": 6, "aggregator_round": 20846, "global_round_id": "110680464442257330542",
                      "timestamp": "2024-08-05T11:55:47Z", "answer": 2290.1129},
  "price_compared": 2243.626507979825, "price_compared_field": "price_neutralized_usd",
  "delta": 0.020298733752460465, "delta_tol": 0.0125, "value": 0.07157231165748451}
```

Before this block, S_coh = 0.0716 with a 1.25 % tolerance only gave |δ| = 2.03 %, hence a Chainlink price of either
2 199.0 or 2 290.1. Two points the record makes explicit: S_stat tests the price in the quote currency
(`price_tested_field: price_raw_in_quote`) while S_coh compares the peg-neutralized price, and the TVL and slippage
scored come from the as-of row at T, not from the swaps of the VWMP window.

`tools/verify_confidence.py` is the check a third party can run. It reads a response (JSON object, array or JSON
lines, or `-` for stdin), recomputes every score with the formulas of the API, checks that each score applies the rule
the record states, and compares the results with the record, the confidence block and the prices and parameters of
the response. It needs only the Python standard library and none of the API's code. With `--data DIR` (the dataset
CSV files; needs the `duckdb` and `pytz` packages) it also checks the inputs against the data: the count, median and MAD of the S_stat window,
each Chainlink round, and each row whose TVL and slippage were scored (values, and that it is the latest one at or
before T under the tie-break rule the record names).

```bash
curl -s "http://127.0.0.1:8000/v3/prices/ETH/at?timestamp=2024-08-05T12:00:00Z&granularity=hour" > eth.json
python tools/verify_confidence.py eth.json                                  # the record alone
python tools/verify_confidence.py --data ~/openprice/datasets eth.json      # and the CSV files
# OK  ETH 2024-08-05T12:00:00Z hour: 50/50 checks, C 0.387554747854
```

On the 245 golden requests, the 233 that have an index recompute exactly (Python gives the same bits; another
language may differ in the last bits of `exp` and `log`, hence a relative tolerance of 1e-12); the 12 others are
levels 3 and 4. 22 of them, one per asset and granularity plus two stress dates, also pass `--data` against the CSV
files (3 min, most of it reading the 13.8 GB ETH/USDC file). The record changes no number: the 245 responses are
identical to those of the previous code apart from the four new fields. It adds about 1 to 1.5 ms to a point request
with provenance (serialising the block) and nothing without it. Responses of an earlier API version, including those
of the re-evaluation of thesis chapter 9 (commit 8e21942), do not have these fields.

### Ranges: pagination and latency

* Bounds: a `raw` series and `/compare` cover `start <= t < end` (`end` excluded); a `minute|hour|day` series has
  the grid points `start + k × step <= end` (both bounds included). So `start = end` gives one grid point but an
  empty `raw` series. `end` before `start` is a 422 (V1/V2 return an empty list, which reads as "no data"). Any date
  from year 1 to 9999 is accepted: before the asset's first observation the points are level `4` `pre_genesis`,
  after the server time `future_timestamp`.
* `limit` defaults to 1 000 points (hard cap 10 000). One day of ETH swaps is several thousand distinct
  timestamps (4 112 on 2024-03-01), and even `minute` over 24 h is 1 441 points, so a day does not fit in
  one default page.
* When the result is cut at `limit`, the response carries `X-Truncated: true` and `X-Next-Start`: repeat the
  same query with `start` set to that value. `Link: <?…>; rel="next"` gives the whole next query, relative
  to the URL you called, so it stays valid behind the gateway. The last page has `X-Truncated: false`.

```bash
curl -s -D - -o page1.json "http://127.0.0.1:8000/v3/prices/ETH?start=2024-03-01T00:00:00Z&end=2024-03-02T00:00:00Z" \
  | grep -i -E "^x-truncated|^x-next-start"
# x-truncated: true
# x-next-start: 2024-03-01T05:51:11Z      -> next page: same query with start=2024-03-01T05:51:11Z
```

* A `raw` series has one point per distinct timestamp. V1 returned one point per swap, but all the swaps
  of a timestamp get the same as-of answer (the first swap of the block), so the extra rows were identical
  copies (35 % of the ETH/USDC rows on 2024-03-01, 37 % over 2024). It also lets each page start exactly
  where the previous one stopped. `/compare` pages never split rounds that share a timestamp.
* Prefer `hour` (or `minute` over a few hours) when a coarser series is enough: 25 hourly points take ~0.3 s.
* Ranges and `/compare` read the per-point lookups of all their timestamps in bulk (`app/v3/batch.py`,
  `v3.batch_ranges`): the as-of row of each candidate file with its 24 h volume, the ETH/USD, Chainlink and peg
  as-of rows, the swaps of small VWMP windows and the S_stat windows of the smaller series come from one query per
  file (an ASOF JOIN of all the timestamps) instead of one query per point. The engine is the same, so each point
  equals `/prices/{asset}/at` at that timestamp: 1 754 points of 13 ranges compared field by field, and a permanent
  test on real data. Measured against one query per point: `/compare` COMP over a week 4.0 → 1.6 s, AAVE `hour`
  over 7 days with confidence and provenance 4.0 → 1.6 s, COMP `raw` over 3 days 3.2 → 1.3 s, LINK `hour` with
  confidence 0.8 → 0.4 s; ETH (S_stat windows of ~100 000 swaps, still one query per point) about unchanged. A file
  is read in bulk only when that costs less than one query per point (at most 2 000 expected rows per timestamp: daily
  points on the ETH/USDC pool, ~10 000 swaps apart, stay point by point). For
  that, the 24 h volume of the zombie rule is summed as exact decimals (10 decimal places), which does not depend
  on the order of the additions; legacy mode keeps the float sum of V1/V2 and computes ranges point by point.

### Chainlink aggregator phases

A Chainlink feed is read through a proxy contract that points to one aggregator at a time, its *phase*. When
Chainlink replaces the aggregator, the proxy moves to the next phase, but the new aggregator publishes for days or
weeks before the switch and the old one often keeps publishing after it. The extraction stores the rounds of every
phase without saying which one the proxy served, so "the latest round at or before T" can be a round no consumer
of the feed ever received. The switch times are read on-chain: `phaseId()` of the proxy never decreases, so a
binary search over blocks finds the first block of each phase (about 25 `eth_call`, done once; the sync then
checks each feed once per run). For ETH/USD the proxy moved to phases 2 to 7 on 2020-08-06, 2020-10-07,
2021-04-06, 2021-05-17, 2023-05-08 and 2024-09-24; for phases 3 to 7 that was 6 to 62 days after the new
aggregator's first round in the CSV.

Measured on an hourly grid over each feed's history (2026-09-24), the round that V1/V2 read was not from the
served phase for 3.7 % of the hours for ETH, 1.6 % for LINK and UNI, 2.1 % for AAVE, 1.5 % for COMP, 7.5 % for
USDC/USD and 4.8 % for USDT/USD, with a gap of 1 to 13 bp at the median and up to about 1 % at p99 (35 % at worst
for COMP). The served phase is sometimes missing from the CSV (ETH phase 2, 2020-08-06 to 2020-10-07, and a few
days at the start of the LINK, AAVE and COMP files): V3 then says there is no Chainlink round rather than using
one the proxy did not serve.
Among rounds of the served phase sharing a timestamp, the latest round wins (what the proxy returned).

The sync reads the switches through the node URL in `$OPENPRICE_RPC_URL` (`v3.rpc_url_env`), which is never
written to a file of the repository or of the store; the API itself never calls the node. Every call carries a
`User-Agent` (several public providers answer HTTP 403 without one), and a call refused for its rate (HTTP 429,
502, 503, 504 or a JSON-RPC rate-limit error) is retried up to 8 times, after the node's `Retry-After` or after 1, 2,
4... s (30 s at most).

Without a node, the switches can be taken from a published table instead (no RPC call):

```bash
curl -fsSO https://fair.deepmining.ch/versions/a87252328cd8246d/table_des_phases_chainlink.csv
.venv/bin/python -m app.v3.sync --strict \
  --phase-table table_des_phases_chainlink.csv \
  --phase-table-sha256 36ff68b9284eb5323c2f6af9205854f95e3a4afd759a680037fcf322e473fb5a \
  --phase-table-checked-at 2026-11-01T20:30:35Z
```

The table has one row per switch (dataset file, proxy, phase, first block, UTC time of that block). The one
published with the data version `a87252328cd8246d` names the columns `fichier, proxy, phase, premier_bloc,
horodatage_utc` and lists 40 switches of the 7 feeds; `2026-11-01T20:30:35Z` is the last on-chain check recorded in
that version's manifest. The sync refuses a file whose SHA-256 is not the one given,
a feed whose proxy differs from the data, phases that are not 1, 2, ... in time order, and a switch after
`--phase-table-checked-at`, the chain time up to which the table is known complete: it becomes the feed's
`verified_ts`, as after an on-chain check, so a Chainlink read after it carries `chainlink_phase_unverified`. The
switches enter the data version (`file_version`) exactly as when they are read on-chain; the check time does not.

### How the store works

* `python -m app.v3.sync` converts each CSV to canonical, time-sorted Parquet segments under
  `v3.parquet_root` (default `~/openprice/parquet`; never inside the datasets directory) and writes
  `manifest.json` atomically. The CSV row number is kept (`rn`), so the CSV order (which V1/V2 relied on
  for ties) can still be replayed. The store format is versioned (`schema_version` 2 since 2026-09-24); a sync
  finding an older one rebuilds every file (about 6 min), and the running API keeps answering meanwhile.
* Every CSV line is accounted for (`quality` in `GET /v3/datasets`): physical lines, rows read, lines dropped by
  the tolerant reader (e.g. longer than 100 KB), structural anomalies found by a strict RFC 4180 pass, unreadable
  timestamps (a header repeated mid-file), unreadable prices (the row is skipped, as V1/V2 did), other cells that
  could not be converted (kept as NULL) and duplicates removed. On 2026-09-24 every counter is 0 for the 31 files;
  a run that finds an anomaly writes a warning to the journal.
* It is incremental: only bytes appended since the last run are read, after checking what was already consumed
  (header, last 64 KB, one 4 KB sample every 256 MB); a rewritten header, truncated or rewritten file triggers a
  rebuild of that dataset only. `--verify` (weekly timer in `deploy/`) also compares a full SHA-256 of the consumed
  bytes. A partially written last line is never consumed. It is safe to run while the extraction containers
  append to the CSVs (see `deploy/`).
* Every published manifest is kept in `history/<version>.json.gz`, and `sync_log.jsonl` records each rebuild,
  append and Chainlink phase switch with its reason and the resulting version.
* The API reads each dataset from a native DuckDB copy of its segments (`native-<hash>.duckdb` next to them, one
  table in (ts, rn) order, `v3.native_store`), written by the sync after each data change (about 25 s for all 31
  files, 7.5 s for the ETH/USDC pool; 2.1 GB). DuckDB reads its own format 2 to 3 times faster than Parquet: a
  point request with confidence and provenance went from 56 to 26 ms (ETH), 47 to 23 ms (LINK), 104 to 43 ms
  (AAVE), and 3 workers from 64 to about 100 uncached requests per second. The copy is named after the data it was
  made from and attached read-only by every API worker; a missing or stale copy, or `native_store: false`, reads
  the Parquet segments, which stay the reference (versions, history, quality). 300 random point requests and 20
  ranges gave the same responses from both. Each worker caches the blocks it reads up to
  `v3.duckdb_memory_limit` (1 GB).
* The API polls the manifest (`v3.manifest_poll_seconds`) and reloads it without restart; the LRU cache key
  includes the dataset version, so it can never serve a stale price after a sync.
* Range endpoints read the per-point lookups of all their timestamps in bulk (see
  [Ranges](#ranges-pagination-and-latency)) and compute the rest in parallel (`v3.batch_workers`, 6 threads).

## Installation

```bash
# Install uv if needed
curl -LsSf https://astral.sh/uv/install.sh | sh

# Create virtualenv and install dependencies
uv venv .venv --python 3.11
uv pip install -e ".[dev]"
```

`requirements-lock.txt` lists the exact versions the service ran with when the re-evaluation of thesis chapter 9 was
made (Python 3.11.2, DuckDB 1.5.2, FastAPI 0.136.1, Pydantic 2.13.4). To reproduce that environment:

```bash
uv venv .venv --python 3.11
uv pip install -r requirements-lock.txt
uv pip install -e . --no-deps
```

`pytz` is a real dependency although the code never imports it: DuckDB needs it to hand a `TIMESTAMPTZ` value to
Python, and fails with `Required module 'pytz' failed to import` without it.

## Dataset path

Place your CSV files under `~/openprice/datasets/`. The path is configurable in `config/openprice.yaml`:

```yaml
paths:
  datasets_root: "~/openprice/datasets"
```

## Changing thresholds and weights

Edit `config/openprice.yaml`. All methodological parameters are there:

```yaml
thresholds:
  seuil_TVL_min_usd: 100000         # Pool TVL below this → zombie
  seuil_vol_min_usd_24h: 10000      # 24h volume below this → zombie
  fenetre_inactivite_jours: 30      # Days with no activity → zombie
  sigma_mad: 3.5                    # MAD sensitivity for S_stat
  slip_max: 0.005                   # Max reference slippage for S_liq
  cross_rate_max_lag_seconds: 3600  # Max lag between 0b cross-rate legs

confidence_weights:
  w_stat: 0.3333333333
  w_liq: 0.3333333333
  w_coh: 0.3333333334

scoring:
  tvl_score_mode: "log_memoire"          # or "linear_to_threshold" or "binary_threshold"
  tvl_log_min_usd: 10000                 # S_TVL = 0 at this TVL (log_memoire mode)
  tvl_log_ref_usd: 1000000              # S_TVL = 1 at this TVL (log_memoire mode)
```

The effective config is always visible at `GET /v1/config`.

## Starting the API

```bash
.venv/bin/uvicorn app.main:app --reload
```

The API is then available at `http://127.0.0.1:8000`.

Interactive documentation (Swagger UI): `http://127.0.0.1:8000/docs`

Alternative docs (ReDoc): `http://127.0.0.1:8000/redoc`

## Web interface

A self-contained, dependency-free web UI ships in `interface-api/index.html`
(a single static HTML file). The running API serves it directly:

```
http://127.0.0.1:8000/ui
```

It lets you, without writing any `curl`:

- pick an asset, granularity (`raw`/`minute`/`hour`/`day`) and timestamp, and
  switch between **V1**, **V2** and **V3** of the API (the info bubble next to the
  version selector explains the differences: V3 answers the V2 schema from the
  fast engine described below, in ~0.03 s instead of 3 to 40 s). With V3 selected, the
  **Source** / **Branch** options that V3 refuses (HTTP 422: `dex` with level 3,
  `chainlink` with a DEX level) are disabled;
- read the price with its branch level and `data_status` (colour-coded:
  *observé* / *reconstruit* / *rejeté* / *repli oracle*);
- see the confidence gauge with the S_stat / S_liq / S_coh sub-scores (and the
  V2 `S_peg`, fragility flag and qualitative level when present);
- expand a **Provenance** panel showing files used, calculation path, leg
  timestamps, the full temporal-provenance block (window bounds, R1 expansion
  step, raw/valid/filtered swap counts) and the reference block `b_ref(T)`; with
  V3, also the on-chain event behind a point price, the rejected sources and the
  versions of the data, the parameters (`config_sha256`) and the code;
- with V3, expand an **Index recomputation** panel: the inputs of each sub-score
  (`provenance.confidence_inputs`), each formula with its numbers, and C
  recomputed in the browser from the record alone, compared with the served
  value. A button downloads the response as JSON, for `tools/verify_confidence.py`.

The API URL field picks its default from where the page is served:

- served by the API at `/ui` (e.g. the internal link): that same API, no key needed;
- anywhere else (GitHub Pages, or opened as a local file `file://…/index.html`): the
  Deep Mining gateway, `https://gateway.deepmining.ch/prices`, which requires an API key.

The field stays editable, e.g. `http://127.0.0.1:8000` for a local instance. A page
served over `https` cannot call a plain-`http` API (the browser blocks it), `localhost`
excepted.

### Public explorer (GitHub Pages)

The same file is published at **https://openprice-explorer.deepmining.ch/** (custom
domain of the GitHub Pages site; https://deepmining-lab.github.io/openprice-api/ redirects
to it) by `.github/workflows/pages.yml`, on every push to `main` that changes
`interface-api/` (only that folder is published). One-time setup: *Settings → Pages →
Build and deployment → Source: GitHub Actions*.

That page calls the API through the gateway, so it needs a gateway API key. During the
test phase, keys are given on request through the contact page of the OpenPrice site,
https://fair.deepmining.ch/contact (the **Request a key** link of the page opens it):

- paste it in the **API key** field; the status dot then reads `ok`, `key required`
  (401) or `invalid key` (403);
- the key is sent only in the `X-API-Key` header, never in a URL;
- it is kept in `sessionStorage` (forgotten when the tab is closed), or in
  `localStorage` when **Remember on this device** is ticked.

Through the gateway, V1/V2 computations are rate-limited (10 per minute per key, 3 in
progress across all users): prefer V3. The page relies on the gateway's CORS headers
(`Access-Control-Allow-Origin: *`, `X-API-Key` allowed by the preflight).

## Running tests

```bash
.venv/bin/python -m pytest tests/ -q
```

## API endpoints

### Health

```bash
curl http://127.0.0.1:8000/health
```

```json
{"status": "ok", "api": "OpenPrice API"}
```

### Effective configuration

```bash
curl http://127.0.0.1:8000/v1/config
```

Returns all active thresholds, weights, paths, and API version.

### Supported assets

```bash
curl http://127.0.0.1:8000/v1/assets
```

```json
{
  "assets": [
    {"asset": "ETH", "roles": ["chainlink", "level_0a_direct_stable", "eth_usd_reference", "level_2_amm"]},
    {"asset": "LINK", "roles": ["chainlink", "level_0a_direct_stable", "level_0b_cross_rate"]},
    ...
  ]
}
```

### Dataset files and existence check

```bash
curl http://127.0.0.1:8000/v1/datasets
```

```json
{
  "datasets_root": "/home/user/openprice/datasets",
  "files": [
    {"asset": "LINK", "path": "link/chainlink_link_usd.csv", "exists": true, "role": "chainlink"},
    {"asset": "LINK", "path": "link/link_usdc_uniswap_v3_03.csv", "exists": true, "role": "level_0a_direct_stable"}
  ]
}
```

### CSV schema for an asset

```bash
curl "http://127.0.0.1:8000/v1/datasets/schema?asset=LINK"
```

```json
{
  "asset": "LINK",
  "files": [
    {
      "file": "link/link_usdc_uniswap_v3_03.csv",
      "raw_columns": ["timestamp", "price_usdc_per_link", "pool_tvl_at_block", "slip_10k"],
      "canonical_mapping": {
        "timestamp": "timestamp",
        "price_usdc_per_link": "price_usd",
        "pool_tvl_at_block": "tvl_usd",
        "slip_10k": "slippage"
      },
      "warnings": []
    }
  ]
}
```

### Price at a timestamp

```bash
curl "http://127.0.0.1:8000/v1/prices/LINK/at?timestamp=2024-01-01T00:00:00Z&include_confidence=true&include_provenance=true"
```

```json
{
  "asset": "LINK",
  "timestamp_requested": "2024-01-01T00:00:00Z",
  "timestamp_observed": "2023-12-31T23:58:00Z",
  "price_usd": 14.82,
  "branch_level": "0a",
  "branch_label": "direct_stable",
  "data_status": "observed",
  "granularity": "raw",
  "swap_count": null,
  "window_seconds": null,
  "unavailable_reason": null,
  "confidence": { ... },
  "provenance": { ... },
  "warnings": []
}
```

Optional query parameters:

| Parameter | Values | Default | Description |
|-----------|--------|---------|-------------|
| `granularity` | `raw`, `minute`, `hour`, `day` | `raw` | Price calculation mode (see below) |
| `source` | `auto`, `dex`, `chainlink` | `auto` | Restrict source type |
| `branch` | `auto`, `0a`, `0b`, `2`, `3`, `4` | `auto` | Force a specific branch level |
| `include_confidence` | `true`, `false` | `true` | Include S_stat, S_liq, S_coh |
| `include_provenance` | `true`, `false` | `true` | Include files used and calculation path |

When no reliable source is found:

```json
{
  "price_usd": null,
  "branch_level": "4",
  "branch_label": "unavailable",
  "data_status": "unavailable",
  "unavailable_reason": "no_observation_in_window"
}
```

### Price range

```bash
# Raw timestamps from the source CSV
curl "http://127.0.0.1:8000/v1/prices/UNI?start=2021-09-01&end=2021-09-02&limit=100"

# One VWMP point per hour
curl "http://127.0.0.1:8000/v1/prices/LINK?start=2024-01-01&end=2024-01-31&granularity=hour&limit=500"

# One VWMP point per day with confidence scores
curl "http://127.0.0.1:8000/v1/prices/LINK?start=2024-01-01&end=2024-01-31&granularity=day&include_confidence=true"
```

With `granularity=raw` (default), timestamps come from the winning source CSV with no synthetic resampling. With `minute`, `hour`, or `day`, the API generates evenly-spaced timestamps from `start` to `end` and computes a VWMP at each point.

### Confidence only

```bash
curl "http://127.0.0.1:8000/v1/confidence/LINK/at?timestamp=2024-01-01T00:00:00Z"
```

```json
{
  "score": 0.84,
  "S_stat": 0.91,
  "S_liq": 0.78,
  "S_coh": 0.87,
  "coherence_mode": null,
  "weights": {"w_stat": 0.3333333333, "w_liq": 0.3333333333, "w_coh": 0.3333333334},
  "parameters": {
    "seuil_TVL_min_usd": 100000,
    "seuil_vol_min_usd_24h": 10000,
    "fenetre_inactivite_jours": 30,
    "sigma_mad": 3.5,
    "slip_max": 0.005
  },
  "warnings": []
}
```

### Provenance only

```bash
curl "http://127.0.0.1:8000/v1/provenance/LINK/at?timestamp=2024-01-01T00:00:00Z"
```

```json
{
  "files_used": ["link/link_weth_uniswap_v3_03.csv", "eth/eth_usdc_uniswap_v3_005.csv"],
  "branch_level": "0b",
  "branch_label": "cross_rate",
  "calculation_path": [
    "LINK/WETH leg",
    "WETH/USD leg",
    "LINK/USD = LINK/WETH * WETH/USD"
  ],
  "token_leg_timestamp": "2024-01-01T00:00:00Z",
  "eth_usd_leg_timestamp": "2023-12-31T23:57:00Z",
  "cross_rate_lag_seconds": 180.0,
  "expansion_step": 0,
  "window_seconds": null,
  "window_bound_policy": null,
  "reference_block_number": 18913456,
  "reference_block_timestamp": "2024-01-01T00:00:00Z",
  "parameters": {
    "seuil_TVL_min_usd": 100000,
    "seuil_vol_min_usd_24h": 10000,
    "fenetre_inactivite_jours": 30
  },
  "warnings": []
}
```

### DEX vs Chainlink comparison

```bash
curl "http://127.0.0.1:8000/v1/compare/LINK?start=2024-01-01&end=2024-01-07&limit=200"
```

```json
[
  {
    "timestamp": "2024-01-01T00:00:00Z",
    "dex_price_usd": 14.82,
    "chainlink_price_usd": 14.79,
    "deviation": 0.00203,
    "dex_branch": "0a",
    "warnings": []
  }
]
```

The `deviation` field is `|DEX − CL| / CL` and corresponds directly to the `δ(T)` used in the S_coh formula.

## Design principles

- **No database**: CSVs are queried directly by DuckDB at request time.
- **No import step**: The API reads files as-is from the configured path.
- **Explicit uncertainty**: Missing data returns `price_usd: null` and `data_status: "unavailable"`, never an invented value.
- **Full provenance**: Every price exposes which files were used, the calculation path, and all active parameters.
- **Configurable**: All thresholds and weights live in `config/openprice.yaml` and take effect immediately on restart.
- **Auditable warnings**: Every viability check that cannot be evaluated (missing column) produces a structured warning instead of silently passing or failing.

## License and citation

`SPDX-License-Identifier: MIT` for the code, `SPDX-License-Identifier: CC-BY-SA-4.0` for the documentation and the
data files.

- **Code** (`app/`, `tools/`, `tests/`, `config/`, `deploy/`, `interface-api/`): MIT License, see [`LICENSE`](LICENSE).
- **Documentation and data files** (this README, `tests/golden/*.jsonl`, `tests/golden/*.json`): Creative Commons
  Attribution-ShareAlike 4.0 International (CC BY-SA 4.0), see [`LICENSES/CC-BY-SA-4.0.txt`](LICENSES/CC-BY-SA-4.0.txt).
- **On-chain datasets** read by the API: published separately at <https://fair.deepmining.ch/> under CC BY-SA 4.0
  (extraction code: <https://github.com/DeepMining-Lab/Open_Price_Infra>).

CC BY-SA 4.0 lets you share and adapt these works, including for commercial purposes, as long as you give appropriate
credit and distribute your adaptations under the same license.

If you use these data, directly or through the API, please cite the FairOnChain article:

> N. Tovanich, M. I. Sas, C. Lebrun, M. Thadthapong, W. J. Knottenbelt, A. Gaudinat and M. Mattavelli,
> "SoK: Unified Blockchain Data Structure", in *2025 7th International Conference on Blockchain Computing and
> Applications (BCCA)*, IEEE, 2025, pp. 310–325, doi:[10.1109/BCCA66705.2025.11229695](https://doi.org/10.1109/BCCA66705.2025.11229695).

To cite the software, use [`CITATION.cff`](CITATION.cff) (GitHub shows it as "Cite this repository").

Until December 2026, the documentation and the data files were published under CC BY 4.0; that grant remains valid for
the copies obtained under it. Versions of this repository up to commit `27e9d66` were distributed under CC BY 4.0 as a
whole (`LICENSE.txt`); that grant remains valid for those versions.
