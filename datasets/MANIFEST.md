# Dataset manifest (research archive)

Files collected for path + seconds research. Publish into `datasets/paths/` and `datasets/seconds/` (or GitHub Release assets) as storage allows.

### Coverage (path)

Unique markets (windows) in **path**: **~12 600**  
Of which **BTC 5m ≈ 7 000**, **BTC 15m ≈ 3 200** (plus ETH/SOL/XRP in some dumps).

| size (bytes) | sha256-16 | file |
|-------------:|-----------|------|
| 42413983 | e7d0c53298e9ec0f | btc_seconds_2026-10-01_2026-10-27.parquet |
| 42413983 | e7d0c53298e9ec0f | btc_seconds_2026-10-01_2026-10-27-2.parquet *(duplicate content)* |
| 27437855 | 3cdfa69c0c2345e3 | btc_seconds_2026-10-13_2026-10-29.parquet |
| 21344430 | 835ec2c082b96d8e | btc_seconds_2026-10-27_2026-11-09.parquet |
| 23315852 | c20e327dc9024440 | btc_seconds_2026-10-27_2026-11-10.parquet |
| 24759845 | 065a32b438a6f94e | btc_seconds_2026-10-27_2026-11-12.parquet |
| 24759845 | 065a32b438a6f94e | btc_seconds_2026-10-27_2026-11-12-2.parquet *(duplicate content)* |
| 10729812 | 0db5589bf793891b | btc_seconds_2026-11-11_2026-11-16.parquet |
| 18717234 | 64e0cc2a6906fdab | rozi_path.jsonl |
| 8414044 | 3579aa89606957d4 | rozi15_path.jsonl |
| 15432228 | 096e5185261347d3 | rozi15s_path.jsonl |
| 17379946 | ebbeb1ff27679afa | rozi15s_path-2.jsonl |
| 21946613 | 36d72457271042e2 | rozi15s_path-3.jsonl |
| 8174275 | 6b3af3077bb52c5c | comeback_path.jsonl |
| 8174275 | 6b3af3077bb52c5c | comeback_path-2.jsonl *(duplicate content)* |
| 4338517 | 0d85eec774843708 | comeback_path (1).jsonl |
| 37349217 | bc47119c1bfce686 | lotto01_probe.jsonl |

Deduplicate by hash before publishing. Prefer `rozi15s_path-3.jsonl` as the longest 15m path set when available.

**Upload note:** binaries are too large for casual API commits; use `git lfs` or a GitHub **Release** named e.g. `datasets-2026-11` and keep this manifest in sync.

### `paths/path.zip` after the winner correction (2026-12-27)

These hashes replace the ones above for the same file names. See [README.md](README.md) for what changed.

| size (bytes) | sha256-16 | file |
|-------------:|-----------|------|
| 7092687 | 45e5694adfab1127 | path.zip |
| 18735587 | 0d4df2b78e42d34a | rozi_path.jsonl |
| 17223906 | 8611e45677d4477c | rozi5_path.jsonl |
| 3961982 | 7a347da67609da33 | rozi5s_path.jsonl *(unchanged)* |
| 8421102 | 22d00e59719ab904 | rozi15_path.jsonl |
| 21946613 | 36d72457271042e2 | rozi15s_path.jsonl *(unchanged)* |
| 11105670 | 18c0639039419ef5 | comeback_path.jsonl |
| 4338732 | a26d19fe8eda9947 | comeback_path (1).jsonl |

### Additional July 2026 pre-TWAP archive

The following four ZIP archives were added under `datasets/paths/`. Market counts and descriptive statistics are documented in [`datasets/README.md`](README.md) and [`datasets/paths/SOURCE.md`](paths/SOURCE.md).

| size (bytes) | file | markets | timeframe / asset |
|-------------:|------|--------:|-------------------|
| 14,481,382 | `btc_5m__.zip` | 809 | BTC 5m |
| 9,176,404 | `btc_15m__.zip` | 679 | BTC 15m |
| 6,363,011 | `eth_5m__.zip` | 809 | ETH 5m |
| 10,088,732 | `eth_15m.zip` | 270 | ETH 15m |

**Total: 2,567 markets** (1,618 5m and 949 15m), July 6–19, 2026. All four datasets predate the August 7, 2026 switch to 60-second TWAP resolution. The nested `eth_5m__.zip` inside `eth_15m.zip` is byte-for-byte identical to the separately listed `eth_5m__.zip` and is a duplicate, not additional coverage.
