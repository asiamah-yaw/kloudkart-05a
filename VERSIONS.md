# Versions and environment

Every figure in this repo was produced on the machine and versions below. Each value is copied from the output of the command beside it, not typed from memory.

## Lab machine

| Item | Value | Command that printed it | Recorded |
|---|---|---|---|
| Machine name | AMALITECH-PC-GHA-10605 | `hostname` | 2026-12-14 |
| WSL | Ubuntu, WSL version 2 | `wsl -l -v` | 2026-12-14 |
| Docker | 29.10.1, build c48360f | `docker --version` | 2026-12-14 |
| Docker Compose | v5.8.1 | `docker compose version` | 2026-12-14 |
| CPUs and memory available to Docker | 8 CPUs, 16,653,115,392 bytes | `docker info --format "CPUs={{.NCPU}} Memory={{.MemTotal}}"` | 2026-12-14 |
| Git (host) | 2.56.0.windows.4 | `git --version` | 2026-12-14 |
| Python (host, only for the token command in README setup step 3) | 3.15.2 | `python --version` | 2026-12-14 |
| Operating system | Microsoft Windows 11 Business | `(Get-CimInstance Win32_OperatingSystem).Caption` | 2026-12-15 |

## Inside the containers

Recorded after the first `docker compose up -d`. The course material refers to Spark 4.1.3 and Java 17; the image provided with the lab runs Spark 4.1.2 and Java 21, and every figure in this repo comes from these versions.

| Item | Value | Command that printed it | Recorded |
|---|---|---|---|
| Image | quay.io/jupyter/pyspark-notebook:2026-07-13 (image ID edec05f88e1e, 6.99 GB, linux/amd64) | `docker compose images` | 2026-12-14 |
| Spark | 4.1.2 (Scala 2.13.17) | `docker compose exec spark spark-submit --version` | 2026-12-14 |
| Iceberg runtime | iceberg-spark-runtime-4.1_2.13-1.11.0.jar | `docker compose exec spark ls /opt/iceberg` | 2026-12-14 |
| Python (container) | 3.13.14 | `docker compose exec spark python --version` | 2026-12-14 |
| Java (container) | OpenJDK 21.0.11 | `docker compose exec spark java -version` | 2026-12-14 |
| PYTHONPATH before any override | not set (`SPARK_HOME=/usr/local/spark`) | `docker compose exec spark printenv PYTHONPATH SPARK_HOME` | 2026-12-14 |
| Limits Docker enforces on spark | 4 CPUs (NanoCpus=4000000000), 6 GiB memory (6442450944 bytes), no swap (MemorySwap equals Memory) | `docker inspect kloudkart-05a-spark-1 --format "NanoCpus={{.HostConfig.NanoCpus}} Memory={{.HostConfig.Memory}} MemorySwap={{.HostConfig.MemorySwap}}"` | 2026-12-14 |

## Packages added for the single-machine comparison and the promotion page

The pandas container runs Python 3.13.14 with pandas 2.2.3 and pyarrow 24.0.0, as printed by every Pandas baseline report (for example [work/reports/pandas_baseline_scale_0.02.txt](work/reports/pandas_baseline_scale_0.02.txt)). Two packages are added for this repo's own work. Each is installed into its own folder under `work/.deps/` (ignored by Git), so the image and the lab's files stay unchanged, and each is used only by the scripts that put that folder on `PYTHONPATH`.

| Package | Version | Used by | Install command |
|---|---|---|---|
| DuckDB | 1.5.6 | the single-machine rebuild (`work/single_machine/`, `work/jobs/duckdb_rebuild.py`, `work/jobs/measure_duckdb.py`) | `docker compose --profile baseline run --rm --entrypoint pip pandas install --target /home/jovyan/work/.deps/duckdb-1.5.6 -r /home/jovyan/work/single_machine/requirements.txt` (declared in [work/single_machine/requirements.txt](work/single_machine/requirements.txt); DuckDB needs no other package. Reports made before that file existed print the same install as `duckdb==1.5.6`) |
| Streamlit | 1.68.0 | the promotion page (`work/app/promotion_page.py`) | `docker compose --profile baseline run --rm --entrypoint pip pandas install --quiet --target /home/jovyan/work/.deps/streamlit-1.68.0 -r /home/jovyan/work/app/requirements.txt` |

Notes on the Streamlit folder:

- **Direct and transitive.** The page imports three of the 34 packages itself: `streamlit`, `pandas` and `altair` (see the imports at the top of [work/app/promotion_page.py](work/app/promotion_page.py)). The other 31 are transitive: Streamlit needs them, the page does not import them. All 34 are pinned with `==`, so an install always gets the same versions (E-077). DuckDB has no dependencies of its own.
- **It brings its own pandas and numpy.** pip installs Streamlit's dependencies into the same folder: 34 packages with Streamlit itself, listed with their versions in [work/app/requirements.txt](work/app/requirements.txt), including pandas 3.1.2, numpy 2.5.5 and altair 6.4.0. With that folder on `PYTHONPATH`, the page runs on pandas 3.1.2, not the container's 2.2.3. Nothing else uses this folder.
- **The install prints a warning that numba needs an older numpy.** numba belongs to the container's own packages; the page does not use it, and the newer numpy is only seen by the page. The warning does not affect the page.
- **It must start with `--global.developmentMode false`.** Installed outside the usual package folder, Streamlit starts in development mode and answers "Not Found". The full start command is in the page's header and in README section F; the other settings are in `work/app/.streamlit/config.toml`.

## Container limits

Set by the lab's `docker-compose.yml` and never changed.

| Service | CPUs | Memory | Swap |
|---|---|---|---|
| spark | 4 | 6 GiB (compose `mem_limit: 6g`) | none (`memswap_limit` equals `mem_limit`) |
| pandas (baseline) | 2 | 2 GiB | none |
| spark-history | 1 | 1 GiB | not set |

## Lab bundle as delivered

These files are kept byte-for-byte as downloaded from Evalu8 (see `.gitattributes`). The only change is the bundle's `README.md`, renamed to `LAB_README.md` so this repo's own README can sit at the top. Check any file with `Get-FileHash -Algorithm SHA256 <file>` (Windows) or `sha256sum <file>` (Linux/macOS).

| File | SHA-256 |
|---|---|
| docker-compose.yml | 3D0AA190F139B2904A82C1AC2DDE9F2D1AA4E5BE727904AE58C4DA0B285A32FA |
| spark-defaults.conf | B03F5F106342284361F02B0ECC29A2D6403CA48438F91D48AE2895CFDEAE141F |
| generate_history.py | 0489B111093E4CECA694946CA010969D58FB60AFAFC6F776F1FA2FD71F5A4F54 |
| analyst_promo_report.py | 6E170A2E0BF41E1FFF274D9102215FC526182DB073A7D3F401762AE308F1A705 |
| .env.example | 160C68EF9E0403CF7E87BA4FBAEC18BECFA64BBBE34990284E3F736BC3A01935 |
| LAB_README.md | 2BC3903BFD657FD53BAC06BD6803C4A820A46425ABC7A72BDE2768F3A3D496FD |
