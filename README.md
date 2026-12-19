# Lakehouse

This repository contains the Dagster asset code and configuration for the homelab lakehouse. [Edge_GitOps](https://github.com/bibAtWork/Edge_GitOps) deploys it with Flux into the `lakehouse` Kubernetes namespace. Dagster orchestrates assets, CloudNativePG stores run metadata, and SeaweedFS provides the `lakehouse-data` S3 bucket for datasets. The `sample_bronze_data` asset writes a CSV to `s3://lakehouse-data/bronze/sample_data.csv`.

The daily real-estate pipeline consumes records already produced by the real-estate screener:

- **Bronze**: `screener_bronze` pages the screener's read-only BI export, including its stored descriptions and detail-success timestamps, and archives the source records unchanged in `bronze/screener/date=YYYY-MM-DD/listings.jsonl`.
- **LLM enrichment**: Silver queues one copy of each unfinished canonical description in SeaweedFS. A serial worker reads consecutive byte ranges of at most 100 descriptions each. It rechecks the cache before calling Gemini. Quota and time limits pause the batch. Other failures move the batch behind the remaining work. Two rotating files keep the previous queue readable during publication. Run Silver once before the first worker run or after changing the model or schema.
- **Silver**: `screener_silver` groups listings and records their match evidence. It normalizes state prefixes, postcodes, street spellings and house-number suffixes. Silver also reads validated enrichment results from the cache and preserves the portal-derived values. Canonical properties, source identities and evidence are stored in `silver/screener/date=YYYY-MM-DD/properties.json`.
- **Gold**: `screener_gold` stores aggregate KPI objects in `gold/screener/date=YYYY-MM-DD/kpis.json` and `gold/screener/current.json`, and publishes daily aggregate samples to VictoriaMetrics for Grafana. The BI objects include deduplicated asking-price-per-m² means and medians by first-seen month and three-digit postcode, quarterly postcode cohorts, and the number of newly seen properties in the last 24 hours. A 365-day asking-house-price mean includes only properties with a known house type; its count is published alongside it. Historical cohorts cover properties retained by the current screener export; they are not a complete record of removed listings or completed sales. No property address or URL is used as a metric label.

The regional BI baskets use PLZ3 as an approximation: Reutlingen `727`, Tübingen `720`, and Stuttgarter Speckgürtel `707`–`715`. They are not administrative district boundaries. Each basket publishes monthly and quarterly median asking price per m² and the underlying property count.

Silver keeps the original asking price and living area and adds `price_per_sqm_quality` with a status, reason, and calculated EUR/m² value. For ordinary residential price-per-m² comparisons, a plausible observation needs at least 20 m² of living area and a ratio from €500 to €20,000/m² (inclusive). Smaller areas, nonpositive values, and ratios outside that band are flagged rather than deleted. Missing price or area is marked `insufficient_data`. Gold price-per-m² averages and medians use only plausible observations and publish the excluded count; listing and price totals still include flagged rows. These bounds are data-quality heuristics, not assertions that an unusual property is impossible.

`screener_bronze_refresh` archives the screener at 03:00 UTC. `screener_llm_refresh` fills the enrichment cache hourly at :15 UTC. `screener_bi_refresh` builds Silver and Gold at 04:00 UTC; later LLM results enter the next daily BI snapshot. The screener remains the sole property-site collector. The lakehouse keeps dated snapshots so BI history does not depend on the metrics retention window.

Silver records a stable `property_id` on each inventory property and keeps each portal's own
price-change timeline in `offers`. The next live run reuses IDs from the latest live Silver
snapshot. A split leaves the previous ID with the original source listing.

### Silver deduplication rules

| Match | Evidence required |
|---|---|
| House at a full address | Same normalized postcode, town, street and house number. Living area must agree within 2%. Plot area may be missing, and known plot areas must agree within 2%. |
| House across portals with a missing number | Same five-digit postcode, living area and plot area within 2%, and one reciprocal candidate across portals. |
| Reposted house on the same portal | Same five-digit postcode and construction year, plus an identical normalized description with at least 45 distinct words. All reposts must agree pairwise within 2% on living area and plot area. Explicit project or model-house wording blocks the group. Room count is unused by this rule. |
| Apartment | Same full address and explicit unit number, living area within 2%, and consistent floor when known. |
| Other or unclassified listing | Same asking price and either a logical address match or three matching fields among title, living area, plot area, town/postcode, and construction year. A prior property link can also carry across prices when full addresses and living areas agree within 2%. |

The tolerance includes the boundary and uses the smaller value as the reference. All members
of a proposed group are checked for conflicting known address or property details. A repost
bucket can link more than two ads, but the whole bucket stays separate under the repost rule
if any pair exceeds the tolerance. For example, 120, 121 and 122 m² can match. A group of
120, 122 and 124 m² fails the check between the smallest and largest. The house and apartment
rules accept different asking prices and retain each source offer independently.

Silver seeds its address registry from earlier retained Bronze snapshots. It uses a consistent
older address from the same source listing for matching when the current postcode and town
agree. Recovered addresses stay in the internal registry and leave the current listing text intact.

Gold uses the last known positive price of the most recently seen priced offer for each
property, preferring currently tracked sources over manual-import-only sources. The chosen
source listing and price observation timestamp are recorded in Silver. Price changes come from
screener observations, including a return to a previous price. Replaying a Bronze archive that
predates the price export labels its available prices as `bronze_snapshot` observations.

To recover missed runs, execute `python -m lakehouse.assets.screener_backfill FIRST LAST` in the Dagster daemon environment with the first and last UTC dates in `YYYY-MM-DD` form. Review the dry-run listing, then use `--apply` to write the dated objects and publish the historical samples at each Bronze archive timestamp. Reconstructed snapshots record their Bronze source and omit historical LLM outcomes. The live publication timestamp and current Gold object are reserved for the scheduled pipeline.

Use `python -m lakehouse.assets.screener_backfill FIRST LAST --compare` for a read-only replay.
It compares v5 and v6 on identical Bronze records without Gemini, carries identities across
the selected days, and reports changes to KPI counts and regional price-per-square-metre
medians. Compare the largest published group with its candidate groups and review the sampled
accepted and different-price matches in the screener. The report includes only internal IDs
and aggregate evidence. An older archive without exact price events can test daily snapshot
behavior. It cannot verify price changes that took place between those snapshots.

Silver can fill `property_type`, `build_year`, `living_area_m2`, `plot_area_m2`, `rooms`,
`energy_class`, `end_energy_consumption_kwh_m2a`, `primary_energy_carrier`, and explicit
property-address fields. The property type uses `detached_house`, `semi_detached_house`,
`multi_family_house`, `terraced_house`, or `apartment`. The energy-consumption field is
the stated kWh/(m²·a) figure, not demand or a total annual kWh figure. Title and asking
price remain Screener values. Deduplication runs before LLM enrichment, so uncertain
model claims cannot merge properties.

Any nonempty description is sent to Google's Gemini API when no completed result exists for its text, model and schema version.
The model response is validated against exact quotes in that description; model JSON
shape alone does not establish factual correctness. Successful results are cached by
description SHA-256, model and schema version in SeaweedFS, avoiding repeat API calls
for unchanged text. A completed response with no accepted facts is cached too; a failed or rate-limited response is never cached and is retried on a later LLM run. Silver marks completed rows even when no new fields were accepted. `SCREENER_LLM_MAX_NEW_CALLS` optionally caps new descriptions per run.
Each run visits each queued batch at most once. The worker stops requesting work
60 seconds before the next scheduled Dagster job, including Bronze and BI.
Late starts use the original scheduled time. The serial run coordinator prevents
overlap even if shutdown is delayed. SCREENER_LLM_MAX_SECONDS can shorten the
work window. Dagster monitors the run with a one-hour safety limit.
Gemini requests start at least five seconds apart. HTTP 429 retries respect RetryInfo
and numeric Retry-After, with a 60-second fallback and up to four attempts in total.
Each retry waits at most 300 seconds inside the job. A longer provider delay or
one reaching the work deadline ends the run and preserves the cooldown in the queue.
An explicit daily quota pauses the queue until midnight Pacific time, including
across Silver refreshes. An unclassified 429 never implies a daily limit.
VictoriaMetrics receives per-run aggregate counts under lakehouse_screener_enrichment_*
including distinct pending descriptions and quota reasons. Existing manifests
gain progress totals on the next Silver publication. Unfinished work remains queued. Silver
preserves their source fields and publishes the snapshot. Its `llm_cache_pending_properties` count shows how many canonical descriptions still lack a completed result. The `llm_enrichment.status=completed` marker in Silver records the model, schema version and description SHA-256, including successful responses with zero accepted fields; a changed description becomes eligible again. Dagster LLM-run metadata reports successful calls, cache hits, failed calls and skips.
Other API failures retry on a later LLM run; missing credentials fail that run while Silver remains available. The cache and Silver evidence
contain quoted property text and share the `lakehouse-data` bucket's access controls.

The `src/spark` and `src/dbt` directories contain exploratory examples for future pipelines.

## Local testing

Docker Compose starts the upstream Dagster image, PostgreSQL, and SeaweedFS with a local `lakehouse-data` bucket. It mounts the Dagster source and configuration from this checkout. The S3 API and Dagster UI listen on localhost; Compose uses development-only credentials from `env.example` by default. Copy that file to `.env` to override the credentials or host ports. Renovate's Docker Compose manager tracks the upstream image references in `compose.yaml`.

```sh
docker compose up -d --wait
docker compose exec dagster-daemon dagster asset materialize -m lakehouse --select sample_bronze_data
```

Open Dagster at <http://localhost:3333>. Stop the stack with `docker compose down`; use `docker compose down -v` to discard its local database and S3 data.

Set `SCREENER_API_URL` in `.env` when testing the real-estate assets against a local screener. The default is `http://host.docker.internal:3000`. `VM_IMPORT_URL` is optional locally; the cluster sets it to VictoriaMetrics' import endpoint. Run `python -m unittest discover -s tests` to check the matching rules without a running cluster.
For local LLM materialization, set `GEMINI_API_KEY` in `.env`; the cluster reads the
SOPS-encrypted `google-gemini-api-key` Secret from its own namespace. Do not commit
the key or a decrypted Secret. The optional `SCREENER_LLM_MODEL` setting defaults to
`gemini-3.5-flash-lite`.

## Source delivery

The cluster uses the upstream `dagster/dagster-k8s` image. Flux reads this repository at a commit pinned in Edge_GitOps and builds the two ConfigMaps declared by `kustomization.yaml`. Kubernetes mounts those ConfigMaps as the Dagster code location and instance configuration.

To add an asset, edit `src/dagster/assets` and list its file under `lakehouse-code` in `kustomization.yaml`. After merging it here, update the source commit pin in Edge_GitOps. Reloader restarts Dagster when the ConfigMap changes. Renovate tracks the upstream Dagster image tag in Edge_GitOps.

## Operational checks

```sh
kubectl -n lakehouse get pods,svc
kubectl -n lakehouse get cluster lakehouse-pg
kubectl -n lakehouse logs deployment/lakehouse-dagster -c web
kubectl -n lakehouse logs deployment/lakehouse-dagster -c daemon
```

Dagster is served through the cluster Gateway with Keycloak OIDC and OPA authorization. An encrypted Secret in Edge_GitOps supplies the SeaweedFS credential; CloudNativePG manages the PostgreSQL application credential in a Kubernetes Secret.
# Market KPI provenance

The 12-month average asking **house** price uses deduplicated current and
manually imported listing history with a first-seen date inside the last 365
days. Imported rows without an LLM classification enter this KPI only when
their title explicitly identifies a house; ambiguous titles and apartments
remain excluded. The Gold KPI includes both groups, while active-inventory
counts still exclude manual imports.
