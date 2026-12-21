#!/bin/bash

# Expected input:
# -d (database) target database for dbt

while getopts 'd:' opt
do
  case $opt in
    d) DATABASE=$OPTARG
  esac
done

declare -a ATTRIBUTION_MODELS_TO_TEST=("last_touch" "shapley")
declare -a SUPPORTED_DATABASES=("bigquery" "databricks" "snowflake" "redshift" "spark_iceberg")

# set to lower case
DATABASE="$(echo "$DATABASE" | tr '[:upper:]' '[:lower:]')"

if [[ $DATABASE == "all" ]]; then
  DATABASES=( "${SUPPORTED_DATABASES[@]}" )
else
  DATABASES=($DATABASE)
fi

if [[ "${REQUIRE_V1_BOOTSTRAP:-false}" == "true" ]]; then
  if [[ -z "${DBT_INITIAL_RUN:-}" || ! -x "${DBT_INITIAL_RUN}" ]]; then
    echo "ERROR: REQUIRE_V1_BOOTSTRAP=true but DBT_INITIAL_RUN is unset or not executable."
    exit 1
  fi
  initial_version=$("${DBT_INITIAL_RUN}" --version 2>&1 || true)
  if ! echo "$initial_version" | grep -Eq "installed:[[:space:]]*1\." || echo "$initial_version" | grep -Eq "^dbt 2\."; then
    echo "ERROR: Expected DBT_INITIAL_RUN to be dbt Core 1.x, got:"
    echo "$initial_version"
    exit 1
  fi
fi

for db in "${DATABASES[@]}"; do

  echo "Snowplow Attribution integration tests: Path lookback boundaries"
  dbt run-operation test_path_lookback_start --target "$db" || exit 1

  echo "Snowplow Attribution integration tests: Seeding data"
  dbt seed --full-refresh --target "$db" || exit 1

  echo "Snowplow Attribution integration tests: Execute events_stg for unified package and the spend source"
  dbt run --select snowplow_unified_events_stg spend_source --full-refresh --target "$db" || exit 1

  if [[ $db == "redshift" ]]; then
    echo "Snowplow Attribution integration tests: Execute page_view_context_stg for Redshift only"
    dbt run --select snowplow_unified_page_view_context_stg --full-refresh --target "$db" || exit 1
  fi

  # The v2 jobs resume from manifests and derived tables built with dbt v1.
  echo "Snowplow Unified: Execute models - 1/2"
  "${DBT_INITIAL_RUN:-dbt}" run --select snowplow_unified --full-refresh --vars '{snowplow__allow_refresh: true}' --target "$db" || exit 1

  echo "Snowplow Attribution integration tests: Execute attribution models - 1/2"
  "${DBT_INITIAL_RUN:-dbt}" run --select snowplow_attribution --full-refresh --vars '{snowplow__allow_refresh: true}' --target "$db" || exit 1

  echo "Snowplow Unified: Execute models - 2/2"
  dbt run --select snowplow_unified --target "$db" || exit 1

  echo "Snowplow Attribution integration tests: Execute attribution models - 2/2"
  dbt run --select snowplow_attribution --target "$db" || exit 1

  echo "Snowplow Attribution integration tests: Execute attribution integration test models"
  dbt run --select snowplow_attribution_integration_tests --full-refresh --target "$db" || exit 1

  if [[ $db == "redshift" ]]; then
    echo "Snowplow Attribution integration tests: Execute attribution_overview for redshift only"
    dbt run --select snowplow_attribution_overview --target "$db" || exit 1
  fi

  echo "Snowplow Attribution integration tests: Test models"
  dbt test --exclude snowplow_unified --target "$db" || exit 1

  # Runs last: it rebuilds paths_to_conversion from small controlled sources, replacing the table tested above.
  echo "Snowplow Attribution integration tests: Late-arriving conversions - run 1/2 (full refresh)"
  dbt run --select late_arrival_conversions --vars '{snowplow__late_arrival_run: 1}' --target "$db" || exit 1
  dbt run --select snowplow_attribution_paths_to_conversion --full-refresh --vars '{snowplow__allow_refresh: true, snowplow__late_arrival_test: true}' --target "$db" || exit 1

  echo "Snowplow Attribution integration tests: Late-arriving conversions - run 2/2 (incremental)"
  dbt run --select late_arrival_conversions --vars '{snowplow__late_arrival_run: 2}' --target "$db" || exit 1
  dbt run --select snowplow_attribution_paths_to_conversion --vars '{snowplow__late_arrival_test: true}' --target "$db" || exit 1
  dbt run-operation test_late_arrival_paths --vars '{snowplow__late_arrival_test: true}' --target "$db" || exit 1

  echo "Snowplow Attribution integration tests: All tests passed"

done
