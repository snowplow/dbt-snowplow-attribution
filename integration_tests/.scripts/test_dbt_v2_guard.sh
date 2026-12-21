#!/usr/bin/env bash
set -euo pipefail

# Verifies snowplow_attribution's snowplow_utils.check_dbt_v2_support() registration, hook ordering,
# grant hook, zero dbt1506 warnings, and runtime warehouse / Databricks catalog checks on dbt v2
# (Fusion) without requiring warehouse credentials or mutating caller's target/ directory.
DBT_BIN="${DBT_BIN:-dbt}"
SKIP_DEPS="${SKIP_DEPS:-false}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INTEGRATION_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$INTEGRATION_DIR"

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

cat <<'EOF' > "$TMP_DIR/profiles.yml"
integration_tests:
  target: snowflake_valid
  outputs:
    postgres_unsupported:
      type: postgres
      host: localhost
      user: dummy_user
      pass: dummy_pass
      port: 5432
      dbname: dummy_db
      schema: dummy_schema
      threads: 1

    redshift_valid:
      type: redshift
      host: localhost
      user: dummy_user
      pass: dummy_pass
      port: 5439
      dbname: dummy_db
      schema: dummy_schema
      threads: 1

    databricks_hive_default:
      type: databricks
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_hive_explicit:
      type: databricks
      catalog: hive_metastore
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_hive_mixed_case:
      type: databricks
      catalog: "  HIVE_METASTORE  "
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_spark_catalog:
      type: databricks
      catalog: spark_catalog
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_uc:
      type: databricks
      catalog: unity_dest_catalog
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    snowflake_valid:
      type: snowflake
      account: dummy_account
      user: dummy_user
      password: dummy_password
      role: dummy_role
      database: dummy_db
      warehouse: dummy_wh
      schema: dummy_schema
      threads: 1

    bigquery_valid:
      type: bigquery
      method: oauth
      project: dummy_project
      location: US
      schema: dummy_schema
      threads: 1
EOF

if [ "$SKIP_DEPS" != "true" ]; then
  "$DBT_BIN" deps --profiles-dir "$TMP_DIR"
  PARSE_PROJECT_DIR="$INTEGRATION_DIR"
else
  # Fusion 2.x auto-resolves packages.yml on parse when package-lock.yml is absent.
  # Mirror integration_tests without packages.yml so pre-staged dbt_packages/ are used as-is.
  PARSE_PROJECT_DIR="$TMP_DIR/parse_project"
  mkdir -p "$PARSE_PROJECT_DIR/dbt_packages"
  for item in models macros data tests dbt_project.yml; do
    if [ -e "$INTEGRATION_DIR/$item" ]; then
      ln -s "$INTEGRATION_DIR/$item" "$PARSE_PROJECT_DIR/$item"
    fi
  done
  for pkg in "$INTEGRATION_DIR"/dbt_packages/*; do
    if [ -e "$pkg" ]; then
      pkg_name="$(basename "$pkg")"
      pkg_target="$(cd "$pkg" && pwd -P)"
      ln -s "$pkg_target" "$PARSE_PROJECT_DIR/dbt_packages/$pkg_name"
    fi
  done
fi

GUARD_HOOK_FILE="$TMP_DIR/guard_hook.jinja"

for parse_target in snowflake_valid bigquery_valid databricks_uc redshift_valid postgres_unsupported; do
  echo "=== Guard test: parse, hook registration/order, grant hook & zero dbt1506 ($parse_target) ==="
  PARSE_TARGET="$TMP_DIR/target_parse_$parse_target"
  exp_flag="false"
  cat_env=""
  if [ "$parse_target" = "postgres_unsupported" ]; then
    exp_flag="true"
  elif [ "$parse_target" = "databricks_uc" ]; then
    cat_env="unity_source_catalog"
  fi

  set +e
  PARSE_OUT=$(DATABRICKS_TEST_CATALOG="$cat_env" DBT_ALLOW_EXPERIMENTAL_ADAPTERS="$exp_flag" "$DBT_BIN" parse --project-dir "$PARSE_PROJECT_DIR" --profiles-dir "$TMP_DIR" --target-path "$PARSE_TARGET" --target "$parse_target" 2>&1)
  PARSE_STATUS=$?
  set -e

  if [ "$PARSE_STATUS" -ne 0 ]; then
    echo "FAIL [dbt parse ($parse_target)]: exited $PARSE_STATUS"
    echo "$PARSE_OUT"
    exit 1
  fi

  if [[ "$PARSE_OUT" == *"dbt1506"* ]]; then
    echo "FAIL [dbt1506 check ($parse_target)]: found macro schema validation warning:"
    echo "$PARSE_OUT"
    exit 1
  fi

  python3 - "$PARSE_TARGET/manifest.json" "$parse_target" "$GUARD_HOOK_FILE" <<'PY'
import json, pathlib, sys

manifest = json.loads(pathlib.Path(sys.argv[1]).read_text())
target_name = sys.argv[2]
guard_hook_path = pathlib.Path(sys.argv[3])
nodes = manifest.get("nodes", {})

prefix = "operation.snowplow_attribution.snowplow_attribution-on-run-start-"
on_run_start_ops = sorted(
    (
        (int(key.removeprefix(prefix)), key, node)
        for key, node in nodes.items()
        if key.startswith(prefix)
    ),
    key=lambda item: item[0],
)
assert len(on_run_start_ops) == 3, (
    f"Expected 3 snowplow_attribution on-run-start hooks, found {len(on_run_start_ops)}: "
    f"{[(i, k, n.get('raw_code')) for i, k, n in on_run_start_ops]}"
)

expected_order = [
    "license_check",
    "snowplow_utils.check_dbt_v2_support",
    "create_udfs",
]
for idx, expected_token in enumerate(expected_order):
    hook_idx, unique_id, node = on_run_start_ops[idx]
    raw_code = node.get("raw_code") or ""
    assert expected_token in raw_code, (
        f"Expected hook index {idx} ({unique_id}) to call '{expected_token}', got: {raw_code!r}"
    )

guard_node = on_run_start_ops[1][2]
guard_raw_code = guard_node.get("raw_code") or ""
assert "package_name='snowplow_attribution'" in guard_raw_code, (
    f"Expected guard hook to pass package_name='snowplow_attribution', got: {guard_raw_code!r}"
)
assert "manifest_relation=ref('snowplow_attribution_incremental_manifest')" in guard_raw_code, (
    f"Expected guard hook to pass manifest_relation=ref('snowplow_attribution_incremental_manifest'), got: {guard_raw_code!r}"
)
assert "source_catalog=var('snowplow__databricks_catalog', 'hive_metastore')" in guard_raw_code, (
    f"Expected guard hook to pass source_catalog=var('snowplow__databricks_catalog', 'hive_metastore'), got: {guard_raw_code!r}"
)
guard_deps = guard_node.get("depends_on", {}).get("nodes", [])
assert "model.snowplow_attribution.snowplow_attribution_incremental_manifest" in guard_deps, (
    f"Expected manifest model in guard hook depends_on.nodes, got: {guard_deps}"
)

if not guard_hook_path.exists():
    guard_hook_path.write_text(guard_raw_code)

end_prefix = "operation.snowplow_attribution.snowplow_attribution-on-run-end-"
on_run_end_ops = [
    node.get("raw_code") or ""
    for key, node in nodes.items()
    if key.startswith(end_prefix)
]
assert any(
    "snowplow__grant_schema_usage" in code and "snowplow__grant_schemas" in code
    for code in on_run_end_ops
), f"Expected on-run-end grant hook to honor both snowplow__grant_schema_usage and snowplow__grant_schemas, got: {on_run_end_ops}"

if target_name == "databricks_uc":
    sources = manifest.get("sources", {})
    for src_key in (
        "source.snowplow_attribution.derived.snowplow_unified_conversions",
        "source.snowplow_attribution.derived.snowplow_unified_views",
        "source.snowplow_unified.atomic.events",
    ):
        src_node = sources.get(src_key)
        assert src_node is not None, f"Missing expected source {src_key} in manifest"
        assert src_node.get("database") == "unity_source_catalog", (
            f"Expected {src_key} database='unity_source_catalog', got {src_node.get('database')!r}"
        )

print(f"PASS [hook order, grant hook & zero dbt1506 ({target_name})]: " + " -> ".join(expected_order))
PY
done

# Build a temporary runner project that wraps the exact on-run-start guard hook expression from
# snowplow_attribution/dbt_project.yml into a run-operation macro so we can exercise it directly
# without warehouse credentials or mutating integration_tests/.
make_guard_project() {
  local project_dir="$1"
  local extra_model_block="${2:-}"

  mkdir -p "$project_dir/dbt_packages" "$project_dir/guard_macros"
  for item in models macros data tests; do
    if [ -e "$INTEGRATION_DIR/$item" ]; then
      ln -s "$INTEGRATION_DIR/$item" "$project_dir/$item"
    fi
  done
  for pkg in "$INTEGRATION_DIR"/dbt_packages/*; do
    if [ -e "$pkg" ]; then
      pkg_name="$(basename "$pkg")"
      pkg_target="$(cd "$pkg" && pwd -P)"
      ln -s "$pkg_target" "$project_dir/dbt_packages/$pkg_name"
    fi
  done

  python3 - "$INTEGRATION_DIR/dbt_project.yml" "$project_dir/dbt_project.yml" "$extra_model_block" <<'PY'
import pathlib, sys

src, dst, block = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), sys.argv[3]
text = src.read_text()

macro_anchor = 'macro-paths: ["macros"]'
assert text.count(macro_anchor) == 1, f"Expected unique macro-paths anchor in {src}"
updated = text.replace(macro_anchor, 'macro-paths: ["macros", "guard_macros"]', 1)

if block:
    model_anchor = "  snowplow_attribution:\n    optional_reporting:\n"
    assert updated.count(model_anchor) == 1, f"Expected unique snowplow_attribution models anchor in {src}"
    updated = updated.replace(model_anchor, "  snowplow_attribution:\n" + block + "\n    optional_reporting:\n", 1)

dst.write_text(updated)
PY

  python3 - "$GUARD_HOOK_FILE" "$project_dir/guard_macros/run_attribution_v2_guard.sql" <<'PY'
import pathlib, sys

hook_expr = pathlib.Path(sys.argv[1]).read_text().strip()
macro_sql = (
    "{% macro run_attribution_v2_guard() %}\n"
    f"  {hook_expr}\n"
    "{% endmacro %}\n"
)
pathlib.Path(sys.argv[2]).write_text(macro_sql)
PY
}

BASE_GUARD_PROJECT="$TMP_DIR/guard_base"
make_guard_project "$BASE_GUARD_PROJECT"

CASE_NUM=0

assert_fails_with() {
  local label="$1"
  local target_name="$2"
  local catalog_env="$3"
  local experimental_env="$4"
  local expected_substring="$5"
  local project_dir="${6:-$BASE_GUARD_PROJECT}"

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"

  echo "=== Guard test (expect fail): $label ==="
  set +e
  output=$(DATABRICKS_TEST_CATALOG="$catalog_env" DBT_ALLOW_EXPERIMENTAL_ADAPTERS="$experimental_env" "$DBT_BIN" run-operation run_attribution_v2_guard --project-dir "$project_dir" --profiles-dir "$TMP_DIR" --target-path "$target_dir" --target "$target_name" 2>&1)
  status=$?
  set -e

  if [ "$status" -eq 0 ]; then
    echo "FAIL [$label]: expected guard to fail, but it exited 0"
    echo "$output"
    exit 1
  fi

  if [[ "$output" != *"$expected_substring"* ]]; then
    echo "FAIL [$label]: expected error containing: $expected_substring"
    echo "Actual output:"
    echo "$output"
    exit 1
  fi

  echo "PASS [$label]"
}

assert_passes() {
  local label="$1"
  local target_name="$2"
  local catalog_env="$3"
  local project_dir="${4:-$BASE_GUARD_PROJECT}"

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"

  echo "=== Guard test (expect pass): $label ==="
  set +e
  output=$(DATABRICKS_TEST_CATALOG="$catalog_env" DBT_ALLOW_EXPERIMENTAL_ADAPTERS="false" "$DBT_BIN" run-operation run_attribution_v2_guard --project-dir "$project_dir" --profiles-dir "$TMP_DIR" --target-path "$target_dir" --target "$target_name" 2>&1)
  status=$?
  set -e

  if [ "$status" -ne 0 ]; then
    echo "FAIL [$label]: expected guard to pass, exited $status"
    echo "$output"
    exit 1
  fi

  echo "PASS [$label]"
}

assert_fails_with \
  "Postgres unsupported on dbt v2 (with experimental adapter enabled)" \
  "postgres_unsupported" \
  "" \
  "true" \
  "Snowplow Error: dbt v2 (Fusion) is not currently supported by snowplow_attribution on 'postgres'. Supported warehouses on dbt v2 are Snowflake, BigQuery, Databricks (Unity Catalog only), and Redshift."

assert_fails_with \
  "Databricks omitted target catalog with valid UC source" \
  "databricks_hive_default" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_attribution"

assert_fails_with \
  "Databricks explicit hive_metastore target with UC source" \
  "databricks_hive_explicit" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_attribution"

assert_fails_with \
  "Databricks mixed-case/whitespace HIVE_METASTORE target with UC source" \
  "databricks_hive_mixed_case" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_attribution"

assert_fails_with \
  "Databricks spark_catalog target with UC source" \
  "databricks_spark_catalog" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_attribution"

assert_fails_with \
  "Databricks UC target with default/unset source catalog" \
  "databricks_uc" \
  "" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_attribution"

assert_fails_with \
  "Databricks UC target with hive_metastore source" \
  "databricks_uc" \
  "hive_metastore" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_attribution"

assert_fails_with \
  "Databricks UC target with spark_catalog source" \
  "databricks_uc" \
  "spark_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_attribution"

assert_fails_with \
  "Databricks UC target with literal none source" \
  "databricks_uc" \
  "none" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_attribution"

# Model-level +database override routing manifest to hive_metastore despite valid UC profile & UC source
make_guard_project "$TMP_DIR/override_hive_manifest" \
"    manifest:
      +database: hive_metastore"

assert_fails_with \
  "Databricks UC profile + UC source with +database: hive_metastore on manifest" \
  "databricks_uc" \
  "unity_source_catalog" \
  "false" \
  "snowplow_attribution_incremental_manifest (hive_metastore)" \
  "$TMP_DIR/override_hive_manifest"

# Model-level +database override routing paths_to_conversion to spark_catalog despite valid UC profile & UC source
make_guard_project "$TMP_DIR/override_spark_paths" \
"    snowplow_attribution_paths_to_conversion:
      +database: spark_catalog"

assert_fails_with \
  "Databricks UC profile + UC source with +database: spark_catalog on paths_to_conversion" \
  "databricks_uc" \
  "unity_source_catalog" \
  "false" \
  "snowplow_attribution_paths_to_conversion (spark_catalog)" \
  "$TMP_DIR/override_spark_paths"

assert_passes \
  "Databricks UC target with distinct UC source" \
  "databricks_uc" \
  "unity_source_catalog"

assert_passes \
  "Databricks UC target with identical UC source" \
  "databricks_uc" \
  "unity_dest_catalog"

assert_passes \
  "Snowflake supported on dbt v2" \
  "snowflake_valid" \
  ""

assert_passes \
  "BigQuery supported on dbt v2" \
  "bigquery_valid" \
  ""

assert_passes \
  "Redshift supported on dbt v2 (DBT_ALLOW_EXPERIMENTAL_ADAPTERS=false)" \
  "redshift_valid" \
  ""

echo "All snowplow_attribution dbt v2 guard checks passed."
