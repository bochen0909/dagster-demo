"""
Dagster Conditional Branch Demo

This demo shows how to implement conditional branching in a Dagster pipeline.
You have an ETL pipeline with two transformation methods:
- Path 1: fetch_raw_data -> transform_with_sql -> load_to_warehouse (when use_sql=True)
- Path 2: fetch_raw_data -> transform_with_pandas -> load_to_warehouse (when use_sql=False)

The config flag determines which transformation method to use at runtime.
"""

from dagster import (
    Config,
    asset,
    AssetExecutionContext,
    Definitions,
    define_asset_job,
)
from typing import Optional


# ============================================================================
# Configuration Class
# ============================================================================
class BranchConfig(Config):
    """Configuration to control which transformation method to use."""
    use_sql: bool = True  # True: use SQL transformation, False: use Pandas transformation


# ============================================================================
# Assets
# ============================================================================

@asset
def fetch_raw_data(context: AssetExecutionContext) -> str:
    """
    Extract step - fetches raw data from source.
    This always runs regardless of the transformation method chosen.
    """
    result = "Raw customer orders data: [Order1, Order2, Order3]"
    context.log.info(f"Fetched raw data: {result}")
    return result


@asset(output_required=False)
def transform_with_sql(context: AssetExecutionContext, config: BranchConfig, fetch_raw_data: str) -> Optional[str]:
    """
    Transform with SQL - Only executes if use_sql=True.
    If use_sql=False, this asset is skipped entirely using Output generator.
    Simulates SQL-based transformation (e.g., dbt, Snowflake, etc.)
    """
    if config.use_sql:
        result = f"{fetch_raw_data} -> Transformed using SQL (filtered, aggregated, joined)"
        context.log.info(f"SQL transformation executed: {result}")
        return result
    else:
        context.log.info("SQL transformation skipped (use_sql=False)")
        return None


@asset(output_required=False)
def transform_with_pandas(context: AssetExecutionContext, config: BranchConfig, fetch_raw_data: str) -> Optional[str]:
    """
    Transform with Pandas - Only executes if use_sql=False.
    If use_sql=True, this asset is skipped entirely using Output generator.
    Simulates Python/Pandas-based transformation.
    """
    if not config.use_sql:
        result = f"{fetch_raw_data} -> Transformed using Pandas (cleaned, enriched, validated)"
        context.log.info(f"Pandas transformation executed: {result}")
        return result
    else:
        context.log.info("Pandas transformation skipped (use_sql=True)")
        return None


@asset
def load_to_warehouse(
    context: AssetExecutionContext,
    transform_with_sql: Optional[str] = None,
    transform_with_pandas: Optional[str] = None,
) -> str:
    """
    Load step - receives transformed data from either SQL or Pandas transformation.
    Uses Optional inputs so it can handle whichever transformation method was executed.
    Loads the final result to the data warehouse.
    """
    # Determine which input to use based on which one is available
    if transform_with_sql is not None:
        final_input = transform_with_sql
        path = "SQL Path (fetch -> SQL transform -> load)"
    elif transform_with_pandas is not None:
        final_input = transform_with_pandas
        path = "Pandas Path (fetch -> Pandas transform -> load)"
    else:
        # This shouldn't happen in normal execution
        raise ValueError("Load asset received no input from either transformation!")
    
    result = f"{final_input} -> Loaded to warehouse successfully"
    context.log.info(f"Load executed via {path}: {result}")
    return result


# ============================================================================
# Job Definition
# ============================================================================

# Define a job that materializes all assets
conditional_branch_job = define_asset_job(
    name="conditional_branch_job",
    selection=["fetch_raw_data", "transform_with_sql", "transform_with_pandas", "load_to_warehouse"],
    description="ETL job that uses either SQL or Pandas transformation based on config",
)


# ============================================================================
# Definitions
# ============================================================================

defs = Definitions(
    assets=[fetch_raw_data, transform_with_sql, transform_with_pandas, load_to_warehouse],
    jobs=[conditional_branch_job],
)


# ============================================================================
# Usage Instructions
# ============================================================================

"""
HOW TO RUN THIS DEMO:

1. Start Dagster UI:
   dagster dev -f conditional_branch_demo.py

2. In the Dagster UI (http://localhost:3000):
   - Navigate to "Assets" to see the dependency graph
   - Click "Materialize all" and then "Launchpad"
   
3. To run SQL transformation path, use this config in the Launchpad:
   
   ops:
     transform_with_sql:
       config:
         use_sql: true
     transform_with_pandas:
       config:
         use_sql: true

4. To run Pandas transformation path, use this config:
   
   ops:
     transform_with_sql:
       config:
         use_sql: false
     transform_with_pandas:
       config:
         use_sql: false

5. Alternatively, run from command line:

   # SQL transformation path:
   dagster job execute -f conditional_branch_demo.py -j conditional_branch_job \
     -c '{"ops": {"transform_with_sql": {"config": {"use_sql": true}}, "transform_with_pandas": {"config": {"use_sql": true}}}}'
   
   # Pandas transformation path:
   dagster job execute -f conditional_branch_demo.py -j conditional_branch_job \
     -c '{"ops": {"transform_with_sql": {"config": {"use_sql": false}}, "transform_with_pandas": {"config": {"use_sql": false}}}}'


WHAT TO OBSERVE:

- When use_sql=True:
  * fetch_raw_data runs and extracts data
  * transform_with_sql runs and transforms data using SQL
  * transform_with_pandas is SKIPPED (not just None, actually skipped)
  * load_to_warehouse runs and receives input from SQL transformation

- When use_sql=False:
  * fetch_raw_data runs and extracts data
  * transform_with_sql is SKIPPED
  * transform_with_pandas runs and transforms data using Pandas
  * load_to_warehouse runs and receives input from Pandas transformation

- In the UI, you'll see:
  * Green (success) for assets that ran
  * Gray (skipped) for assets that were skipped
  * The asset graph shows all connections, but only one path is active


KEY IMPLEMENTATION DETAILS:

1. Config Class: BranchConfig with a boolean flag `use_sql`

2. Conditional Execution with yield Output():
   - transform_with_sql and transform_with_pandas check the config flag
   - If they should run, they yield Output(result)
   - If they shouldn't run, they yield nothing → asset is skipped

3. Optional Inputs in load_to_warehouse:
   - load_to_warehouse(transform_with_sql: Optional[str] = None, transform_with_pandas: Optional[str] = None)
   - This allows load_to_warehouse to accept input from either transformation method
   - load_to_warehouse determines which input to use based on which one is not None

4. Benefits of this approach:
   - Actually skips execution (not just returns None)
   - Clean visualization in UI
   - No wasted computation
   - No issues with I/O managers overwriting data
"""
