"""
VRP Shuttle Yards Sensor + Schedule Demo

This demo mirrors the user request from PR #1667 with four dummy jobs that
should run sequentially. Job 1 is not partitioned; jobs 2-4 are partitioned
by market. Sensors daisy-chain the jobs so that downstream jobs launch for
the same market immediately after the upstream market run succeeds.
"""

from datetime import datetime
from typing import Iterable, Optional
import random

from dagster import (
    AssetExecutionContext,
    AssetSelection,
    ConfigurableResource,
    DagsterRunStatus,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    DynamicPartitionsDefinition,
    MetadataValue,
    RunRequest,
    RunsFilter,
    RunStatusSensorContext,
    ScheduleDefinition,
    asset,
    define_asset_job,
    run_status_sensor,
)

# ACTIVE_MARKETS = ["austin", "chicago", "denver", "phoenix"]
# market_partitions = StaticPartitionsDefinition(ACTIVE_MARKETS)
market_partitions = DynamicPartitionsDefinition(name="vrp_shuttle_yards_active_markets")
default_sensor_status = DefaultSensorStatus.RUNNING
default_schedule_status = DefaultScheduleStatus.RUNNING

# Dummy SnowflakeResource ----------------------------------------------
class SnowflakeResource(ConfigurableResource):
    """Dummy Snowflake resource that returns random markets."""
    
    def execute_raw_sql(self, query: str) -> list:
        """Mock SQL execution that returns random markets."""
        all_markets = ["austin", "chicago", "denver", "phoenix", "seattle", "miami", "dallas"]
        # Randomly select 3-6 markets
        num_markets = random.randint(3, 6)
        selected_markets = random.sample(all_markets, num_markets)
        # Return as list of tuples to mimic database result
        return [(market,) for market in sorted(selected_markets)]

# Dummy assets --------------------------------------------------------------
@asset
def market_partitions_asset(
    context: AssetExecutionContext, snowflake_v2: SnowflakeResource
) -> None:
    """
    Asset to sync market partitions from database.
    """
    # Fetch current markets from database
    query = """
    SELECT BRNCH_CD
    FROM SUPPLY_CHAIN.SUPPLY_CHAIN.VIEW_ACTIVE_MARKETS_SC
    WHERE REPORTING_MKT_FLG IN ('X')
    """
    result = snowflake_v2.execute_raw_sql(query)
    current_markets = {row[0] for row in result}

    # Get existing partitions
    existing_partitions = set(
        context.instance.get_dynamic_partitions("vrp_shuttle_yards_active_markets")
    )

    # Find new markets to add
    markets_to_add = current_markets - existing_partitions

    markets_to_delete = existing_partitions - current_markets

    if markets_to_add:
        context.instance.add_dynamic_partitions(
            "vrp_shuttle_yards_active_markets", list(markets_to_add)
        )
        context.log.info(f"Added new market partitions: {markets_to_add}")
    
    if markets_to_delete:
        for market in markets_to_delete:
            context.log.info(f"Deleting market partition: {market}")
            context.instance.delete_dynamic_partition(
                "vrp_shuttle_yards_active_markets", market
            )
    
    if not markets_to_add and not markets_to_delete:
        context.log.info("No new markets to add or delete.")

    metadata = {
        "# partitions": len(current_markets),
        "# deleted partitions": len(markets_to_delete),
        "# added partitions": len(markets_to_add),
        "partitions": MetadataValue.json(list(current_markets)),
        "deleted_partitions": MetadataValue.json(list(markets_to_delete)),
        "added_partitions": MetadataValue.json(list(markets_to_add)),
    }
    context.add_asset_metadata(metadata)


@asset
def vrp_shuttle_yards_baseline_week_by_market_asset() -> str:
    """
    Non-partitioned baseline asset.
    """
    message = f"baseline complete at {datetime.utcnow().isoformat()}"
    return message


@asset(partitions_def=market_partitions)
def vrp_shuttle_yards_clustering_asset(context) -> str:
    """
    Partitioned clustering asset by market.
    """
    market = context.partition_key
    return f"clustering complete for {market} at {datetime.utcnow().isoformat()}"


@asset(partitions_def=market_partitions)
def vrp_shuttle_yards_parameter_tuning_asset(context) -> str:
    """
    Partitioned parameter tuning asset by market.
    """
    market = context.partition_key
    return f"tuning complete for {market} at {datetime.utcnow().isoformat()}"


@asset(partitions_def=market_partitions)
def vrp_shuttle_yards_vrp_asset(context) -> str:
    """
    Partitioned VRP asset by market.
    """
    market = context.partition_key
    return f"vrp execution complete for {market} at {datetime.utcnow().isoformat()}"


@asset
def vrp_shuttle_yards_final_summary_asset() -> str:
    """
    Non-partitioned final summary asset that runs after all VRP partitions complete.
    """
    message = f"final summary complete at {datetime.utcnow().isoformat()}"
    return message


# Jobs that target the assets -----------------------------------------------
vrp_shuttle_yards_baseline_week_by_market_job = define_asset_job(
    "vrp_shuttle_yards_baseline_week_by_market_job",
    selection=AssetSelection.assets(
        market_partitions_asset, vrp_shuttle_yards_baseline_week_by_market_asset
    ),
)

vrp_shuttle_yards_clustering_job = define_asset_job(
    "vrp_shuttle_yards_clustering_job",
    selection=AssetSelection.assets(vrp_shuttle_yards_clustering_asset),
)

vrp_shuttle_yards_parameter_tuning_job = define_asset_job(
    "vrp_shuttle_yards_parameter_tuning_job",
    selection=AssetSelection.assets(vrp_shuttle_yards_parameter_tuning_asset),
)

vrp_shuttle_yards_vrp_job = define_asset_job(
    "vrp_shuttle_yards_vrp_job",
    selection=AssetSelection.assets(vrp_shuttle_yards_vrp_asset),
)

vrp_shuttle_yards_final_summary_job = define_asset_job(
    "vrp_shuttle_yards_final_summary_job",
    selection=AssetSelection.assets(vrp_shuttle_yards_final_summary_asset),
)


# Schedule for Job 1 --------------------------------------------------------
baseline_daily_schedule = ScheduleDefinition(
    job=vrp_shuttle_yards_baseline_week_by_market_job,
    cron_schedule="0 6 * * *",  # every day at 6am
    execution_timezone="US/Central",
    default_status=default_schedule_status,
)


# Sensors that daisy-chain the jobs -----------------------------------------
@run_status_sensor(
    run_status=DagsterRunStatus.SUCCESS,
    monitored_jobs=[vrp_shuttle_yards_baseline_week_by_market_job],
    request_job=vrp_shuttle_yards_clustering_job,
    default_status=default_sensor_status,
)
def clustering_sensor_after_baseline(
    context: RunStatusSensorContext,
) -> Iterable[RunRequest]:
    """
    When the non-partitioned baseline job succeeds, kick off clustering for
    every market so downstream jobs can proceed market-by-market.
    """
    # Use baseline run_id as the batch identifier
    baseline_run_id = context.dagster_run.run_id
    
    # Get current market partitions
    active_markets = context.instance.get_dynamic_partitions(
        "vrp_shuttle_yards_active_markets"
    )
    
    for market in active_markets:
        yield RunRequest(
            run_key=f"clustering_{market}_{baseline_run_id}",
            partition_key=market,
            tags={
                "source_run": baseline_run_id,
                "market": market,
                "baseline_run_id": baseline_run_id,
            },
        )


@run_status_sensor(
    run_status=DagsterRunStatus.SUCCESS,
    monitored_jobs=[vrp_shuttle_yards_clustering_job],
    request_job=vrp_shuttle_yards_parameter_tuning_job,
    default_status=default_sensor_status,
)
def parameter_tuning_sensor_after_clustering(
    context: RunStatusSensorContext,
) -> Iterable[RunRequest]:
    """
    When a clustering run for a market succeeds, launch parameter tuning for
    the same market immediately.
    """
    def _partition_key_from_context(context: RunStatusSensorContext) -> Optional[str]:
        if context.dagster_event and context.dagster_event.partition:
            return context.dagster_event.partition
        if context.dagster_run and context.dagster_run.tags:
            return context.dagster_run.tags.get("dagster/partition")
        return None
    partition_key = _partition_key_from_context(context)
    if not partition_key:
        context.log.warning("No partition found on clustering run; skipping request.")
        return []

    # Propagate baseline_run_id through the chain
    baseline_run_id = context.dagster_run.tags.get("baseline_run_id")
    
    yield RunRequest(
        run_key=f"tuning_{partition_key}_{context.dagster_run.run_id}",
        partition_key=partition_key,
        tags={
            "source_run": context.dagster_run.run_id,
            "market": partition_key,
            "baseline_run_id": baseline_run_id,
        },
    )


@run_status_sensor(
    run_status=DagsterRunStatus.SUCCESS,
    monitored_jobs=[vrp_shuttle_yards_parameter_tuning_job],
    request_job=vrp_shuttle_yards_vrp_job,
    default_status=default_sensor_status,
)
def vrp_sensor_after_parameter_tuning(
    context: RunStatusSensorContext,
) -> Iterable[RunRequest]:
    """
    When parameter tuning succeeds for a market, launch the final VRP job for
    that same market.
    """
    def _partition_key_from_context(context: RunStatusSensorContext) -> Optional[str]:
        if context.dagster_event and context.dagster_event.partition:
            return context.dagster_event.partition
        if context.dagster_run and context.dagster_run.tags:
            return context.dagster_run.tags.get("dagster/partition")
        return None
    partition_key = _partition_key_from_context(context)
    if not partition_key:
        context.log.warning("No partition found on tuning run; skipping request.")
        return []

    # Extract baseline_run_id from the source_run tag to propagate through the chain
    baseline_run_id = context.dagster_run.tags.get("baseline_run_id", context.dagster_run.tags.get("source_run"))
    
    yield RunRequest(
        run_key=f"vrp_{partition_key}_{context.dagster_run.run_id}",
        partition_key=partition_key,
        tags={
            "source_run": context.dagster_run.run_id,
            "market": partition_key,
            "baseline_run_id": baseline_run_id,
        },
    )


@run_status_sensor(
    run_status=DagsterRunStatus.SUCCESS,
    monitored_jobs=[vrp_shuttle_yards_vrp_job],
    request_job=vrp_shuttle_yards_final_summary_job,
    default_status=default_sensor_status,
    minimum_interval_seconds=60,
)
def final_summary_sensor_after_all_vrp(
    context: RunStatusSensorContext,
) -> Iterable[RunRequest]:
    """
    Trigger final summary job when ALL VRP partitions complete successfully.
    Only triggers once when the full batch of partitions is complete.
    """
    completed_run = context.dagster_run

    # Extract the baseline_run_id from the completed run's tags
    baseline_run_id = completed_run.tags.get("baseline_run_id")
    if not baseline_run_id:
        context.log.warning(f"No baseline_run_id found in tags for run {completed_run.run_id}")
        return

    # Get all VRP runs for this batch (same baseline_run_id)
    runs_filter = context.instance.get_runs(
        filters=RunsFilter(
            job_name="vrp_shuttle_yards_vrp_job",
            tags={"baseline_run_id": baseline_run_id},
        )
    )

    # Count completed and failed runs in this batch
    batch_runs = list(runs_filter)
    completed_runs = [run for run in batch_runs if run.status == DagsterRunStatus.SUCCESS]
    failed_runs = [run for run in batch_runs if run.status == DagsterRunStatus.FAILURE]

    total_runs = len(batch_runs)
    completed_count = len(completed_runs)
    failed_count = len(failed_runs)

    context.log.info(
        f"Batch {baseline_run_id}: {completed_count}/{total_runs} completed, {failed_count} failed"
    )

    # Expected number of partitions (one per market)
    active_markets = context.instance.get_dynamic_partitions(
        "vrp_shuttle_yards_active_markets"
    )
    expected_total = len(active_markets)

    # Only trigger if all expected partitions are complete and successful
    if completed_count == expected_total and failed_count == 0:
        context.log.info(
            f"All {expected_total} VRP partitions completed successfully. Triggering final summary job."
        )

        yield RunRequest(
            run_key=f"final_summary_{baseline_run_id}",
            tags={"baseline_run_id": baseline_run_id},
        )
    elif failed_count > 0:
        context.log.warning(
            f"Some partitions failed ({failed_count}), not triggering final summary job"
        )
    else:
        context.log.info(
            f"Waiting for more partitions to complete ({completed_count}/{expected_total})"
        )
        return


defs = Definitions(
    assets=[
        market_partitions_asset,
        vrp_shuttle_yards_baseline_week_by_market_asset,
        vrp_shuttle_yards_clustering_asset,
        vrp_shuttle_yards_parameter_tuning_asset,
        vrp_shuttle_yards_vrp_asset,
        vrp_shuttle_yards_final_summary_asset,
    ],
    jobs=[
        vrp_shuttle_yards_baseline_week_by_market_job,
        vrp_shuttle_yards_clustering_job,
        vrp_shuttle_yards_parameter_tuning_job,
        vrp_shuttle_yards_vrp_job,
        vrp_shuttle_yards_final_summary_job,
    ],
    schedules=[baseline_daily_schedule],
    sensors=[
        clustering_sensor_after_baseline,
        parameter_tuning_sensor_after_clustering,
        vrp_sensor_after_parameter_tuning,
        final_summary_sensor_after_all_vrp,
    ],
    resources={
        "snowflake_v2": SnowflakeResource(),
    },
)
