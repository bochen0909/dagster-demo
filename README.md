# Dagster Demo Files

This directory contains demo files for learning Dagster concepts:

## Files

### 1. `asset_check_severity_demo.py`
Demonstrates asset checks with different severity levels (WARNING vs ERROR) and shows that in modern Dagster versions, check failures don't automatically block downstream execution.

**Key Learning Points:**
- Asset checks are primarily for monitoring/alerting
- ERROR severity doesn't block downstream assets
- For blocking behavior, use `@graph_asset` or custom logic

### 2. `dagster_sensors_demo.py` 
Demonstrates various sensor patterns including sensors that always succeed, always fail, and have conditional logic.

**Sensor Types Included:**
- `always_successful_sensor`: Basic successful sensor pattern
- `always_failing_sensor`: Various failure modes (exceptions, skip reasons)
- `conditional_sensor`: Success based on time and randomness
- `file_system_sensor`: Monitors for trigger file
- `time_based_sensor`: Only succeeds during "business hours"
- `external_dependency_sensor`: Simulates external system health checks

### 3. `vrp_shuttle_yards_sensors_demo.py`
Demonstrates a complete production-style pipeline using dynamic partitions, run_status_sensors, and schedules to orchestrate a multi-stage VRP (Vehicle Routing Problem) optimization workflow.

**Key Features:**
- **Dynamic Partitions**: Markets are synced from a mock Snowflake database
- **Sensor Daisy-Chaining**: Five jobs connected via run_status_sensors
- **Batch Tracking**: Uses `baseline_run_id` tag to track related runs
- **Parallel + Sequential Execution**: Markets run in parallel, but each market flows sequentially through stages
- **Smart Final Summary**: Only triggers when ALL market partitions succeed

**Pipeline Stages:**
1. **Baseline Job** (non-partitioned): Syncs market partitions and generates baseline data
2. **Clustering Job** (partitioned): Performs clustering analysis per market
3. **Parameter Tuning Job** (partitioned): Tunes VRP parameters per market
4. **VRP Execution Job** (partitioned): Runs optimization per market
5. **Final Summary Job** (non-partitioned): Consolidates all results

**Architecture Highlights:**
- Daily schedule triggers baseline at 6am US/Central
- Sensors automatically propagate runs through pipeline stages
- Dynamic partition management allows adding/removing markets without code changes
- Failure-aware: Final summary only runs if all partitions succeed

## Getting Started

### Prerequisites
```bash
pip install dagster pandas
```

### Running the Demos

1. **Asset Checks Demo:**
```bash
dagster dev -f asset_check_severity_demo.py
```

2. **Sensors Demo:**
```bash
dagster dev -f dagster_sensors_demo.py
```

3. **VRP Shuttle Yards Pipeline Demo:**
```bash
dagster dev -f vrp_shuttle_yards_sensors_demo.py
```

### Testing Specific Features

#### File System Sensor (dagster_sensors_demo.py)
To trigger the file system sensor, create the trigger file:
```bash
echo 'test trigger' > /tmp/dagster_sensor_trigger.txt
```

#### VRP Pipeline Execution (vrp_shuttle_yards_sensors_demo.py)
1. Navigate to Schedules tab and enable `baseline_daily_schedule`
2. Click "Test Schedule" to trigger immediately, or wait for scheduled run at 6am
3. Watch the Runs tab to see the cascade of jobs:
   - Baseline job completes → clustering launches for all markets
   - Each market flows: clustering → tuning → VRP
   - Final summary triggers when all markets complete
4. Check Sensors tab to observe sensor evaluations and run requests

### What to Observe

1. **In Asset Checks Demo:**
   - Navigate to Assets tab
   - Materialize assets and observe that downstream assets execute even when checks fail
   - Check the Asset Checks tab to see severity indicators

2. **In Sensors Demo:**
   - Navigate to Sensors tab
   - Observe sensor evaluation logs
   - Watch success/failure patterns
   - Notice how failed sensors show skip reasons
   - See successful sensors trigger job runs

3. **In VRP Shuttle Yards Demo:**
   - **Assets Tab**: View the asset lineage graph showing dependencies
   - **Runs Tab**: Watch the execution cascade as jobs trigger sequentially
   - **Sensors Tab**: See sensor evaluations and run request generation
   - **Run Details**: Check tags like `baseline_run_id` and `market` for batch tracking
   - **Partitions**: Observe dynamic market partitions in the clustering/tuning/VRP jobs
   - **Logs**: Follow the flow from baseline → markets → final summary

## Sensor Behavior Details

### Always Successful Sensor
- Triggers every evaluation cycle
- Demonstrates basic sensor pattern
- Creates timestamped run requests

### Always Failing Sensor
- Randomly fails with different modes:
  - Raises exceptions
  - Returns skip reasons
  - Simulates external system failures

### Conditional Sensor
- Succeeds when: current minute is even AND random factor > 30
- Shows realistic business logic patterns

### File System Sensor
- Monitors `/tmp/dagster_sensor_trigger.txt`
- Fails when file doesn't exist
- Succeeds when file is present and readable

### Time-Based Sensor
- "Business hours": minutes 0-20 and 40-59 of each hour
- Demonstrates time-window logic
- Useful for scheduling patterns

### External Dependency Sensor
- Simulates checking database, API, and filesystem health
- Only succeeds when all systems are "healthy"
- Shows realistic external dependency patterns

## Key Concepts Demonstrated

### Asset Checks Demo
1. **Severity Levels**: WARNING vs ERROR behavior
2. **Non-Blocking Checks**: Checks don't prevent downstream execution
3. **Monitoring**: Asset checks as observability tools

### Sensors Demo
1. **Sensor Evaluation Cycle**: Sensors run on intervals (default 30 seconds)
2. **Run Keys**: Prevent duplicate runs using unique identifiers
3. **Skip Reasons**: Informative messages when sensors don't trigger
4. **Tags**: Metadata attached to runs for tracking and filtering
5. **Default Status**: Sensors can start RUNNING or STOPPED
6. **Error Handling**: Different ways to handle and report sensor failures

### VRP Shuttle Yards Demo
1. **Dynamic Partitions**: Runtime partition management from external sources
2. **Run Status Sensors**: Triggering jobs based on other job completions
3. **Batch Tracking**: Using tags to track related runs across pipeline stages
4. **Fan-Out/Fan-In Pattern**: One job triggers many partitions, then consolidates
5. **Conditional Triggering**: Final job only runs when ALL partitions succeed
6. **Schedule + Sensor Integration**: Schedule kicks off pipeline, sensors propagate it
7. **Resource Configuration**: Mock resources for testing (SnowflakeResource)

## Common Patterns

### Successful Sensor Pattern
```python
@sensor(job_name="my_job")
def my_sensor(context):
    if condition_met:
        return SensorResult(
            run_requests=[RunRequest(run_key="unique_key")]
        )
    return SensorResult(skip_reason="Condition not met")
```

### Error Handling Pattern
```python
@sensor(job_name="my_job")  
def robust_sensor(context):
    try:
        # Check external system
        result = check_external_system()
        if result.success:
            return SensorResult(run_requests=[...])
        return SensorResult(skip_reason=result.message)
    except Exception as e:
        context.log.error(f"Sensor failed: {e}")
        raise  # or return SensorResult(skip_reason=str(e))
```

### Run Status Sensor Pattern (VRP Demo)
```python
@run_status_sensor(
    run_status=DagsterRunStatus.SUCCESS,
    monitored_jobs=[upstream_job],
    request_job=downstream_job,
)
def downstream_sensor(context: RunStatusSensorContext):
    # Extract partition key from completed run
    partition_key = context.dagster_run.tags.get("dagster/partition")
    
    # Propagate batch tracking tag
    batch_id = context.dagster_run.tags.get("batch_id")
    
    yield RunRequest(
        run_key=f"downstream_{partition_key}_{context.dagster_run.run_id}",
        partition_key=partition_key,
        tags={"batch_id": batch_id, "source_run": context.dagster_run.run_id}
    )
```

### Dynamic Partition Management Pattern (VRP Demo)
```python
@asset
def partition_sync_asset(context, external_resource):
    # Fetch current partitions from external source
    current_partitions = external_resource.get_active_partitions()
    
    # Get existing partitions
    existing = set(context.instance.get_dynamic_partitions("my_partitions"))
    
    # Add new partitions
    to_add = current_partitions - existing
    if to_add:
        context.instance.add_dynamic_partitions("my_partitions", list(to_add))
    
    # Remove old partitions
    to_remove = existing - current_partitions
    for partition in to_remove:
        context.instance.delete_dynamic_partition("my_partitions", partition)
```

## Troubleshooting

### Sensors Not Running
- Check sensor status in UI (should be RUNNING)
- Verify job names match between sensor and job definitions
- Check sensor evaluation logs for errors

### File System Sensor Always Skipping
- Verify trigger file path exists: `/tmp/dagster_sensor_trigger.txt`
- Check file permissions
- Create file manually for testing

### Time-Based Sensor Not Triggering
- Check current minute (business hours: 0-20, 40-59)
- Wait for next evaluation cycle
- Verify system time

### VRP Pipeline Issues

#### Final Summary Not Triggering
- Check if all VRP partition runs succeeded (no failures)
- Verify `baseline_run_id` tag is present on all VRP runs
- Look at sensor logs for `final_summary_sensor_after_all_vrp`
- Ensure expected number of markets matches completed runs

#### Markets Not Appearing
- Check if `active_markets_partitions_asset` ran successfully
- View asset metadata to see added/deleted partitions
- Verify mock SnowflakeResource is returning markets
- Check dynamic partitions in Dagster UI: Deployment → Partitions

#### Sensor Chain Breaking
- Verify all sensors have `default_status=RUNNING`
- Check that `baseline_run_id` tag propagates through all stages
- Review run tags in Run Details page
- Look for exceptions in sensor evaluation logs

#### Schedule Not Triggering
- Ensure schedule status is RUNNING in Schedules tab
- Verify cron schedule syntax: `"0 6 * * *"` = 6am daily
- Check execution timezone matches expectations (US/Central)
- Use "Test Schedule" button for immediate testing

## Next Steps

After exploring these demos:

### From Asset Checks Demo
1. Experiment with different severity levels
2. Build custom blocking logic with `@graph_asset`
3. Create checks for data quality validation

### From Sensors Demo
1. Modify sensor conditions to match your use cases
2. Experiment with different sensor intervals
3. Add custom metadata and tags
4. Explore asset sensors for more complex dependencies
5. Integrate with real external systems

### From VRP Shuttle Yards Demo
1. Replace mock SnowflakeResource with real database connection
2. Implement actual VRP logic in the computation assets
3. Add error handling and retry logic for failed partitions
4. Create custom run status sensors for different failure scenarios
5. Add more granular logging and monitoring
6. Experiment with different partition strategies (time-based, multi-dimensional)
7. Integrate with notification systems (Slack, email) on completion
8. Add data validation checks between pipeline stages
9. Implement backfill strategies for historical data
10. Scale to production with appropriate resource limits and concurrency controls

## Additional Resources

- [Dagster Documentation](https://docs.dagster.io/)
- [Sensors Guide](https://docs.dagster.io/concepts/partitions-schedules-sensors/sensors)
- [Partitions Guide](https://docs.dagster.io/concepts/partitions-schedules-sensors/partitions)
- [Asset Checks Guide](https://docs.dagster.io/concepts/assets/asset-checks)
- [Run Status Sensors](https://docs.dagster.io/concepts/partitions-schedules-sensors/sensors#run-status-sensors)