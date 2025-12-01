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

### Testing the File System Sensor

To trigger the file system sensor, create the trigger file:
```bash
echo 'test trigger' > /tmp/dagster_sensor_trigger.txt
```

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

1. **Sensor Evaluation Cycle**: Sensors run on intervals (default 30 seconds)
2. **Run Keys**: Prevent duplicate runs using unique identifiers
3. **Skip Reasons**: Informative messages when sensors don't trigger
4. **Tags**: Metadata attached to runs for tracking and filtering
5. **Default Status**: Sensors can start RUNNING or STOPPED
6. **Error Handling**: Different ways to handle and report sensor failures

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

## Next Steps

After exploring these demos:
1. Modify sensor conditions to match your use cases
2. Experiment with different sensor intervals
3. Add custom metadata and tags
4. Explore asset sensors for more complex dependencies
5. Integrate with real external systems