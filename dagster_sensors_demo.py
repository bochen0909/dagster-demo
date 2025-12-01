"""
Dagster Sensors Demo

This module demonstrates various types of Dagster sensors including:
- Sensors that always succeed
- Sensors that always fail
- Sensors with conditional logic
- File system sensors
- Time-based sensors
- Asset sensors

Sensors are used to trigger asset materialization or job runs based on external events,
file system changes, or other conditions. This demo shows both successful and failing
sensor patterns for testing and learning purposes.
"""

import os
import time
import random
from datetime import datetime
import traceback

import pandas as pd
from dagster import (
    asset,
    sensor,
    SensorEvaluationContext,
    SensorResult,
    RunRequest,
    DefaultSensorStatus,
    Definitions,
    define_asset_job,
    AssetSelection,
)


# Assets that will be triggered by sensors
@asset
def sensor_triggered_data() -> pd.DataFrame:
    """
    Asset that gets triggered by sensors.
    Creates a timestamped dataset.

    Returns:
        pd.DataFrame: Data with timestamp and random values
    """
    timestamp = datetime.now()
    data = pd.DataFrame(
        {
            "timestamp": [timestamp] * 5,
            "value": [random.randint(1, 100) for _ in range(5)],
            "sensor_triggered": [True] * 5,
        }
    )
    print(f"Sensor triggered data created at {timestamp}")
    return data


@asset
def processed_sensor_data(sensor_triggered_data: pd.DataFrame) -> pd.DataFrame:
    """
    Processes the sensor-triggered data.

    Args:
        sensor_triggered_data: Input data from sensor_triggered_data asset

    Returns:
        pd.DataFrame: Processed data with additional calculations
    """
    processed = sensor_triggered_data.copy()
    processed["value_doubled"] = processed["value"] * 2
    processed["processing_time"] = datetime.now()
    return processed


@asset
def file_based_data() -> pd.DataFrame:
    """
    Asset that represents data loaded from a file.
    This will be triggered by file system sensors.

    Returns:
        pd.DataFrame: Sample file-based data
    """
    data = pd.DataFrame(
        {
            "file_id": range(1, 6),
            "content": [f"File content {i}" for i in range(1, 6)],
            "loaded_at": [datetime.now()] * 5,
        }
    )
    print("File-based data asset materialized")
    return data


@asset
def time_sensitive_data() -> pd.DataFrame:
    """
    Asset that should be refreshed based on time conditions.

    Returns:
        pd.DataFrame: Time-sensitive data
    """
    current_time = datetime.now()
    data = pd.DataFrame(
        {
            "hour": [current_time.hour] * 3,
            "minute": [current_time.minute] * 3,
            "data_freshness": [f"Fresh as of {current_time}"] * 3,
        }
    )
    print(f"Time-sensitive data created at {current_time}")
    return data


# Sensor that always succeeds
@sensor(job_name="basic_sensor_job", default_status=DefaultSensorStatus.RUNNING)
def always_successful_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    A sensor that always succeeds and triggers every 10 seconds.

    This sensor demonstrates a basic successful sensor pattern. It will
    always return a RunRequest when evaluated, causing the associated
    job to run regularly.

    Args:
        context: Sensor evaluation context

    Returns:
        SensorResult: Always returns a successful run request
    """
    context.log.info("Always successful sensor executing...")

    # Simple condition that's always true
    should_run = True

    if should_run:
        context.log.info("Triggering job run - sensor success!")
        return SensorResult(
            run_requests=[
                RunRequest(
                    run_key=f"success_run_{int(time.time())}",
                    tags={
                        "sensor_type": "always_success",
                        "trigger_time": str(datetime.now()),
                        "success": "true",
                    },
                )
            ]
        )

    return SensorResult(skip_reason="Should never reach this point")


# Sensor that always fails
@sensor(job_name="basic_sensor_job", default_status=DefaultSensorStatus.RUNNING)
def always_failing_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    A sensor that always fails with different failure modes.

    This sensor demonstrates various ways a sensor can fail:
    - Raising exceptions
    - Returning skip reasons
    - Simulating external system failures

    Args:
        context: Sensor evaluation context

    Returns:
        SensorResult: Always skips or raises an exception
    """
    context.log.warning("Always failing sensor executing...")

    # Simulate different failure modes
    failure_mode = random.choice(["exception", "skip", "external_failure"])

    if failure_mode == "exception":
        context.log.error("Sensor failing with exception!")
        try:
            raise Exception("Simulated sensor failure - external system unavailable")
        except Exception as e:
            traceback.print_exc()
            raise e

    elif failure_mode == "skip":
        context.log.warning("Sensor skipping due to missing conditions")
        return SensorResult(
            skip_reason="Required external conditions not met - always failing sensor"
        )

    else:  # external_failure
        context.log.error("External system check failed")
        return SensorResult(
            skip_reason="External API returned error 500 - system unavailable"
        )


# Conditional sensor that sometimes succeeds/fails
@sensor(job_name="basic_sensor_job", default_status=DefaultSensorStatus.RUNNING)
def conditional_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    A sensor with conditional logic that sometimes succeeds and sometimes fails.

    This sensor demonstrates realistic sensor logic where success depends on
    external conditions. It randomly succeeds or fails based on simulated
    business logic.

    Args:
        context: Sensor evaluation context

    Returns:
        SensorResult: Success or failure based on conditions
    """
    context.log.info("Conditional sensor evaluating...")

    # Simulate checking external conditions
    current_minute = datetime.now().minute
    random_factor = random.randint(1, 100)

    # Succeed if current minute is even AND random factor > 30
    should_succeed = (current_minute % 2 == 0) and (random_factor > 30)

    if should_succeed:
        context.log.info(
            f"Conditions met! Minute: {current_minute}, Factor: {random_factor}"
        )
        return SensorResult(
            run_requests=[
                RunRequest(
                    run_key=f"conditional_run_{current_minute}_{random_factor}",
                    tags={
                        "sensor_type": "conditional",
                        "minute": str(current_minute),
                        "random_factor": str(random_factor),
                        "condition_met": "true",
                    },
                )
            ]
        )
    else:
        reason = f"Conditions not met - Minute: {current_minute} (even={current_minute % 2 == 0}), Factor: {random_factor} (>30={random_factor > 30})"
        context.log.info(reason)
        return SensorResult(skip_reason=reason)


# File system sensor (will fail if file doesn't exist)
@sensor(job_name="file_sensor_job", default_status=DefaultSensorStatus.RUNNING)
def file_system_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    A file system sensor that monitors for file changes.

    This sensor looks for a specific trigger file. It will fail/skip when
    the file doesn't exist and succeed when it does. This demonstrates
    real-world file-based sensor patterns.

    Args:
        context: Sensor evaluation context

    Returns:
        SensorResult: Success if file exists, skip otherwise
    """
    # Look for a trigger file in the workspace
    trigger_file = "/tmp/dagster_sensor_trigger.txt"

    context.log.info(f"Checking for trigger file: {trigger_file}")

    if os.path.exists(trigger_file):
        # Read file content for run key
        try:
            with open(trigger_file, "r") as f:
                content = f.read().strip()

            # Get file modification time
            mod_time = os.path.getmtime(trigger_file)

            context.log.info(f"Trigger file found! Content: {content}")

            return SensorResult(
                run_requests=[
                    RunRequest(
                        run_key=f"file_trigger_{mod_time}",
                        tags={
                            "sensor_type": "file_system",
                            "file_content": content,
                            "file_mod_time": str(mod_time),
                            "trigger_file": trigger_file,
                        },
                    )
                ]
            )
        except Exception as e:
            context.log.error(f"Error reading trigger file: {e}")
            return SensorResult(skip_reason=f"Error reading trigger file: {e}")
    else:
        return SensorResult(
            skip_reason=f"Trigger file not found: {trigger_file}. Create this file to trigger the sensor."
        )


# Time-based sensor with failure conditions
@sensor(job_name="time_sensor_job", default_status=DefaultSensorStatus.RUNNING)
def time_based_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    A time-based sensor that only succeeds during specific time windows.

    This sensor demonstrates time-based conditions. It only succeeds during
    "business hours" (simulated as certain minutes of the hour) and fails
    outside of those windows.

    Args:
        context: Sensor evaluation context

    Returns:
        SensorResult: Success during business hours, skip otherwise
    """
    now = datetime.now()
    current_minute = now.minute

    context.log.info(f"Time-based sensor checking at {now}")

    # Define "business hours" as minutes 0-20 and 40-59 of each hour
    business_hours = (0 <= current_minute <= 20) or (40 <= current_minute <= 59)

    if business_hours:
        context.log.info(f"Within business hours (minute {current_minute})")
        return SensorResult(
            run_requests=[
                RunRequest(
                    run_key=f"time_run_{now.hour}_{current_minute}",
                    tags={
                        "sensor_type": "time_based",
                        "hour": str(now.hour),
                        "minute": str(current_minute),
                        "business_hours": "true",
                    },
                )
            ]
        )
    else:
        return SensorResult(
            skip_reason=f"Outside business hours - current minute: {current_minute}. Business hours: 0-20, 40-59"
        )


# Sensor that fails due to external dependency
@sensor(job_name="basic_sensor_job", default_status=DefaultSensorStatus.RUNNING)
def external_dependency_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    A sensor that simulates dependency on external systems.

    This sensor demonstrates how to handle external system dependencies
    and shows various failure modes when external systems are unavailable.

    Args:
        context: Sensor evaluation context

    Returns:
        SensorResult: Success or failure based on simulated external system status
    """
    context.log.info("Checking external system dependencies...")

    # Simulate various external system states
    system_states = {
        "database": random.choice(["online", "offline", "slow"]),
        "api": random.choice(["available", "rate_limited", "down"]),
        "file_system": random.choice(["accessible", "permission_denied", "full"]),
    }

    context.log.info(f"System states: {system_states}")

    # Check if all systems are healthy
    all_systems_healthy = (
        system_states["database"] == "online"
        and system_states["api"] == "available"
        and system_states["file_system"] == "accessible"
    )

    if all_systems_healthy:
        context.log.info("All external systems healthy - triggering run")
        return SensorResult(
            run_requests=[
                RunRequest(
                    run_key=f"external_run_{int(time.time())}",
                    tags={
                        "sensor_type": "external_dependency",
                        "database_status": system_states["database"],
                        "api_status": system_states["api"],
                        "filesystem_status": system_states["file_system"],
                        "all_healthy": "true",
                    },
                )
            ]
        )
    else:
        # Identify the failing systems
        failing_systems = [
            system
            for system, status in system_states.items()
            if status not in ["online", "available", "accessible"]
        ]

        reason = (
            f"External systems unhealthy: {failing_systems}. States: {system_states}"
        )
        context.log.warning(reason)

        return SensorResult(skip_reason=reason)


# Sensor that monitors and reports failures from other sensors
@sensor(
    minimum_interval_seconds=60,
    job_name="basic_sensor_job",
    default_status=DefaultSensorStatus.RUNNING,
)
def sensor_failure_monitor(context: SensorEvaluationContext) -> SensorResult:
    """
    A monitoring sensor that checks for failures in other sensors and logs them.

    This sensor demonstrates how to monitor the health of other sensors by:
    - Querying the Dagster GraphQL API for running sensors
    - Fetching failure information for each running sensor
    - Logging error details for debugging and alerting purposes
    - Storing latest failure timestamps in cursor for incremental checking

    Note: This requires the Dagster instance to be running with GraphQL API available.
    The sensor will skip if it cannot connect to the API.

    Args:
        context: Sensor evaluation context

    Returns:
        SensorResult: Always skips (monitoring only, doesn't trigger runs)
    """
    import json
    import gql
    from gql.transport.requests import RequestsHTTPTransport
    from typing import List, Dict

    def get_sensor_failures(
        repository_name: str,
        location_name: str,
        sensor_name: str,
        after_timestamp: int,
        graphql_url: str = "http://127.0.0.1:3000/graphql"
    ) -> List[Dict]:
        """
        Query failed sensor ticks from Dagster GraphQL API.
        
        Args:
            repository_name: Name of the repository
            location_name: Name of the repository location
            sensor_name: Name of the sensor
            after_timestamp: Unix timestamp to query failures after
            graphql_url: GraphQL endpoint URL (default: http://127.0.0.1:3000/graphql)
        
        Returns:
            List of dictionaries, each containing information about one failure:
            - tickId: ID of the tick
            - status: Status of the tick (should be "FAILURE")
            - timestamp: Unix timestamp of the failure
            - error: Dict with 'message' and 'stack' fields
        """
        # Create a GraphQL client
        transport = RequestsHTTPTransport(url=graphql_url, use_json=True, timeout=120)
        client = gql.Client(transport=transport, fetch_schema_from_transport=False)
        
        # Define the GraphQL query
        query = gql.gql("""
        query SensorTicksQuery(
            $repositoryName: String!,
            $repositoryLocationName: String!,
            $sensorName: String!,
            $afterTimestamp: Float!
        ) {
          sensorOrError(
            sensorSelector: {
              repositoryName: $repositoryName,
              repositoryLocationName: $repositoryLocationName,
              sensorName: $sensorName
            }
          ) {
            ... on Sensor {
              name
              sensorState {
                ticks(afterTimestamp: $afterTimestamp, statuses: FAILURE) {
                  tickId
                  status
                  timestamp
                  error {
                    message
                    stack
                  }
                }
              }
            }
          }
        }
        """)
        
        variables = {
            "repositoryName": repository_name,
            "repositoryLocationName": location_name,
            "sensorName": sensor_name,
            "afterTimestamp": after_timestamp
        }
        
        # Execute the query
        result = client.execute(query, variable_values=variables)
        
        # Extract the ticks from the response
        if "sensorOrError" in result:
            sensor_data = result["sensorOrError"]
            if sensor_data and "sensorState" in sensor_data:
                ticks = sensor_data["sensorState"]["ticks"]
                # Flatten ticks and combine error message and stack
                flattened_ticks = []
                for tick in ticks:
                    flattened_tick = {
                        "tickId": tick.get("tickId"),
                        "status": tick.get("status"),
                        "timestamp": tick.get("timestamp"),
                        "error": f"{tick['error']['message']}Stack trace:\n{''.join(tick['error']['stack'])}" if tick.get("error") else "No error details"
                    }
                    flattened_ticks.append(flattened_tick)
                return flattened_ticks
        
        return []

    def get_running_sensor_names(
        repository_name: str,
        location_name: str,
        graphql_url: str = "http://127.0.0.1:3000/graphql"
    ) -> List[str]:
        """
        Query all sensors with RUNNING status from Dagster GraphQL API.
        
        Args:
            repository_name: Name of the repository
            location_name: Name of the repository location
            graphql_url: GraphQL endpoint URL (default: http://127.0.0.1:3000/graphql)
        
        Returns:
            List of sensor names that have RUNNING status
        """
        # Create a GraphQL client
        transport = RequestsHTTPTransport(url=graphql_url, use_json=True, timeout=120)
        client = gql.Client(transport=transport, fetch_schema_from_transport=False)
        
        # Define the GraphQL query
        query = gql.gql("""
        query SensorsQuery(
            $repositoryName: String!,
            $repositoryLocationName: String!
        ) {
          sensorsOrError(
            repositorySelector: {
              repositoryName: $repositoryName,
              repositoryLocationName: $repositoryLocationName
            }
          ) {
            ... on Sensors {
              __typename
              results {
                name
                sensorState {
                  status
                }
              }
            }
          }
        }
        """)
        
        variables = {
            "repositoryName": repository_name,
            "repositoryLocationName": location_name
        }
        
        # Execute the query
        result = client.execute(query, variable_values=variables)
        
        # Extract sensor names with RUNNING status
        running_sensors = []
        if "sensorsOrError" in result:
            sensors_data = result["sensorsOrError"]
            if sensors_data and "results" in sensors_data:
                for sensor in sensors_data["results"]:
                    if sensor.get("sensorState", {}).get("status") == "RUNNING":
                        running_sensors.append(sensor.get("name"))
        
        return running_sensors

    context.log.info("=" * 70)
    context.log.info("Starting sensor failure monitoring check...")

    # Configuration - adjust these based on your Dagster instance
    repository_name = "__repository__"
    location_name = "dagster_sensors_demo.py"
    graphql_url = "http://127.0.0.1:3000/graphql"  # Default Dagster dev server

    # Load cursor data if available
    cursor_data = {}
    if context.cursor:
        try:
            cursor_data = json.loads(context.cursor)
        except Exception as e:
            context.log.warning(f"Could not load cursor: {e}")
            cursor_data = {}

    # Determine lookback time - use cursor or default to 5 minutes
    default_after_timestamp = time.time() - 5 * 60

    # Get all running sensors
    context.log.info("Fetching list of running sensors...")
    running_sensors = get_running_sensor_names(
        repository_name=repository_name,
        location_name=location_name,
        graphql_url=graphql_url,
    )

    context.log.info(f"Found {len(running_sensors)} running sensors: {running_sensors}")

    # Track total failures across all sensors
    total_failures = 0
    sensors_with_failures = []

    latest_timestamps = {}
    # Check each running sensor for failures
    for sensor_name in running_sensors:
        context.log.info(f"\nChecking failures for sensor: {sensor_name}")
        sensor_after_timestamp = cursor_data.get(sensor_name, default_after_timestamp)
        failures = get_sensor_failures(
            repository_name=repository_name,
            location_name=location_name,
            sensor_name=sensor_name,
            after_timestamp=sensor_after_timestamp,
            graphql_url=graphql_url,
        )

        # Track the latest timestamp for this sensor
        if failures:
            latest_timestamps[sensor_name] = max(
                default_after_timestamp,
                max(failure["timestamp"] for failure in failures),
            )
            total_failures += len(failures)
            sensors_with_failures.append(sensor_name)

            context.log.warning(
                f"⚠️  Found {len(failures)} failure(s) for sensor '{sensor_name}':"
            )

            for idx, failure in enumerate(failures, 1):
                context.log.error(f"\n  Failure #{idx}:")
                context.log.error(f"    Tick ID: {failure['tickId']}")
                context.log.error(f"    Timestamp: {failure['timestamp']}")
                context.log.error(f"    Status: {failure['status']}")
                context.log.error(f"    Error Details:\n    {failure['error']}")
        else:
            latest_timestamps[sensor_name] = default_after_timestamp
    # Summary
    context.log.info("\n" + "=" * 70)
    context.log.info("SENSOR FAILURE MONITORING SUMMARY")
    context.log.info("=" * 70)
    context.log.info(f"Total sensors checked: {len(running_sensors)}")
    context.log.info(f"Sensors with failures: {len(sensors_with_failures)}")
    context.log.info(f"Total failures found: {total_failures}")

    if sensors_with_failures:
        context.log.warning(f"Sensors with failures: {sensors_with_failures}")
        skip_reason = f"Monitoring complete: Found {total_failures} failures in {len(sensors_with_failures)} sensors"
    else:
        context.log.info("✓ All sensors are healthy!")
        skip_reason = "Monitoring complete: No failures detected"

    context.log.info("=" * 70)

    return SensorResult(skip_reason=skip_reason, cursor=json.dumps(latest_timestamps))


# Define jobs that sensors will trigger
basic_sensor_job = define_asset_job(
    "basic_sensor_job",
    selection=AssetSelection.assets(sensor_triggered_data, processed_sensor_data),
)

file_sensor_job = define_asset_job(
    "file_sensor_job", selection=AssetSelection.assets(file_based_data)
)

time_sensor_job = define_asset_job(
    "time_sensor_job", selection=AssetSelection.assets(time_sensitive_data)
)

# Dagster Definitions
defs = Definitions(
    assets=[
        sensor_triggered_data,
        processed_sensor_data,
        file_based_data,
        time_sensitive_data,
    ],
    sensors=[
        always_successful_sensor,
        always_failing_sensor,
        conditional_sensor,
        file_system_sensor,
        time_based_sensor,
        external_dependency_sensor,
        sensor_failure_monitor,
    ],
    jobs=[
        basic_sensor_job,
        file_sensor_job,
        time_sensor_job,
    ],
)

if __name__ == "__main__":
    print("=== Dagster Sensors Demo ===")
    print()
    print("This demo includes various sensor types:")
    print()
    print("ALWAYS SUCCESSFUL SENSORS:")
    print("=" * 30)
    print("• always_successful_sensor: Always triggers runs")
    print("  - Simple sensor that always succeeds")
    print("  - Demonstrates basic successful sensor pattern")
    print()
    print("ALWAYS FAILING SENSORS:")
    print("=" * 25)
    print("• always_failing_sensor: Always fails with different modes")
    print("  - Randomly raises exceptions or returns skip reasons")
    print("  - Demonstrates various failure patterns")
    print()
    print("CONDITIONAL SENSORS:")
    print("=" * 20)
    print("• conditional_sensor: Succeeds based on conditions")
    print("  - Succeeds if current minute is even AND random > 30")
    print("  - Demonstrates realistic conditional logic")
    print()
    print("• external_dependency_sensor: Fails when dependencies are down")
    print("  - Simulates database, API, and filesystem health checks")
    print("  - Only succeeds when all systems are healthy")
    print()
    print("FILE SYSTEM SENSORS:")
    print("=" * 20)
    print("• file_system_sensor: Monitors for trigger file")
    print("  - Looks for /tmp/dagster_sensor_trigger.txt")
    print("  - Create this file to make the sensor succeed")
    print("  - Command: echo 'trigger' > /tmp/dagster_sensor_trigger.txt")
    print()
    print("TIME-BASED SENSORS:")
    print("=" * 18)
    print("• time_based_sensor: Only succeeds during 'business hours'")
    print("  - Business hours: minutes 0-20 and 40-59 of each hour")
    print("  - Demonstrates time-window based logic")
    print()
    print("MONITORING SENSORS:")
    print("=" * 18)
    print("• sensor_failure_monitor: Monitors and reports failures from other sensors")
    print("  - Queries Dagster GraphQL API for sensor failures")
    print("  - Logs detailed error information for debugging")
    print("  - Checks for failures in the last 5 minutes")
    print("  - Useful for alerting and monitoring sensor health")
    print()
    print("TESTING INSTRUCTIONS:")
    print("=" * 21)
    print("1. Start Dagster: dagster dev -f dagster_sensors_demo.py")
    print("2. Go to Sensors tab in UI")
    print("3. Enable sensors (they start as RUNNING by default)")
    print("4. Watch sensor evaluations in real-time")
    print("5. Create trigger file to test file sensor:")
    print("   echo 'test trigger' > /tmp/dagster_sensor_trigger.txt")
    print("6. Observe different success/failure patterns")
    print()
    print("Key Learning Points:")
    print("• Sensors run on evaluation intervals (default 30 seconds)")
    print("• Failed sensors show skip reasons in the UI")
    print("• Exception-throwing sensors appear as failed evaluations")
    print("• Successful sensors trigger job runs")
    print("• Use run_keys to avoid duplicate runs")
