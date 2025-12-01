"""
Module for querying Dagster sensor failure information via GraphQL API.
"""

import gql
# from gql.transport.requests import RequestsHTTPTransport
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
    from gql.transport.requests import RequestsHTTPTransport
    transport = RequestsHTTPTransport(url=graphql_url, use_json=True,
            timeout=120)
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
    from gql.transport.requests import RequestsHTTPTransport
    transport = RequestsHTTPTransport(url=graphql_url, use_json=True,
            timeout=120)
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


if __name__ == "__main__":
    import time
    
    # Configuration
    repository_name = "__repository__"
    location_name = "dagster_sensors_demo.py"
    graphql_url = "http://127.0.0.1:65451/graphql"
    
    # Calculate timestamp for 5 minutes ago
    five_minutes_ago = time.time() - (5 * 60)
    
    print("Fetching running sensors...")
    running_sensors = get_running_sensor_names(
        repository_name=repository_name,
        location_name=location_name,
        graphql_url=graphql_url
    )
    
    print(f"Found {len(running_sensors)} running sensors: {running_sensors}\n")
    print("="*70)
    
    # Query failures for each running sensor
    for sensor_name in running_sensors:
        print(f"\nChecking failures for sensor: {sensor_name}")
        print("-"*70)
        
        failures = get_sensor_failures(
            repository_name=repository_name,
            location_name=location_name,
            sensor_name=sensor_name,
            after_timestamp=five_minutes_ago,
            graphql_url=graphql_url
        )
        
        if failures:
            print(f"Found {len(failures)} failure(s) in the last 5 minutes:")
            for failure in failures:
                print(f"\n  Tick ID: {failure['tickId']}")
                print(f"  Timestamp: {failure['timestamp']}")
                print(f"  Error:\n  {failure['error']}")
        else:
            print("No failures in the last 5 minutes.")
    
    print("\n" + "="*70)
    print("Failure check complete.")
