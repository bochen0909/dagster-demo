"""
Dagster Asset Check Severity Demo

This module demonstrates the behavior of asset checks with different severity levels
in Dagster. Based on the latest Dagster behavior (as discussed in GitHub issues 
#15880 and #16569), ERROR severity checks do NOT automatically block downstream 
asset execution.

Key Points:
- AssetCheckSeverity.WARN: Indicates a warning condition, does not block downstream execution
- AssetCheckSeverity.ERROR: Indicates an error condition, but does NOT block downstream execution
- To block downstream execution, you must use @graph_asset or raise exceptions manually
- Severity is now set at runtime in AssetCheckResult, not in the decorator
- Both WARNING and ERROR severities are primarily for UI/alerting purposes

For blocking behavior, see the @graph_asset examples in the referenced GitHub discussions.
"""

import pandas as pd
from dagster import (
    asset,
    asset_check,
    AssetCheckResult,
    AssetCheckSeverity,
    Definitions,
    define_asset_job,
)

# Source asset that will always materialize successfully
@asset
def source_data() -> pd.DataFrame:
    """
    Source data asset that creates a simple DataFrame.
    
    This asset intentionally contains some negative and zero values to trigger
    the WARNING severity check. It demonstrates that assets with failing WARNING
    checks will still have their downstream assets executed.
    
    Returns:
        pd.DataFrame: A DataFrame with id, value, and category columns.
                     Contains some negative/zero values to test warning checks.
    """
    data = pd.DataFrame({
        'id': [1, 2, 3, 4, 5],
        'value': [10, -5, 30, 0, 25],  # Note: negative and zero values
        'category': ['A', 'B', 'A', 'C', 'B']
    })
    print(f"Source data created with {len(data)} rows")
    return data

# Asset check with WARNING severity 
@asset_check(asset=source_data)
def check_positive_values_warning(context, source_data: pd.DataFrame) -> AssetCheckResult:
    """
    Check for positive values - WARNING severity.
    
    This check will fail (due to negative/zero values in source_data) but will NOT
    block downstream assets from executing. This demonstrates the current Dagster
    behavior where WARNING severity is purely informational.
    
    Args:
        context: Dagster execution context
        source_data: The DataFrame to check
        
    Returns:
        AssetCheckResult: Result with WARNING severity. Even when this fails,
                         downstream assets (processed_data, summary_stats) will still execute.
    """
    negative_count = (source_data['value'] <= 0).sum()
    
    if negative_count > 0:
        context.log.warning(f"Found {negative_count} non-positive values")
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.WARN,
            description=f"Found {negative_count} non-positive values in data",
            metadata={"negative_count": negative_count}
        )
    
    return AssetCheckResult(
        passed=True,
        severity=AssetCheckSeverity.WARN,
        description="All values are positive"
    )

# Asset check with ERROR severity  
@asset_check(asset=source_data)
def check_data_not_empty_error(context, source_data: pd.DataFrame) -> AssetCheckResult:
    """
    Check if data is not empty - ERROR severity.
    
    IMPORTANT: In current Dagster versions, ERROR severity does NOT automatically
    block downstream execution. This check will pass (since source_data is not empty),
    but even if it failed, downstream assets would still execute unless you implement
    custom blocking logic using @graph_asset or raise exceptions.
    
    Args:
        context: Dagster execution context
        source_data: The DataFrame to check
        
    Returns:
        AssetCheckResult: Result with ERROR severity. Note that ERROR severity 
                         alone does not block downstream assets in modern Dagster.
    """
    is_empty = len(source_data) == 0
    
    if is_empty:
        context.log.error("Dataset is empty!")
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            description="Dataset cannot be empty",
            metadata={"row_count": len(source_data)}
        )
    
    context.log.info(f"Dataset has {len(source_data)} rows")
    return AssetCheckResult(
        passed=True,
        severity=AssetCheckSeverity.ERROR,
        description=f"Dataset has {len(source_data)} rows",
        metadata={"row_count": len(source_data)}
    )

# Downstream asset that depends on source_data
@asset(deps=[source_data])
def processed_data(context, source_data: pd.DataFrame) -> pd.DataFrame:
    """
    Processes the source data - will run even if WARNING checks fail.
    
    This asset demonstrates that downstream assets execute regardless of 
    WARNING or ERROR check failures (in current Dagster). It will filter
    out the negative values that triggered the WARNING check.
    
    Args:
        context: Dagster execution context
        source_data: Input DataFrame from source_data asset
        
    Returns:
        pd.DataFrame: Processed data with only positive values and a derived column
    """
    context.log.info("Processing source data...")
    
    # Simple processing: filter positive values and add derived column
    processed = source_data[source_data['value'] > 0].copy()
    processed['value_squared'] = processed['value'] ** 2
    
    context.log.info(f"Processed {len(processed)} rows from {len(source_data)} original rows")
    
    return processed

# Another downstream asset
@asset(deps=[processed_data])
def summary_stats(context, processed_data: pd.DataFrame) -> dict:
    """
    Creates summary statistics from processed data.
    
    This asset further demonstrates that the entire downstream chain executes
    despite any check failures upstream, since current Dagster doesn't block
    on check severity alone.
    
    Args:
        context: Dagster execution context
        processed_data: Input DataFrame from processed_data asset
        
    Returns:
        dict: Summary statistics of the processed data
    """
    context.log.info("Creating summary statistics...")
    
    stats = {
        'total_rows': len(processed_data),
        'mean_value': processed_data['value'].mean(),
        'max_value': processed_data['value'].max(),
        'categories': processed_data['category'].nunique()
    }
    
    context.log.info(f"Summary stats: {stats}")
    return stats

# Asset that will trigger ERROR check failure
@asset
def empty_data() -> pd.DataFrame:
    """
    Asset that creates empty DataFrame to trigger ERROR check.
    
    This asset intentionally creates an empty DataFrame to demonstrate
    that even when an ERROR severity check fails, downstream assets will
    still execute (unless custom blocking logic is implemented).
    
    Returns:
        pd.DataFrame: An empty DataFrame that will trigger check_empty_data_error to fail
    """
    return pd.DataFrame()

# ERROR check for empty_data
@asset_check(asset=empty_data)
def check_empty_data_error(context, empty_data: pd.DataFrame) -> AssetCheckResult:
    """
    Check that will fail with ERROR severity.
    
    This check will fail because empty_data is intentionally empty. However,
    in current Dagster versions, this ERROR severity failure will NOT prevent
    downstream_of_empty from executing. This demonstrates that ERROR severity
    is now only for UI/alerting purposes, not for control flow.
    
    Args:
        context: Dagster execution context
        empty_data: The empty DataFrame to check
        
    Returns:
        AssetCheckResult: Will return failed result with ERROR severity,
                         but this won't block downstream assets automatically.
    """
    is_empty = len(empty_data) == 0
    
    if is_empty:
        context.log.error("This dataset is intentionally empty to demo ERROR behavior")
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            description="Dataset is empty - in older Dagster versions this would block downstream execution",
            metadata={"row_count": 0}
        )
    
    return AssetCheckResult(passed=True, severity=AssetCheckSeverity.ERROR, description="Dataset is not empty")

@asset(deps=[empty_data])
def downstream_of_empty(context, empty_data: pd.DataFrame) -> str:
    """
    This asset WILL execute even when empty_data fails its ERROR check.
    
    In older Dagster versions, this asset would not execute if the ERROR
    severity check failed. However, in current Dagster versions (post-GitHub
    discussion #16569), ERROR severity checks do not automatically block
    downstream execution. This asset will run and receive the empty DataFrame.
    
    Args:
        context: Dagster execution context  
        empty_data: The empty DataFrame from empty_data asset
        
    Returns:
        str: A message indicating this asset executed despite the failed ERROR check
    """
    context.log.info("This WILL execute even though ERROR check fails!")
    context.log.info(f"Received DataFrame with {len(empty_data)} rows")
    return f"This asset executed with {len(empty_data)} rows of data"

# Asset with both WARNING and ERROR checks
@asset
def mixed_check_data() -> pd.DataFrame:
    """
    Asset with both WARNING and ERROR checks.
    
    This asset has one score below 50 (triggering WARNING) but all scores
    are in the valid 0-100 range (so ERROR check passes). This demonstrates
    mixed check results on a single asset.
    
    Returns:
        pd.DataFrame: Data with scores that will trigger mixed check results
    """
    return pd.DataFrame({
        'id': [1, 2],
        'score': [85, 45]  # One score below threshold
    })

@asset_check(asset=mixed_check_data)
def check_high_scores_warning(context, mixed_check_data: pd.DataFrame) -> AssetCheckResult:
    """
    WARNING check for high scores.
    
    This check will fail because one score (45) is below the threshold of 50.
    The failure has WARNING severity, so it's purely informational and won't
    block downstream assets.
    
    Args:
        context: Dagster execution context
        mixed_check_data: DataFrame with score data
        
    Returns:
        AssetCheckResult: WARNING severity result
    """
    low_scores = (mixed_check_data['score'] < 50).sum()
    
    if low_scores > 0:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.WARN,
            description=f"Found {low_scores} scores below 50",
            metadata={"low_score_count": low_scores}
        )
    
    return AssetCheckResult(passed=True, severity=AssetCheckSeverity.WARN, description="All scores are high")

@asset_check(asset=mixed_check_data)
def check_valid_scores_error(context, mixed_check_data: pd.DataFrame) -> AssetCheckResult:
    """
    ERROR check for valid score range.
    
    This check will pass because all scores are in the valid 0-100 range.
    Even if it failed with ERROR severity, it would not automatically block
    downstream assets in current Dagster versions.
    
    Args:
        context: Dagster execution context
        mixed_check_data: DataFrame with score data
        
    Returns:
        AssetCheckResult: ERROR severity result (informational only)
    """
    invalid_scores = ((mixed_check_data['score'] < 0) | (mixed_check_data['score'] > 100)).sum()
    
    if invalid_scores > 0:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            description=f"Found {invalid_scores} invalid scores (outside 0-100 range)",
            metadata={"invalid_score_count": invalid_scores}
        )
    
    return AssetCheckResult(passed=True, severity=AssetCheckSeverity.ERROR, description="All scores are in valid range")

@asset(deps=[mixed_check_data])
def processed_scores(context, mixed_check_data: pd.DataFrame) -> pd.DataFrame:
    """
    Processes scores - executes regardless of check failures.
    
    This asset will execute even though the WARNING check fails. It demonstrates
    that downstream assets run regardless of upstream check severity in current
    Dagster versions.
    
    Args:
        context: Dagster execution context
        mixed_check_data: Input DataFrame with score data
        
    Returns:
        pd.DataFrame: Processed data with grade assignments
    """
    context.log.info("Processing scores...")
    result = mixed_check_data.copy()
    result['grade'] = result['score'].apply(lambda x: 'A' if x >= 90 else 'B' if x >= 80 else 'C' if x >= 70 else 'D' if x >= 60 else 'F')
    return result



# Job to materialize all assets - all will execute regardless of check failures
run_all_assets_job = define_asset_job("run_all_assets")

# Dagster Definitions - includes all assets and their checks
defs = Definitions(
    assets=[
        source_data,
        processed_data,
        summary_stats,
        empty_data,
        downstream_of_empty,
        mixed_check_data,
        processed_scores,
    ],
    asset_checks=[
        check_positive_values_warning,
        check_data_not_empty_error,
        check_empty_data_error,
        check_high_scores_warning,
        check_valid_scores_error,
    ],
    jobs=[run_all_assets_job],
)

if __name__ == "__main__":
    print("=== Dagster Asset Check Severity Demo ===")
    print()
    print("This demo shows the current behavior of asset checks in Dagster:")
    print("Based on GitHub discussions #15880 and #16569, ERROR checks do NOT block downstream execution.")
    print()
    print("IMPORTANT: Current Dagster Behavior (v1.5+)")
    print("=" * 50)
    print("1. WARNING checks (AssetCheckSeverity.WARN):")
    print("   - Indicate warning conditions in the UI")
    print("   - Do NOT block downstream asset execution")
    print("   - Purely informational/alerting purposes")
    print()
    print("2. ERROR checks (AssetCheckSeverity.ERROR):")
    print("   - Indicate error conditions in the UI")  
    print("   - Do NOT automatically block downstream asset execution")
    print("   - Severity is now for UI/alerting, not control flow")
    print()
    print("3. To block downstream execution, you must:")
    print("   - Use @graph_asset with custom control flow logic")
    print("   - Manually raise exceptions in asset functions")
    print("   - Implement custom blocking patterns")
    print()
    print("Test scenarios in this demo:")
    print("-" * 30)
    print("- source_data -> has WARNING check (WILL fail) + ERROR check (WILL pass)")
    print("  Result: processed_data and summary_stats WILL execute anyway")
    print()
    print("- empty_data -> has ERROR check (WILL fail)")
    print("  Result: downstream_of_empty WILL execute anyway (despite ERROR)")
    print()
    print("- mixed_check_data -> has WARNING check (WILL fail) + ERROR check (WILL pass)")
    print("  Result: processed_scores WILL execute anyway")
    print()
    print("Key Takeaway: Asset checks are now primarily for monitoring and alerting.")
    print("For control flow, see @graph_asset examples in GitHub discussion #16569")
    print()
    print("Run with: dagster dev -f asset_check_severity_demo.py")
    print("Then materialize assets to see that ALL downstream assets execute!")
    print("Check the asset checks UI to see the severity indicators.")