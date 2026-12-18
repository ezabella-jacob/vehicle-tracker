# Benchmark results

## Machine

| Component | Details |
| --- | --- |
| CPU | |
| RAM | |
| OS | |

## MQTT load

| Parameter or result | Value |
| --- | --- |
| Vehicles | |
| Target rate (readings/s) | |
| Duration (s) | |
| Send log | |
| Total sent | |
| Actual send rate (readings/s) | |

## WebSocket latency

| Parameter or result | Value |
| --- | --- |
| WebSocket URL | |
| Clients | |
| Vehicles | |
| Target rate (readings/s) | |
| Duration (s) | |
| Receive grace period (s) | |
| Send log | |
| Total sent | |
| Actual send rate (readings/s) | |
| p50 (ms) | |
| p95 (ms) | |
| p99 (ms) | |
| Maximum (ms) | |

Add one row for each client.

| Client | Matched messages received |
| --- | --- |
| | |

## Database loss

| Parameter or result | Value |
| --- | --- |
| Send log | |
| Settle time (s) | |
| Sent | |
| Stored (unique readings) | |
| Stored rows | |
| Rows lost | |
| Loss (%) | |

## TimescaleDB outage

| Parameter or result | Value |
| --- | --- |
| API base URL | |
| Vehicles | |
| Target rate (readings/s) | |
| Duration (s) | |
| Configured downtime (s) | |
| Recovery timeout (s) | |
| Settle time (s) | |
| Send log | |
| Sent | |
| Actual send rate (readings/s) | |
| Stored (unique readings) | |
| Stored rows | |
| Rows lost | |
| Loss (%) | |
| Recovery time (s) | |

## REST API latency

| Parameter | Value |
| --- | --- |
| API base URL | |
| History vehicle ID | |
| Requests per endpoint | |
| Parallel requests | |
| Request timeout (s) | |

| Endpoint | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | --- | --- |
| Latest | | | |
| History | | | |

## Latest-positions optimization

| `/api/vehicles/latest` latency | Before (ms) | After (ms) |
| --- | --- | --- |
| p50 | | |
| p95 | | |
| p99 | | |

## Cleanup

| Result | Value |
| --- | --- |
| Rows deleted | |
