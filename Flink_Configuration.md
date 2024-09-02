## Documentation
* [Flink configuration settings](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/)

## Checkpoint and Recovery
### Enable checkpointing
By default checkpointing is disabled. Enable it by setting a ms value.
```sql
set 'execution.checkpointing.interval' = '1000';
```
In a simple scenario, where the results are being displayed in the SQL Client only, it was enough to enable checkpointing to get Flink SQL to run this query with exactly once semantics.

If you want to achieve the same consistency guarantee with a **Kafka sink**, more configuration is required. See the [documentation on consistency guarantees for the Kafka sink](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/table/kafka/#consistency-guarantees) for more information.

## Flink mode
### Batch
* Only bounded streams. 
* You see all the results at once at the end of the job.
* Execution proceeds in stages, running as needed. Save some resources.
* Failure recovery does a reset and full restart.
* Exactly-once guarantees.
* More efficient, less complex.

```sql
set 'execution.runtime-mode' = 'batch';
```

### Streaming
* Bounded or unbounded streams.
* You see results as events arrive.
* Entire pipeline must be always running.
* Failure recovery resumes from a recent snapshot.
* Exactly once guarantee.
* Monitoring and alerting.
* Fraud detection.
* More complex.

```sql
set 'execution.runtime-mode' = 'streaming';
```

## Results mode
### Default
This is the normal mode, it just shows what you ask for in your queries
```sql
set 'sql-client.execution.result-mode' = 'table';
```

### Changelog
It shows a little more. Shows the internal operation happening in the sink table. This won't affect the internal behavior of the runtime, but it will change how the SQL Client displays the results. In `changelog` mode, the SQL Client doesn't just update the "row" in place, but instead displays each message in the stream of updates it's receiving from the Flink SQL runtime.
```sql
set 'sql-client.execution.result-mode' = 'changelog';
```

## Watermarks
### Idle partitions
This is how to configure Flink to be able to workout the problem when using watermarks with idle partitions. Set Flink to ignore those after a timeout elapsed. See [here](./flink_theory#troubleshooting) for more context of when to use this setting.
```sql
set 'table.exec.source.idle-timeout' = '<MS_TIMEOUT>';
```
Where:
  * MS_TIMEOUT: the amount of milliseconds to wait. i.e.: `2000`