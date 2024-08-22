## Flink mode
### Batch
Only bounded streams. You see all the results at once at the end of the batch
```sql
set 'execution.runtime-mode' = 'batch';
```

### Streaming
Bounded or unbounded streams. You see results as events arrive one by one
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