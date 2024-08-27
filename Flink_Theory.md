## Job
A collection of processor steps to accomplish a task. Controlled by the Job manager and tasks where to execute the actions. 

## Processor steps
Nodes in the processing graph. "processor steps" are executed by "[operators](#operators)". 
![image](https://github.com/user-attachments/assets/137fb57d-fb28-4f2e-9c0a-929b15b5372a)

## Operators
Executes the tasks in the step.

## Connectors
The arrows in the graph. If the query is printed in the CLI using `EXPLAIN` you can see the connector named as `Exchange`.
i.e.: for the graph represented in [processor steps](#processor-steps) section:
```
...

== Optimized Execution Plan ==
GroupAggregate(select=[COUNT(*) AS EXPR$0])
+- Exchange(distribution=[single])
   +- Calc(select=[0 AS $f0])
      +- TableSourceScan(table=[[default_catalog, default_database, pageviews]], fields=[url, user_id, browser, ts])

...
```
The `Exchange` in the query plan is separating the two tasks in the job graph, one of which is getting the input from the source and selecting the appropriate fields (all of them, in this case, since we did `select *`), and the other task is computing the grouped aggregation.

## Stateful vs Stateless
**Stateless** operations doesn't required to store information in a state, they can be process in memory on the fly.

**Stateful** operations as `count()`, `GROUP BY` require to store partial info in a state in a local cache and also Flink uses S3 to store from time to time the cache state to be able to recover in cases of unexpected shutdown. This is only problematic in streaming mode if we don't know the amout of storage is required for keep the state indefinitely. But we can use time-windowed queries which solve this problem and queries are more performant. 

Check this [video](https://developer.confluent.io/courses/apache-flink/stateful-stream-processing/). 


![image](https://github.com/user-attachments/assets/8a6031c0-9a87-41f6-b162-b8fdd543964b)
