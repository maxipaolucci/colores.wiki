## Pieces
### Job
A collection of processor steps to accomplish a task. Controlled by the Job manager and tasks where to execute the actions. 

### Processor steps
Nodes in the processing graph. "processor steps" are executed by "[operators](#operators)". 
![image](https://github.com/user-attachments/assets/137fb57d-fb28-4f2e-9c0a-929b15b5372a)

### Operators
Executes the tasks in the step.

### Connectors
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

## Checkpoints and Recovery
In order to be reliable Flink relies in snapshots of its state. All snapshots are stored in durable, distributed file system, such as S3.

### Snapshots
These snapshots come in two different formats:
- **checkpoints**: is an automatic snapshot created and handle by Flink for the purpose of automatic recovery from failures i.e.: a node fail requiring a new one to be deployed to continue processing. Flink takes periodic snapshots.
- **savepoints**: is write in a format that's better for operational flexibility to enable manual operational tasks such as deploying a new Flink version or deploying a new version of your application, i.e.: migrating some existing Flink state, this is only allowed with **savepoints**.

### Recovery
For recovering, Flink uses **checkpoints**. The snapshots "table" capture the offsets that the source produce and are being processed by partition and Flink does not process nothing passing those offsets. Then the sink register all transactions IDs for each snapshot of anything processed and commited until and not passing the last offset registered in the snapshot.
- Flink guarantees exactly-once delivery with recovery.
- Recovery involves restarting the entire Flink cluster from the most recent snapshot, not just the node that failed.

## Stateful vs Stateless
**Stateless** operations doesn't required to store information in a state, they can be process in memory on the fly.

**Stateful** operations as `count()`, `GROUP BY` require to store partial info in a state in a local cache and also Flink uses S3 to store from time to time the cache state to be able to recover in cases of unexpected shutdown. This could be problematic in `streaming` mode if we don't know the amount of storage required for keep the state indefinitely i.e.: we have a `GROUP BY` a column that could have billions of different values (which is not a problem if the column could have a bounded amount of different values as a person age (something between 1 and 120)). We can solve this problem using `time-windowed` queries which are also more performant. 

Check this [video](https://developer.confluent.io/courses/apache-flink/stateful-stream-processing/). 


![image](https://github.com/user-attachments/assets/8a6031c0-9a87-41f6-b162-b8fdd543964b)

## Windowing
With windowing, in `streaming` mode, we can process events more effectively to solve the potential issues that will introduce **stateful** unbounded queries as explained in [Stateful vs Stateless](#stateful-vs-stateless) section. 

When using windowing: 
* results are not delivered until the window is closed (which could involve some time delay tradeoff against performance if you really care about real-time events). 
* Also some events could be dropped in specific types of windows. [See watermarks](#watermarks) section.

What Flink SQL needs in order to safely implement windowing (i.e., windows that **will be cleaned up** once they're no longer changing) is
* an input table that is append-only 
* and a designated `timestamp` column with timestamps that are known to be advancing

Flink SQL calls a `timestamp` column like this a time attribute, and time attributes come in two flavors: **processing time** (also known as wall clock time) and **event time**. i.e.: when we're counting page views per second, the distinction is this:
* When windowing with **processing time**, a page view is counted based on the second during which it is processed, rather than when it occurred.
* When windowing with **event time**, a page view is counted based on when it occurred, rather than when it is processed.

[See Event time vs Processing time](#event-time-vs-processing-time) section.

When using a time attribute column based on **processing time**, it's obvious that time will be always advancing.

On the other hand, working with **event time** is trickier: just because a table has a `timestamp` column doesn't necessarily imply that those timestamps are advancing. As the problem explained in [Event time vs Processing time](#event-time-vs-processing-time). To deal with this, Flink relies something called **[watermarks](#watermarks)** to measure the progress of **event time**.

When working with windows that use **processing time**, this requires adding a `timestamp` column that is tied to the system's time-of-day clock. This processing-time-based `timestamp` column is an example of a **computed** column, meaning a column whose value is computed, rather than being physically present in the event stream. In this case we want to use the built-in `PROCTIME()` function. You can add such a column to i.e. the `pageviews` table like this:

```sql
ALTER TABLE pageviews ADD `proc_time` AS PROCTIME();
```

With this column, Flink SQL includes special operations for windowing, which we can now take advantage of. This requires setting up the query in a particular way, using one of the built-in window functions, such as `TUMBLE`

```sql
SELECT
  window_start, count(url) AS cnt
FROM TABLE(
  TUMBLE(TABLE pageviews, DESCRIPTOR(proc_time), INTERVAL '1' SECOND))
GROUP BY window_start;
```

The built-in `TUMBLE` function used in this query is an example of a table-valued function. This function takes three parameters
* a table descriptor (`TABLE pageviews`)
* a column descriptor for the time attribute (`DESCRIPTOR(proc_time)`)
* a time interval to use for windowing (one second)
and it returns a new table based on the input table, but with two additional columns added to aid with windowing. To see how this works, try executing this part of the windowing query on its own:

```sql
SELECT *
FROM TABLE(TUMBLE(TABLE pageviews, DESCRIPTOR(proc_time), INTERVAL '1' SECOND));
```

What you're seeing is that the table returned by the `TUMBLE` function has `window_start` and `window_end` columns indicating which one-second-long window each `pageview` event has been assigned to.

`GROUP BY window_start` aggregates together all of the pageview events assigned to each window, making it easy to compute any type of aggregation function on these windows, such as counting.

There are different types of windowing:
- **Tumble**: windows have a fixed intervals and do not overlap.
- **Hop**: windows have a fixed intervals and overlap
- **Cumulate**: tumbling windows with early firing in a fixed window interval. 
- **Session**: The `SESSION` function groups elements by sessions of activity. In contrast to `TUMBLE` windows and `HOP` windows, session windows do not overlap and do not have a fixed start and end time. Instead, a session window closes when it doesn’t receive elements for a certain period of time, i.e., when a gap of inactivity occurred. A session window should be configured with a static session gap which defines how long the period of inactivity is. When this period expires, the current session closes and subsequent elements are assigned to a new session window.

Read more and see some example images of [Windowing types](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/window-tvf/) on that link.

Further reading
* [Time attributes](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/concepts/time_attributes/)
* [Example queries for windowing](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/sql/queries/window-agg/)

## Event time vs Processing time
* **event time**: when the event was created or recorded at its original source.
* **processing time**: when the event, later on, is being processed. This time varies between applications.

**Event time** is generally preferred because it is consistent and working with it should produce deterministic results. **Processing time** can be simpler to work with and so it is sometimes chosen for that reason. 

The problem is that working with **event time** could yield to out of order events if the processing for an earlier event takes longer than the processing for a later one. The solution for this problem, only occasioned by using **event time** streaming can be solved using what it is called **[watermarks](#watermarks)** 

## Watermarks
The main role of watermarks is to enable time-based operations, like windowing, to produce the results when the time is right. Otherwise, when the stream is out-of-order, it can be difficult to know how long to wait for events that may, or may not, still arrive.

When using **event time** based timestamp for [windowing](#windowing), watermarks are used to solve the possibly "out of order" of events happening while events goes through different processing times by parallel [processor steps](#processor-steps) in your application. [See course explanation here](https://youtu.be/sdhwpUAjqaI?si=4ssTGBTRrIoCrlvK&t=54).

A **watermark** is used to build some kind of heuristic to assume when a window is "probably" complete, meaning all events that must fall in the window based on its **event time** was already added to it. This is an approximation that we can tune negotiating a tradeoff between fastest delivery of results (when the window closes) vs losing the less amount of events (considering that an event that doesn't make it the window is dropped). Is about making an assumption about how out-of-order the stream could be. A **watermark** is the max timestamp seen so far, minus this out-of-orderness estimate.

In the following image the out-of-orderness assumption made is 5 minutes.
![image](https://github.com/user-attachments/assets/a67d0e56-7ff2-4422-9ff2-83c316dca30f)

In the previous image the assumed out-of-orderness made of 5 minutes worked perfectly, but could not be always the case.
* using 5 minutes is for the purpose of the example, but it is exaggerated, results will take 5 minutes longer to produce results.
* the actual formula Flink uses is: `max_timestamp - out_of_orderness - 1ms`
* Technically speaking, there's always a watermark. If you see in the metrics, you may see -9223372036854775808, this is a very small number used by Flink implementation if not defined. I means the watermark generator hasn't seen any event yet.

### Usage
To define a watermark we do something like
```sql
CREATE TABLE `pageviews` (
  ... -- other fields
  `ts` TIMESTAMP(3),
  WATERMARK FOR `ts` AS ts - INTERVAL '5' SECOND
)
WITH (
  ...  -- other properties the same as before
  'fields.ts.expression' =  '#{date.past ''5'',''1'',''SECONDS''}'
);
```
In the previous example, the ts field is generated with the [Flink Faker](./flink#flink-faker) generator with an expresion that generates a timestamp between `1` and `5` seconds in the past. So our max `out-of-orderness` would be at most `5` seconds, that is what we set in the `WATERMARK` expression.
 
### Troubleshooting
- If the stream is not producing results could be related to bad use of **watermarks**. To debug this as the problem you can try switching from **event time** to **processing time** which doesn't uses **watermarks**, if works then something is wrong with the **watermarks**.
- Streams/partitions that are idle do not advance the watermark. This prevents windows from producing results. Solutions might be:
  - Balance the partitions so none are empty or idle. i.e.: define the table to use `sink.partitioner = 'default'`. See [here](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/kafka/#connector-options) for options.
  - Send keep-alive events.
  - Configure the watermarking to use idleness detection. Flink then will ignore idle partitions. See [here](./flink_configuration#idle-partitions)

### Summary
- Not needed when using **processing time** (wall clock) for events.
- Not needed for `batch` mode processing.
- Are needed for triggering actions based on **event time**, e.g. closing a window.
- Provide control over the tradeoff between completeness and latency. Big out-of-orderness assumptions more latency but you guarantee capturing all the events, small out-of-orderness less latency but might lose events.
- Flink SQL drops late events; the DataStream API offers more control.
- Potentially sources that might become idle need special attention.
- the actual formula Flink uses is: `max_timestamp - out_of_orderness - 1ms`