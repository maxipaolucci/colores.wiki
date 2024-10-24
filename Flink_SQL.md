## Documentation
* [Table API & SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/overview/).
* [Sample queries](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/overview/).
* [Create tables map to Kafka topics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/kafka/) 
* For help in Flink SQL console use `help;` command.

## Alter
### Adds column to a table

```sql
-- In this case we add a computed column to a table. A column which valued is computed rather than come in the event
ALTER TABLE <TABLE_NAME> ADD `proc_time` AS PROCTIME();

-- adds a watermark attached to an existent timestamp `ts` column
ALTER TABLE MyTable ADD WATERMARK FOR ts AS ts - INTERVAL '3' SECOND

-- adds multiple things
ALTER TABLE MyTable ADD (
    log_ts STRING COMMENT 'log timestamp string' FIRST,
    ts AS TO_TIMESTAMP(log_ts) AFTER log_ts,
    PRIMARY KEY (id) NOT ENFORCED,
    WATERMARK FOR ts AS ts - INTERVAL '3' SECOND
);
```
### Alters a table config
See [create table from connector config](#create-table-from-connector).
```sql
ALTER TABLE `pageviews` SET ('rows-per-second' = '10');
```

## Create
### Create table from connector 
This is using a generator called **flink-faker** (See how to use it in [Flink homepage](./flink#flink-faker))
```sql
CREATE TABLE `bounded_pageviews` (
  `url` STRING,
  `user_id` STRING,
  `browser` STRING,
  `ts` TIMESTAMP(3)
)
WITH (
  'connector' = 'faker',
  'number-of-rows' = '500',
  'rows-per-second' = '100',
  'fields.url.expression' = '/#{GreekPhilosopher.name}.html',
  'fields.user_id.expression' = '#{numerify ''user_##''}',
  'fields.browser.expression' = '#{Options.option ''chrome'', ''firefox'', ''safari'')}',
  'fields.ts.expression' =  '#{date.past ''5'',''1'',''SECONDS''}'
);
```

### Create a table map to a Kafka topic
This command only creates a table in Flink map to the specified topic, but doesn't not start sending events to it until we trigger with an [insert command](#insert-from-select-to-topic).
See this [documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/kafka/) for more properties.

```sql
CREATE TABLE pageviews_kafka (
  `url` STRING,
  `user_id` STRING,
  `browser` STRING,
  `ts` TIMESTAMP(3)
) WITH (
  'connector' = 'kafka',
  'topic' = '<TOPIC_NAME>',
  'properties.group.id' = '<GROUP_ID>',
  'scan.startup.mode' = 'earliest-offset',
  'properties.bootstrap.servers' = '<BOOTSTRAP_SERVER>',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = 'PLAIN',
  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.plain.PlainLoginModule required username="<API_KEY>" password="<API_SECRET>";',
  'value.format' = 'json',
);
```
where:
  * API_KEY/API_SECRET: the credentials for the Kafka cluster.

### Creates a table with a watermark attached to a timestamp column
```sql
CREATE TABLE `pageviews` (
  ... -- other fields the same as before
  `ts` TIMESTAMP(3),
  WATERMARK FOR `ts` AS ts - INTERVAL '5' SECOND
)
WITH (
  ...  -- other properties the same as before
  'fields.ts.expression' =  '#{date.past ''5'',''1'',''SECONDS''}'
);
```
For explanation read more about watermarks [here](./flink_theory#watermarks).

## Describe
### Describe a table to see its columns and types
```sql
describe <TABLE_NAME>;
```

## Explain
Use `EXPLAIN` to obtain low level information of how the query is interpreted and processed by Flink jobs. See more in [docs](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/sql/explain/).
```sql
EXPLAIN select count(*) from <TABLE_NAME>;
```
The output is similar to what you can see in Flink UI for the job graph. i.e.:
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

## Insert
### Insert from select to topic
```sql
insert into <DESTINATION_TABLE> select * from <SOURCE_TABLE>;
```
where:
  * SOURCE_TABLE: The table map to a something that produces events. A connector, a topic. See [here](#create-table-from-connector)
  * DESTINATION_TABLE: is a table map to a Kafka topic. See [here](#create-a-table-map-to-a-kafka-topic)

## Match Recognize
Besides windowing, another operation that requires paying attention to time is pattern matching. For example, a pattern might involve finding users who first did one thing, and then another -- which requires that we first sort the stream by time, so that the pattern matching engine can process the event stream in the order in which the events actually occurred.

With streams that use processing time, the events are already (automatically) in order, but with **event time**, sorting doesn't come for free, and requires **watermarks** column defined in your table (see [Creates a table with a watermark attached to a timestamp column](#creates-a-table-with-a-watermark-attached-to-a-timestamp-column) or [Adds column to a table](#adds-column-to-a-table)). 

Flink SQL includes support for `MATCH_RECOGNIZE`, which is a part of the SQL standard that makes it much easier to implement pattern matching.

The query below finds cases where users had two `pageview` events using two different browsers within one second. In this query, `PARTITION BY user_id` specifies that the matching is to be done independently for each user. `ORDER BY ts` indicates which column to use as the time attribute for sorting. The `PATTERN` and `DEFINE` clauses establish the pattern to be matched.
```sql
SELECT *
FROM pageviews
    MATCH_RECOGNIZE (
      PARTITION BY user_id
      ORDER BY ts
      MEASURES
        A.browser AS browser1,
        B.browser AS browser2,
        A.ts AS ts1,
        B.ts AS ts2
      PATTERN (A B) WITHIN INTERVAL '1' SECOND
      DEFINE
        A AS true,
        B AS B.browser <> A.browser
    );
```
In this case, the pattern will match any two events A and B (for the same `user_id`), where B comes immediately after A (and within one second), and the two events used different browsers (`B.browser <> A.browser`).

The `MEASURES` clause is defining the columns that will be included in the result, in addition to the `user_id` (which is included automatically).

`MATCH_RECOGNIZE` is much more powerful than this example suggests. See [the documentation](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/sql/queries/match_recognize) for more examples and details.

While the query above is running, take a look in the Flink UI, which is at http://localhost:8081/. When you examine the job for this query, you will see that it has watermarks, and they are advancing:
![image](https://github.com/user-attachments/assets/09ed9670-fbaf-433a-b47a-06af92a67039)

## Protobuf Mappings
When mapping protobuf nested messages to Flink SQL fields use `ROW<>`
i.e.
```proto
syntax = "proto3";

message Address {
  string street = 1;
  string city = 2;
  int32 zip_code = 3;
}

message Person {
  string name = 1;
  int32 age = 2;
  Address address = 3;  // Nested message
}
```
maps to 
```sql
-- creation
CREATE TABLE person_table (
  name STRING,
  age INT,
  address ROW<street STRING, city STRING, zip_code INT>  -- Nested message as ROW
) WITH (
  ...
  'protobuf.message-class' = 'com.example.Person',  -- Fully qualified class name of the outer Protobuf message
  ...
);

-- read
SELECT name, address.city FROM person_table;
SELECT * FROM person_table WHERE address.zip_code = 12345;
```

## Select
### Select 10 rows from table
This creates a job with a single "processor step" (see [theory](./flink_theory#processor-steps))
```sql
select * from <TABLE_NAME> limit 10;
```
where:
  * TABLE_NAME: the name of the table.

### Select count(*)
This creates a job with two "processor steps" (see [theory](./flink_theory#processor-steps)) one for the select to filter the data and the other for executing the count(*) operation.
```sql
select count(*) from <TABLE_NAME> where <COLUMN> = <SOME_VALUE>; 
```
### Select count grouping by field
```sql
select <COLUMN_A>, count(*) from <TABLE_NAME> group by <COLUMN_A>;
```

## Show
```sql
-- Shows a list of all tables in Flink cluster.
SHOW TABLES;

-- Shows a list of all jobs in Flink cluster.
SHOW JOBS;

-- Show a list of all available Flink functions out of the box.
SHOW FUNCTIONS;

-- Show create table command
SHOW CREATE TABLE <TABLE_NAME>;
```