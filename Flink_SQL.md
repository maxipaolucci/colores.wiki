## Documentation
* [Table API & SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/overview/)
* [Sample queries](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/overview/)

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
  'sink.partitioner' = 'fixed'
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
### Show tables
Shows a list of all tables in Flink.
```sql
show tables;
```