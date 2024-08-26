## Documentation
[Table API & SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/overview/)

## Alter table
Alters a table config (see create table)
```sql
ALTER TABLE `pageviews` SET ('rows-per-second' = '10');
```

## Create table
### This is using a generator called [flink-faker](https://github.com/knaufk/flink-faker)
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

## Select
### Select 10 rows from table
This creates a job with a single "processor step" (see [theory](./theory#processor-steps))
```sql
select * from <TABLE_NAME> limit 10;
```
where:
  * TABLE_NAME: the name of the table.

### Select count(*)
This creates a job with two "processor steps" (see [theory](./theory#processor-steps)) one for the select to filter the data and the other for executing the count(*) operation.
```sql
select count(*) from <TABLE_NAME> where browser = 'firefox'; 

