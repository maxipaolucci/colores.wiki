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

## Select
### Select 10 rows from table
```sql
select * from <TABLE_NAME> limit 10;
```
where:
  * TABLE_NAME: the name of the table.

