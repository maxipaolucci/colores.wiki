## Flink Documentation
* [Documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/overview/)
* [Table API & SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/overview/)
  * [Configuration](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/config/#configuration). This is the configuration to be altered via the [`SET`](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/set/) statement.
* [Sample queries](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/overview/)

## Pages
* [Configuration](./flink_configuration)
* [SQL](./flink_sql)
* [Theory](./flink_theory)

## Tutorials and Courses
### Tutorials
* [General purpose](https://developer.confluent.io/tutorials/#master-advanced-concepts): different tutorials on how to use Flink for things like write aggregations, joins, tumbling windows, hopping windows, cumulating windows, splitting event streams and more. 

### Courses
* [Apache Flink 101](https://developer.confluent.io/courses/apache-flink/intro/)
* [Building Apache Flink Applications in Java](https://developer.confluent.io/courses/flink-java/overview/)

## Flink Faker
* [Source](https://github.com/knaufk/flink-faker)
* [How to use it](https://developer.confluent.io/courses/apache-flink/stream-processing-exercise/#experiment-with-batch-and-streaming)

## Flink environment (docker)
With Docker running, do the following steps to get the Flink SQL CLI running:
```shell
git clone https://github.com/confluentinc/learn-apache-flink-101-exercises.git
cd learn-apache-flink-101-exercises
docker compose up --build -d
docker compose run sql-client
```
At any time you can use the `help;` command to get help from the SQL CLI.
