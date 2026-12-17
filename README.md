# clickstream-lakehouse

A set of small repositories that build a lakehouse for one web shop's data, one technique per
repository. Each one runs locally from its Makefile, documents itself in marimo notebooks whose
every claim is an `assert`, and has tests; the ones with a Docker stack also test against it.

All of them use the same shop: its clickstream, users, orders and order status changes come
from one generator, with the dirt real sources have (duplicates, late events, bots, a schema
change).

## The repositories

| # | Repository | What it shows | Stack | Notebooks |
|---|---|---|---|---|
| 1 | [clickstream-gen](https://github.com/jjabuk/clickstream-gen) | The shop's data, one day at a time, dirty on purpose | Python, DuckDB | • [How dirty is one day of a shop's clickstream?](https://jjabuk.github.io/clickstream-gen/01_one_dirty_day.html) |
| 2 | [iceberg-wap](https://github.com/jjabuk/iceberg-wap) | A daily file into an Iceberg table with write-audit-publish: a broken delivery never reaches `main` | PyIceberg, Lakekeeper, Garage, DuckDB | • [How do you keep a broken delivery out of a table?](https://jjabuk.github.io/iceberg-wap/01_write_audit_publish.html) |
| 3 | [kafka-to-iceberg](https://github.com/jjabuk/kafka-to-iceberg) | A stream and a change log into Iceberg with Kafka Connect, each message once | Kafka, Schema Registry, Kafka Connect, Debezium, Iceberg Sink | • [How does a Kafka topic land in an Iceberg table?](https://jjabuk.github.io/kafka-to-iceberg/01_kafka_connect_to_iceberg.html)<br>• [How do the changes in a Postgres database reach Iceberg?](https://jjabuk.github.io/kafka-to-iceberg/02_postgres_changes_to_iceberg.html)<br>• [How is a stream audited before anyone reads it?](https://jjabuk.github.io/kafka-to-iceberg/03_write_audit_publish_for_the_stream.html) |
| 4 | [pyspark-on-sail](https://github.com/jjabuk/pyspark-on-sail) | The clickstream cleaned and sessionized in the PySpark DataFrame API: duplicates, late events, bots, sessions, a closed funnel and identity stitching, each checked row for row against the same SQL | PySpark on Sail, DuckDB, polars | • [Cleaning a week of click events in PySpark, on Sail](https://jjabuk.github.io/pyspark-on-sail/01_clean_the_events.html)<br>• [Sessions, a closed funnel and who a visitor is, in PySpark on Sail](https://jjabuk.github.io/pyspark-on-sail/02_sessions_funnel_identity.html) |
| 5 | [pyspark-to-garage](https://github.com/jjabuk/pyspark-to-garage) | One PySpark client on Sail and on Spark 4, the same answers; what a write leaves in Garage, as Parquet files and as an Iceberg table both engines share | PySpark, Sail, Spark 4, Iceberg, Polaris, Garage, DuckDB | • [Can one PySpark client run on two engines without a code change?](https://jjabuk.github.io/pyspark-to-garage/01_one_client_two_engines.html)<br>• [What does a write leave in Garage?](https://jjabuk.github.io/pyspark-to-garage/02_what_a_write_leaves_in_garage.html) |
| 6 | [pyspark-joins-and-skew](https://github.com/jjabuk/pyspark-joins-and-skew) | How Spark joins the clicks with the products, broadcast or sort-merge; the skew bots cause, found in Spark's event log and fixed four ways; exercises with checked answers | PySpark, Spark 4, DuckDB | • [Broadcast or sort-merge: how does Spark join the clicks with the products?](https://jjabuk.github.io/pyspark-joins-and-skew/01_broadcast_or_sort_merge.html)<br>• [One product, a quarter of the events: finding and fixing a skewed join](https://jjabuk.github.io/pyspark-joins-and-skew/02_find_and_fix_skew.html) |
| 7 | [pyspark-iceberg-maintenance](https://github.com/jjabuk/pyspark-iceberg-maintenance) | Daily files into bronze and silver with PySpark and `MERGE INTO`; late events, then compaction and snapshot expiry; which files a query opens, and schema and partition evolution | PySpark on Sail, Polaris, Garage, DuckDB | • [How do daily event files become a clean silver table?](https://jjabuk.github.io/pyspark-iceberg-maintenance/01_files_to_silver.html)<br>• [What do late events do to an Iceberg table, and how do you keep it healthy?](https://jjabuk.github.io/pyspark-iceberg-maintenance/02_late_events_and_maintenance.html)<br>• [Which files does a query never open?](https://jjabuk.github.io/pyspark-iceberg-maintenance/03_file_pruning_and_sort_order.html)<br>• [Can silver change without rewriting its files?](https://jjabuk.github.io/pyspark-iceberg-maintenance/04_schema_and_partition_evolution.html) |
| 8 | [dbt-star-schema](https://github.com/jjabuk/dbt-star-schema) | The shop's orders, users and page views modelled into a Kimball star: grains, tests and enforced contracts, an accumulating snapshot of orders, SCD2 users from a dbt snapshot, and an incremental fact that late events still reach | dbt Core, DuckDB, polars | • [A web shop's star schema, in dbt on DuckDB](https://jjabuk.github.io/dbt-star-schema/01_grain_and_the_star.html)<br>• [The users' history: SCD2 from a dbt snapshot](https://jjabuk.github.io/dbt-star-schema/02_users_history_scd2.html)<br>• [An incremental fact, and the events a filter loses](https://jjabuk.github.io/dbt-star-schema/03_incremental_late_events.html) |
| 9 | [trino-on-iceberg](https://github.com/jjabuk/trino-on-iceberg) | Three engines on one set of Iceberg tables: Sail writes, Trino and DuckDB read and write; the same questions compared exactly, and where the answers differ (integer division, averages of decimals, dialects, time zones) | Trino, PySpark on Sail, DuckDB, Polaris, Garage, Harlequin | • [One Iceberg table, three engines](https://jjabuk.github.io/trino-on-iceberg/01_one_table_three_engines.html)<br>• [The same question, three answers](https://jjabuk.github.io/trino-on-iceberg/02_same_question_three_answers.html) |
| 10 | [dbt-automation](https://github.com/jjabuk/dbt-automation) | A dbt project checked the way a team's pipeline would check it: dbt lint, dbt check, unit tests and contracts, a slim build of what a pull request changed deferred to production, and the incremental model replayed day by day against a full rebuild | dbt v2, DuckDB, GitHub Actions, polars | • [Checks before the data](https://jjabuk.github.io/dbt-automation/01_checks_before_the_data.html)<br>• [A slim build, deferred to production](https://jjabuk.github.io/dbt-automation/02_slim_build_and_defer.html)<br>• [An incremental model, replayed day by day](https://jjabuk.github.io/dbt-automation/03_incremental_replay.html) |
| 11 | [dbt-sessions](https://github.com/jjabuk/dbt-sessions) | The sessions, closed funnel, 7-day conversion and weekly returning visitors of the shop as dbt models, with a visitor's cookies stitched to one person; the first week equals pyspark-on-sail's sessions | dbt v2, DuckDB, polars | • [Sessions and identity](https://jjabuk.github.io/dbt-sessions/01_sessions_and_identity.html)<br>• [The funnel and returning visitors](https://jjabuk.github.io/dbt-sessions/02_funnel_and_returning_visitors.html)<br>• [Why fct_sessions is a table](https://jjabuk.github.io/dbt-sessions/03_why_sessions_are_a_table.html) |
| 12 | [airflow-cosmos](https://github.com/jjabuk/airflow-cosmos) | A daily Airflow 3 DAG over the simulated days: a day landed, audited and published, then dbt built by Cosmos in watcher mode; a backfill, a broken delivery and its recovery, and a deadline on the wall clock | Airflow 3, Cosmos, dbt v2, DuckDB, polars | • [A backfill, a broken delivery, and its recovery](https://jjabuk.github.io/airflow-cosmos/01_backfill_and_recovery.html) |
| 13 | [dbt-on-trino](https://github.com/jjabuk/dbt-on-trino) | The shop's page views per day as an incremental dbt model on Iceberg through Trino, one arrival day at a time: late events update earlier days and a rerun changes nothing, checked against polars over the files | dbt-core, Trino, Iceberg, Polaris, polars | • [How does dbt add one day to an Iceberg table without counting anything twice?](https://jjabuk.github.io/dbt-on-trino/01_incremental_model_on_iceberg.html) |

Coming next:

- **Flink streaming**: processing the clickstream on its way, with sessions, watermarks and late
  events, and Flink CDC.
- **Dashboards and a semantic layer**: Evidence on the star, and the metrics defined once in dbt
  for BI tools such as Looker and Tableau.

## Where to start

Take them in order. `clickstream-gen` explains the data and its dirt. `iceberg-wap` introduces
the lakehouse the later repositories use: Garage as the S3 store, an Iceberg REST catalog
(Lakekeeper). `kafka-to-iceberg` replaces the daily file with Kafka.
`pyspark-on-sail` goes back to daily files and starts PySpark from the beginning, on Sail
alone: the DataFrame API and window functions on the shop's clicks, checked against SQL.
`pyspark-to-garage` puts the same client on two engines and follows every file a write leaves
in Garage, with Apache Polaris as the catalog. `pyspark-joins-and-skew` stays with PySpark
on Spark 4 and reads how it runs a join, from the plans and the event log, down to one
overloaded task. `pyspark-iceberg-maintenance`
loads the files into bronze and silver on the same kind of stack as `pyspark-to-garage`, keeps
the tables healthy, and shows how their layout decides what a query reads. `dbt-star-schema`
leaves Spark for SQL: dbt on DuckDB, with no server, models the shop into a star and keeps its
history, built one day at a time as a daily job would. `trino-on-iceberg` goes back to the
lakehouse of `pyspark-iceberg-maintenance` and adds Trino and DuckDB to the same tables, to
check how far the same SQL gives the same answers. `dbt-automation` takes a small dbt project
through the checks a pipeline runs before a merge, with dbt v2. `dbt-sessions` builds
pyspark-on-sail's sessions, funnel and identity stitching again, as dbt v2 models, and counts
returning visitors and conversion by person rather than by cookie. `airflow-cosmos` runs a
small dbt project from Airflow, one simulated day per run, and replays the history by
backfill, with a broken delivery on the way. `dbt-on-trino` runs dbt on the
lakehouse itself: an incremental merge into an Iceberg table through Trino.

Each repository stands alone: it takes the generator as a package, pinned to a tag, and brings
its own Docker stack where it needs one, on ports that do not collide with the others, so they
can run side by side.
