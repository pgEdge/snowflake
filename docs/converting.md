# Converting a PostgreSQL Sequence to a Snowflake Sequence

You cannot directly create a snowflake sequence; you must first create a sequence in Postgres and then convert it. Sequences are created explicitly with the `CREATE SEQUENCE` command but are also implicitly created by `GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY` table columns or `SERIAL` and `BIGSERIAL` columns. `GENERATED AS IDENTITY` is the recommended ANSI SQL method.

You can use the `snowflake.convert_sequence_to_snowflake()` function to convert individual sequences to snowflake sequences. Note that this converts the sequence definition; existing values in a sequence column will not change. The command syntax in SQL is:

    `SELECT snowflake.convert_sequence_to_snowflake('sequence_name');`

**Where**

`sequence_name` is the name of a sequence.

There are a number of ways to return a list of sequences. One way is to use the Postgres [`psql client`](https://www.postgresql.org/docs/current/app-psql.html) to execute the following command:

```
    \ds
```

Another way is to query metadata catalog information directly in `psql` or another SQL editor.

```
    SELECT * FROM information_schema.sequences;
```

The second command will include data type information, which is useful for learning which sequences will be converted to the BIGINT data type (64 bits).


## Example: Converting an Existing Sequence

The example that follows demonstrates using the psql command line to convert a sequence; in this example, we are using a table named `orders` that has three columns; the last column is a sequence named `id`:

```
acctg=# CREATE TABLE orders (customer VARCHAR, invoice VARCHAR, id bigserial PRIMARY KEY);
CREATE TABLE
```

After creating the table, we insert data into the `orders` table. We only need to provide content for the first two columns, since the sequence definition keeps track of the value of the third column and adds it as needed:

```
acctg=# INSERT INTO orders VALUES ('Chesterfield Schools', 'art_9338');
INSERT 0 1
acctg=# INSERT INTO orders VALUES ('Chesterfield Schools', 'math_9663');
INSERT 0 1
acctg=# INSERT INTO orders VALUES ('Albemarle Schools', 'sci_2009');
INSERT 0 1
acctg=# INSERT INTO orders VALUES ('King William Schools', 'sci_7399');
INSERT 0 1
acctg=# INSERT INTO orders VALUES ('King William Schools', 'art_9484');
INSERT 0 1
acctg=# INSERT INTO orders VALUES ('Hanover Schools', 'music_1849');
INSERT 0 1
acctg=# INSERT INTO orders VALUES ('Washington Schools', 'hist_2983');
INSERT 0 1
```
When we select the rows from our table, we can see the sequence numbers in the `id` column:

```
acctg=# SELECT * FROM orders;
       customer       |  invoice   | id 
----------------------+------------+----
 Chesterfield Schools | art_9338   |  1
 Chesterfield Schools | math_9663  |  2
 Albemarle Schools    | sci_2009   |  3
 King William Schools | sci_7399   |  4
 King William Schools | art_9484   |  5
 Hanover Schools      | music_1849 |  6
 Washington Schools   | hist_2983  |  7
(7 rows)
```

To convert the sequence definition for the `orders` table to use Snowflake sequences, invoke the following command in `psql` or another SQL editor:

```
SELECT snowflake.convert_sequence_to_snowflake('orders_id_seq'::regclass);
```

The conversion process modifies the sequence definition to use Snowflake sequences, but does not update existing rows. If we reconnect with psql and add new rows to the table, the new row's `id` will be a Snowflake sequence:

```
acctg=# INSERT INTO orders VALUES ('Prince William Schools', 'math_8330');
INSERT 0 1
acctg=# INSERT INTO orders VALUES ('Fluvanna Schools', 'art_9447');
INSERT 0 1
```

In the query results that follows, you can see the unformatted sequence values in the `id` column, and the same information in the `format` column, formatted with the `snowflake.format(id)` function. The rows added before the conversion to Snowflake sequences show a fixed timestamp of `2022-12-31 19:00:00-05`, while the Snowflake sequences have a unique `id` and timestamp.

Original entries in the table display a Postgres sequence, while entries made after the conversion display Snowflake sequences:

```
acctg=# SELECT id, snowflake.format(id), customer, invoice FROM orders;
         id         |                          format                           |        customer        |  invoice   
--------------------+-----------------------------------------------------------+------------------------+------------
                  1 | {"id": 1, "ts": "2022-12-31 19:00:00-05", "count": 0}     | Chesterfield Schools   | art_9338
                  2 | {"id": 2, "ts": "2022-12-31 19:00:00-05", "count": 0}     | Chesterfield Schools   | math_9663
                  3 | {"id": 3, "ts": "2022-12-31 19:00:00-05", "count": 0}     | Albemarle Schools      | sci_2009
                  4 | {"id": 4, "ts": "2022-12-31 19:00:00-05", "count": 0}     | King William Schools   | sci_7399
                  5 | {"id": 5, "ts": "2022-12-31 19:00:00-05", "count": 0}     | King William Schools   | art_9484
                  6 | {"id": 6, "ts": "2022-12-31 19:00:00-05", "count": 0}     | Hanover Schools        | music_1849
                  7 | {"id": 7, "ts": "2022-12-31 19:00:00-05", "count": 0}     | Washington Schools     | hist_2983
 135824181823537153 | {"id": 1, "ts": "2024-01-10 14:16:48.438-05", "count": 0} | Prince William Schools | math_8330
 135824609030176769 | {"id": 1, "ts": "2024-01-10 14:18:30.292-05", "count": 0} | Fluvanna Schools       | art_9447
(9 rows)
```

**INCREMENT and Caching**

Within the same millisecond, snowflake will allow a maximum of 4096 values. Some frameworks like the ORM framework Hibernate may be configured to try to fetch a sequence value, cache and assign a range by using an `INCREMENT` value for the sequence. Snowflake sequences honor the increment value, but you should not use a value greater than 4096. If you would like to change the increment value, use `ALTER SEQUENCE <seq_name> INCREMENT <increment_value> NO MAXVALUE`.

**`pg_catalog.nextval()` is no longer blocked after conversion**

Before version 2.5, `snowflake.convert_sequence_to_snowflake()` set the
sequence's `MAXVALUE` to its current `last_value + 1`. That was deliberate: it
made `pg_catalog.nextval()` fail with "reached maximum value of sequence", so
the only way to draw from a converted sequence was `snowflake.nextval()`.

That ceiling also broke `pg_dump`. A dump captures both the low `MAXVALUE` and a
`pg_catalog.setval()` carrying the real, snowflake-sized `last_value`, and the
restore was rejected with "value ... is out of bounds for sequence". Version 2.5
raised `MAXVALUE` to the full `bigint` range to fix the restore, and in doing so
removed the lock-out.

A converted sequence therefore accepts `pg_catalog.nextval()` again. That
function knows nothing about the snowflake bit layout: it simply adds the
increment to `last_value`, so after enough calls the counter runs out of its
12-bit field and into the node part of the id. The sequence then hands out ids
belonging to a different node.

`convert_sequence_to_snowflake()` rewrites the column `DEFAULT`, so an
ordinary `INSERT` through a converted default does not call
`pg_catalog.nextval()` itself. The exposure is code that reaches it by some
other route. Such code also hurts the converted default: `snowflake.nextval()`
starts from the `last_value` the core call left behind, so inside the same
millisecond it can hand out a counter value that was already used, and the
`INSERT` fails on a unique constraint or repeats an id.

**Column defaults.** This finds defaults that still call core `nextval()`,
including ones that call both it and `snowflake.nextval()`. Conversion rewrites
only a default that is exactly `nextval(...)`, so a compound expression such as
`CASE WHEN ... THEN snowflake.nextval('a') ELSE nextval('b') END` is not
rewritten. What happens then depends on the sequence. If the column owns it, as
a `serial` or `bigserial` column does, the conversion stops with an error and
converts nothing. Set the default back to the plain `nextval('my_seq')`,
convert, and then put the compound default in place again with
`snowflake.nextval()` in it. If no column owns the sequence, it is converted,
the default is left alone and it still calls core `nextval()` whenever the
expression takes that branch. Either way the default has to be rewritten by
hand:

```sql
SELECT n.nspname, c.relname, a.attname,
       pg_get_expr(d.adbin, d.adrelid) AS column_default
FROM pg_attrdef d
JOIN pg_class c     ON c.oid = d.adrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
WHERE replace(pg_get_expr(d.adbin, d.adrelid),
              'snowflake.nextval(', '') LIKE '%nextval(%';
```

**Everything else.** That query reads column defaults and nothing else. It
cannot see application SQL, stored procedures, or an ORM's sequence generator —
and those are the usual direct callers. **An empty result does not mean the
conversion is safe.** Search the application's own sources for `nextval(`
separately, and check ORM identifier-generator configuration (Hibernate's
`SequenceStyleGenerator` and equivalents). Where `pg_stat_statements` is
loaded, it will show callers that have actually run:

```sql
SELECT query, calls
FROM pg_stat_statements
WHERE regexp_replace(query, 'snowflake\.nextval\s*\(', '', 'gi')
          ~* 'nextval\s*\('
ORDER BY calls DESC;
```

This is a text match, so it is a hint and not a full list. With the default
`pg_stat_statements.track = top` a call made inside a function or procedure is
not recorded; set it to `all` to see those. A role without `pg_read_all_stats`
sees only the text of its own statements.

**Spotting a sequence that has already drifted.** Compare the node recorded in
the sequence's current value against the node the server is configured as:

```sql
SELECT snowflake.get_node(last_value) AS node_in_sequence,
       current_setting('snowflake.node')::int AS configured_node
FROM my_seq;
```

If the two differ, the value in the sequence carries another node's number,
whichever node wrote it, and ids taken from it may collide with that node's. The usual cause is
`pg_catalog.nextval()` advancing the sequence past the counter field. A
`setval()`, for example from restoring a dump taken on another node, shows the
same way, so treat a mismatch as a reason to look and not as proof of the
cause.

A match does not prove the sequence never drifted. The node field is ten bits
wide, so direct calls that advance the value through all 1024 node numbers
bring it back to where it started — 1024 calls at `INCREMENT 4096`, 2^22 of
them at `INCREMENT 1`. The check reports a mismatch now, not every mismatch
there has been.
