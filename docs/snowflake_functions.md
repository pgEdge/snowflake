# Snowflake Functions

You can query the following Snowflake functions at the psql command line to return useful information about tables that use Snowflake sequences.

**`snowflake.nextval([sequence regclass])`** 
Generates the next Snowflake in the specified sequence. If no sequence is specified, the internal, database-wide sequence `snowflake.id_seq` is used. For example, the following query returns the next number in the `orders_id_seq` sequence:

```sql
acctg=# SELECT * FROM snowflake.nextval('orders_id_seq'::regclass);
      nextval       
--------------------
 136169504773242881
(1 row)
```

**`snowflake.currval([sequence regclass])`** 
Returns the current value of the specified sequence. This value is undefined until the function `snowflake.nextval()` has been called for the sequence in the current session. For example, the following query returns the current value of the `orders_id_seq` sequence:

```sql
acctg=# SELECT * FROM snowflake.currval('orders_id_seq'::regclass);
      currval       
--------------------
 136169504773242881
(1 row)
```

**`snowflake.discard()`**
Drops this session's cached sequence state, leaving `snowflake.currval()`
undefined again until the next `snowflake.nextval()` call. The sequences
themselves are untouched.

PostgreSQL provides no hook into `DISCARD`, so `DISCARD SEQUENCES` and
`DISCARD ALL` clear the server's own sequence state but **not** Snowflake's:
`snowflake.currval()` stays readable across them. That matters behind a
connection pooler, where `DISCARD ALL` is the usual reset query -- without an
explicit call the next client on a reused backend can read the previous
client's last generated id.

If you run Snowflake behind a pooler, add it to the reset query. For pgBouncer:

```ini
server_reset_query = DISCARD ALL; SELECT snowflake.discard()
```

```sql
acctg=# SELECT snowflake.nextval('orders_id_seq');
      nextval       
--------------------
 136169504773242881
(1 row)

acctg=# SELECT snowflake.discard();
 discard 
---------
 
(1 row)

acctg=# SELECT snowflake.currval('orders_id_seq');
ERROR:  currval of sequence "orders_id_seq" is not yet defined in this session
```

**`snowflake.get_epoch(snowflake int8)`** Returns the timestamp part of a Snowflake as `EPOCH` (seconds since 2023-01-01) as a `NUMERIC` value with precision of three digits. For example, the timestamp of the following sequence value is `1704996539.845` seconds past Jan. 1, 2023:

```sql
acctg=# SELECT * FROM snowflake.get_epoch(136169504773242881);
   get_epoch    
----------------
 1704996539.845
(1 row)
```

You can use the `to_timestamp(snowflake.get_epoch(<value>))` function to convert the epoch into a timestamp.  For example:

```sql
acctg=# SELECT to_timestamp(snowflake.get_epoch(136169504773242881));
        to_timestamp        
----------------------------
 2024-01-11 13:08:59.845-05
(1 row)
```

**`snowflake.get_count(snowflake int8)`** Returns the count part of the given Snowflake as `int4` value; count resets to `0` for each new millisecond. For example:

```sql
acctg=# SELECT snowflake.get_count(136169504773242881);
 get_count 
-----------
         3
(1 row)
```

**`snowflake.get_node(snowflake int8)`** Returns the value of `snowflake.node` in `postgresql.conf` for the host of the specified Snowflake sequence. For example, the Snowflake sequence number `136169504773242881` resides on Node `1`:

```sql
acctg=# SELECT * FROM snowflake.get_node(136169504773242881);
 get_node 
----------
        1
(1 row)
```

**`snowflake.format(snowflake int8)`** Returns a `jsonb` object of the given Snowflake in the form: `{"node": 1, "ts": "2023-10-16 17:57:26.361+00", "count": 0}`.  For example:

```sql
acctg=# SELECT * FROM snowflake.format(136169504773242881);
                          format                           
-----------------------------------------------------------
 {"id": 1, "ts": "2024-01-11 13:08:59.845-05", "count": 0}
(1 row)
```


