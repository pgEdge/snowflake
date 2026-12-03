/*
 * increment.sql - a sequence INCREMENT must reserve a block of counter
 * values that stays inside the snowflake's 12 bit counter field.
 *
 * A caller that uses INCREMENT to allocate ids in ranges - Hibernate and
 * friends - treats the value returned by snowflake.nextval() as owning
 * [v, v + increment - 1].  Before the fix only the first value of that
 * range was tested against the counter field, so a block starting near the
 * top of the field ran past it and into the node bits: a server configured
 * as node 1 emitted ids stamped node 2, which are exactly the ids node 2
 * mints in the same millisecond.
 */

\set VERBOSITY terse

SET snowflake.node = 1;

CREATE EXTENSION snowflake;

-- ----------------------------------------------------------------------
-- 1. A block-allocating increment must never run into the node field.
--    4096 / 50 is not a whole number, so the counter cannot land on the
--    field boundary and the old code was guaranteed to overflow it.
-- ----------------------------------------------------------------------
CREATE SEQUENCE s_inc INCREMENT BY 50 NO MAXVALUE;
CREATE TABLE got (v bigint);
INSERT INTO got SELECT snowflake.nextval('s_inc') FROM generate_series(1, 20000);

SELECT bool_and(snowflake.get_node(v + 49) = 1)   AS every_block_stays_on_node,
       max(snowflake.get_count(v)) <= 4096 - 50   AS base_leaves_room_for_block
FROM got;

-- ----------------------------------------------------------------------
-- 2. INCREMENT 1 is unaffected and still uses the whole counter field.
-- ----------------------------------------------------------------------
CREATE SEQUENCE s_one;
CREATE TABLE got1 (v bigint);
INSERT INTO got1 SELECT snowflake.nextval('s_one') FROM generate_series(1, 20000);

SELECT bool_and(snowflake.get_node(v) = 1)        AS all_values_on_node,
       max(snowflake.get_count(v)) <= 4095        AS count_within_field
FROM got1;

-- ----------------------------------------------------------------------
-- 3. Increments that can never be honoured are refused, rather than
--    silently handing back ids that belong to another node.
-- ----------------------------------------------------------------------
CREATE SEQUENCE s_big INCREMENT BY 5000 NO MAXVALUE;
SELECT snowflake.nextval('s_big');

CREATE SEQUENCE s_neg INCREMENT BY -1 NO MAXVALUE NO MINVALUE;
SELECT snowflake.nextval('s_neg');

-- An increment exactly at the limit is allowed: it owns the whole field.
CREATE SEQUENCE s_lim INCREMENT BY 4096 NO MAXVALUE;
SELECT snowflake.get_count(snowflake.nextval('s_lim')) AS count_at_limit;

-- ----------------------------------------------------------------------
-- Cleanup
-- ----------------------------------------------------------------------
DROP TABLE got, got1;
DROP SEQUENCE s_inc, s_one, s_big, s_neg, s_lim;
DROP EXTENSION snowflake;
