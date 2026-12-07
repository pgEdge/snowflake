/*
 * lockout.sql - characterises what a converted sequence does when
 * pg_catalog.nextval() is called on it.
 *
 * Before 2.5 the conversion set MAXVALUE to last_value + 1, which made
 * pg_catalog.nextval() fail and left snowflake.nextval() as the only way in.
 * 2.5 raised MAXVALUE to the full bigint range so that the setval() pg_dump
 * emits would restore, and the lock-out went with it.
 *
 * This pins the behaviour the conversion guide now documents, including the
 * damage core nextval() does.  It is a characterisation test, not an
 * endorsement: when the lock-out is restored this test SHOULD fail, and the
 * section it mirrors in docs/converting.md needs removing with it.
 */

\set VERBOSITY terse
SET client_min_messages = warning;

SET snowflake.node = 1;

CREATE EXTENSION snowflake;

CREATE TABLE ord (id bigserial PRIMARY KEY, x text);
INSERT INTO ord (x) VALUES ('a');

SELECT snowflake.convert_sequence_to_snowflake('ord_id_seq'::regclass);

-- The conversion leaves MAXVALUE at the bigint ceiling, which is what makes
-- a dump restorable.
SELECT max_value = 9223372036854775807 AS maxvalue_is_bigint_max
FROM pg_sequences WHERE sequencename = 'ord_id_seq';

-- An insert through the rewritten column DEFAULT is a snowflake on our node.
INSERT INTO ord (x) VALUES ('b');
SELECT snowflake.get_node(id) = 1 AS insert_stays_on_node
FROM ord WHERE x = 'b';

-- Core nextval() is no longer refused.  Before 2.5 this raised
-- "nextval: reached maximum value of sequence".
SELECT pg_catalog.nextval('ord_id_seq') IS NOT NULL AS core_nextval_succeeds;

-- And it knows nothing about the bit layout: it just adds the increment, so
-- a full counter field's worth of calls walks the value into the node part.
-- 4096 calls guarantee at least one wrap whatever the counter started at.
SELECT count(pg_catalog.nextval('ord_id_seq')) > 0 AS drove_core_nextval
FROM generate_series(1, 4096);

SELECT snowflake.get_node(last_value) <> 1 AS sequence_drifted_off_node
FROM ord_id_seq;

-- The query the conversion guide gives for spotting this.
SELECT snowflake.get_node(last_value) <> current_setting('snowflake.node')::int
           AS drift_detected
FROM ord_id_seq;

-- ----------------------------------------------------------------------
-- The query the conversion guide gives for finding column defaults that
-- still reach core nextval().  A compound default is not rewritten by the
-- conversion, so it keeps calling core nextval() on every insert and must
-- be found even though it also mentions snowflake.nextval().
-- ----------------------------------------------------------------------
CREATE SEQUENCE other_seq;
CREATE TABLE d_core  (id bigint DEFAULT nextval('other_seq'));
CREATE TABLE d_snow  (id bigint DEFAULT snowflake.nextval('other_seq'));
CREATE TABLE d_mixed (f bool, id bigint DEFAULT
    CASE WHEN true THEN snowflake.nextval('other_seq')
         ELSE nextval('other_seq') END);

SELECT c.relname
FROM pg_attrdef d
JOIN pg_class c ON c.oid = d.adrelid
WHERE c.relname LIKE 'd\_%'
  AND replace(pg_get_expr(d.adbin, d.adrelid),
              'snowflake.nextval(', '') LIKE '%nextval(%'
ORDER BY c.relname;

DROP TABLE d_core, d_snow, d_mixed;
DROP SEQUENCE other_seq;

-- A compound default on a column that owns its sequence is refused, and
-- the sequence is not converted.
CREATE TABLE d_owned (id bigserial, f bool);
ALTER TABLE d_owned ALTER COLUMN id SET DEFAULT
    CASE WHEN true THEN nextval('d_owned_id_seq') ELSE 0 END;
DO $$
BEGIN
    PERFORM snowflake.convert_sequence_to_snowflake('d_owned_id_seq'::regclass);
    RAISE WARNING 'conversion went through';
EXCEPTION WHEN raise_exception THEN
    RAISE WARNING 'conversion refused';
END;
$$;
SELECT last_value FROM d_owned_id_seq;
DROP TABLE d_owned;

-- The pattern the guide uses on pg_stat_statements must match core
-- nextval() in any case and with a space before the bracket, and must not
-- match a statement that only calls snowflake.nextval().
SELECT q,
       regexp_replace(q, 'snowflake\.nextval\s*\(', '', 'gi')
           ~* 'nextval\s*\(' AS is_core_caller
FROM (VALUES (1, 'SELECT nextval(''s'')'),
             (2, 'SELECT NEXTVAL (''s'')'),
             (3, 'SELECT snowflake.nextval(''s'')'),
             (4, 'SELECT Snowflake.NextVal (''s''), nextval(''t'')')) AS v(n, q)
ORDER BY n;
DROP TABLE ord CASCADE;
DROP EXTENSION snowflake;
