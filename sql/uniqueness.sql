/*
 * uniqueness.sql - a snowflake id is unique within a sequence, not across
 * sequences.
 *
 * The counter part of an id lives in the sequence's own last_value, so each
 * sequence counts independently of every other.  Two sequences advanced on
 * the same node in the same millisecond therefore produce the same id.
 *
 * This pins the documented contract rather than a defect: a sequence is its
 * own id space.  If the counter is ever made per node instead, this test
 * fails and README.md and docs/snowflake_functions.md need revisiting.
 *
 * The assertions avoid depending on two calls landing in the same
 * millisecond, which would be timing dependent.  A freshly created sequence
 * has last_value = 1, whose millisecond part is 0, so the clock has always
 * ticked past it and the first id off any new sequence has counter 0.  Two
 * such sequences starting from the same counter is the property that makes
 * the ids collide.
 */

\set VERBOSITY terse

SET snowflake.node = 1;

CREATE EXTENSION snowflake;

CREATE SEQUENCE a1;
CREATE SEQUENCE b1;

-- Independent counters: each new sequence starts its own at 0.
SELECT snowflake.get_count(snowflake.nextval('a1')) AS a_first_count,
       snowflake.get_count(snowflake.nextval('b1')) AS b_first_count;

-- Both carry the configured node, so the ids differ only by timestamp.
SELECT snowflake.get_node(snowflake.nextval('a1')) AS a_node,
       snowflake.get_node(snowflake.nextval('b1')) AS b_node;

-- Within one sequence the counter does advance, which is where uniqueness
-- actually comes from.
CREATE TABLE seen (v bigint);
INSERT INTO seen SELECT snowflake.nextval('a1') FROM generate_series(1, 5000);
SELECT count(*) AS generated, count(DISTINCT v) AS distinct_ids FROM seen;

DROP TABLE seen;
DROP SEQUENCE a1, b1;
DROP EXTENSION snowflake;
