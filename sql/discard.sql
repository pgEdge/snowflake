/*
 * discard.sql - snowflake.discard() clears this backend's cached sequence
 * state.
 *
 * PostgreSQL offers no hook into DISCARD, so DISCARD SEQUENCES and DISCARD
 * ALL leave snowflake.currval() readable.  That matters most behind a
 * connection pooler, where DISCARD ALL is the usual reset query and the next
 * client would otherwise be able to read the previous client's last id.
 */

\set VERBOSITY terse

SET snowflake.node = 1;

CREATE EXTENSION snowflake;

CREATE SEQUENCE s_discard;

-- currval() is undefined until nextval() has been called in this session.
SELECT snowflake.currval('s_discard');

SELECT snowflake.nextval('s_discard') IS NOT NULL AS nextval_returned;
SELECT snowflake.currval('s_discard') IS NOT NULL AS currval_defined;

-- DISCARD does not reach us: currval() survives it.
DISCARD SEQUENCES;
SELECT snowflake.currval('s_discard') IS NOT NULL AS currval_survives_discard;

-- snowflake.discard() does clear it.
SELECT snowflake.discard();
SELECT snowflake.currval('s_discard');

-- The sequence itself is untouched, and still advances.
SELECT snowflake.nextval('s_discard') IS NOT NULL AS still_works;

DROP SEQUENCE s_discard;
DROP EXTENSION snowflake;
