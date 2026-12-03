/*
 * fkcycle.sql - convert_column_to_int8() must terminate on foreign keys
 * that reference each other.
 *
 * The function used to recurse into every foreign key referencing the column
 * it had just altered, with no record of where it had been.  Two tables whose
 * primary keys reference each other - legal when the constraints are
 * deferrable - sent it round the same pair of columns until it died with
 * "stack depth limit exceeded", having already altered part of the schema.
 *
 * NOTICEs are suppressed: the function reports each ALTER TABLE it runs, and
 * their order follows the traversal rather than anything the test should
 * depend on.
 */

\set VERBOSITY terse
SET client_min_messages = warning;

SET snowflake.node = 1;

CREATE EXTENSION snowflake;

-- ----------------------------------------------------------------------
-- 1. Mutually referencing primary keys.
-- ----------------------------------------------------------------------
CREATE TABLE ca (id int PRIMARY KEY);
CREATE TABLE cb (id int PRIMARY KEY REFERENCES ca(id) DEFERRABLE);
ALTER TABLE ca ADD CONSTRAINT ca_fk FOREIGN KEY (id) REFERENCES cb(id) DEFERRABLE;

SELECT snowflake.convert_column_to_int8('ca'::regclass, 1::smallint) AS altered;

SELECT c.relname, a.atttypid::regtype AS type
FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
WHERE c.relname IN ('ca', 'cb') AND a.attname = 'id'
ORDER BY c.relname;

-- Running it again has nothing left to do.
SELECT snowflake.convert_column_to_int8('ca'::regclass, 1::smallint) AS altered_again;

-- ----------------------------------------------------------------------
-- 2. An ordinary fan-out of referencing columns still converts.
-- ----------------------------------------------------------------------
CREATE TABLE p (id int PRIMARY KEY);
CREATE TABLE c1 (pid int REFERENCES p(id));
CREATE TABLE c2 (pid int REFERENCES p(id));

SELECT snowflake.convert_column_to_int8('p'::regclass, 1::smallint) AS altered;

SELECT c.relname, a.attname, a.atttypid::regtype AS type
FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
WHERE c.relname IN ('p', 'c1', 'c2') AND a.attname IN ('id', 'pid')
ORDER BY c.relname, a.attname;

-- ----------------------------------------------------------------------
-- 3. A self-referencing key terminates, as it always did.
-- ----------------------------------------------------------------------
CREATE TABLE sr (id int PRIMARY KEY, parent int REFERENCES sr(id));

SELECT snowflake.convert_column_to_int8('sr'::regclass, 1::smallint) AS altered;

-- ----------------------------------------------------------------------
-- Cleanup
-- ----------------------------------------------------------------------
DROP TABLE ca, cb, p, c1, c2, sr CASCADE;
DROP EXTENSION snowflake;
