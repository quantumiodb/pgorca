--
-- Test ORCA's semi join to inner join under GbAgg transform when the
-- outer key contains columns that the query does not reference.
-- Ported from apache/cloudberry 1f3363575bd.
--
-- The transform groups on a key of the outer side to remove duplicates.
-- Key columns not referenced by the query are pruned when the scan's
-- table descriptor is built, so a key that is required by the plan but
-- pruned from the scan made the DXL translation fail.
--

LOAD 'pg_orca';
SET pg_orca.enable_orca = on;
SET pg_orca.trace_fallback = on;
SET client_min_messages = warning;

CREATE SCHEMA orca_semijoin_gb_key;
SET search_path = orca_semijoin_gb_key;

CREATE FUNCTION disable_xform(text) RETURNS text
  AS 'pg_orca', 'DisableXform' LANGUAGE C STRICT;
CREATE FUNCTION enable_xform(text) RETURNS text
  AS 'pg_orca', 'EnableXform' LANGUAGE C STRICT;

-- key2 and key3 are only part of the primary key, never referenced below
CREATE TABLE outer_part (key1 int, key2 int, key3 int, col2 text, val int)
  PARTITION BY RANGE (key1);
CREATE TABLE outer_part_1 PARTITION OF outer_part FOR VALUES FROM (1) TO (501);
CREATE TABLE outer_part_2 PARTITION OF outer_part FOR VALUES FROM (501) TO (1001);
CREATE TABLE outer_part_3 PARTITION OF outer_part FOR VALUES FROM (1001) TO (1501);
CREATE TABLE outer_part_4 PARTITION OF outer_part FOR VALUES FROM (1501) TO (2001);
ALTER TABLE outer_part ADD CONSTRAINT outer_part_pkey PRIMARY KEY (key1, key2, key3);

CREATE TABLE inner_range (col1 text, start_key int, end_key int);
CREATE INDEX inner_range_idx ON inner_range (col1);

INSERT INTO outer_part SELECT i, i, i, 'val1', i FROM generate_series(1, 2000) i;
-- overlapping ranges: one outer row can match several inner rows
INSERT INTO inner_range VALUES ('003', 1, 500), ('003', 100, 800), ('003', 1, 1500), ('004', 1, 2000);
ANALYZE outer_part;
ANALYZE inner_range;

-- pg_orca cannot translate a DynamicBitmapTableScan; keep ORCA off that path
SET enable_bitmapscan = off;

-- Make sure the transform is chosen, not a native semi join or a subplan
SELECT disable_xform('CXformLeftSemiJoin2NLJoin');
SELECT disable_xform('CXformLeftSemiJoin2HashJoin');
SELECT disable_xform('CXformImplementLeftSemiCorrelatedApply');

EXPLAIN (COSTS OFF)
SELECT count(a.val), sum(a.val) FROM outer_part a
WHERE a.col2 = 'val1'
  AND EXISTS (SELECT 1 FROM inner_range b
              WHERE b.col1 = '003' AND a.key1 >= b.start_key AND a.key1 < b.end_key);

SELECT count(a.val), sum(a.val) FROM outer_part a
WHERE a.col2 = 'val1'
  AND EXISTS (SELECT 1 FROM inner_range b
              WHERE b.col1 = '003' AND a.key1 >= b.start_key AND a.key1 < b.end_key);

SELECT enable_xform('CXformLeftSemiJoin2NLJoin');
SELECT enable_xform('CXformLeftSemiJoin2HashJoin');
SELECT enable_xform('CXformImplementLeftSemiCorrelatedApply');

-- The inner side of the Nested Loop above is PartitionSelector over
-- Materialize, which hands up a MinimalTuple slot; the join must still
-- deform it.  Same shape without the semi join:
EXPLAIN (COSTS OFF)
SELECT count(a.val), sum(a.key2) FROM inner_range b
JOIN outer_part a ON a.key1 >= b.start_key AND a.key1 < b.end_key
WHERE b.col1 = '003' AND a.col2 = 'val1';

SELECT count(a.val), sum(a.key2) FROM inner_range b
JOIN outer_part a ON a.key1 >= b.start_key AND a.key1 < b.end_key
WHERE b.col1 = '003' AND a.col2 = 'val1';

-- Compare with the Postgres planner
SET pg_orca.enable_orca = off;
SELECT count(a.val), sum(a.val) FROM outer_part a
WHERE a.col2 = 'val1'
  AND EXISTS (SELECT 1 FROM inner_range b
              WHERE b.col1 = '003' AND a.key1 >= b.start_key AND a.key1 < b.end_key);

SELECT count(a.val), sum(a.key2) FROM inner_range b
JOIN outer_part a ON a.key1 >= b.start_key AND a.key1 < b.end_key
WHERE b.col1 = '003' AND a.col2 = 'val1';

RESET enable_bitmapscan;
RESET pg_orca.enable_orca;
RESET pg_orca.trace_fallback;
DROP SCHEMA orca_semijoin_gb_key CASCADE;
