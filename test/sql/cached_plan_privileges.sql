--
-- Privilege checks of cached plans.
--
-- ORCA checks the privileges of a query while it translates it, but a cached
-- plan is executed again without that. The executor then only knows the
-- permission infos in the plan, so they must cover the views the query
-- expanded, the relations that were optimized away and the columns it reads.
--
LOAD 'pg_orca';
SET pg_orca.enable_orca = on;

CREATE ROLE regress_cpp_all;
CREATE ROLE regress_cpp_table;      -- only the table cpp_t
CREATE ROLE regress_cpp_column;     -- only column a of the tables
CREATE ROLE regress_cpp_group;
CREATE ROLE regress_cpp_member IN ROLE regress_cpp_group;

CREATE TABLE cpp_t (a int PRIMARY KEY, b int);
INSERT INTO cpp_t VALUES (1, 10), (2, 20);
CREATE TABLE cpp_secret (x int PRIMARY KEY, y int);
INSERT INTO cpp_secret VALUES (1, 1), (2, 2);
CREATE TABLE cpp_part (a int, b int) PARTITION BY RANGE (a);
CREATE TABLE cpp_part1 PARTITION OF cpp_part FOR VALUES FROM (0) TO (10);
CREATE TABLE cpp_part2 PARTITION OF cpp_part FOR VALUES FROM (10) TO (20);
INSERT INTO cpp_part SELECT i, i FROM generate_series(0, 19) i;
CREATE VIEW cpp_v AS SELECT a, b FROM cpp_t;
CREATE FUNCTION cpp_f() RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    SELECT count(*) INTO n FROM cpp_v;
    RETURN n;
END $$;
ANALYZE cpp_t, cpp_secret, cpp_part;

GRANT SELECT ON cpp_t, cpp_secret, cpp_part, cpp_v TO regress_cpp_all;
GRANT SELECT ON cpp_t TO regress_cpp_table;
GRANT SELECT (a) ON cpp_t, cpp_part TO regress_cpp_column;
GRANT SELECT ON cpp_v TO regress_cpp_group;

-- Plan and cache everything as a role that has all the privileges. None of
-- the statements has parameters, so the first execution makes a generic plan.
SET ROLE regress_cpp_all;
PREPARE cpp_view AS SELECT count(*) FROM cpp_v;
PREPARE cpp_cols AS SELECT a, b FROM cpp_t ORDER BY a;
PREPARE cpp_onecol AS SELECT a FROM cpp_t ORDER BY a;
PREPARE cpp_parts AS SELECT sum(b) FROM cpp_part;
PREPARE cpp_selfjoin AS
    SELECT t1.a, t2.b FROM cpp_t t1 JOIN cpp_t t2 ON t1.a = t2.a ORDER BY 1;
PREPARE cpp_pruned_join AS
    SELECT t.a FROM cpp_t t LEFT JOIN cpp_secret s ON t.a = s.x ORDER BY 1;
PREPARE cpp_empty AS
    SELECT a FROM cpp_t WHERE a IN (SELECT x FROM cpp_secret WHERE false);
PREPARE cpp_cte AS
    WITH c AS (SELECT * FROM cpp_secret) SELECT count(*) FROM c c1, c c2;
PREPARE cpp_folded AS
    SELECT a, CASE WHEN 1 = 2 THEN (SELECT max(x) FROM cpp_secret) END AS m
    FROM cpp_t ORDER BY 1;

-- ORCA must plan these, or the test doesn't test anything
EXPLAIN (COSTS OFF) EXECUTE cpp_view;
EXPLAIN (COSTS OFF) EXECUTE cpp_pruned_join;

EXECUTE cpp_view;
SELECT cpp_f();
EXECUTE cpp_cols;
EXECUTE cpp_onecol;
EXECUTE cpp_parts;
EXECUTE cpp_selfjoin;
EXECUTE cpp_pruned_join;
EXECUTE cpp_empty;
EXECUTE cpp_cte;
EXECUTE cpp_folded;

-- No privilege on the view or on cpp_secret
SET ROLE regress_cpp_table;
EXECUTE cpp_view; -- fail
SELECT cpp_f(); -- fail
EXECUTE cpp_cols;
EXECUTE cpp_parts; -- fail
EXECUTE cpp_pruned_join; -- fail
EXECUTE cpp_empty; -- fail
EXECUTE cpp_cte; -- fail
-- Constant folding removed the sublink, so it isn't checked. The standard
-- planner does the same.
EXECUTE cpp_folded;

-- A privilege on another column of the table is not enough
SET ROLE regress_cpp_column;
EXECUTE cpp_onecol;
EXECUTE cpp_cols; -- fail
EXECUTE cpp_parts; -- fail
EXECUTE cpp_selfjoin; -- fail

-- The same role, after it lost the membership that gave the privilege
SET ROLE regress_cpp_member;
PREPARE cpp_member AS SELECT count(*) FROM cpp_v;
EXECUTE cpp_member;
RESET ROLE;
REVOKE regress_cpp_group FROM regress_cpp_member;
SET ROLE regress_cpp_member;
EXECUTE cpp_member; -- fail
RESET ROLE;

-- A relation that the plan scans gets no second range table entry, which
-- would make EXPLAIN print "cpp_t.b" here.
EXPLAIN (COSTS OFF) SELECT * FROM cpp_t ORDER BY b;

DEALLOCATE ALL;
DROP FUNCTION cpp_f();
DROP VIEW cpp_v;
DROP TABLE cpp_t, cpp_secret, cpp_part;
DROP ROLE regress_cpp_all;
DROP ROLE regress_cpp_table;
DROP ROLE regress_cpp_column;
DROP ROLE regress_cpp_group;
DROP ROLE regress_cpp_member;
