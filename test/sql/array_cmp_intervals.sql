-- Intervals ORCA derives from array comparisons and NOT
--
-- With optimizer_array_constraints on (always, in pg_orca),
-- CConstraintInterval::PcnstrIntervalFromScalarArrayCmp() derives an interval
-- from "col op ANY/ALL (const array)".  The interval is used for WHERE
-- clauses, CHECK constraints and partition constraints, so it has to follow
-- SQL semantics: x = NULL and x <> NULL are NULL, which a WHERE clause
-- rejects and a CHECK constraint accepts.

LOAD 'pg_orca';
SET pg_orca.enable_orca = on;
SET pg_orca.trace_fallback = on;
SET client_min_messages = warning;

-- NULL constants in an IN / NOT IN list.  A NOT IN list of only NULLs used
-- to crash the backend, and a NULL constant in a CHECK constraint turned a
-- satisfiable predicate into a contradiction.
create table arrnull_t (id int);
insert into arrnull_t select generate_series(1, 10);
analyze arrnull_t;
explain (costs off) select count(*) from arrnull_t where id not in (null, null);
select count(*) from arrnull_t where id not in (null, null);
select count(*) from arrnull_t where id <> all (array[null::int, null]);
select count(*) from arrnull_t where id in (null, null);
explain (costs off) select count(*) from arrnull_t where id not in (1, null);
select count(*) from arrnull_t where id not in (1, null);
select count(*) from arrnull_t where not (id not in (1, null));

-- for c = 'b' the IN yields NULL, which the CHECK constraint accepts
create table arrnull_chk (c text check (c in ('a', null)));
insert into arrnull_chk values ('b');
explain (costs off) select count(*) from arrnull_chk where c = 'b';
select count(*) from arrnull_chk where c = 'b';

-- the same under a complement: NOT (c NOT IN ('a', NULL)) is NULL for
-- every c other than 'a'
create table arrnull_chk_not (c text check (not (c not in ('a', null))));
insert into arrnull_chk_not values ('b');
explain (costs off) select count(*) from arrnull_chk_not where c = 'b';
select count(*) from arrnull_chk_not where c = 'b';
drop table arrnull_t, arrnull_chk, arrnull_chk_not;

-- "<> ANY" is not NOT IN and "= ALL" is not IN.  "<> ANY" over two or more
-- distinct values holds for every non-NULL value, so reading it as NOT IN
-- pruned partitions holding matching rows, and a CHECK constraint turned a
-- satisfiable predicate into a contradiction.
create table arrcmp_part (k int, v int) partition by list (k);
create table arrcmp_part_1 partition of arrcmp_part for values in (1);
create table arrcmp_part_2 partition of arrcmp_part for values in (2);
create table arrcmp_part_3 partition of arrcmp_part for values in (3);
insert into arrcmp_part select 1 + i % 3, i from generate_series(1, 30) i;
analyze arrcmp_part;
explain (costs off)
select count(*) from arrcmp_part where k <> any (array[1, 2]);
select count(*) from arrcmp_part where k <> any (array[1, 2]);
explain (costs off)
select count(*) from arrcmp_part where not (k = all (array[1, 2]));
select count(*) from arrcmp_part where not (k = all (array[1, 2]));
explain (costs off)
select count(*) from arrcmp_part where k <> any (array[1, 1]);
select count(*) from arrcmp_part where k <> any (array[1, 1]);
explain (costs off)
select count(*) from arrcmp_part where k = all (array[1, 2]);
select count(*) from arrcmp_part where k = all (array[1, 2]);
explain (costs off)
select count(*) from arrcmp_part where k = all (array[2, 2]);
select count(*) from arrcmp_part where k = all (array[2, 2]);
explain (costs off)
select count(*) from arrcmp_part where k = all (array[2, null]);
select count(*) from arrcmp_part where k = all (array[2, null]);
explain (costs off)
select count(*) from arrcmp_part where k < all (array[2, 3]);
select count(*) from arrcmp_part where k < all (array[2, 3]);
explain (costs off)
select count(*) from arrcmp_part where k <> all (array[null::int, null]);
select count(*) from arrcmp_part where k <> all (array[null::int, null]);
-- NOT IN with a NULL element is never true; its negation still is
explain (costs off)
select count(*) from arrcmp_part where k not in (1, null);
select count(*) from arrcmp_part where k not in (1, null);
explain (costs off)
select count(*) from arrcmp_part where not (k not in (1, null));
select count(*) from arrcmp_part where not (k not in (1, null));
-- "<> ANY" AND "= 1" is satisfiable, and must not be pushed through the join
-- equivalence class as NOT IN on the other side
explain (costs off)
select count(*) from arrcmp_part where k <> any (array[1, 2]) and k = 1;
select count(*) from arrcmp_part where k <> any (array[1, 2]) and k = 1;
select count(*) from arrcmp_part p1 join arrcmp_part p2 on p1.k = p2.k
  where p1.k <> any (array[1, 2]);

create table arrcmp_chk (a int check (a <> any (array[1, 2])));
insert into arrcmp_chk values (1), (2), (3);
explain (costs off) select * from arrcmp_chk where a = 1;
select * from arrcmp_chk where a = 1;

-- a comparison with a NULL element (or a NULL constant) is NULL, which a
-- CHECK constraint accepts: the row (2, 1, 2, 2, 2) passes every CHECK
create table arrcmp_chk_null (
  a int check (a = any (array[1, null])),
  b int check (b = all (array[1, null])),
  c int check (c <> all (array[null::int, null])),
  d int check (d < any (array[1, null])),
  e int check (e = null::int));
insert into arrcmp_chk_null values (2, 1, 2, 2, 2);
explain (costs off) select count(*) from arrcmp_chk_null where a = 2;
select count(*) from arrcmp_chk_null where a = 2;
explain (costs off) select count(*) from arrcmp_chk_null where b = 1;
select count(*) from arrcmp_chk_null where b = 1;
explain (costs off) select count(*) from arrcmp_chk_null where c = 2;
select count(*) from arrcmp_chk_null where c = 2;
explain (costs off) select count(*) from arrcmp_chk_null where d = 2;
select count(*) from arrcmp_chk_null where d = 2;
explain (costs off) select count(*) from arrcmp_chk_null where e = 2;
select count(*) from arrcmp_chk_null where e = 2;

-- every row passes both CHECKs.  "= ALL" and "<> ANY" must give an interval
-- of their own: if the AND dropped them, the NOT would complement a range
-- that is too wide, and a = 5 or b = 2 would become a contradiction
create table arrcmp_chk_not (
  a int check (not (a > 0 and a = all (array[1, 2]))),
  b int check (not (b > 0 and b <> any (array[2, 2]))));
insert into arrcmp_chk_not values (-3, -3), (1, 0), (5, 2), (100, null);
explain (costs off) select count(*) from arrcmp_chk_not where a = 5;
select count(*) from arrcmp_chk_not where a = 5;
select count(*) from arrcmp_chk_not where a = 1;
select count(*) from arrcmp_chk_not where a = 100;
explain (costs off) select count(*) from arrcmp_chk_not where b = 2;
select count(*) from arrcmp_chk_not where b = 2;
select count(*) from arrcmp_chk_not where b = 0;
drop table arrcmp_part, arrcmp_chk, arrcmp_chk_null, arrcmp_chk_not;
