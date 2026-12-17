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
