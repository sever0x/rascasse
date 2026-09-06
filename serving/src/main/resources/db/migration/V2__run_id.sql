-- The run epoch. One session can be broadcast more than once, and the second run replays the same
-- timeline from the start, so by event time alone every record of a new run is "from the past" and
-- the monotonic upsert of V1 rejects all of them silently.
--
-- The comparison becomes the pair (run_id, event_time): a later run wins on the first element
-- whatever its event time, so two runs cannot interleave and the table cannot sit frozen on a
-- finishing order while a broadcast is really going.
--
-- `not null default '-infinity'` is a condition of that working, not a nicety. The group reads from
-- earliest, so records produced before this field existed arrive with run_id null; in Postgres
-- (null, t) <= (x, y) is NULL, WHERE reads that as false, and one such row would reject every later
-- update forever. The default fills the rows already stored, and the insert coalesces the incoming
-- value, so both sides of the comparison are always a real timestamp.
--
-- `driver` needs no epoch: the roster is overwritten without a time guard, and a second run of the
-- same session sends the same 20 names.
alter table leaderboard
    add column run_id timestamptz not null default '-infinity';
