-- A pair that was un-ticked and ticked again: its next run holds any removal until the person has looked.
-- Only added, with a default. Before rolling back to the previous release, stop every live pair with recheck = true,
-- because the older program ignores this column and outbound removal limits.
ALTER TABLE pair ADD COLUMN recheck boolean NOT NULL DEFAULT false;
