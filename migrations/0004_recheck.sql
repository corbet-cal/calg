-- A pair that was un-ticked and ticked again: its next run holds any removal until the person has looked.
-- Only added, with a default: the program before this one runs on the same record.
ALTER TABLE pair ADD COLUMN recheck boolean NOT NULL DEFAULT false;
