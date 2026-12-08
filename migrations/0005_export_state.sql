-- When export last completed. The manifest cannot tell: imports and subject purges add parts too.
CREATE TABLE ops.export_state (
	only_row    boolean PRIMARY KEY DEFAULT true CHECK (only_row),
	last_export timestamptz NOT NULL
);
