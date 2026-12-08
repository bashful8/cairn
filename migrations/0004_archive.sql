-- archived_at marks rows already in Parquet; only those may ever be pruned.
ALTER TABLE events.events ADD COLUMN archived_at timestamptz;
CREATE INDEX ON events.events (received_at) WHERE archived_at IS NULL;

CREATE TABLE ops.archive_manifest (
	path       text PRIMARY KEY,
	org        text NOT NULL,
	app        text NOT NULL,
	day        date NOT NULL,
	rows       int  NOT NULL,
	sha256     text NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE ops.erasure_requests (
	org_id       uuid NOT NULL,
	subject      text NOT NULL,
	requested_at timestamptz NOT NULL DEFAULT now(),
	expires_at   timestamptz NOT NULL,
	PRIMARY KEY (org_id, subject)
);
