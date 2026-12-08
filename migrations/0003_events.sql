CREATE TABLE events.events (
	event_id       uuid        NOT NULL,
	org_id         uuid        NOT NULL,
	app_id         uuid        NOT NULL,
	env            text        NOT NULL,
	event_code     text        NOT NULL,
	schema_version int         NOT NULL,
	occurred_at    timestamptz NOT NULL,
	received_at    timestamptz NOT NULL,
	actor_id       text,
	anonymous_id   text,
	device_id      text,
	session_id     text,
	tenant_id      text,
	trace_id       text,
	causation_id   text,
	app_version    text,
	ip             text,
	user_agent     text,
	locale         text,
	origin         text,
	trust          text        NOT NULL,
	context        jsonb       NOT NULL DEFAULT '{}',
	payload        jsonb       NOT NULL DEFAULT '{}',
	-- org_id is part of the key so one tenant cannot suppress another's event by reusing an id.
	PRIMARY KEY (event_id, occurred_at, org_id)
) PARTITION BY RANGE (occurred_at);
CREATE INDEX ON events.events USING brin (occurred_at);
CREATE INDEX ON events.events USING brin (received_at);

ALTER TABLE events.events ENABLE ROW LEVEL SECURITY;
CREATE POLICY org_isolation ON events.events USING (org_id = nullif(current_setting('app.org_id', true), '')::uuid);
GRANT SELECT ON events.events TO cairn_app;
