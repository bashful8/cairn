DO $$ BEGIN
	CREATE ROLE cairn_app NOLOGIN;
EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;
END $$;
-- The service login must be able to SET ROLE to the restricted role that RLS applies to.
DO $$ BEGIN EXECUTE format('GRANT cairn_app TO %I', current_user); END $$;

CREATE TABLE catalog.organizations (
	id         uuid PRIMARY KEY,
	slug       text NOT NULL UNIQUE CHECK (slug ~ '^[a-z0-9][a-z0-9_-]{0,39}$'),
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE catalog.applications (
	id         uuid PRIMARY KEY,
	org_id     uuid NOT NULL REFERENCES catalog.organizations,
	slug       text NOT NULL CHECK (slug ~ '^[a-z0-9_][a-z0-9_-]{0,39}$'),
	min_trust  text CHECK (min_trust IN ('public','delegated','signed')),
	created_at timestamptz NOT NULL DEFAULT now(),
	UNIQUE (org_id, slug),
	UNIQUE (org_id, id)
);
CREATE TABLE catalog.ingest_keys (
	id             uuid PRIMARY KEY,
	org_id         uuid NOT NULL,
	app_id         uuid NOT NULL,
	env            text NOT NULL CHECK (env ~ '^[a-z0-9_-]{1,20}$'),
	kind           text NOT NULL CHECK (kind IN ('secret','public')),
	hash           text NOT NULL UNIQUE,
	signing_secret text NOT NULL DEFAULT '',
	origins        text[] NOT NULL DEFAULT '{}',
	revoked_at     timestamptz,
	created_at     timestamptz NOT NULL DEFAULT now(),
	FOREIGN KEY (org_id, app_id) REFERENCES catalog.applications (org_id, id)
);
CREATE TABLE catalog.org_tokens (
	id         uuid PRIMARY KEY,
	org_id     uuid NOT NULL REFERENCES catalog.organizations,
	hash       text NOT NULL UNIQUE,
	revoked_at timestamptz,
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE catalog.event_definitions (
	id          uuid PRIMARY KEY,
	org_id      uuid NOT NULL REFERENCES catalog.organizations,
	app_id      uuid, -- NULL: shared by every application of the org
	code        text NOT NULL CHECK (code ~ '^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$'),
	description text NOT NULL DEFAULT '',
	status      text NOT NULL DEFAULT 'draft' CHECK (status IN ('draft','active','deprecated','retired')),
	public      boolean NOT NULL DEFAULT false,
	min_trust   text CHECK (min_trust IN ('public','delegated','signed')),
	created_at  timestamptz NOT NULL DEFAULT now(),
	UNIQUE NULLS NOT DISTINCT (org_id, app_id, code),
	UNIQUE (org_id, id),
	FOREIGN KEY (org_id, app_id) REFERENCES catalog.applications (org_id, id)
);
CREATE TABLE catalog.event_schemas (
	org_id        uuid NOT NULL,
	definition_id uuid NOT NULL,
	version       int  NOT NULL,
	schema        jsonb NOT NULL,
	compatibility text NOT NULL CHECK (compatibility IN ('initial','compatible','breaking')),
	created_at    timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (definition_id, version),
	FOREIGN KEY (org_id, definition_id) REFERENCES catalog.event_definitions (org_id, id) ON DELETE CASCADE
);
CREATE TABLE catalog.schema_attributes (
	org_id        uuid NOT NULL,
	definition_id uuid NOT NULL,
	name          text NOT NULL,
	pii           boolean NOT NULL DEFAULT false,
	indexed       boolean NOT NULL DEFAULT false,
	PRIMARY KEY (definition_id, name),
	FOREIGN KEY (org_id, definition_id) REFERENCES catalog.event_definitions (org_id, id) ON DELETE CASCADE
);
CREATE TABLE ops.catalog_audit (
	id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	at     timestamptz NOT NULL DEFAULT now(),
	org_id uuid NOT NULL,
	actor  text NOT NULL,
	action text NOT NULL,
	target text NOT NULL
);

GRANT USAGE ON SCHEMA catalog, events, views TO cairn_app;
GRANT SELECT ON ALL TABLES IN SCHEMA catalog TO cairn_app;
DO $$
DECLARE t text;
BEGIN
	FOREACH t IN ARRAY ARRAY['applications','ingest_keys','org_tokens','event_definitions','event_schemas','schema_attributes'] LOOP
		EXECUTE format('ALTER TABLE catalog.%I ENABLE ROW LEVEL SECURITY', t);
		EXECUTE format($p$CREATE POLICY org_isolation ON catalog.%I USING (org_id = nullif(current_setting('app.org_id', true), '')::uuid)$p$, t);
	END LOOP;
END $$;
ALTER TABLE catalog.organizations ENABLE ROW LEVEL SECURITY;
CREATE POLICY org_isolation ON catalog.organizations USING (id = nullif(current_setting('app.org_id', true), '')::uuid);
