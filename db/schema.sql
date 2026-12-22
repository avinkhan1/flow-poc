CREATE TABLE tenants (
    tenant_id  uuid PRIMARY KEY DEFAULT uuidv7(),
    name       text NOT NULL UNIQUE,
    weight     integer NOT NULL DEFAULT 1 CHECK (weight > 0),
    paused     boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE files (
    tenant_id    uuid NOT NULL DEFAULT NULLIF(current_setting('app.tenant_id', true), '')::uuid
                 REFERENCES tenants,
    file_id      uuid NOT NULL DEFAULT uuidv7(),
    external_id  text NOT NULL,
    name         text NOT NULL,
    version      integer NOT NULL CHECK (version > 0),
    content_hash text NOT NULL,
    exposure     text NOT NULL CHECK (exposure IN ('private', 'internal', 'external', 'public')),
    label        text,
    modified_at  timestamptz NOT NULL DEFAULT now(),
    deleted_at   timestamptz,
    PRIMARY KEY (tenant_id, file_id),
    UNIQUE (tenant_id, external_id)
) PARTITION BY LIST (tenant_id);

CREATE TABLE file_texts (
    tenant_id    uuid NOT NULL DEFAULT NULLIF(current_setting('app.tenant_id', true), '')::uuid
                 REFERENCES tenants,
    content_hash text NOT NULL,
    body         text NOT NULL,
    PRIMARY KEY (tenant_id, content_hash)
);

CREATE TABLE classifications (
    tenant_id      uuid NOT NULL DEFAULT NULLIF(current_setting('app.tenant_id', true), '')::uuid
                   REFERENCES tenants,
    content_hash   text NOT NULL,
    prompt_version text NOT NULL,
    model          text NOT NULL,
    label          text NOT NULL
                   CHECK (label IN ('public', 'internal', 'confidential', 'restricted')),
    reason         text NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, content_hash, prompt_version, model)
) PARTITION BY LIST (tenant_id);

CREATE TABLE work_items (
    tenant_id    uuid NOT NULL DEFAULT NULLIF(current_setting('app.tenant_id', true), '')::uuid,
    work_item_id uuid NOT NULL DEFAULT uuidv7(),
    file_id      uuid NOT NULL,
    file_version integer NOT NULL,
    step         text NOT NULL CHECK (step IN ('classify')),
    class        text NOT NULL CHECK (class IN ('fresh', 'backlog')),
    status       text NOT NULL DEFAULT 'waiting'
                 CHECK (status IN ('waiting', 'queued', 'running', 'done', 'failed', 'quarantined')),
    attempts     integer NOT NULL DEFAULT 0,
    lease_until  timestamptz,
    not_before   timestamptz,
    last_error   text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, work_item_id),
    UNIQUE (tenant_id, file_id, file_version, step),
    FOREIGN KEY (tenant_id, file_id) REFERENCES files (tenant_id, file_id)
) PARTITION BY LIST (tenant_id);

CREATE INDEX files_exposed ON files (label, modified_at DESC)
    WHERE exposure IN ('external', 'public') AND deleted_at IS NULL;

CREATE INDEX work_waiting ON work_items (step, class, created_at)
    WHERE status = 'waiting';

CREATE INDEX work_leased ON work_items (lease_until)
    WHERE status IN ('queued', 'running');

ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenants FORCE ROW LEVEL SECURITY;
ALTER TABLE files ENABLE ROW LEVEL SECURITY;
ALTER TABLE files FORCE ROW LEVEL SECURITY;
ALTER TABLE file_texts ENABLE ROW LEVEL SECURITY;
ALTER TABLE file_texts FORCE ROW LEVEL SECURITY;
ALTER TABLE classifications ENABLE ROW LEVEL SECURITY;
ALTER TABLE classifications FORCE ROW LEVEL SECURITY;
ALTER TABLE work_items ENABLE ROW LEVEL SECURITY;
ALTER TABLE work_items FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON tenants TO services
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
CREATE POLICY tenant_isolation ON files TO services
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
CREATE POLICY tenant_isolation ON file_texts TO services
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
CREATE POLICY tenant_isolation ON classifications TO services
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
CREATE POLICY tenant_isolation ON work_items TO services
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

CREATE POLICY provisioning ON tenants TO flow_owner USING (true);
CREATE POLICY dispatcher_reads_weights ON tenants FOR SELECT TO flow_dispatcher USING (true);
CREATE POLICY dispatcher_sees_all_work ON work_items TO flow_dispatcher USING (true);

GRANT USAGE ON SCHEMA public TO services, flow_dispatcher;

GRANT SELECT ON tenants TO services;
GRANT SELECT, INSERT, UPDATE ON files, work_items TO services;
GRANT SELECT, INSERT ON file_texts, classifications TO services;

GRANT SELECT ON tenants, work_items TO flow_dispatcher;
GRANT UPDATE (status, lease_until) ON work_items TO flow_dispatcher;
