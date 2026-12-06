CREATE TABLE endpoint (
    id uuid PRIMARY KEY,
    tenant varchar(100) NOT NULL,
    url varchar(2048) NOT NULL,
    secret varchar(120) NOT NULL,
    enabled boolean NOT NULL,
    rate_per_second integer NOT NULL CHECK (rate_per_second > 0),
    consecutive_failures integer NOT NULL DEFAULT 0,
    deleted boolean NOT NULL DEFAULT false,
    version bigint NOT NULL
);
CREATE TABLE subscription (
    endpoint_id uuid NOT NULL REFERENCES endpoint,
    event_type varchar(100) NOT NULL,
    PRIMARY KEY (endpoint_id, event_type)
);
CREATE INDEX subscription_type ON subscription (event_type, endpoint_id);
CREATE INDEX endpoint_tenant ON endpoint (tenant, id) WHERE NOT deleted;

CREATE TABLE event (
    id uuid PRIMARY KEY,
    tenant varchar(100) NOT NULL,
    idempotency_key varchar(200) NOT NULL,
    event_type varchar(100) NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant, idempotency_key)
);

CREATE TABLE delivery (
    id uuid PRIMARY KEY,
    event_id uuid NOT NULL REFERENCES event,
    endpoint_id uuid NOT NULL REFERENCES endpoint,
    replay_of uuid REFERENCES delivery,
    state varchar(16) NOT NULL DEFAULT 'PENDING'
        CHECK (state IN ('PENDING','LEASED','SUCCEEDED','DEAD','CANCELLED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    lease_until timestamptz,
    lease_token uuid,
    CHECK ((state = 'LEASED') = (lease_token IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE UNIQUE INDEX delivery_initial ON delivery (event_id, endpoint_id) WHERE replay_of IS NULL;
CREATE INDEX delivery_due ON delivery (due_at, id) WHERE state = 'PENDING';
CREATE INDEX delivery_expired ON delivery (lease_until, id) WHERE state = 'LEASED';
CREATE INDEX delivery_endpoint ON delivery (endpoint_id, state);
CREATE INDEX delivery_created ON delivery (created_at DESC, id DESC);
CREATE INDEX delivery_event ON delivery (event_id);

CREATE TABLE attempt (
    delivery_id uuid NOT NULL REFERENCES delivery,
    number integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    response_code integer,
    outcome varchar(32),
    PRIMARY KEY (delivery_id, number)
);
