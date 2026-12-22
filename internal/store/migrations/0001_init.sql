CREATE TABLE sources (
    id         uuid PRIMARY KEY,
    name       text NOT NULL,
    provider   text NOT NULL,
    secret     bytea NOT NULL, -- AES-256-GCM
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE destinations (
    id              uuid PRIMARY KEY,
    source_id       uuid NOT NULL REFERENCES sources (id),
    url             text NOT NULL,
    secret          bytea NOT NULL, -- AES-256-GCM
    enabled         boolean NOT NULL DEFAULT true,
    timeout_ms      integer NOT NULL,
    max_attempts    integer NOT NULL,
    max_concurrency integer NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX destinations_source ON destinations (source_id);

CREATE TABLE events (
    id           uuid PRIMARY KEY, -- UUIDv7, so ordering by ID is ordering by arrival
    source_id    uuid NOT NULL REFERENCES sources (id),
    external_id  text, -- provider's event ID; NULL disables deduplication
    content_type text NOT NULL,
    body         bytea NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_id, external_id)
);

-- A claimed delivery stays 'pending' with next_attempt_at moved to the end of its lease.
-- If the worker dies, the delivery becomes due again by itself.
CREATE TABLE deliveries (
    id              uuid PRIMARY KEY DEFAULT uuidv7(),
    event_id        uuid NOT NULL REFERENCES events (id),
    destination_id  uuid NOT NULL REFERENCES destinations (id),
    status          text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dead')),
    attempts        integer NOT NULL DEFAULT 0, -- only grows, doubles as the fencing token
    attempts_base   integer NOT NULL DEFAULT 0, -- attempts made before the last replay
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    UNIQUE (event_id, destination_id)
);
CREATE INDEX deliveries_due ON deliveries (destination_id, next_attempt_at) WHERE status = 'pending';
CREATE INDEX deliveries_dead ON deliveries (destination_id) WHERE status = 'dead';

CREATE TABLE attempts (
    delivery_id uuid NOT NULL REFERENCES deliveries (id),
    number      integer NOT NULL,
    started_at  timestamptz NOT NULL,
    duration_ms integer NOT NULL,
    status_code integer, -- NULL when no response arrived
    error       text,
    response    text,    -- first bytes of the response body
    PRIMARY KEY (delivery_id, number)
);
