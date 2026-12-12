-- PolyTransit outbox for SQL Server (docs/outbox.md, ADR 014). One row per message to publish, written in the SAME local transaction (SqlTransaction) as your business change.
-- seq orders rows; message_id is the envelope messageId and is reused on every attempt; headers (JSON)/body are the wire message exactly.
-- ordering_key (optional): rows with one key are published one at a time in seq order. attempts is counted when a dispatcher claims the row.
-- owner is the logical outbox scope: a dispatcher claims only rows of its own scope; N'' is the default scope.
-- Dispatchers claim due rows with UPDLOCK, READPAST plus a lease (lease_until, database clock); state 'failed' is poison.
-- ALL timestamps are UTC (SYSUTCDATETIME()); nothing depends on the server's time zone or on application clocks.
-- Times are datetime2(7) so that a row stamped "now" is never a rounding step in the future of the clock that claims it.
-- Idempotent: safe to run on every deployment. Run it as a migration and pass createSchema: false in production.
IF OBJECT_ID(N'dbo.polytransit_outbox', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.polytransit_outbox (
        seq             bigint IDENTITY(1,1) NOT NULL CONSTRAINT pk_polytransit_outbox PRIMARY KEY,
        message_id      uniqueidentifier NOT NULL CONSTRAINT uq_polytransit_outbox_message_id UNIQUE,
        contract        nvarchar(400)  NOT NULL,
        endpoint        nvarchar(400)  NULL,
        ordering_key    nvarchar(400)  NULL,
        headers         nvarchar(max)  NOT NULL,
        body            nvarchar(max)  NOT NULL,
        state           varchar(10)    NOT NULL CONSTRAINT df_polytransit_outbox_state DEFAULT 'pending' CONSTRAINT ck_polytransit_outbox_state CHECK (state IN ('pending', 'sent', 'failed')),
        attempts        int            NOT NULL CONSTRAINT df_polytransit_outbox_attempts DEFAULT 0,
        next_attempt_at datetime2(7)   NOT NULL CONSTRAINT df_polytransit_outbox_next DEFAULT SYSUTCDATETIME(),
        lease_until     datetime2(7)   NULL,
        claim_token     nvarchar(64)   NULL,
        last_error      nvarchar(2000) NULL,
        created_at      datetime2(7)   NOT NULL CONSTRAINT df_polytransit_outbox_created DEFAULT SYSUTCDATETIME(),
        sent_at         datetime2(7)   NULL,
        failed_at       datetime2(7)   NULL,
        owner           nvarchar(200)  NOT NULL CONSTRAINT df_polytransit_outbox_owner DEFAULT N''
    );
END;
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'polytransit_outbox_pending_owner_idx' AND object_id = OBJECT_ID(N'dbo.polytransit_outbox'))
    EXEC(N'CREATE INDEX polytransit_outbox_pending_owner_idx ON dbo.polytransit_outbox (owner, next_attempt_at, seq) WHERE state = ''pending'';');
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'polytransit_outbox_key_owner_idx' AND object_id = OBJECT_ID(N'dbo.polytransit_outbox'))
    EXEC(N'CREATE INDEX polytransit_outbox_key_owner_idx ON dbo.polytransit_outbox (owner, ordering_key, seq) WHERE ordering_key IS NOT NULL AND state <> ''sent'';');
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'polytransit_outbox_sent_idx' AND object_id = OBJECT_ID(N'dbo.polytransit_outbox'))
    EXEC(N'CREATE INDEX polytransit_outbox_sent_idx ON dbo.polytransit_outbox (owner, sent_at) WHERE state = ''sent'';');
