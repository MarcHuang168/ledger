-- Ledger schema.
--
-- The application enforces the accounting rules, and the database enforces
-- them again. Every rule below that says "enforced here" still holds if the
-- application has a bug or someone connects with psql.

-- ---------------------------------------------------------------------------
-- accounts
-- ---------------------------------------------------------------------------
CREATE TABLE accounts (
    id             TEXT        PRIMARY KEY,
    name           TEXT        NOT NULL DEFAULT '',
    currency       TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    allow_negative BOOLEAN     NOT NULL DEFAULT FALSE,
    -- balance is a projection of entries. It is updated in the same database
    -- transaction that inserts the entries, so it can be read without summing
    -- history. entries remain the source of truth; reconciliation recomputes
    -- this column from them.
    balance        BIGINT      NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Target of the composite foreign key on entries: an entry can only be
    -- written in its account's currency.
    UNIQUE (id, currency),

    -- Invariant 4, enforced here: an account that may not go negative never does.
    CONSTRAINT accounts_balance_non_negative CHECK (allow_negative OR balance >= 0)
);

-- ---------------------------------------------------------------------------
-- transactions and entries (append-only)
-- ---------------------------------------------------------------------------
CREATE TABLE transactions (
    id          TEXT        PRIMARY KEY,
    description TEXT        NOT NULL DEFAULT '',
    -- Set when this transaction is the reversal of another one. UNIQUE makes
    -- "a transaction can be reversed at most once" a database guarantee.
    reverses_id TEXT        UNIQUE REFERENCES transactions (id),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT transactions_not_self_reversal CHECK (reverses_id IS NULL OR reverses_id <> id)
);

CREATE TABLE entries (
    id             BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id TEXT        NOT NULL REFERENCES transactions (id),
    account_id     TEXT        NOT NULL,
    currency       TEXT        NOT NULL,
    -- Signed amount in minor units (cents). Positive adds to the account,
    -- negative takes from it. Never a float.
    amount         BIGINT      NOT NULL CHECK (amount <> 0),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),

    FOREIGN KEY (account_id, currency) REFERENCES accounts (id, currency)
);

-- Statement listing for one account, newest first (keyset pagination on id).
CREATE INDEX entries_account_id_id_idx ON entries (account_id, id);
-- Loading a transaction's entries, and the balance check below.
CREATE INDEX entries_transaction_id_idx ON entries (transaction_id);

-- Invariant 2, enforced here: transactions and entries are never changed or
-- removed. A mistake is corrected by posting a reversal.
CREATE FUNCTION ledger_forbid_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% on "%" is not allowed: the ledger is append-only', TG_OP, TG_TABLE_NAME
        USING ERRCODE = 'LG001';
END;
$$;

CREATE TRIGGER transactions_append_only
    BEFORE UPDATE OR DELETE ON transactions
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation();

CREATE TRIGGER transactions_no_truncate
    BEFORE TRUNCATE ON transactions
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_forbid_mutation();

CREATE TRIGGER entries_append_only
    BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation();

CREATE TRIGGER entries_no_truncate
    BEFORE TRUNCATE ON entries
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_forbid_mutation();

-- Invariant 1, enforced here: every transaction has at least two entries and
-- its entries sum to zero per currency.
--
-- The check is a DEFERRED constraint trigger: it runs at COMMIT, once all of a
-- transaction's entries have been inserted. An unbalanced transaction cannot
-- be committed by any client.
CREATE FUNCTION ledger_check_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    txn_id      TEXT;
    entry_count INT;
BEGIN
    IF TG_TABLE_NAME = 'transactions' THEN
        txn_id := NEW.id;
    ELSE
        txn_id := NEW.transaction_id;
    END IF;

    SELECT count(*) INTO entry_count FROM entries WHERE transaction_id = txn_id;
    IF entry_count < 2 THEN
        RAISE EXCEPTION 'transaction % has % entries, need at least 2', txn_id, entry_count
            USING ERRCODE = 'LG002';
    END IF;

    IF EXISTS (
        SELECT 1 FROM entries
        WHERE transaction_id = txn_id
        GROUP BY currency
        HAVING sum(amount) <> 0
    ) THEN
        RAISE EXCEPTION 'transaction % does not sum to zero', txn_id
            USING ERRCODE = 'LG002';
    END IF;

    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER transactions_balanced
    AFTER INSERT ON transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_balanced();

CREATE CONSTRAINT TRIGGER entries_balanced
    AFTER INSERT ON entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_balanced();

-- ---------------------------------------------------------------------------
-- idempotency_keys
-- ---------------------------------------------------------------------------
-- A row is inserted and completed inside the same database transaction as the
-- ledger write it protects, so a committed row always carries a response.
-- response_code = 0 exists only inside that transaction, between the insert
-- that claims the key and the update that stores the response; no other
-- session can ever read it.
-- response_body is TEXT, not JSONB: a retry gets the first response back byte
-- for byte, and JSONB would normalise it.
CREATE TABLE idempotency_keys (
    key            TEXT        PRIMARY KEY,
    request_hash   TEXT        NOT NULL,
    response_code  INT         NOT NULL DEFAULT 0,
    response_body  TEXT        NOT NULL DEFAULT '',
    transaction_id TEXT        REFERENCES transactions (id),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at     TIMESTAMPTZ NOT NULL
);

CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);
