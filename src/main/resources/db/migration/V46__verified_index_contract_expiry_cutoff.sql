ALTER TABLE verified_trading_session_evidence
    ADD COLUMN expiring_index_contracts_end timestamptz,
    ADD CONSTRAINT ck_verified_session_index_expiry_cutoff CHECK (
        expiring_index_contracts_end IS NULL OR
        (segment = 'NSE_FNO' AND session_type <> 'CLOSED'
         AND expiring_index_contracts_end > session_start AND expiring_index_contracts_end <= session_end)
    );
