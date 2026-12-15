ALTER TABLE canonical_instruments
    DROP CONSTRAINT ck_canonical_lot_size,
    DROP CONSTRAINT ck_canonical_tick_size,
    ADD CONSTRAINT ck_canonical_lot_size CHECK (lot_size > 0 OR (instrument_class = 'INDEX' AND lot_size = 0)),
    ADD CONSTRAINT ck_canonical_tick_size CHECK (tick_size > 0 OR (instrument_class = 'INDEX' AND tick_size = 0));
