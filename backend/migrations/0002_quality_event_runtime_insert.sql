-- Least-privilege insert grant for the production market-data runtime role.
-- normalized quality events. It deliberately receives no read, update or delete
-- permission on this audit table.
BEGIN;

GRANT INSERT ON TABLE public.data_quality_events TO binarytrader_app;
GRANT USAGE ON SEQUENCE public.data_quality_events_id_seq TO binarytrader_app;

INSERT INTO public.schema_migrations (version, description)
VALUES (
    '0002_bt_p2_003c_quality_event_insert',
    'Grant insert-only runtime access to market-data quality events'
)
ON CONFLICT (version) DO NOTHING;

COMMIT;
