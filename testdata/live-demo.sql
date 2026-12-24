-- Apply only to an isolated demo database after the file processor migrations.
BEGIN;
INSERT INTO jobs (id, filename, storage_path, file_size, status, created_at,
                  updated_at, requires_kafka_dispatch, dispatch_event_id, dispatched_at,
                  attempt_count, heartbeat_at, lease_expires_at)
VALUES
    ('00000000-0000-4000-8000-000000000101', 'demo.zip', 'demo/101', 1,
     'PENDING', now() - interval '2 minutes', now(), true, NULL, NULL, 0, NULL, NULL),
    ('00000000-0000-4000-8000-000000000102', 'demo.zip', 'demo/102', 1,
     'PROCESSING', now() - interval '2 minutes', now(), true,
     '00000000-0000-4000-8000-000000000202', now() - interval '90 seconds',
     1, now() - interval '60 seconds', now() - interval '30 seconds');

INSERT INTO outbox_events (event_id, job_id, event_type, event_version,
                           topic, partition_key, payload, status, attempt_count,
                           last_error, published_at, kafka_partition, kafka_offset)
VALUES
    ('00000000-0000-4000-8000-000000000201', '00000000-0000-4000-8000-000000000101',
     'file.uploaded', 1, 'file-processing.jobs', '101', '{}', 'PENDING', 4,
     'Synthetic Kafka connection failure', NULL, NULL, NULL),
    ('00000000-0000-4000-8000-000000000202', '00000000-0000-4000-8000-000000000102',
     'file.uploaded', 1, 'file-processing.jobs', '102', '{}', 'PUBLISHED', 1,
     NULL, now() - interval '95 seconds', 0, 271);
COMMIT;
