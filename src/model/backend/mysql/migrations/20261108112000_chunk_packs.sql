ALTER TABLE pack_members
    ADD COLUMN encoding_uuid BINARY(16),
    ADD COLUMN encoded_size INT,
    ADD COLUMN compressed BOOLEAN,
    ADD COLUMN encryption_algorithm VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    ADD COLUMN block_key_id BINARY(16),
    ADD COLUMN nonce VARBINARY(12),
    ADD CONSTRAINT members_encoded_size CHECK (encoded_size BETWEEN 1 AND 4194320),
    ADD CONSTRAINT members_nonce_size CHECK (nonce IS NULL OR OCTET_LENGTH(nonce) = 12),
    ADD INDEX pack_members_key (block_key_id),
    ADD CONSTRAINT members_key FOREIGN KEY (block_key_id) REFERENCES managed_keys(id);

CREATE TABLE pack_read_shapes (
    stream_id bigint NOT NULL,
    start_bytes BIGINT NOT NULL,
    end_bytes BIGINT NOT NULL,
    requests BIGINT NOT NULL,
    observed_hour BIGINT NOT NULL,
    saved_gets BIGINT NOT NULL,
    PRIMARY KEY (stream_id, start_bytes, end_bytes, observed_hour),
    FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE,
    CHECK (start_bytes >= 0 AND end_bytes > start_bytes AND requests > 0 AND saved_gets >= 0)
) ENGINE=InnoDB;
CREATE INDEX pack_shapes_expiry ON pack_read_shapes(observed_hour);

CREATE TABLE pack_repack_queue (
    task_id binary(16) NOT NULL,
    stream_id bigint NOT NULL,
    saved_gets BIGINT NOT NULL,
    PRIMARY KEY (task_id,stream_id),
    FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE
) ENGINE=InnoDB;
CREATE INDEX pack_repack_priority ON pack_repack_queue(task_id,saved_gets DESC,stream_id);

DELETE FROM pack_changes WHERE reason='reuse';
DELETE FROM pack_maintenance WHERE reason='repack';
DELETE FROM maintenance_controls WHERE policy IN ('reuse','range');

UPDATE mokyu_meta SET schema_version=20261108112000 WHERE id=1;
