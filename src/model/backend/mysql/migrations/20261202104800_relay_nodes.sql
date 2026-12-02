SET @drop_role_check=IF(LOCATE('MariaDB',VERSION())>0,' DROP CONSTRAINT ',' DROP CHECK ');
SET @relay_ddl=CONCAT('ALTER TABLE nodes',@drop_role_check,'nodes_role');
PREPARE relay_ddl FROM @relay_ddl;
EXECUTE relay_ddl;
DEALLOCATE PREPARE relay_ddl;
ALTER TABLE nodes ADD CONSTRAINT nodes_role CHECK(role IN ('control','relay','data','worker','node','storage'));
SET @relay_ddl=CONCAT('ALTER TABLE notification_consumers',@drop_role_check,'notification_consumers_role');
PREPARE relay_ddl FROM @relay_ddl;
EXECUTE relay_ddl;
DEALLOCATE PREPARE relay_ddl;
ALTER TABLE notification_consumers ADD CONSTRAINT notification_consumers_role CHECK(role IN ('control','relay','data','worker','node','storage'));
DROP TRIGGER nodes_directory_update;
CREATE TRIGGER nodes_directory_update AFTER UPDATE ON nodes FOR EACH ROW
UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND (OLD.node_endpoint IS NOT NULL OR NEW.node_endpoint IS NOT NULL) AND (NOT(BINARY OLD.node_endpoint <=> BINARY NEW.node_endpoint) OR OLD.enabled<>NEW.enabled OR OLD.credential_generation<>NEW.credential_generation OR NOT(OLD.endpoint_generation <=> NEW.endpoint_generation));
CREATE TRIGGER nodes_directory_delete AFTER DELETE ON nodes FOR EACH ROW
UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND OLD.node_endpoint IS NOT NULL;
CREATE TRIGGER node_directory_handoff_insert AFTER INSERT ON node_handoffs FOR EACH ROW
UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND NEW.state='offline_ready';
CREATE TRIGGER node_directory_handoff_update AFTER UPDATE ON node_handoffs FOR EACH ROW
UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND ((OLD.state='offline_ready')<>(NEW.state='offline_ready'));
CREATE TRIGGER node_directory_handoff_delete AFTER DELETE ON node_handoffs FOR EACH ROW
UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND OLD.state='offline_ready';
CREATE TRIGGER node_directory_rotation_insert AFTER INSERT ON node_key_rotations FOR EACH ROW
UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND NEW.phase='fencing';
CREATE TRIGGER node_directory_rotation_update AFTER UPDATE ON node_key_rotations FOR EACH ROW
UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND ((OLD.phase='fencing')<>(NEW.phase='fencing'));
CREATE TRIGGER node_directory_rotation_delete AFTER DELETE ON node_key_rotations FOR EACH ROW
UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1 AND OLD.phase='fencing';

UPDATE mokyu_meta SET schema_version=20261202104800 WHERE id=1;
