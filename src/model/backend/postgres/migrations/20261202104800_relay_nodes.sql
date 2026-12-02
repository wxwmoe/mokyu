ALTER TABLE nodes DROP CONSTRAINT nodes_role_check;
ALTER TABLE nodes ADD CONSTRAINT nodes_role_check CHECK(role IN ('control','relay','data','worker','node','storage'));
ALTER TABLE notification_consumers DROP CONSTRAINT notification_consumers_role_check;
ALTER TABLE notification_consumers ADD CONSTRAINT notification_consumers_role_check CHECK(role IN ('control','relay','data','worker','node','storage'));

DROP TRIGGER nodes_directory_update ON nodes;
CREATE TRIGGER nodes_directory_update AFTER UPDATE OF node_endpoint, enabled, credential_generation, endpoint_generation ON nodes
FOR EACH ROW WHEN ((OLD.node_endpoint IS NOT NULL OR NEW.node_endpoint IS NOT NULL) AND (OLD.node_endpoint IS DISTINCT FROM NEW.node_endpoint OR OLD.enabled<>NEW.enabled OR OLD.credential_generation<>NEW.credential_generation OR OLD.endpoint_generation IS DISTINCT FROM NEW.endpoint_generation))
EXECUTE FUNCTION bump_node_directory();
CREATE TRIGGER nodes_directory_delete AFTER DELETE ON nodes FOR EACH ROW WHEN (OLD.node_endpoint IS NOT NULL) EXECUTE FUNCTION bump_node_directory();
CREATE TRIGGER node_directory_handoff_insert AFTER INSERT ON node_handoffs FOR EACH ROW WHEN (NEW.state='offline_ready') EXECUTE FUNCTION bump_node_directory();
CREATE TRIGGER node_directory_handoff_update AFTER UPDATE ON node_handoffs FOR EACH ROW WHEN (((OLD.state='offline_ready')<>(NEW.state='offline_ready'))) EXECUTE FUNCTION bump_node_directory();
CREATE TRIGGER node_directory_handoff_delete AFTER DELETE ON node_handoffs FOR EACH ROW WHEN (OLD.state='offline_ready') EXECUTE FUNCTION bump_node_directory();
CREATE TRIGGER node_directory_rotation_insert AFTER INSERT ON node_key_rotations FOR EACH ROW WHEN (NEW.phase='fencing') EXECUTE FUNCTION bump_node_directory();
CREATE TRIGGER node_directory_rotation_update AFTER UPDATE ON node_key_rotations FOR EACH ROW WHEN (((OLD.phase='fencing')<>(NEW.phase='fencing'))) EXECUTE FUNCTION bump_node_directory();
CREATE TRIGGER node_directory_rotation_delete AFTER DELETE ON node_key_rotations FOR EACH ROW WHEN (OLD.phase='fencing') EXECUTE FUNCTION bump_node_directory();

UPDATE mokyu_meta SET schema_version=20261202104800 WHERE singleton;
