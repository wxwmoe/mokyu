CREATE PROCEDURE mokyu_list_prefixes_v1(
    IN p_bucket BINARY(16), IN p_lower VARBINARY(1025), IN p_upper VARBINARY(1025),
    IN p_delimiter VARBINARY(1024), IN p_step VARBINARY(1025), IN p_from INTEGER,
    IN p_ready BOOLEAN, IN p_limit INTEGER
)
READS SQL DATA SQL SECURITY INVOKER
BEGIN
    DECLARE found_key VARBINARY(1024);
    DECLARE found_size BIGINT;
    DECLARE found_etag VARCHAR(255);
    DECLARE found_time DATETIME(6);
    DECLARE separator_at INTEGER;
    DECLARE exhausted BOOLEAN DEFAULT FALSE;
    DECLARE CONTINUE HANDLER FOR NOT FOUND SET exhausted=TRUE;
    walk: WHILE p_limit>0 DO
        SELECT picked.object_key,s.size,s.etag,s.touched_at
          INTO found_key,found_size,found_etag,found_time
          FROM (SELECT o.object_key,o.stream_id FROM objects o
                WHERE o.bucket_id=p_bucket AND o.object_key>=p_lower
                  AND (p_upper IS NULL OR o.object_key<p_upper) AND o.stream_id IS NOT NULL
                  AND (NOT p_ready OR (SELECT r.state FROM streams r WHERE r.id=o.stream_id)='ready')
                ORDER BY o.object_key LIMIT 1) picked
          JOIN streams s ON s.id=picked.stream_id;
        IF exhausted THEN LEAVE walk; END IF;
        SELECT CAST(found_key AS CHAR CHARACTER SET utf8mb4) AS `key`,
               found_size AS size,found_etag AS etag,found_time AS modified_at;
        SET separator_at=LOCATE(p_delimiter,found_key,p_from);
        SET p_lower=IF(separator_at=0,CONCAT(found_key,0x00),CONCAT(LEFT(found_key,separator_at-1),p_step));
        SET p_limit=p_limit-1;
    END WHILE;
END
