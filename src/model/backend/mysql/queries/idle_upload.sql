u.state IN ('active','completing')
AND u.output_stream IS NULL
AND u.touched_at < TIMESTAMPADD(SECOND,
    -(CAST(LEFT(p.multipart_idle_timeout,LENGTH(p.multipart_idle_timeout)-1) AS UNSIGNED)
      * CASE RIGHT(p.multipart_idle_timeout,1) WHEN 'm' THEN 60 WHEN 'h' THEN 3600 WHEN 'd' THEN 86400 ELSE 1 END),
    UTC_TIMESTAMP(6))
AND (u.completion_expires_at IS NULL OR u.completion_expires_at <= UTC_TIMESTAMP(6))
AND NOT EXISTS (
    SELECT 1 FROM native_uploads n WHERE n.upload_id=u.id AND n.expires_at > UTC_TIMESTAMP(6)
)
AND NOT EXISTS (
    SELECT 1 FROM native_parts part WHERE part.upload_id=u.id AND part.expires_at > UTC_TIMESTAMP(6)
)
AND NOT EXISTS (
    SELECT 1 FROM parts part JOIN node_writes w ON w.stream_id=part.write_token
    WHERE part.upload_id=u.id AND w.phase='active' AND w.expires_at > UTC_TIMESTAMP(6)
)
