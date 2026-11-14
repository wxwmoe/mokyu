u.state IN ('active','completing')
AND u.output_stream IS NULL
AND u.touched_at < statement_timestamp()
    - left(p.multipart_idle_timeout,-1)::bigint
    * CASE right(p.multipart_idle_timeout,1) WHEN 'm' THEN 60 WHEN 'h' THEN 3600 WHEN 'd' THEN 86400 ELSE 1 END
    * interval '1 second'
AND (u.completion_expires_at IS NULL OR u.completion_expires_at <= statement_timestamp())
AND (u.remote_expires_at IS NULL OR u.remote_expires_at <= statement_timestamp())
AND NOT EXISTS (
    SELECT 1 FROM parts part WHERE part.upload_id=u.id AND part.remote_expires_at > statement_timestamp()
)
AND NOT EXISTS (
    SELECT 1 FROM parts part JOIN stream_leases lease ON lease.stream_id=part.write_token
    WHERE part.upload_id=u.id AND lease.expires_at > statement_timestamp()
)
