UPDATE sync_upload SET row_id = ?4, action = ?5
WHERE model = ?1 AND row_id = ?2 AND action = ?3
  AND NOT EXISTS (SELECT 1 FROM sync_upload WHERE model = ?1 AND row_id = ?4 AND action = ?5)
  AND NOT EXISTS (SELECT 1 FROM sync_upload_part WHERE model = ?1 AND row_id = ?4 AND action = ?5)
