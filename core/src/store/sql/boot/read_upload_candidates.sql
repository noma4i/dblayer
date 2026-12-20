SELECT model, row_id, action FROM sync_upload WHERE instr(action, ':') > 0 OR substr(row_id, 1, length(?1)) = ?1
