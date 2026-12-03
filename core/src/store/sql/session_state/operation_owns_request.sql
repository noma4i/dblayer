SELECT EXISTS (SELECT 1 FROM encrypted_pending WHERE owner_kind = 'operation' AND owner_operation_id = ?1) OR EXISTS (SELECT 1 FROM encrypted_answer WHERE operation_id = ?1)
