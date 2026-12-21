-- Numeric observations for the existing physical call. No request headers,
-- payloads, upstream identifiers or exception text are stored here.
ALTER TABLE llm_calls ADD COLUMN request_bytes INTEGER CHECK (request_bytes >= 0);
ALTER TABLE llm_calls ADD COLUMN consumed_bytes INTEGER CHECK (consumed_bytes BETWEEN 0 AND request_bytes);
ALTER TABLE llm_calls ADD COLUMN http_status INTEGER CHECK (http_status BETWEEN 100 AND 999);
ALTER TABLE llm_calls ADD COLUMN headers_ms INTEGER CHECK (headers_ms >= 0);
ALTER TABLE llm_calls ADD COLUMN first_byte_ms INTEGER CHECK (first_byte_ms >= 0);
ALTER TABLE llm_calls ADD COLUMN body_reads INTEGER CHECK (body_reads >= 0);
ALTER TABLE llm_calls ADD COLUMN transport_elapsed_ms INTEGER CHECK (transport_elapsed_ms >= 0);
