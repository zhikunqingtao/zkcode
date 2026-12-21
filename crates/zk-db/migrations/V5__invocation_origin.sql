-- The host sets the source at registration. Tool names, tool_use_id and
-- model-controlled arguments are never evidence of a non-dialogue call.
ALTER TABLE tool_invocations ADD COLUMN invocation_origin TEXT NOT NULL DEFAULT 'conversation'
    CHECK (invocation_origin IN ('conversation','engineering','external','runtime'));
CREATE TRIGGER invocation_origin_immutable BEFORE UPDATE OF invocation_origin ON tool_invocations
WHEN NEW.invocation_origin<>OLD.invocation_origin
BEGIN SELECT RAISE(ABORT,'INVOCATION_ORIGIN_IMMUTABLE'); END;
