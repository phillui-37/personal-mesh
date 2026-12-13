ALTER TABLE tasks ADD COLUMN IF NOT EXISTS issue_draft TEXT;

-- Recover the last trusted drafting request and clarification question for tasks already awaiting clarification.
UPDATE tasks
SET issue_draft = (
    SELECT json_build_object(
        'text', COALESCE(s.payload->>'text', ''),
        'repo', COALESCE(s.payload->>'repo', ''),
        'template', COALESCE(s.payload->>'template', ''),
        'question', COALESCE((
            SELECT oa.payload->'input'->>'text'
            FROM outbox_actions oa
            WHERE oa.task_id = tasks.id
              AND oa.action_id LIKE 'act-issue-draft-reply-%'
              AND oa.consumer LIKE 'reply.%'
              AND oa.operation = 'send'
            ORDER BY oa.created_at DESC, oa.action_id DESC LIMIT 1
        ), '')
    )::text
    FROM signals s
    WHERE s.source = 'assistant:offload' AND s.decision_task_id = tasks.id
      AND s.conversation_id = tasks.conversation_id AND s.payload->>'task_id' = tasks.id
      AND s.payload->>'action' = 'draft_github_issue'
    ORDER BY s.id DESC LIMIT 1
)
WHERE status = 'waiting_user' AND issue_draft IS NULL;
