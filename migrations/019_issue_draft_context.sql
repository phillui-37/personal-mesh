ALTER TABLE tasks ADD COLUMN IF NOT EXISTS issue_draft TEXT;

-- Recover the last trusted drafting request for tasks already awaiting clarification.
UPDATE tasks
SET issue_draft = (
    SELECT json_build_object('text', payload->>'text', 'repo', payload->>'repo',
                             'template', payload->>'template')::text
    FROM signals
    WHERE source = 'assistant:offload' AND decision_task_id = tasks.id
      AND conversation_id = tasks.conversation_id AND payload->>'task_id' = tasks.id
      AND payload->>'action' = 'draft_github_issue'
    ORDER BY id DESC LIMIT 1
)
WHERE status = 'waiting_user' AND issue_draft IS NULL;
