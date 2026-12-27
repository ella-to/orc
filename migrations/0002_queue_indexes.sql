-- Queue indexes only matter for queued rows; partial indexes keep direct
-- (no-queue) workflows from paying for them on every write.
DROP INDEX IF EXISTS idx_workflow_status_queue_dequeue;
CREATE INDEX IF NOT EXISTS idx_workflow_status_queue_priority
    ON workflow_status(queue_name, status, priority, created_at)
    WHERE queue_name IS NOT NULL;

-- FIFO dispatch order, so a claim reads LIMIT rows instead of sorting the backlog.
CREATE INDEX IF NOT EXISTS idx_workflow_status_queue_fifo
    ON workflow_status(queue_name, created_at)
    WHERE queue_name IS NOT NULL AND status = 'ENQUEUED';
