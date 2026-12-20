-- name: GetProjectionCheckpoint :one
SELECT last_seq
FROM projection_checkpoints
WHERE reactor_name = sqlc.arg(reactor_name);

-- name: SaveProjectionCheckpoint :exec
INSERT INTO projection_checkpoints (reactor_name, last_seq, updated_at)
VALUES (sqlc.arg(reactor_name), sqlc.arg(last_seq), sqlc.arg(updated_at))
ON CONFLICT(reactor_name) DO UPDATE SET
    last_seq = excluded.last_seq,
    updated_at = excluded.updated_at
WHERE excluded.last_seq > projection_checkpoints.last_seq;

-- name: ApplyItemCreated :exec
INSERT INTO items (id, title, completed, created_by, updated_by, last_seq, created_at, updated_at)
VALUES (sqlc.arg(id), sqlc.arg(title), 0, sqlc.arg(actor), sqlc.arg(actor), sqlc.arg(seq), sqlc.arg(occurred_at), sqlc.arg(occurred_at))
ON CONFLICT(id) DO UPDATE SET
    title = excluded.title,
    completed = excluded.completed,
    updated_by = excluded.updated_by,
    last_seq = excluded.last_seq,
    updated_at = excluded.updated_at
WHERE excluded.last_seq > items.last_seq;

-- name: ApplyItemToggled :exec
UPDATE items
SET completed = sqlc.arg(completed),
    updated_by = sqlc.arg(actor),
    last_seq = sqlc.arg(seq),
    updated_at = sqlc.arg(occurred_at)
WHERE id = sqlc.arg(id) AND last_seq < sqlc.arg(seq);

-- name: ApplyItemRenamed :exec
UPDATE items
SET title = sqlc.arg(title),
    updated_by = sqlc.arg(actor),
    last_seq = sqlc.arg(seq),
    updated_at = sqlc.arg(occurred_at)
WHERE id = sqlc.arg(id) AND last_seq < sqlc.arg(seq);

-- name: ApplyItemDeleted :exec
DELETE FROM items
WHERE id = sqlc.arg(id) AND last_seq < sqlc.arg(seq);

-- name: AppendEventLog :exec
INSERT OR IGNORE INTO event_log (seq, entity, event_type, actor, summary, correlation_id, occurred_at)
VALUES (sqlc.arg(seq), sqlc.arg(entity), sqlc.arg(event_type), sqlc.arg(actor), sqlc.arg(summary), sqlc.arg(correlation_id), sqlc.arg(occurred_at));

-- name: TrimEventLog :exec
DELETE FROM event_log
WHERE seq NOT IN (
    SELECT seq
    FROM event_log
    ORDER BY seq DESC
    LIMIT sqlc.arg(keep_limit)
);

-- name: ListItems :many
SELECT id, title, completed, created_by, updated_by, last_seq, created_at, updated_at
FROM items
ORDER BY completed ASC, last_seq DESC;

-- name: ListRecentEvents :many
SELECT seq, entity, event_type, actor, summary, occurred_at, correlation_id
FROM event_log
ORDER BY seq DESC
LIMIT sqlc.arg(row_limit);

-- name: ResetProjectionCheckpoint :exec
DELETE FROM projection_checkpoints
WHERE reactor_name = sqlc.arg(reactor_name);
