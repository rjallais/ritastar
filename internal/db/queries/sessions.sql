-- name: FindSession :many
SELECT data
FROM sessions
WHERE token = sqlc.arg(token) AND expiry > sqlc.arg(now_unix_nano)
LIMIT 1;

-- name: CommitSession :exec
INSERT INTO sessions (token, data, expiry)
VALUES (sqlc.arg(token), sqlc.arg(data), sqlc.arg(expiry_unix_nano))
ON CONFLICT(token) DO UPDATE SET
    data = excluded.data,
    expiry = excluded.expiry;

-- name: DeleteSessionByToken :exec
DELETE FROM sessions
WHERE token = sqlc.arg(token);

-- name: DeleteExpiredSessions :exec
DELETE FROM sessions
WHERE expiry <= sqlc.arg(now_unix_nano);

-- name: ListActiveSessions :many
SELECT token, data
FROM sessions
WHERE expiry > sqlc.arg(now_unix_nano);
