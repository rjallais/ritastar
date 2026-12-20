-- name: GetUserByEmail :many
SELECT id, email, display_name, password_hash, role, created_at, updated_at
FROM users
WHERE email = sqlc.arg(email)
LIMIT 1;

-- name: GetUserByID :many
SELECT id, email, display_name, password_hash, role, created_at, updated_at
FROM users
WHERE id = sqlc.arg(id)
LIMIT 1;
