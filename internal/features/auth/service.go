package auth

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"ritastar/internal/db"
	"ritastar/internal/db/zz"
	"ritastar/internal/features/common"

	"zombiezen.com/go/sqlite"
)

// Role represents a user's authorization tier.
type Role string

const (
	RoleMember Role = "member"
	RoleAdmin  Role = "admin"

	MinPasswordRunes    = 8
	MaxPasswordBytes    = 128
	MaxDisplayNameRunes = 32
	MaxEmailBytes       = 254

	DefaultMaxConcurrentHashes = 4
	DefaultHashAcquireTimeout  = 5 * time.Second
)

var (
	ErrInvalidEmail       = errors.New("enter a valid email address")
	ErrInvalidDisplayName = errors.New("display name must be 1 to 32 characters")
	ErrPasswordTooShort   = errors.New("password must be at least 8 characters")
	ErrPasswordTooLong    = errors.New("password must be 128 bytes or fewer")
	ErrEmailTaken         = errors.New("an account with that email already exists")
	ErrInvalidCredentials = errors.New("invalid email or password")
	ErrUserNotFound       = errors.New("user not found")
	ErrAuthBusy           = errors.New("authentication service busy")
	ErrAccountNotAdmin    = errors.New("an account with that email already exists and is not an admin")
)

// User represents a persisted application account without exposing its password hash.
type User struct {
	ID          string
	Email       string
	DisplayName string
	Role        Role
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// IsAdmin reports whether u has the admin role.
func (u *User) IsAdmin() bool {
	return u != nil && u.Role == RoleAdmin
}

// NavUser projects u into a minimal navigation principal for base layout templates.
func (u *User) NavUser() *common.NavUser {
	if u == nil {
		return nil
	}
	return &common.NavUser{
		ID:          u.ID,
		Email:       u.Email,
		DisplayName: u.DisplayName,
		Role:        string(u.Role),
	}
}

// ServiceOption customizes a Service instance.
type ServiceOption func(*Service)

// WithHashParams overrides the Argon2id parameters used for new password hashes.
func WithHashParams(p HashParams) ServiceOption {
	return func(s *Service) {
		s.params = p
	}
}

// WithMaxConcurrentHashes caps simultaneous Argon2id operations across login and registration.
func WithMaxConcurrentHashes(n int) ServiceOption {
	return func(s *Service) {
		if n > 0 {
			s.maxConcurrentHashes = n
		}
	}
}

// WithHashAcquireTimeout sets how long callers wait for an Argon2id worker slot before ErrAuthBusy.
func WithHashAcquireTimeout(d time.Duration) ServiceOption {
	return func(s *Service) {
		if d > 0 {
			s.hashAcquireTimeout = d
		}
	}
}

// Service manages user accounts, credential verification, and bootstrap admin creation.
type Service struct {
	db                  *db.Store
	log                 *slog.Logger
	params              HashParams
	dummyHash           string
	maxConcurrentHashes int
	hashAcquireTimeout  time.Duration
	hashSem             chan struct{}
}

// NewService constructs an authentication Service backed by store.
func NewService(store *db.Store, log *slog.Logger, opts ...ServiceOption) *Service {
	s := &Service{
		db:                  store,
		log:                 cmp.Or(log, slog.Default()),
		params:              DefaultHashParams(),
		maxConcurrentHashes: DefaultMaxConcurrentHashes,
		hashAcquireTimeout:  DefaultHashAcquireTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if err := ValidateHashParams(s.params); err != nil {
		s.log.Warn("invalid argon2id hash params; falling back to defaults", slog.Any("error", err))
		s.params = DefaultHashParams()
	}
	s.hashSem = make(chan struct{}, s.maxConcurrentHashes)
	if dummy, err := HashPassword("dummy-timing-guard-value", s.params); err == nil {
		s.dummyHash = dummy
	}
	return s
}

// NormalizeEmail trims, lowercases, and validates an email address.
func NormalizeEmail(raw string) (string, error) {
	email := strings.ToLower(strings.TrimSpace(raw))
	if email == "" || len(email) > MaxEmailBytes || strings.ContainsAny(email, " \t\r\n\x00") {
		return "", ErrInvalidEmail
	}
	addr, err := mail.ParseAddress(email)
	if err != nil || addr.Name != "" || addr.Address != email {
		return "", ErrInvalidEmail
	}
	local, domain, ok := strings.Cut(email, "@")
	if !ok || local == "" || domain == "" || !strings.Contains(domain, ".") || strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") {
		return "", ErrInvalidEmail
	}
	return email, nil
}

// NormalizeDisplayName trims and validates a user's display name.
func NormalizeDisplayName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" || utf8.RuneCountInString(name) > MaxDisplayNameRunes || strings.ContainsAny(name, "\r\n\x00") {
		return "", ErrInvalidDisplayName
	}
	return name, nil
}

// ValidatePassword validates password length without trimming surrounding spaces.
func ValidatePassword(raw string) error {
	if utf8.RuneCountInString(raw) < MinPasswordRunes {
		return ErrPasswordTooShort
	}
	if len(raw) > MaxPasswordBytes {
		return ErrPasswordTooLong
	}
	return nil
}

// Register creates a new user account, promoting the very first registered user to admin.
func (s *Service) Register(ctx context.Context, email, displayName, password string) (*User, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("auth service database is not initialized")
	}

	normEmail, err := NormalizeEmail(email)
	if err != nil {
		return nil, err
	}
	normName, err := NormalizeDisplayName(displayName)
	if err != nil {
		return nil, err
	}
	if err := ValidatePassword(password); err != nil {
		return nil, err
	}

	// Compute Argon2id outside SQLite WriteTX so hashing never blocks writers.
	releaseHash, err := s.acquireHashSlot(ctx)
	if err != nil {
		return nil, err
	}
	passwordHash, err := HashPassword(password, s.params)
	releaseHash()
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}

	now := time.Now().UTC()
	nowText := now.Format(time.RFC3339Nano)
	id := uuid.New().String()
	var assignedRole Role

	err = s.db.WriteBatchTX(ctx, func(tx *sqlite.Conn) error {
		existing, err := zz.OnceGetUserByEmail(tx, normEmail)
		if err != nil {
			return fmt.Errorf("lookup user by email: %w", err)
		}
		if len(existing) > 0 {
			return ErrEmailTaken
		}

		total, err := zz.OnceCountUsers(tx)
		if err != nil {
			return fmt.Errorf("count users: %w", err)
		}
		assignedRole = RoleMember
		if total == 0 {
			assignedRole = RoleAdmin
		}

		if err := zz.OnceCreateUser(tx, &zz.UserModel{
			Id:           id,
			Email:        normEmail,
			DisplayName:  normName,
			PasswordHash: passwordHash,
			Role:         string(assignedRole),
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
		}); err != nil {
			if sqlite.ErrCode(err) == sqlite.ResultConstraintUnique {
				return ErrEmailTaken
			}
			return fmt.Errorf("insert user: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return &User{
		ID:          id,
		Email:       normEmail,
		DisplayName: normName,
		Role:        assignedRole,
		CreatedAt:   now,
		UpdatedAt:   now,
	}, nil
}

// Authenticate verifies email and password, returning the matching User or ErrInvalidCredentials.
func (s *Service) Authenticate(ctx context.Context, email, password string) (*User, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("auth service database is not initialized")
	}

	normEmail, err := NormalizeEmail(email)
	if err != nil || password == "" || len(password) > MaxPasswordBytes {
		if err := s.burnDummyVerify(ctx); err != nil {
			return nil, err
		}
		return nil, ErrInvalidCredentials
	}

	var rows []*zz.UserModel
	if err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		var queryErr error
		rows, queryErr = zz.OnceGetUserByEmail(tx, normEmail)
		return queryErr
	}); err != nil {
		return nil, fmt.Errorf("lookup user for authentication: %w", err)
	}

	if len(rows) == 0 {
		if err := s.burnDummyVerify(ctx); err != nil {
			return nil, err
		}
		return nil, ErrInvalidCredentials
	}

	row := rows[0]
	releaseHash, err := s.acquireHashSlot(ctx)
	if err != nil {
		return nil, err
	}
	ok := VerifyPassword(password, row.PasswordHash)
	releaseHash()
	if !ok {
		return nil, ErrInvalidCredentials
	}

	return userFromModel(row), nil
}

// GetByID fetches an account by its unique identifier.
func (s *Service) GetByID(ctx context.Context, id string) (*User, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("auth service database is not initialized")
	}
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return nil, ErrUserNotFound
	}

	var rows []*zz.UserModel
	if err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		var queryErr error
		rows, queryErr = zz.OnceGetUserById(tx, trimmed)
		return queryErr
	}); err != nil {
		return nil, fmt.Errorf("lookup user by ID: %w", err)
	}
	if len(rows) == 0 {
		return nil, ErrUserNotFound
	}
	return userFromModel(rows[0]), nil
}

// CountUsers returns the number of registered user accounts.
func (s *Service) CountUsers(ctx context.Context) (int64, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("auth service database is not initialized")
	}
	var total int64
	if err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		var err error
		total, err = zz.OnceCountUsers(tx)
		return err
	}); err != nil {
		return 0, fmt.Errorf("count users: %w", err)
	}
	return total, nil
}

// EnsureAdmin creates an initial admin account for email if no account with that email exists yet.
// It returns created=true when a new row was inserted, false when the email already belonged to an admin,
// and ErrAccountNotAdmin when the email already belongs to a non-admin account.
func (s *Service) EnsureAdmin(ctx context.Context, email, displayName, password string) (bool, error) {
	if s == nil || s.db == nil {
		return false, errors.New("auth service database is not initialized")
	}

	normEmail, err := NormalizeEmail(email)
	if err != nil {
		return false, err
	}
	nameInput := cmp.Or(strings.TrimSpace(displayName), "Admin")
	normName, err := NormalizeDisplayName(nameInput)
	if err != nil {
		return false, err
	}
	if err := ValidatePassword(password); err != nil {
		return false, err
	}

	releaseHash, err := s.acquireHashSlot(ctx)
	if err != nil {
		return false, err
	}
	passwordHash, err := HashPassword(password, s.params)
	releaseHash()
	if err != nil {
		return false, fmt.Errorf("hash bootstrap admin password: %w", err)
	}

	nowText := time.Now().UTC().Format(time.RFC3339Nano)
	created := false

	err = s.db.WriteBatchTX(ctx, func(tx *sqlite.Conn) error {
		existing, err := zz.OnceGetUserByEmail(tx, normEmail)
		if err != nil {
			return fmt.Errorf("lookup bootstrap admin: %w", err)
		}
		if len(existing) > 0 {
			if existing[0].Role != string(RoleAdmin) {
				return fmt.Errorf("%w: %s (role=%s)", ErrAccountNotAdmin, normEmail, existing[0].Role)
			}
			return nil
		}

		if err := zz.OnceCreateUser(tx, &zz.UserModel{
			Id:           uuid.New().String(),
			Email:        normEmail,
			DisplayName:  normName,
			PasswordHash: passwordHash,
			Role:         string(RoleAdmin),
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
		}); err != nil {
			if sqlite.ErrCode(err) == sqlite.ResultConstraintUnique {
				concurrent, lookupErr := zz.OnceGetUserByEmail(tx, normEmail)
				if lookupErr == nil && len(concurrent) > 0 && concurrent[0].Role != string(RoleAdmin) {
					return fmt.Errorf("%w: %s (role=%s)", ErrAccountNotAdmin, normEmail, concurrent[0].Role)
				}
				return nil
			}
			return fmt.Errorf("insert bootstrap admin: %w", err)
		}
		created = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return created, nil
}

func (s *Service) acquireHashSlot(ctx context.Context) (func(), error) {
	if s.hashSem == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	timeout := cmp.Or(s.hashAcquireTimeout, DefaultHashAcquireTimeout)
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case s.hashSem <- struct{}{}:
		return func() { <-s.hashSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, ErrAuthBusy
	}
}

func (s *Service) burnDummyVerify(ctx context.Context) error {
	if s.dummyHash == "" {
		return nil
	}
	releaseHash, err := s.acquireHashSlot(ctx)
	if err != nil {
		return err
	}
	defer releaseHash()
	_ = VerifyPassword("invalid-password", s.dummyHash)
	return nil
}

func userFromModel(m *zz.UserModel) *User {
	if m == nil {
		return nil
	}
	role := RoleMember
	if m.Role == string(RoleAdmin) {
		role = RoleAdmin
	}
	createdAt, _ := time.Parse(time.RFC3339Nano, m.CreatedAt)
	updatedAt, _ := time.Parse(time.RFC3339Nano, m.UpdatedAt)
	return &User{
		ID:          m.Id,
		Email:       m.Email,
		DisplayName: m.DisplayName,
		Role:        role,
		CreatedAt:   createdAt,
		UpdatedAt:   updatedAt,
	}
}
