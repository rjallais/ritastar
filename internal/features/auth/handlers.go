package auth

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"ritastar/internal/features/auth/pages"
	"ritastar/internal/features/common"
	"ritastar/pkg/validate"

	"github.com/alexedwards/scs/v2"
)

// Handlers serves HTTP authentication routes (/login, /register, /logout).
type Handlers struct {
	service  *Service
	sessions *scs.SessionManager
	log      *slog.Logger
	isDev    bool
	bootID   string
}

// NewHandlers constructs auth HTTP Handlers.
func NewHandlers(service *Service, sessions *scs.SessionManager, log *slog.Logger, isDev bool, bootID string) *Handlers {
	return &Handlers{
		service:  service,
		sessions: sessions,
		log:      cmp.Or(log, slog.Default()),
		isDev:    isDev,
		bootID:   bootID,
	}
}

// SafePostAuthRedirect validates raw as a local redirect target while preventing loops back to auth routes.
func SafePostAuthRedirect(raw string) string {
	target := common.SafeRedirectPath(raw)
	pathOnly, _, _ := strings.Cut(target, "?")
	switch pathOnly {
	case "/login", "/register", "/logout":
		return "/"
	default:
		return target
	}
}

// LoginPage renders GET /login, redirecting already-authenticated visitors.
func (h *Handlers) LoginPage(w http.ResponseWriter, r *http.Request) {
	next := SafePostAuthRedirect(r.URL.Query().Get("next"))
	if UserFromContext(r.Context()) != nil {
		http.Redirect(w, r, next, http.StatusSeeOther)
		return
	}
	h.renderLogin(w, r, http.StatusOK, "", next, "", false)
}

// LoginSubmit processes POST /login credentials, rotates the session token, and redirects on success.
func (h *Handlers) LoginSubmit(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if err := r.ParseForm(); err != nil {
		respondFormReadError(w, err)
		return
	}

	next := SafePostAuthRedirect(cmp.Or(r.PostFormValue("next"), r.URL.Query().Get("next")))
	email := strings.TrimSpace(r.PostFormValue("email"))
	password := r.PostFormValue("password")

	user, err := h.service.Authenticate(ctx, email, password)
	if err != nil {
		if errors.Is(err, ErrInvalidCredentials) {
			h.renderLogin(w, r, http.StatusUnprocessableEntity, email, next, "Invalid email or password.", true)
			return
		}
		if errors.Is(err, ErrAuthBusy) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
		h.log.ErrorContext(ctx, "authenticate user", slog.Any("error", err))
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}

	if h.sessions != nil {
		if err := h.sessions.RenewToken(ctx); err != nil {
			h.log.ErrorContext(ctx, "renew session token on login", slog.Any("error", err))
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}
		h.sessions.Put(ctx, SessionUserIDKey, user.ID)
	}

	http.Redirect(w, r, next, http.StatusSeeOther)
}

// RegisterPage renders GET /register, redirecting already-authenticated visitors.
func (h *Handlers) RegisterPage(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	next := SafePostAuthRedirect(r.URL.Query().Get("next"))
	if UserFromContext(ctx) != nil {
		http.Redirect(w, r, next, http.StatusSeeOther)
		return
	}
	h.renderRegister(w, r, http.StatusOK, pages.RegisterProps{
		Next:        next,
		IsFirstUser: h.isFirstUser(ctx),
	})
}

// RegisterSubmit creates a new account, promotes the first user to admin, and establishes a fresh session.
func (h *Handlers) RegisterSubmit(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if err := r.ParseForm(); err != nil {
		respondFormReadError(w, err)
		return
	}

	next := SafePostAuthRedirect(cmp.Or(r.PostFormValue("next"), r.URL.Query().Get("next")))
	email := strings.TrimSpace(r.PostFormValue("email"))
	displayName := strings.TrimSpace(r.PostFormValue("display_name"))
	password := r.PostFormValue("password")

	props := pages.RegisterProps{
		Email:       email,
		DisplayName: displayName,
		Next:        next,
		IsFirstUser: h.isFirstUser(ctx),
	}

	var errs validate.Errors
	if normName, err := NormalizeDisplayName(displayName); err != nil {
		errs.Add("display_name", "Display name must be 1 to 32 characters.")
	} else {
		props.DisplayName = normName
	}
	if _, err := NormalizeEmail(email); err != nil {
		errs.Add("email", "Enter a valid email address.")
	}
	if err := ValidatePassword(password); err != nil {
		if errors.Is(err, ErrPasswordTooLong) {
			errs.Add("password", "Password must be 128 bytes or fewer.")
		} else {
			errs.Add("password", "Password must be at least 8 characters.")
		}
	}

	if errs.Any() {
		h.renderRegisterErrors(w, r, props, errs)
		return
	}

	user, err := h.service.Register(ctx, email, props.DisplayName, password)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidDisplayName):
			errs.Add("display_name", "Display name must be 1 to 32 characters.")
		case errors.Is(err, ErrInvalidEmail):
			errs.Add("email", "Enter a valid email address.")
		case errors.Is(err, ErrEmailTaken):
			errs.Add("email", "An account with that email already exists.")
		case errors.Is(err, ErrPasswordTooShort):
			errs.Add("password", "Password must be at least 8 characters.")
		case errors.Is(err, ErrPasswordTooLong):
			errs.Add("password", "Password must be 128 bytes or fewer.")
		case errors.Is(err, ErrAuthBusy):
			w.Header().Set("Retry-After", "1")
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		default:
			h.log.ErrorContext(ctx, "register user", slog.Any("error", err))
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}
		h.renderRegisterErrors(w, r, props, errs)
		return
	}

	if h.sessions != nil {
		if err := h.sessions.RenewToken(ctx); err != nil {
			h.log.ErrorContext(ctx, "renew session token on register", slog.Any("error", err))
			h.renderLogin(w, r, http.StatusInternalServerError, user.Email, next,
				"Your account was created, but we could not start your session automatically. Please sign in to continue.", false)
			return
		}
		h.sessions.Put(ctx, SessionUserIDKey, user.ID)
		token, expiry, err := h.sessions.Commit(ctx)
		if err != nil {
			h.log.ErrorContext(ctx, "commit session on register", slog.Any("error", err))
			h.renderLogin(w, r, http.StatusInternalServerError, user.Email, next,
				"Your account was created, but we could not start your session automatically. Please sign in to continue.", false)
			return
		}
		h.sessions.WriteSessionCookie(ctx, w, token, expiry)
	}

	http.Redirect(w, r, next, http.StatusSeeOther)
}

// Logout destroys the current authenticated session and redirects to the board.
func (h *Handlers) Logout(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if h.sessions != nil {
		if err := h.sessions.Destroy(ctx); err != nil {
			h.log.ErrorContext(ctx, "destroy session on logout", slog.Any("error", err))
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (h *Handlers) renderLogin(w http.ResponseWriter, r *http.Request, status int, email, next, errMsg string, invalidCredentials bool) {
	props := pages.LoginProps{
		Meta: common.PageMeta{
			Title:       "Sign in",
			Description: "Sign in to ritastar to execute commands and manage the board.",
			Theme:       common.ThemeFromSession(r.Context(), h.sessions),
			BootID:      h.bootID,
			IsDev:       h.isDev,
			AuthEnabled: true,
			User:        UserFromContext(r.Context()).NavUser(),
		},
		Email:              email,
		Next:               next,
		Error:              errMsg,
		InvalidCredentials: invalidCredentials,
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if err := pages.Login(props).Render(r.Context(), w); err != nil {
		h.log.ErrorContext(r.Context(), "render login page", slog.Any("error", err))
	}
}

func (h *Handlers) renderRegisterErrors(w http.ResponseWriter, r *http.Request, props pages.RegisterProps, errs validate.Errors) {
	props.DisplayNameError = errs.Get("display_name")
	props.EmailError = errs.Get("email")
	props.PasswordError = errs.Get("password")
	props.FormError = "Please fix the highlighted fields below."
	h.renderRegister(w, r, http.StatusUnprocessableEntity, props)
}

func (h *Handlers) renderRegister(w http.ResponseWriter, r *http.Request, status int, props pages.RegisterProps) {
	props.Meta = common.PageMeta{
		Title:       "Create account",
		Description: "Register a ritastar account.",
		Theme:       common.ThemeFromSession(r.Context(), h.sessions),
		BootID:      h.bootID,
		IsDev:       h.isDev,
		AuthEnabled: true,
		User:        UserFromContext(r.Context()).NavUser(),
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if err := pages.Register(props).Render(r.Context(), w); err != nil {
		h.log.ErrorContext(r.Context(), "render register page", slog.Any("error", err))
	}
}

func (h *Handlers) isFirstUser(ctx context.Context) bool {
	if h.service == nil {
		return false
	}
	total, err := h.service.CountUsers(ctx)
	return err == nil && total == 0
}

func respondFormReadError(w http.ResponseWriter, err error) {
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, "invalid form payload", http.StatusBadRequest)
}
