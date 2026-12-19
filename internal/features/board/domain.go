package board

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
	"uuid"

	"github.com/synadia-labs/rita"
	"github.com/synadia-labs/rita/types"
)

const (
	EventItemCreated = "item-created"
	EventItemToggled = "item-toggled"
	EventItemRenamed = "item-renamed"
	EventItemDeleted = "item-deleted"

	EventSchemaVersion = "1"
	MaxTitleRunes      = 120

	// maxItemIDLength bounds item IDs so the item subject
	// ("<prefix>.item.<id>") plus publish framing stays well within
	// the transport control-line limit, while keeping 36-byte UUIDs
	// (and other <=64-byte client IDs already in stores) valid.
	maxItemIDLength = 64
)

var (
	ErrTitleEmpty        = errors.New("title is required")
	ErrTitleTooLong      = errors.New("title must be 120 characters or fewer")
	ErrStaleTitle        = errors.New("item title changed since the editor was opened")
	ErrItemNotFound      = errors.New("item not found")
	ErrItemAlreadyExists = errors.New("item already exists")
	ErrInvalidItemID     = errors.New("invalid item ID")
	ErrUnknownCommand    = errors.New("unknown board command")
)

// ItemCreated records that a new item was added to the board.
type ItemCreated struct {
	ID                 string `json:"id"`
	Title              string `json:"title"`
	CreatedBy          string `json:"created_by"`
	CreatedByAccountID string `json:"created_by_account_id,omitempty"`
}

// ItemToggled records a completion-state change on an item.
type ItemToggled struct {
	Completed bool   `json:"completed"`
	ToggledBy string `json:"toggled_by"`
}

// ItemRenamed records an updated title for an existing item.
type ItemRenamed struct {
	Title     string `json:"title"`
	RenamedBy string `json:"renamed_by"`
}

// ItemDeleted records removal of an item from the active board.
type ItemDeleted struct {
	DeletedBy string `json:"deleted_by"`
}

// CmdCreateItem requests creating a new item.
type CmdCreateItem struct {
	Title     string
	Actor     string
	AccountID string
}

// CmdToggleItem requests changing the completion state of an existing
// item. Completed is the desired absolute state; nil means flip whatever
// the current state is (legacy clients that send no desired state).
type CmdToggleItem struct {
	Completed *bool
	Actor     string
}

// CmdRenameItem requests renaming an existing item. BaseTitle, when
// non-empty, is the title the editor was opened with: the rename is
// rejected with ErrStaleTitle if the current title no longer matches it.
type CmdRenameItem struct {
	Title     string
	Actor     string
	BaseTitle string
}

// CmdDeleteItem requests deleting an existing item.
type CmdDeleteItem struct {
	Actor string
}

// RegisterEvents builds the Rita type registry for the board domain events.
func RegisterEvents() (*types.Registry, error) {
	return types.NewRegistry(map[string]*types.Type{
		EventItemCreated: {Init: func() any { return &ItemCreated{} }},
		EventItemToggled: {Init: func() any { return &ItemToggled{} }},
		EventItemRenamed: {Init: func() any { return &ItemRenamed{} }},
		EventItemDeleted: {Init: func() any { return &ItemDeleted{} }},
	})
}

// EntityID builds a valid two-token Rita entity subject ("item.<id>").
func EntityID(itemID string) string {
	return "item." + itemID
}

// ParseEntityID extracts the item ID from a Rita entity ("item.<id>").
func ParseEntityID(entity string) (string, bool) {
	id, ok := strings.CutPrefix(entity, "item.")
	if !ok || !IsValidItemID(id) {
		return "", false
	}
	return id, true
}

// IsValidItemID reports whether id satisfies Rita's single-token entity ID constraint.
// IDs are server-generated UUIDs, so restrict them to a conservative ASCII
// token charset: anything else (invalid UTF-8 such as %FF-decoded URL
// bytes, control characters, path separators, multi-byte runes) risks
// being silently mangled by downstream subject/filter encoders, which
// would look up a different item than the caller asked for.
func IsValidItemID(id string) bool {
	if id == "" || len(id) > maxItemIDLength {
		return false
	}
	if id == "__proto__" || id == "constructor" || id == "prototype" {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if c == '-' || c == '_' ||
			('0' <= c && c <= '9') ||
			('a' <= c && c <= 'z') ||
			('A' <= c && c <= 'Z') {
			continue
		}
		return false
	}
	return true
}

// NormalizeTitle trims surrounding whitespace and validates title invariants.
func NormalizeTitle(raw string) (string, error) {
	cleaned := strings.NewReplacer("\x00", "\uFFFD", "\r", " ", "\n", " ").Replace(strings.ToValidUTF8(raw, "\uFFFD"))
	title := strings.TrimSpace(cleaned)
	if title == "" {
		return "", ErrTitleEmpty
	}
	if utf8.RuneCountInString(title) > MaxTitleRunes {
		return "", ErrTitleTooLong
	}
	return title, nil
}

// NormalizeActor returns a safe non-empty actor display name.
func NormalizeActor(raw string) string {
	cleaned := strings.NewReplacer("\x00", "\uFFFD", "\r", " ", "\n", " ").Replace(strings.ToValidUTF8(raw, "\uFFFD"))
	actor := strings.TrimSpace(cleaned)
	if utf8.RuneCountInString(actor) > 32 {
		runes := []rune(actor)
		actor = strings.TrimSpace(string(runes[:32]))
	}
	return cmp.Or(actor, "anonymous")
}

// ItemAggregate folds Item events and enforces write-side invariants via Rita.
type ItemAggregate struct {
	ID           string
	Title        string
	CreatedTitle string
	CreatedBy          string
	CreatedByAccountID string
	CreatedSeq         uint64
	DeletedSeq   uint64
	Completed    bool
	Exists       bool
	Deleted      bool
}

// Evolve projects a single domain event into in-memory aggregate state.
func (a *ItemAggregate) Evolve(_ context.Context, e *rita.Event) error {
	switch ev := e.Data.(type) {
	case *ItemCreated:
		// The entity is authoritative for aggregate identity (the projector
		// derives item IDs from it the same way); never trust the payload
		// ID, which a corrupt or migrated event could point at a different
		// item than the stream it was appended to.
		id, ok := ParseEntityID(e.Entity)
		if !ok {
			return fmt.Errorf("%w: invalid entity %q", rita.ErrUnprocessable, e.Entity)
		}
		a.ID = id
		a.Title = ev.Title
		a.CreatedTitle = ev.Title
		if ev.CreatedBy != "" {
			a.CreatedBy = ev.CreatedBy
		} else {
			a.CreatedBy = NormalizeActor(e.Meta["actor"])
		}
		a.CreatedByAccountID = ev.CreatedByAccountID
		a.CreatedSeq = e.Sequence()
		a.Completed = false
		a.Exists = true
		a.Deleted = false
	case *ItemToggled:
		a.Completed = ev.Completed
	case *ItemRenamed:
		a.Title = ev.Title
	case *ItemDeleted:
		a.Deleted = true
		a.DeletedSeq = e.Sequence()
	}
	return nil
}

// Decide validates cmd against current aggregate state and emits immutable domain events.
func (a *ItemAggregate) Decide(_ context.Context, cmd *rita.Command) ([]*rita.Event, error) {
	if !IsValidItemID(a.ID) {
		return nil, ErrInvalidItemID
	}

	entity := EntityID(a.ID)

	switch c := cmd.Data.(type) {
	case *CmdCreateItem:
		if a.Exists {
			return nil, ErrItemAlreadyExists
		}
		title, err := NormalizeTitle(c.Title)
		if err != nil {
			return nil, err
		}
		actor := NormalizeActor(c.Actor)
		return []*rita.Event{{
			ID:     eventID(cmd, 0),
			Entity: entity,
			Data: &ItemCreated{
				ID:                 a.ID,
				Title:              title,
				CreatedBy:          actor,
				CreatedByAccountID: c.AccountID,
			},
			Meta: eventMeta(cmd, actor),
		}}, nil

	case *CmdToggleItem:
		if !a.Exists || a.Deleted {
			return nil, ErrItemNotFound
		}
		desired := !a.Completed
		if c.Completed != nil {
			desired = *c.Completed
			if desired == a.Completed {
				// Already in the desired state (e.g. a stale control
				// acting on an outdated view): idempotent no-op.
				return nil, nil
			}
		}
		actor := NormalizeActor(c.Actor)
		return []*rita.Event{{
			ID:     eventID(cmd, 0),
			Entity: entity,
			Data: &ItemToggled{
				Completed: desired,
				ToggledBy: actor,
			},
			Meta: eventMeta(cmd, actor),
		}}, nil

	case *CmdRenameItem:
		if !a.Exists || a.Deleted {
			return nil, ErrItemNotFound
		}
		title, err := NormalizeTitle(c.Title)
		if err != nil {
			return nil, err
		}
		if c.BaseTitle != "" && c.BaseTitle != a.Title {
			return nil, ErrStaleTitle
		}
		if title == a.Title {
			return nil, nil
		}
		actor := NormalizeActor(c.Actor)
		return []*rita.Event{{
			ID:     eventID(cmd, 0),
			Entity: entity,
			Data: &ItemRenamed{
				Title:     title,
				RenamedBy: actor,
			},
			Meta: eventMeta(cmd, actor),
		}}, nil

	case *CmdDeleteItem:
		if !a.Exists || a.Deleted {
			return nil, ErrItemNotFound
		}
		actor := NormalizeActor(c.Actor)
		return []*rita.Event{{
			ID:     eventID(cmd, 0),
			Entity: entity,
			Data: &ItemDeleted{
				DeletedBy: actor,
			},
			Meta: eventMeta(cmd, actor),
		}}, nil

	default:
		return nil, fmt.Errorf("%w: %T", ErrUnknownCommand, cmd.Data)
	}
}

func eventID(cmd *rita.Command, index int) string {
	if cmd == nil || cmd.ID == "" {
		return ""
	}
	if index == 0 {
		return cmd.ID
	}
	return fmt.Sprintf("%s:%d", cmd.ID, index)
}

func eventMeta(cmd *rita.Command, actor string) map[string]string {
	corrID := ""
	if cmd != nil && cmd.Meta != nil {
		corrID = cmd.Meta["correlation_id"]
	}
	cmdID := ""
	if cmd != nil {
		cmdID = cmd.ID
	}
	return map[string]string{
		"actor":          actor,
		"correlation_id": cmp.Or(corrID, cmdID, uuid.New().String()),
		"schema_version": EventSchemaVersion,
	}
}
