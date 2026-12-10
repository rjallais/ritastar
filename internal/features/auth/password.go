package auth

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/crypto/argon2"
)

const (
	maxVerifyMemoryKiB  uint32 = 256 * 1024
	maxVerifyIterations uint32 = 16
	maxVerifyParallel   uint8  = 8
	minSaltLength       uint32 = 8
	maxSaltLength       uint32 = 64
	minKeyLength        uint32 = 16
	maxKeyLength        uint32 = 128
)

// HashParams configures Argon2id password key derivation parameters.
type HashParams struct {
	Memory      uint32
	Iterations  uint32
	Parallelism uint8
	SaltLength  uint32
	KeyLength   uint32
}

// DefaultHashParams returns OWASP-recommended interactive Argon2id parameters (46 MiB, 1 pass).
func DefaultHashParams() HashParams {
	return HashParams{
		Memory:      47104,
		Iterations:  1,
		Parallelism: 1,
		SaltLength:  16,
		KeyLength:   32,
	}
}

// TestHashParams returns low-memory Argon2id parameters suitable for fast unit and integration tests.
func TestHashParams() HashParams {
	return HashParams{
		Memory:      1024,
		Iterations:  1,
		Parallelism: 1,
		SaltLength:  16,
		KeyLength:   32,
	}
}

// ValidateHashParams checks that Argon2id parameters fall within safe bounds accepted by VerifyPassword.
func ValidateHashParams(params HashParams) error {
	if params.Memory == 0 || params.Memory > maxVerifyMemoryKiB ||
		params.Iterations == 0 || params.Iterations > maxVerifyIterations ||
		params.Parallelism == 0 || params.Parallelism > maxVerifyParallel ||
		params.Memory < 8*uint32(params.Parallelism) ||
		params.SaltLength < minSaltLength || params.SaltLength > maxSaltLength ||
		params.KeyLength < minKeyLength || params.KeyLength > maxKeyLength {
		return errors.New("invalid argon2id parameters")
	}
	return nil
}

// HashPassword hashes password using Argon2id and encodes the result in standard PHC string format.
func HashPassword(password string, params HashParams) (string, error) {
	if err := ValidateHashParams(params); err != nil {
		return "", err
	}

	salt := make([]byte, params.SaltLength)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("generate password salt: %w", err)
	}

	hash := argon2.IDKey([]byte(password), salt, params.Iterations, params.Memory, params.Parallelism, params.KeyLength)
	b64Salt := base64.RawStdEncoding.EncodeToString(salt)
	b64Hash := base64.RawStdEncoding.EncodeToString(hash)

	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version, params.Memory, params.Iterations, params.Parallelism, b64Salt, b64Hash), nil
}

// VerifyPassword performs a constant-time comparison of password against a PHC-encoded Argon2id hash.
func VerifyPassword(password, encoded string) bool {
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" {
		return false
	}

	vStr, ok := strings.CutPrefix(parts[2], "v=")
	if !ok {
		return false
	}
	version, err := strconv.Atoi(vStr)
	if err != nil || version != argon2.Version {
		return false
	}

	params, ok := parseParamList(parts[3])
	if !ok {
		return false
	}

	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil || uint32(len(salt)) < minSaltLength || uint32(len(salt)) > maxSaltLength {
		return false
	}
	expected, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil || uint32(len(expected)) < minKeyLength || uint32(len(expected)) > maxKeyLength {
		return false
	}

	derived := argon2.IDKey([]byte(password), salt, params.Iterations, params.Memory, params.Parallelism, uint32(len(expected)))
	return subtle.ConstantTimeCompare(derived, expected) == 1
}

func parseParamList(raw string) (HashParams, bool) {
	var p HashParams
	fields := strings.Split(raw, ",")
	if len(fields) != 3 {
		return p, false
	}

	mStr, ok := strings.CutPrefix(fields[0], "m=")
	if !ok {
		return p, false
	}
	tStr, ok := strings.CutPrefix(fields[1], "t=")
	if !ok {
		return p, false
	}
	pStr, ok := strings.CutPrefix(fields[2], "p=")
	if !ok {
		return p, false
	}

	mem, err := strconv.ParseUint(mStr, 10, 32)
	if err != nil || mem == 0 || uint32(mem) > maxVerifyMemoryKiB {
		return p, false
	}
	iter, err := strconv.ParseUint(tStr, 10, 32)
	if err != nil || iter == 0 || uint32(iter) > maxVerifyIterations {
		return p, false
	}
	par, err := strconv.ParseUint(pStr, 10, 8)
	if err != nil || par == 0 || uint8(par) > maxVerifyParallel {
		return p, false
	}

	p.Memory = uint32(mem)
	p.Iterations = uint32(iter)
	p.Parallelism = uint8(par)
	return p, true
}
