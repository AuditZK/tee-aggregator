package ownership

import (
	"encoding/hex"
	"errors"
	"strings"

	"golang.org/x/crypto/sha3"
)

var ErrInvalidAddress = errors.New("invalid wallet address")

// NormalizeAddress validates a 0x-prefixed 20-byte hex address and returns it lowercased.
func NormalizeAddress(s string) (string, error) {
	if len(s) != 42 || s[0] != '0' || (s[1] != 'x' && s[1] != 'X') {
		return "", ErrInvalidAddress
	}
	body := s[2:]
	for i := 0; i < len(body); i++ {
		if !isHexDigit(body[i]) {
			return "", ErrInvalidAddress
		}
	}
	return "0x" + strings.ToLower(body), nil
}

// ChecksumAddress returns the EIP-55 mixed-case form of an address.
func ChecksumAddress(s string) (string, error) {
	norm, err := NormalizeAddress(s)
	if err != nil {
		return "", err
	}
	return checksum(norm), nil
}

func checksum(lower string) string {
	body := lower[2:]
	digest := keccak256([]byte(body))
	hexDigest := hex.EncodeToString(digest)
	out := make([]byte, 0, 42)
	out = append(out, '0', 'x')
	for i := 0; i < len(body); i++ {
		c := body[i]
		if c >= 'a' && c <= 'f' && hexDigest[i] >= '8' {
			c -= 'a' - 'A'
		}
		out = append(out, c)
	}
	return string(out)
}

func keccak256(parts ...[]byte) []byte {
	h := sha3.NewLegacyKeccak256()
	for _, p := range parts {
		h.Write(p)
	}
	return h.Sum(nil)
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}
