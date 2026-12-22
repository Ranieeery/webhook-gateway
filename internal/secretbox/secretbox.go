// Package secretbox encrypts the secrets stored in the database with AES-256-GCM.
package secretbox

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
)

type Box struct{ aead cipher.AEAD }

func New(key []byte) (*Box, error) {
	if len(key) != 32 {
		return nil, errors.New("secretbox: key must have 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &Box{aead: aead}, nil
}

// Seal encrypts plaintext. The random nonce is stored with the ciphertext.
func (b *Box) Seal(plaintext string) []byte {
	return b.aead.Seal(nil, nil, []byte(plaintext), nil)
}

func (b *Box) Open(ciphertext []byte) (string, error) {
	plain, err := b.aead.Open(nil, nil, ciphertext, nil)
	if err != nil {
		return "", fmt.Errorf("secretbox: wrong master key or corrupted secret: %w", err)
	}
	return string(plain), nil
}

// RandomBytes returns n cryptographically secure random bytes.
func RandomBytes(n int) []byte {
	b := make([]byte, n)
	rand.Read(b) // never fails since Go 1.24
	return b
}
