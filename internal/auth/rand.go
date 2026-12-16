package auth

import "crypto/rand"

// randomRead fills b with cryptographically secure random bytes.
func randomRead(b []byte) (int, error) { return rand.Read(b) }
