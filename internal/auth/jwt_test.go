package auth

import "testing"

func TestJWTGenerateAndValidate(t *testing.T) {
	svc := NewJWTService("test_secret")

	token, err := svc.GenerateToken(42)
	if err != nil {
		t.Fatalf("GenerateToken error: %v", err)
	}

	id, err := svc.ValidateToken(token)
	if err != nil {
		t.Fatalf("ValidateToken error: %v", err)
	}
	if id != 42 {
		t.Fatalf("expected userID 42, got %d", id)
	}
}
