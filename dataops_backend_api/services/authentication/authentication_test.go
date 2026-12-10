package authentication

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"dataops-backend-api/configuration"
	"dataops-backend-api/models"
)

type memoryUsers struct {
	byUsername map[string]*models.User
	byID       map[uint]*models.User
	nextID     uint
}

func newMemoryUsers() *memoryUsers {
	return &memoryUsers{
		byUsername: make(map[string]*models.User),
		byID:       make(map[uint]*models.User),
		nextID:     1,
	}
}

func (r *memoryUsers) Create(user *models.User) error {
	if _, exists := r.byUsername[user.Username]; exists {
		return errors.New("duplicate username")
	}
	user.ID = r.nextID
	r.nextID++
	copyOfUser := *user
	r.byUsername[user.Username] = &copyOfUser
	r.byID[user.ID] = &copyOfUser
	return nil
}

func (r *memoryUsers) FindByUsername(username string) (*models.User, error) {
	user, exists := r.byUsername[username]
	if !exists {
		return nil, errors.New("user not found")
	}
	copyOfUser := *user
	return &copyOfUser, nil
}

func (r *memoryUsers) FindByID(id uint) (*models.User, error) {
	user, exists := r.byID[id]
	if !exists {
		return nil, errors.New("user not found")
	}
	copyOfUser := *user
	return &copyOfUser, nil
}

type memoryAuthRedis struct {
	values map[string]string
}

func newMemoryAuthRedis() *memoryAuthRedis {
	return &memoryAuthRedis{values: make(map[string]string)}
}

func (r *memoryAuthRedis) Set(key string, value interface{}, _ time.Duration) error {
	if stringValue, ok := value.(string); ok {
		r.values[key] = stringValue
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	r.values[key] = string(encoded)
	return nil
}

func (r *memoryAuthRedis) Get(key string) string { return r.values[key] }

func (r *memoryAuthRedis) Del(key string) error {
	delete(r.values, key)
	return nil
}

func (r *memoryAuthRedis) Dels(keys []string) error {
	for _, key := range keys {
		delete(r.values, key)
	}
	return nil
}

func (r *memoryAuthRedis) RotateRefreshSession(refreshKey, expectedToken, newToken, sessionKey string, session interface{}, _ time.Duration) (bool, error) {
	if r.values[refreshKey] != expectedToken {
		return false, nil
	}
	encoded, err := json.Marshal(session)
	if err != nil {
		return false, err
	}
	r.values[refreshKey] = newToken
	r.values[sessionKey] = string(encoded)
	return true, nil
}

func TestRegisterLoginRefreshAndLogout(t *testing.T) {
	cfg := &configuration.Config{}
	cfg.Authentication.Secret = "access-secret-for-tests-1234567890"
	cfg.Authentication.SecretRefreshToken = "refresh-secret-for-tests-123456789"
	cfg.Authentication.Lifespan = 1
	cfg.Authentication.LifespanRefreshToken = 24

	redisStore := newMemoryAuthRedis()
	service := newService(newMemoryUsers(), cfg, redisStore, nil)
	if err := service.Register("alice", "correct-horse-battery", "alice@example.com"); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if _, err := service.Login("alice", "wrong-password"); err == nil {
		t.Fatal("Login() with incorrect password succeeded")
	}

	loginTokens, err := service.Login("alice", "correct-horse-battery")
	if err != nil {
		t.Fatalf("Login() error = %v", err)
	}
	oldRefreshToken := loginTokens["refresh_token"].(string)
	if redisStore.Get("refresh:1") != oldRefreshToken || redisStore.Get("session:1") == "" {
		t.Fatal("Login() did not persist refresh token and session")
	}

	rotatedTokens, err := service.RefreshToken(oldRefreshToken)
	if err != nil {
		t.Fatalf("RefreshToken() error = %v", err)
	}
	newRefreshToken := rotatedTokens["refresh_token"].(string)
	if newRefreshToken == oldRefreshToken {
		t.Fatal("RefreshToken() did not rotate the refresh token")
	}
	if _, err := service.RefreshToken(oldRefreshToken); err == nil {
		t.Fatal("RefreshToken() accepted a token that was already rotated")
	}

	if err := service.Logout(newRefreshToken); err != nil {
		t.Fatalf("Logout() error = %v", err)
	}
	if redisStore.Get("refresh:1") != "" || redisStore.Get("session:1") != "" {
		t.Fatal("Logout() did not remove the refresh token and session")
	}
}

func TestRegisterRejectsInvalidInput(t *testing.T) {
	cfg := &configuration.Config{}
	service := newService(newMemoryUsers(), cfg, newMemoryAuthRedis(), nil)
	if err := service.Register("alice", "short", "alice@example.com"); err == nil {
		t.Fatal("Register() accepted a short password")
	}
	if err := service.Register("alice", "correct-horse-battery", "not-an-email"); err == nil {
		t.Fatal("Register() accepted an invalid email")
	}
}
