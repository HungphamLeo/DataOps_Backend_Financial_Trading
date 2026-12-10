package authentication

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"strconv"
	"strings"
	"time"

	"dataops-backend-api/configuration"
	"dataops-backend-api/constants"
	"dataops-backend-api/logging"
	"dataops-backend-api/middlewares"
	"dataops-backend-api/models"
	"dataops-backend-api/redis"
	"dataops-backend-api/repository"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"
)

var (
	errInvalidCredentials = errors.New("invalid username or password")
	errInvalidRefresh     = errors.New("invalid or expired refresh token")
	errAuthUnavailable    = errors.New("authentication service unavailable")
)

const refreshKeyPrefix = "refresh:"
const sessionKeyPrefix = "session:"

type Service interface {
	Register(username, password, email string) error
	Login(username, password string) (map[string]interface{}, error)
	RefreshToken(refreshToken string) (map[string]interface{}, error)
	Logout(refreshToken string) error
}

type authUserRepository interface {
	Create(user *models.User) error
	FindByUsername(username string) (*models.User, error)
	FindByID(id uint) (*models.User, error)
}

type authRedis interface {
	Set(key string, value interface{}, ttl time.Duration) error
	Get(key string) string
	Del(key string) error
	Dels(keys []string) error
	RotateRefreshSession(refreshKey, expectedToken, newToken, sessionKey string, session interface{}, ttl time.Duration) (bool, error)
}

type gormAuthRepository struct {
	db *gorm.DB
}

func (r gormAuthRepository) Create(user *models.User) error {
	if r.db == nil {
		return errAuthUnavailable
	}
	return r.db.Create(user).Error
}

func (r gormAuthRepository) FindByUsername(username string) (*models.User, error) {
	if r.db == nil {
		return nil, errAuthUnavailable
	}
	var user models.User
	err := r.db.Where("username = ?", username).First(&user).Error
	return &user, err
}

func (r gormAuthRepository) FindByID(id uint) (*models.User, error) {
	if r.db == nil {
		return nil, errAuthUnavailable
	}
	var user models.User
	err := r.db.First(&user, id).Error
	return &user, err
}

type authService struct {
	users  authUserRepository
	cfg    *configuration.Config
	redis  authRedis
	logger *logging.Logger
}

func NewService(repo *repository.Gorm, cfg *configuration.Config, redisSvc redis.Service, logger *logging.Logger) Service {
	var users authUserRepository
	if repo != nil {
		users = gormAuthRepository{db: repo.Database}
	}
	return &authService{users: users, cfg: cfg, redis: redisSvc, logger: logger}
}

func newService(users authUserRepository, cfg *configuration.Config, redisSvc authRedis, logger *logging.Logger) *authService {
	return &authService{users: users, cfg: cfg, redis: redisSvc, logger: logger}
}

func (s *authService) Register(username, password, email string) error {
	username = strings.TrimSpace(username)
	email = strings.TrimSpace(email)
	if username == "" || password == "" || email == "" || s.users == nil {
		return errors.New("username, password, and email are required")
	}
	parsedEmail, err := mail.ParseAddress(email)
	if err != nil || parsedEmail.Address != email {
		return errors.New("invalid email address")
	}
	if len(password) < 8 {
		return errors.New("password must be at least 8 characters")
	}

	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return errors.New("unable to register user")
	}
	user := &models.User{
		Username: username,
		Password: string(hashedPassword),
		Email:    email,
		RoleId:   constants.USER,
	}
	if err := s.users.Create(user); err != nil {
		s.logError("register", "user creation failed", err)
		return errors.New("unable to register user")
	}
	return nil
}

func (s *authService) Login(username, password string) (map[string]interface{}, error) {
	if s.users == nil || s.redis == nil || s.cfg == nil {
		return nil, errAuthUnavailable
	}
	user, err := s.users.FindByUsername(strings.TrimSpace(username))
	if err != nil || bcrypt.CompareHashAndPassword([]byte(user.Password), []byte(password)) != nil {
		return nil, errInvalidCredentials
	}

	userID := strconv.FormatUint(uint64(user.ID), 10)
	session := models.UserSession{
		Session:  fmt.Sprintf("session_%d_%d", user.ID, time.Now().UnixNano()),
		UserID:   userID,
		UserId:   user.ID,
		Username: user.Username,
		RoleID:   uint(user.RoleId),
		RoleId:   user.RoleId,
		Status:   constants.USER_STATUS_ACTIVE,
		Active:   1,
	}
	tokens, refreshToken, ttl, err := s.issueTokenPair(userID, uint(user.RoleId), user.Email)
	if err != nil {
		return nil, err
	}
	if err := s.redis.Set(sessionKeyPrefix+userID, session, ttl); err != nil {
		s.logError("login", "session creation failed", err)
		return nil, errors.New("unable to create session")
	}
	if err := s.redis.Set(refreshKeyPrefix+userID, refreshToken, ttl); err != nil {
		_ = s.redis.Del(sessionKeyPrefix + userID)
		s.logError("login", "refresh token storage failed", err)
		return nil, errors.New("unable to create session")
	}
	return tokens, nil
}

func (s *authService) RefreshToken(rawToken string) (map[string]interface{}, error) {
	if s.users == nil || s.redis == nil || s.cfg == nil {
		return nil, errAuthUnavailable
	}
	claims, userID, err := s.parseRefreshToken(rawToken)
	if err != nil {
		return nil, errInvalidRefresh
	}
	refreshKey := refreshKeyPrefix + userID
	if s.redis.Get(refreshKey) != rawToken {
		return nil, errInvalidRefresh
	}

	var previousSession models.UserSession
	if err := json.Unmarshal([]byte(s.redis.Get(sessionKeyPrefix+userID)), &previousSession); err != nil || previousSession.Active == 0 || previousSession.Status == constants.USER_STATUS_BLOCKED || previousSession.Status == constants.USER_STATUS_INACTIVE {
		return nil, errInvalidRefresh
	}
	user, err := s.users.FindByID(uint(claims.UserIDUint))
	if err != nil {
		return nil, errInvalidRefresh
	}

	tokens, newRefreshToken, ttl, err := s.issueTokenPair(userID, uint(user.RoleId), user.Email)
	if err != nil {
		return nil, err
	}
	updatedSession := models.UserSession{
		Session:  previousSession.Session,
		UserID:   userID,
		UserId:   user.ID,
		Username: user.Username,
		RoleID:   uint(user.RoleId),
		RoleId:   user.RoleId,
		Status:   previousSession.Status,
		Active:   previousSession.Active,
	}
	rotated, err := s.redis.RotateRefreshSession(refreshKey, rawToken, newRefreshToken, sessionKeyPrefix+userID, updatedSession, ttl)
	if err != nil {
		s.logError("refresh", "refresh rotation failed", err)
		return nil, errors.New("unable to refresh session")
	}
	if !rotated {
		return nil, errInvalidRefresh
	}
	return tokens, nil
}

func (s *authService) Logout(rawToken string) error {
	if s.redis == nil || s.cfg == nil {
		return errAuthUnavailable
	}
	_, userID, err := s.parseRefreshToken(rawToken)
	if err != nil {
		return errInvalidRefresh
	}
	refreshKey := refreshKeyPrefix + userID
	if s.redis.Get(refreshKey) != rawToken {
		return errInvalidRefresh
	}
	if err := s.redis.Dels([]string{refreshKey, sessionKeyPrefix + userID}); err != nil {
		s.logError("logout", "session deletion failed", err)
		return errors.New("unable to end session")
	}
	return nil
}

type refreshClaims struct {
	jwt.RegisteredClaims
	UserID     string `json:"userId"`
	RoleID     uint   `json:"roleId"`
	Email      string `json:"email"`
	UserIDUint uint   `json:"-"`
}

func (s *authService) parseRefreshToken(rawToken string) (*refreshClaims, string, error) {
	if rawToken == "" || s.cfg.Authentication.SecretRefreshToken == "" || s.cfg.Authentication.SecretRefreshToken == s.cfg.Authentication.Secret {
		return nil, "", errInvalidRefresh
	}
	claims := &refreshClaims{}
	token, err := jwt.ParseWithClaims(rawToken, claims, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok || token.Method.Alg() != "HS256" {
			return nil, jwt.ErrSignatureInvalid
		}
		return []byte(s.cfg.Authentication.SecretRefreshToken), nil
	})
	if err != nil || token == nil || !token.Valid || claims.UserID == "" || claims.RoleID == 0 {
		return nil, "", errInvalidRefresh
	}
	userID, err := strconv.ParseUint(claims.UserID, 10, 64)
	if err != nil || userID == 0 {
		return nil, "", errInvalidRefresh
	}
	claims.UserIDUint = uint(userID)
	return claims, strconv.FormatUint(userID, 10), nil
}

func (s *authService) issueTokenPair(userID string, roleID uint, email string) (map[string]interface{}, string, time.Duration, error) {
	if s.cfg == nil || s.cfg.Authentication.Secret == "" || s.cfg.Authentication.SecretRefreshToken == "" || s.cfg.Authentication.Secret == s.cfg.Authentication.SecretRefreshToken {
		return nil, "", 0, errors.New("JWT access and refresh secrets must be configured and distinct")
	}
	accessTTL := time.Duration(s.cfg.Authentication.Lifespan) * time.Hour
	refreshTTL := time.Duration(s.cfg.Authentication.LifespanRefreshToken) * time.Hour
	if accessTTL <= 0 || refreshTTL <= 0 {
		return nil, "", 0, errors.New("JWT token lifespans must be positive")
	}
	accessToken, err := middlewares.GenerateToken(s.cfg.Authentication.Secret, userID, roleID, email, accessTTL)
	if err != nil {
		return nil, "", 0, err
	}
	refreshToken, err := middlewares.GenerateToken(s.cfg.Authentication.SecretRefreshToken, userID, roleID, email, refreshTTL)
	if err != nil {
		return nil, "", 0, err
	}
	return map[string]interface{}{"access_token": accessToken, "refresh_token": refreshToken}, refreshToken, refreshTTL, nil
}

func (s *authService) logError(action, message string, err error) {
	if s.logger != nil {
		s.logger.Error(action, message, map[string]interface{}{"error": err.Error()})
	}
}
