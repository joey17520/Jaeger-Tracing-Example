package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"tracing-demo/gen/email"
	"tracing-demo/internal/health"
	"tracing-demo/internal/tracing"
)

// User 结构体定义
type User struct {
	ID    string                 `json:"id"`
	Name  string                 `json:"name"`
	Email string                 `json:"email"`
	Age   int                    `json:"age"`
	Extra map[string]interface{} `json:"extra,omitempty"`
}

// APIResponse 统一响应格式
type APIResponse struct {
	Data  interface{}            `json:"data"`
	Meta  map[string]interface{} `json:"meta"`
	Error *APIError              `json:"error,omitempty"`
}

// APIError 错误响应格式
type APIError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details string `json:"details,omitempty"`
}

var emailClient email.EmailServiceClient
var grpcConn *grpc.ClientConn

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 初始化追踪
	tp, err := tracing.InitTracerWithRetry(ctx, tracing.Config{
		ServiceName:    "user-service",
		ServiceVersion: "1.0.0",
		Environment:    getEnv("ENVIRONMENT", "development"),
		OTLPEndpoint:   getEnv("OTLP_ENDPOINT", "jaeger:4317"),
		EnableMetrics:  true,
		SamplingRatio:  1.0,
	}, 5)
	if err != nil {
		log.Fatalf("Failed to initialize tracing: %v", err)
	}
	defer tp.Shutdown(context.Background())

	// 初始化gRPC客户端
	if err := initEmailClient(ctx); err != nil {
		log.Fatalf("Failed to initialize email client: %v", err)
	}
	defer func() {
		if grpcConn != nil {
			grpcConn.Close()
		}
	}()

	// 初始化健康检查
	healthHandler := health.NewHandler()

	router := gin.New()

	// 中间件链
	router.Use(gin.Recovery())
	router.Use(otelgin.Middleware("user-service"))
	router.Use(gin.Logger())
	router.Use(timestampMiddleware())
	router.Use(correlationIDMiddleware())

	// 路由
	router.GET("/health/live", healthHandler.Liveness)
	router.GET("/health/ready", healthHandler.Readiness)

	api := router.Group("/api/v1")
	{
		api.GET("/users/:id", getUserHandler)
		api.GET("/users/:id/profile", getUserProfileHandler)
		api.POST("/users/:id/notify", sendNotificationHandler)
		api.POST("/users", createUserHandler)
	}

	// 启动服务器
	srv := &http.Server{
		Addr:         ":8081",
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// 在goroutine中启动服务器
	go func() {
		log.Println("🚀 User Service starting on :8081")
		// 等待gRPC连接就绪
		time.Sleep(2 * time.Second)
		healthHandler.SetReady(true)

		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Failed to start server: %v", err)
		}
	}()

	// 等待中断信号
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("Shutting down server...")

	healthHandler.SetReady(false)

	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("Server forced to shutdown: %v", err)
	}

	log.Println("Server exited")
}

// initEmailClient 初始化gRPC客户端连接
func initEmailClient(ctx context.Context) error {
	emailServiceAddr := getEnv("EMAIL_SERVICE_ADDR", "email-service:8082")

	var err error
	var conn *grpc.ClientConn

	// 重试连接机制
	for i := 0; i < 5; i++ {
		conn, err = grpc.NewClient(emailServiceAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		)
		if err == nil {
			break
		}
		log.Printf("Failed to connect to email service (attempt %d/5): %v", i+1, err)
		time.Sleep(time.Duration(i+1) * time.Second) // 指数退避
	}

	if err != nil {
		return fmt.Errorf("failed to connect to email service after retries: %w", err)
	}

	grpcConn = conn
	emailClient = email.NewEmailServiceClient(conn)
	log.Printf("✅ Connected to email service at %s", emailServiceAddr)
	return nil
}

// getUserHandler 获取用户基本信息
func getUserHandler(c *gin.Context) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(c.Request.Context(), "getUserHandler")
	defer span.End()

	userID := c.Param("id")
	span.SetAttributes(
		attribute.String("user.id", userID),
		attribute.String("http.route", "/api/v1/users/:id"),
		attribute.String("http.method", "GET"),
	)

	log.Printf("📥 User Service: Received request for user %s", userID)

	// 获取用户信息
	user, err := findUser(ctx, userID)
	if err != nil {
		span.RecordError(err)
		sendErrorResponse(c, http.StatusNotFound, "USER_NOT_FOUND", "User not found", err.Error())
		return
	}

	// 丰富用户数据
	enrichUserData(ctx, user)

	// 异步发送欢迎邮件
	go func(user *User) {
		emailCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := sendWelcomeEmail(emailCtx, user); err != nil {
			log.Printf("Failed to send welcome email for user %s: %v", user.ID, err)
		} else {
			log.Printf("✅ Welcome email sent successfully for user %s", user.ID)
		}
	}(user)

	log.Printf("✅ User Service: Successfully processed user %s", userID)

	sendSuccessResponse(c, http.StatusOK, user, map[string]interface{}{
		"timestamp": time.Now().Format(time.RFC3339),
		"trace_id":  span.SpanContext().TraceID().String(),
		"service":   "user-service",
	})
}

// getUserProfileHandler 获取用户完整档案（包含更多详细信息）
func getUserProfileHandler(c *gin.Context) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(c.Request.Context(), "getUserProfileHandler")
	defer span.End()

	userID := c.Param("id")
	span.SetAttributes(
		attribute.String("user.id", userID),
		attribute.String("http.route", "/api/v1/users/:id/profile"),
	)

	// 获取基础用户信息
	user, err := findUser(ctx, userID)
	if err != nil {
		span.RecordError(err)
		sendErrorResponse(c, http.StatusNotFound, "USER_NOT_FOUND", "User not found", err.Error())
		return
	}

	// 丰富用户数据
	enrichUserData(ctx, user)

	// 获取用户活动统计
	userStats, err := getUserStatistics(ctx, userID)
	if err != nil {
		span.RecordError(err)
		// 不返回错误，继续处理
	}

	// 获取用户偏好设置
	userPreferences, err := getUserPreferences(ctx, userID)
	if err != nil {
		span.RecordError(err)
		// 不返回错误，继续处理
	}

	profile := map[string]interface{}{
		"user":         user,
		"statistics":   userStats,
		"preferences":  userPreferences,
		"last_updated": time.Now().Format(time.RFC3339),
	}

	sendSuccessResponse(c, http.StatusOK, profile, map[string]interface{}{
		"timestamp": time.Now().Format(time.RFC3339),
		"trace_id":  span.SpanContext().TraceID().String(),
		"service":   "user-service",
	})
}

// sendNotificationHandler 发送用户通知
func sendNotificationHandler(c *gin.Context) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(c.Request.Context(), "sendNotificationHandler")
	defer span.End()

	userID := c.Param("id")
	span.SetAttributes(
		attribute.String("user.id", userID),
		attribute.String("http.route", "/api/v1/users/:id/notify"),
	)

	var request struct {
		Subject string `json:"subject" binding:"required"`
		Content string `json:"content" binding:"required"`
		Type    string `json:"type" binding:"required"`
	}

	if err := c.BindJSON(&request); err != nil {
		sendErrorResponse(c, http.StatusBadRequest, "INVALID_REQUEST", "Invalid request body", err.Error())
		return
	}

	// 获取用户信息
	user, err := findUser(ctx, userID)
	if err != nil {
		span.RecordError(err)
		sendErrorResponse(c, http.StatusNotFound, "USER_NOT_FOUND", "User not found", err.Error())
		return
	}

	// 发送通知
	notificationID, err := sendNotification(ctx, user, request.Subject, request.Content, request.Type)
	if err != nil {
		span.RecordError(err)
		sendErrorResponse(c, http.StatusInternalServerError, "NOTIFICATION_FAILED", "Failed to send notification", err.Error())
		return
	}

	response := map[string]interface{}{
		"notification_id": notificationID,
		"user_id":         userID,
		"sent_at":         time.Now().Format(time.RFC3339),
		"subject":         request.Subject,
		"type":            request.Type,
	}

	sendSuccessResponse(c, http.StatusOK, response, map[string]interface{}{
		"timestamp": time.Now().Format(time.RFC3339),
		"trace_id":  span.SpanContext().TraceID().String(),
		"service":   "user-service",
	})
}

// createUserHandler 创建新用户
func createUserHandler(c *gin.Context) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(c.Request.Context(), "createUserHandler")
	defer span.End()

	span.SetAttributes(
		attribute.String("http.route", "/api/v1/users"),
		attribute.String("http.method", "POST"),
	)

	var request struct {
		Name  string `json:"name" binding:"required"`
		Email string `json:"email" binding:"required,email"`
		Age   int    `json:"age" binding:"min=0,max=150"`
	}

	if err := c.BindJSON(&request); err != nil {
		sendErrorResponse(c, http.StatusBadRequest, "INVALID_REQUEST", "Invalid request body", err.Error())
		return
	}

	// 模拟用户创建
	userID := generateUserID()
	user := &User{
		ID:    userID,
		Name:  request.Name,
		Email: request.Email,
		Age:   request.Age,
	}

	// 丰富用户数据
	enrichUserData(ctx, user)

	// 异步发送欢迎邮件
	go func(user *User) {
		emailCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := sendWelcomeEmail(emailCtx, user); err != nil {
			log.Printf("Failed to send welcome email for new user %s: %v", user.ID, err)
		} else {
			log.Printf("✅ Welcome email sent successfully for new user %s", user.ID)
		}
	}(user)

	log.Printf("✅ Created new user: %s (%s)", user.Name, user.Email)

	sendSuccessResponse(c, http.StatusCreated, user, map[string]interface{}{
		"timestamp": time.Now().Format(time.RFC3339),
		"trace_id":  span.SpanContext().TraceID().String(),
		"service":   "user-service",
	})
}

// 核心业务逻辑函数

// findUser 查找用户信息
func findUser(ctx context.Context, userID string) (*User, error) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(ctx, "findUser")
	defer span.End()

	span.AddEvent("database_query_start")
	time.Sleep(80 * time.Millisecond) // 模拟数据库查询

	// 模拟用户数据查找
	user, exists := getUserFromDatabase(userID)
	if !exists {
		span.RecordError(fmt.Errorf("user not found: %s", userID))
		return nil, fmt.Errorf("user not found: %s", userID)
	}

	span.SetAttributes(
		attribute.String("user.name", user.Name),
		attribute.String("user.email", user.Email),
		attribute.Int("user.age", user.Age),
	)

	span.AddEvent("database_query_complete")
	return user, nil
}

// enrichUserData 丰富用户数据
func enrichUserData(ctx context.Context, user *User) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(ctx, "enrichUserData")
	defer span.End()

	time.Sleep(40 * time.Millisecond)

	if user.Extra == nil {
		user.Extra = make(map[string]interface{})
	}

	user.Extra["enriched"] = true
	user.Extra["processed_at"] = time.Now().Format(time.RFC3339)
	user.Extra["membership_level"] = "premium"
	user.Extra["account_status"] = "active"
	user.Extra["last_activity"] = time.Now().Add(-2 * time.Hour).Format(time.RFC3339)

	span.SetAttributes(
		attribute.String("user.membership", "premium"),
		attribute.Bool("user.enriched", true),
	)

	span.AddEvent("user_data_enriched")
}

// sendWelcomeEmail 发送欢迎邮件
func sendWelcomeEmail(ctx context.Context, user *User) error {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(ctx, "sendWelcomeEmail")
	defer span.End()

	span.SetAttributes(
		attribute.String("email.recipient", user.Email),
		attribute.String("email.type", "welcome"),
		attribute.String("user.name", user.Name),
	)

	// 调用gRPC服务发送欢迎邮件
	resp, err := emailClient.SendWelcomeEmail(ctx, &email.SendWelcomeEmailRequest{
		UserId: user.ID,
		Email:  user.Email,
		Name:   user.Name,
	})

	if err != nil {
		span.RecordError(err)
		span.SetAttributes(attribute.Bool("email.sent", false))
		return fmt.Errorf("failed to send welcome email: %w", err)
	}

	span.SetAttributes(
		attribute.Bool("email.sent", resp.Success),
		attribute.String("email.id", resp.EmailId),
	)

	log.Printf("📧 Welcome email sent successfully to %s: %s", user.Email, resp.Message)
	return nil
}

// sendNotification 发送通知
func sendNotification(ctx context.Context, user *User, subject, content, notificationType string) (string, error) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(ctx, "sendNotification")
	defer span.End()

	if notificationType == "" {
		notificationType = "general"
	}

	span.SetAttributes(
		attribute.String("notification.subject", subject),
		attribute.String("notification.type", notificationType),
		attribute.String("user.email", user.Email),
	)

	// 调用gRPC服务发送通知
	resp, err := emailClient.SendNotification(ctx, &email.SendNotificationRequest{
		UserId:           user.ID,
		Subject:          subject,
		Content:          content,
		NotificationType: notificationType,
	})

	if err != nil {
		span.RecordError(err)
		span.SetAttributes(attribute.Bool("notification.sent", false))
		return "", fmt.Errorf("failed to send notification: %w", err)
	}

	span.SetAttributes(
		attribute.Bool("notification.sent", resp.Success),
		attribute.String("notification.id", resp.NotificationId),
	)

	log.Printf("🔔 Notification sent successfully to user %s: %s", user.ID, resp.Message)
	return resp.NotificationId, nil
}

// 辅助业务函数

// getUserStatistics 获取用户统计信息
func getUserStatistics(ctx context.Context, userID string) (map[string]interface{}, error) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(ctx, "getUserStatistics")
	defer span.End()

	time.Sleep(25 * time.Millisecond)

	stats := map[string]interface{}{
		"total_orders":     15,
		"total_spent":      1250.75,
		"login_count":      42,
		"last_login":       time.Now().Add(-2 * time.Hour).Format(time.RFC3339),
		"account_age_days": 365,
		"avg_session_time": "12m 34s",
	}

	span.AddEvent("user_stats_retrieved")
	return stats, nil
}

// getUserPreferences 获取用户偏好设置
func getUserPreferences(ctx context.Context, userID string) (map[string]interface{}, error) {
	tracer := otel.Tracer("user-service")
	ctx, span := tracer.Start(ctx, "getUserPreferences")
	defer span.End()

	time.Sleep(15 * time.Millisecond)

	preferences := map[string]interface{}{
		"language":            "zh-CN",
		"timezone":            "Asia/Shanghai",
		"email_notifications": true,
		"sms_notifications":   false,
		"theme":               "dark",
		"currency":            "CNY",
	}

	span.AddEvent("user_preferences_retrieved")
	return preferences, nil
}

// 数据访问层函数

// getUserFromDatabase 模拟从数据库获取用户
func getUserFromDatabase(userID string) (*User, bool) {
	users := map[string]*User{
		"1": {
			ID:    "1",
			Name:  "张三",
			Email: "zhangsan@example.com",
			Age:   28,
		},
		"2": {
			ID:    "2",
			Name:  "李四",
			Email: "lisi@example.com",
			Age:   32,
		},
		"3": {
			ID:    "3",
			Name:  "王五",
			Email: "wangwu@example.com",
			Age:   25,
		},
		"4": {
			ID:    "4",
			Name:  "赵六",
			Email: "zhaoliu@example.com",
			Age:   35,
		},
	}

	user, exists := users[userID]
	if !exists {
		// 生成默认用户
		user = &User{
			ID:    userID,
			Name:  fmt.Sprintf("用户%s", userID),
			Email: fmt.Sprintf("user%s@example.com", userID),
			Age:   30,
		}
		return user, true
	}

	return user, true
}

// generateUserID 生成用户ID
func generateUserID() string {
	return fmt.Sprintf("user-%d", time.Now().UnixNano())
}

// 响应辅助函数

// sendSuccessResponse 发送成功响应
func sendSuccessResponse(c *gin.Context, statusCode int, data interface{}, meta map[string]interface{}) {
	response := APIResponse{
		Data: data,
		Meta: meta,
	}
	c.JSON(statusCode, response)
}

// sendErrorResponse 发送错误响应
func sendErrorResponse(c *gin.Context, statusCode int, code, message, details string) {
	response := APIResponse{
		Error: &APIError{
			Code:    code,
			Message: message,
			Details: details,
		},
		Meta: map[string]interface{}{
			"timestamp": time.Now().Format(time.RFC3339),
		},
	}
	c.JSON(statusCode, response)
}

// 中间件函数

func timestampMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set("timestamp", time.Now().Format(time.RFC3339))
		c.Next()
	}
}

func correlationIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		correlationID := c.GetHeader("X-Correlation-ID")
		if correlationID == "" {
			correlationID = generateCorrelationID()
		}
		c.Set("correlation_id", correlationID)
		c.Header("X-Correlation-ID", correlationID)
		c.Next()
	}
}

func generateCorrelationID() string {
	return fmt.Sprintf("corr-%d", time.Now().UnixNano())
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
