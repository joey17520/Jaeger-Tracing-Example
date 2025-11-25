package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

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

// API响应结构体
type APIResponse struct {
	Data *User                  `json:"data"`
	Meta map[string]interface{} `json:"meta"`
}

// 全局HTTP客户端，集成OpenTelemetry
var httpClient = &http.Client{
	Timeout: 30 * time.Second,
	Transport: otelhttp.NewTransport(
		http.DefaultTransport,
		otelhttp.WithPropagators(otel.GetTextMapPropagator()),
	),
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 初始化追踪
	tp, err := tracing.InitTracerWithRetry(ctx, tracing.Config{
		ServiceName:    "api-gateway",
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

	// 初始化健康检查
	healthHandler := health.NewHandler()

	router := gin.New()

	// 中间件链
	router.Use(gin.Recovery())
	router.Use(otelgin.Middleware("api-gateway"))
	router.Use(gin.Logger())
	router.Use(timestampMiddleware())
	router.Use(correlationIDMiddleware())

	// 路由
	router.GET("/health/live", healthHandler.Liveness)
	router.GET("/health/ready", healthHandler.Readiness)

	api := router.Group("/api/v1")
	{
		api.GET("/users/:id", getUserHandler)
		api.GET("/users/:id/detail", getUserDetailHandler)
		api.POST("/users/:id/notify", sendUserNotificationHandler)
	}

	// 启动服务器
	srv := &http.Server{
		Addr:         ":8080",
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// 在goroutine中启动服务器
	go func() {
		log.Println("🚀 API Gateway starting on :8090")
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

// getUserHandler 获取用户基本信息
func getUserHandler(c *gin.Context) {
	tracer := otel.Tracer("api-gateway")
	ctx, span := tracer.Start(c.Request.Context(), "getUserHandler")
	defer span.End()

	userID := c.Param("id")
	span.SetAttributes(
		attribute.String("user.id", userID),
		attribute.String("http.route", "/api/v1/users/:id"),
		attribute.String("http.method", "GET"),
	)

	log.Printf("📥 Received request for user: %s", userID)

	// 调用User Service获取用户信息
	user, err := callUserService(ctx, userID)
	if err != nil {
		span.RecordError(err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":    "failed to get user information",
			"message":  err.Error(),
			"trace_id": span.SpanContext().TraceID().String(),
		})
		return
	}

	// 处理用户数据
	if err := processUserData(ctx, user); err != nil {
		span.RecordError(err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":    "failed to process user data",
			"message":  err.Error(),
			"trace_id": span.SpanContext().TraceID().String(),
		})
		return
	}

	log.Printf("✅ Successfully processed user: %s", userID)

	c.JSON(http.StatusOK, gin.H{
		"data": user,
		"meta": map[string]interface{}{
			"timestamp": time.Now().Format(time.RFC3339),
			"trace_id":  span.SpanContext().TraceID().String(),
			"service":   "api-gateway",
		},
	})
}

// getUserDetailHandler 获取用户详细信息
func getUserDetailHandler(c *gin.Context) {
	tracer := otel.Tracer("api-gateway")
	ctx, span := tracer.Start(c.Request.Context(), "getUserDetailHandler")
	defer span.End()

	userID := c.Param("id")
	span.SetAttributes(
		attribute.String("user.id", userID),
		attribute.String("http.route", "/api/v1/users/:id/detail"),
	)

	// 调用User Service获取用户信息
	user, err := callUserService(ctx, userID)
	if err != nil {
		span.RecordError(err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "failed to get user details",
			"message": err.Error(),
		})
		return
	}

	// 模拟额外的数据聚合
	userStats, err := aggregateUserStatistics(ctx, userID)
	if err != nil {
		span.RecordError(err)
		// 不返回错误，继续处理
	}

	response := map[string]interface{}{
		"user":  user,
		"stats": userStats,
		"meta": map[string]interface{}{
			"timestamp": time.Now().Format(time.RFC3339),
			"trace_id":  span.SpanContext().TraceID().String(),
		},
	}

	c.JSON(http.StatusOK, response)
}

// sendUserNotificationHandler 发送用户通知
func sendUserNotificationHandler(c *gin.Context) {
	tracer := otel.Tracer("api-gateway")
	ctx, span := tracer.Start(c.Request.Context(), "sendUserNotificationHandler")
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
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid request body",
			"message": err.Error(),
		})
		return
	}

	// 首先获取用户信息
	user, err := callUserService(ctx, userID)
	if err != nil {
		span.RecordError(err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "failed to get user information",
			"message": err.Error(),
		})
		return
	}

	// 调用User Service发送通知
	notificationID, err := callUserServiceNotification(ctx, userID, request.Subject, request.Content, request.Type)
	if err != nil {
		span.RecordError(err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "failed to send notification",
			"message": err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"data": map[string]interface{}{
			"notification_id": notificationID,
			"user_id":         userID,
			"user_email":      user.Email,
			"sent_at":         time.Now().Format(time.RFC3339),
		},
		"meta": map[string]interface{}{
			"timestamp": time.Now().Format(time.RFC3339),
			"trace_id":  span.SpanContext().TraceID().String(),
		},
	})
}

// callUserService 调用User Service获取用户信息
func callUserService(ctx context.Context, userID string) (*User, error) {
	tracer := otel.Tracer("api-gateway")
	ctx, span := tracer.Start(ctx, "callUserService")
	defer span.End()

	userServiceURL := getEnv("USER_SERVICE_URL", "http://user-services:8081")
	url := fmt.Sprintf("%s/api/v1/users/%s", userServiceURL, userID)

	span.SetAttributes(
		attribute.String("http.url", url),
		attribute.String("http.method", "GET"),
		attribute.String("service.target", "user-service"),
	)

	log.Printf("🔗 Calling User Service: %s", url)

	// 创建HTTP请求
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	// 发送请求
	resp, err := httpClient.Do(req)
	if err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to call user service: %w", err)
	}
	defer resp.Body.Close()

	span.SetAttributes(attribute.Int("http.status_code", resp.StatusCode))

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("user service returned status %d: %s", resp.StatusCode, string(body))
	}

	// 解析响应
	var apiResponse APIResponse
	if err := json.NewDecoder(resp.Body).Decode(&apiResponse); err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	span.AddEvent("user_service_call_completed", trace.WithAttributes(
		attribute.String("user.name", apiResponse.Data.Name),
		attribute.String("user.email", apiResponse.Data.Email),
	))

	log.Printf("✅ Successfully called User Service for user: %s", userID)
	return apiResponse.Data, nil
}

// callUserServiceNotification 调用User Service发送通知
func callUserServiceNotification(ctx context.Context, userID, subject, content, notificationType string) (string, error) {
	tracer := otel.Tracer("api-gateway")
	ctx, span := tracer.Start(ctx, "callUserServiceNotification")
	defer span.End()

	userServiceURL := getEnv("USER_SERVICE_URL", "http://user-services:8081")
	url := fmt.Sprintf("%s/api/v1/users/%s/notify", userServiceURL, userID)

	span.SetAttributes(
		attribute.String("http.url", url),
		attribute.String("http.method", "POST"),
		attribute.String("notification.subject", subject),
		attribute.String("notification.type", notificationType),
	)

	// 准备请求体
	requestBody := map[string]string{
		"subject": subject,
		"content": content,
		"type":    notificationType,
	}

	jsonBody, err := json.Marshal(requestBody)
	if err != nil {
		span.RecordError(err)
		return "", fmt.Errorf("failed to marshal request body: %w", err)
	}

	// 创建HTTP请求
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(jsonBody))
	if err != nil {
		span.RecordError(err)
		return "", fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// 发送请求
	resp, err := httpClient.Do(req)
	if err != nil {
		span.RecordError(err)
		return "", fmt.Errorf("failed to call user service: %w", err)
	}
	defer resp.Body.Close()

	span.SetAttributes(attribute.Int("http.status_code", resp.StatusCode))

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("user service returned status %d: %s", resp.StatusCode, string(body))
	}

	// 解析响应
	var response struct {
		Data struct {
			NotificationID string `json:"notification_id"`
		} `json:"data"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		span.RecordError(err)
		return "", fmt.Errorf("failed to decode response: %w", err)
	}

	span.SetAttributes(attribute.String("notification.id", response.Data.NotificationID))
	log.Printf("✅ Successfully sent notification via User Service: %s", response.Data.NotificationID)

	return response.Data.NotificationID, nil
}

// processUserData 处理用户数据（API Gateway层面的处理）
func processUserData(ctx context.Context, user *User) error {
	tracer := otel.Tracer("api-gateway")
	ctx, span := tracer.Start(ctx, "processUserData")
	defer span.End()

	span.SetAttributes(
		attribute.String("user.name", user.Name),
		attribute.String("user.email", user.Email),
		attribute.Int("user.age", user.Age),
	)

	// 模拟API Gateway层面的数据处理
	time.Sleep(10 * time.Millisecond)

	// 添加API Gateway特定的处理逻辑
	if user.Extra == nil {
		user.Extra = make(map[string]interface{})
	}
	user.Extra["processed_by"] = "api-gateway"
	user.Extra["gateway_timestamp"] = time.Now().Format(time.RFC3339)

	span.AddEvent("user_data_processed")

	return nil
}

// aggregateUserStatistics 聚合用户统计信息（模拟）
func aggregateUserStatistics(ctx context.Context, userID string) (map[string]interface{}, error) {
	tracer := otel.Tracer("api-gateway")
	ctx, span := tracer.Start(ctx, "aggregateUserStatistics")
	defer span.End()

	// 模拟数据聚合处理
	time.Sleep(20 * time.Millisecond)

	stats := map[string]interface{}{
		"login_count":      42,
		"last_active":      time.Now().Add(-2 * time.Hour).Format(time.RFC3339),
		"account_age_days": 365,
		"premium_user":     true,
	}

	span.AddEvent("user_stats_aggregated")
	return stats, nil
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
	return fmt.Sprintf("corr-%d-%s", time.Now().UnixNano(), randomString(8))
}

func randomString(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, length)
	for i := range b {
		b[i] = charset[time.Now().UnixNano()%int64(len(charset))]
	}
	return string(b)
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
